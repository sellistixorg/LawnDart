using System.Collections.Concurrent;

#if LAWN_DART_POSTGRES
namespace LawnDart.EventSourcing.Postgres.EventStore;
#elif LAWN_DART_SQLSERVER
namespace LawnDart.EventSourcing.SqlServer.EventStore;
#else
#error TagIdCache is compiled into the Postgres and SQL Server event stores.
#endif

/// <summary>
/// Process-local map from (tenant key, tag text) to the id stored in the tag registry.
/// Holds at most <see cref="Capacity"/> entries. When it is full, the entry added
/// first is dropped.
/// </summary>
/// <remarks>
/// <para>
/// Only ids read from committed rows are added. A tag that has no id is never
/// recorded as absent, so a tag another process registers later is found by the
/// next lookup in the database.
/// </para>
/// <para>
/// An id does not change once it is assigned, so a cached id stays correct while
/// the database exists. The append path checks every id it is passed against
/// the registry, so a wrong id cannot attach a tag to the wrong text or tenant.
/// </para>
/// <para>
/// Lookups never wait and never see an empty map: entries are added and dropped
/// one at a time, and the map is never cleared and refilled. Adding an entry does
/// not copy the map.
/// </para>
/// </remarks>
internal sealed class TagIdCache
{
    /// <summary>Default number of entries kept.</summary>
    internal const int DefaultCapacity = 100_000;

    private readonly ConcurrentDictionary<(int TenantKey, string Tag), long> _ids = new();
    private readonly ConcurrentQueue<(int TenantKey, string Tag)> _order = new();
    private readonly object _trimGate = new();
    private int _count;

    /// <summary>Creates a cache that holds at most <paramref name="capacity"/> entries.</summary>
    public TagIdCache(int capacity = DefaultCapacity)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, 1);
        Capacity = capacity;
    }

    /// <summary>Most entries kept at once.</summary>
    public int Capacity { get; }

    /// <summary>Number of entries now held. Can briefly pass <see cref="Capacity"/> while another thread trims.</summary>
    public int Count => Volatile.Read(ref _count);

    /// <summary>Returns the id of <paramref name="tag"/> in tenant <paramref name="tenantKey"/>, or null when it is not cached.</summary>
    public long? FindId(int tenantKey, string tag)
        => _ids.TryGetValue((tenantKey, tag), out var id) ? id : null;

    /// <summary>
    /// Records an id read from a committed registry row. Adding a pair that is
    /// already present changes nothing and does not make it newer.
    /// </summary>
    public void Add(int tenantKey, string tag, long tagId)
    {
        ArgumentNullException.ThrowIfNull(tag);
        var key = (tenantKey, tag);
        if (!_ids.TryAdd(key, tagId))
            return;

        _order.Enqueue(key);
        if (Interlocked.Increment(ref _count) > Capacity)
            Trim();
    }

    /// <summary>Drops the oldest entries until the count is back at <see cref="Capacity"/>.</summary>
    private void Trim()
    {
        lock (_trimGate)
        {
            while (Volatile.Read(ref _count) > Capacity && _order.TryDequeue(out var oldest))
            {
                if (_ids.TryRemove(oldest, out _))
                    Interlocked.Decrement(ref _count);
            }
        }
    }
}
