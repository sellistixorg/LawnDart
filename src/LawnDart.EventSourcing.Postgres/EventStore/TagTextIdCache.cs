using System.Collections.Concurrent;

namespace LawnDart.EventSourcing.Postgres.EventStore;

/// <summary>
/// Process-local map from a tag text to every tenant's id for that text, as read from
/// the tag registry, for reads across tenants. Holds at most <see cref="Capacity"/>
/// texts. When it is full, the text added first is dropped.
/// </summary>
/// <remarks>
/// <para>
/// A tenant can register a text after its ids were read, so an entry can be short.
/// A read that uses an entry also counts the registry rows for its texts in the same
/// statement. When the count differs from the ids it used, the read looks the texts up
/// again and runs again. Registry rows are never deleted, so a matching count means
/// the ids were complete for that statement.
/// </para>
/// <para>
/// A text with no id is never recorded, so a text another process registers later is
/// found by the next lookup in the database.
/// </para>
/// </remarks>
internal sealed class TagTextIdCache
{
    /// <summary>Default number of texts kept.</summary>
    internal const int DefaultCapacity = 10_000;

    private readonly ConcurrentDictionary<string, PostgresTagIntersect.TagIdEntry[]> _ids = new(StringComparer.Ordinal);
    private readonly ConcurrentQueue<string> _order = new();
    private readonly object _trimGate = new();
    private int _count;

    /// <summary>Creates a cache that holds at most <paramref name="capacity"/> texts.</summary>
    public TagTextIdCache(int capacity = DefaultCapacity)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, 1);
        Capacity = capacity;
    }

    /// <summary>Most texts kept at once.</summary>
    public int Capacity { get; }

    /// <summary>Number of texts now held. Can briefly pass <see cref="Capacity"/> while another thread trims.</summary>
    public int Count => Volatile.Read(ref _count);

    /// <summary>Every tenant's id for <paramref name="tag"/> when last read, or null when the text is not cached.</summary>
    public IReadOnlyList<PostgresTagIntersect.TagIdEntry>? Find(string tag)
        => _ids.TryGetValue(tag, out var ids) ? ids : null;

    /// <summary>
    /// Records every tenant's id for <paramref name="tag"/>, read from committed registry
    /// rows in one statement. An empty list is not recorded. When the text is already
    /// held, the longer list is kept, because a text only gains ids.
    /// </summary>
    public void Set(string tag, IReadOnlyList<PostgresTagIntersect.TagIdEntry> ids)
    {
        ArgumentNullException.ThrowIfNull(tag);
        ArgumentNullException.ThrowIfNull(ids);
        if (ids.Count == 0)
            return;

        var copy = ids.ToArray();
        if (_ids.TryAdd(tag, copy))
        {
            _order.Enqueue(tag);
            if (Interlocked.Increment(ref _count) > Capacity)
                Trim();
            return;
        }

        _ids.AddOrUpdate(tag, copy, (_, held) => held.Length >= copy.Length ? held : copy);
    }

    /// <summary>Drops the oldest texts until the count is back at <see cref="Capacity"/>.</summary>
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
