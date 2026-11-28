using System.Collections.Concurrent;

namespace LawnDart.EventSourcing.Postgres.EventStore;

/// <summary>
/// Process-local map from tenant text to the whole-number key stored on each row.
/// Tenants are few, so the map holds every row. A miss reloads the table.
/// </summary>
internal sealed class TenantKeyCache
{
    private readonly ConcurrentDictionary<string, int> _idToKey = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<int, string> _keyToId = new();

    /// <summary>Returns the key for <paramref name="tenantId"/> when this process has seen it.</summary>
    public int? FindKey(string tenantId)
        => _idToKey.TryGetValue(tenantId, out var key) ? key : null;

    /// <summary>Returns the tenant text for <paramref name="tenantKey"/> when this process has seen it.</summary>
    public bool TryGetId(int tenantKey, out string tenantId)
        => _keyToId.TryGetValue(tenantKey, out tenantId!);

    /// <summary>Records one pair.</summary>
    public void Add(int tenantKey, string tenantId)
    {
        _idToKey[tenantId] = tenantKey;
        _keyToId[tenantKey] = tenantId;
    }

    /// <summary>Replaces the map with the rows just read from the database.</summary>
    public void ReplaceAll(IEnumerable<(int Key, string Id)> rows)
    {
        _idToKey.Clear();
        _keyToId.Clear();
        foreach (var (key, id) in rows)
            Add(key, id);
    }
}
