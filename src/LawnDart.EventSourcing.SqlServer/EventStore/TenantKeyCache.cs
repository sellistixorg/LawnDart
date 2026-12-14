namespace LawnDart.EventSourcing.SqlServer.EventStore;

/// <summary>
/// Process-local map from tenant text to the whole-number key stored on each row.
/// Tenants are few, so the map holds every row. A miss reloads the table.
/// </summary>
/// <remarks>
/// Readers see one complete map. A reload builds a new map and swaps it in, so a
/// lookup that runs during a reload sees either the old map or the new one, never
/// an empty one. Adding a pair that is already present does not copy the map.
/// </remarks>
internal sealed class TenantKeyCache
{
    private readonly object _gate = new();
    private Maps _maps = Maps.Empty;

    /// <summary>Returns the key for <paramref name="tenantId"/> when this process has seen it.</summary>
    public int? FindKey(string tenantId)
        => Volatile.Read(ref _maps).IdToKey.TryGetValue(tenantId, out var key) ? key : null;

    /// <summary>Returns the tenant text for <paramref name="tenantKey"/> when this process has seen it.</summary>
    public bool TryGetId(int tenantKey, out string tenantId)
        => Volatile.Read(ref _maps).KeyToId.TryGetValue(tenantKey, out tenantId!);

    /// <summary>Records one pair.</summary>
    public void Add(int tenantKey, string tenantId)
    {
        if (Volatile.Read(ref _maps).Has(tenantKey, tenantId))
            return;
        lock (_gate)
        {
            var current = _maps;
            if (current.Has(tenantKey, tenantId))
                return;
            var idToKey = new Dictionary<string, int>(current.IdToKey, StringComparer.Ordinal) { [tenantId] = tenantKey };
            var keyToId = new Dictionary<int, string>(current.KeyToId) { [tenantKey] = tenantId };
            Volatile.Write(ref _maps, new Maps(idToKey, keyToId));
        }
    }

    /// <summary>Replaces the map with the rows just read from the database.</summary>
    public void ReplaceAll(IEnumerable<(int Key, string Id)> rows)
    {
        var idToKey = new Dictionary<string, int>(StringComparer.Ordinal);
        var keyToId = new Dictionary<int, string>();
        foreach (var (key, id) in rows)
        {
            idToKey[id] = key;
            keyToId[key] = id;
        }

        lock (_gate)
            Volatile.Write(ref _maps, new Maps(idToKey, keyToId));
    }

    private sealed class Maps(Dictionary<string, int> idToKey, Dictionary<int, string> keyToId)
    {
        public static readonly Maps Empty = new(new Dictionary<string, int>(StringComparer.Ordinal), new Dictionary<int, string>());

        public Dictionary<string, int> IdToKey { get; } = idToKey;

        public Dictionary<int, string> KeyToId { get; } = keyToId;

        public bool Has(int key, string id)
            => IdToKey.TryGetValue(id, out var found) && found == key
                && KeyToId.TryGetValue(key, out var text) && string.Equals(text, id, StringComparison.Ordinal);
    }
}
