namespace LawnDart.EventSourcing.Postgres.EventStore;

/// <summary>
/// Process-local map from event name to the small integer stored on each row.
/// A miss reloads the table before a query is built.
/// </summary>
/// <remarks>
/// Readers see one complete map. A reload builds a new map and swaps it in, so a
/// lookup that runs during a reload sees either the old map or the new one, never
/// an empty one. Adding a pair that is already present does not copy the map.
/// </remarks>
internal sealed class EventTypeIdCache
{
    private readonly object _gate = new();
    private Maps _maps = Maps.Empty;

    /// <summary>Returns the id for <paramref name="token"/> when this process has seen it.</summary>
    public int? FindId(string token)
        => Volatile.Read(ref _maps).TokenToId.TryGetValue(token, out var id) ? id : null;

    /// <summary>Returns the event name for <paramref name="id"/> when this process has seen it.</summary>
    public bool TryGetToken(int id, out string token)
        => Volatile.Read(ref _maps).IdToToken.TryGetValue(id, out token!);

    /// <summary>Records one pair.</summary>
    public void Add(int id, string token)
    {
        if (Volatile.Read(ref _maps).Has(id, token))
            return;
        lock (_gate)
        {
            var current = _maps;
            if (current.Has(id, token))
                return;
            var tokenToId = new Dictionary<string, int>(current.TokenToId, StringComparer.Ordinal) { [token] = id };
            var idToToken = new Dictionary<int, string>(current.IdToToken) { [id] = token };
            Volatile.Write(ref _maps, new Maps(tokenToId, idToToken));
        }
    }

    /// <summary>Replaces the map with the rows just read from the database.</summary>
    public void ReplaceAll(IEnumerable<(int Id, string Token)> rows)
    {
        var tokenToId = new Dictionary<string, int>(StringComparer.Ordinal);
        var idToToken = new Dictionary<int, string>();
        foreach (var (id, token) in rows)
        {
            tokenToId[token] = id;
            idToToken[id] = token;
        }

        lock (_gate)
            Volatile.Write(ref _maps, new Maps(tokenToId, idToToken));
    }

    private sealed class Maps(Dictionary<string, int> tokenToId, Dictionary<int, string> idToToken)
    {
        public static readonly Maps Empty = new(new Dictionary<string, int>(StringComparer.Ordinal), new Dictionary<int, string>());

        public Dictionary<string, int> TokenToId { get; } = tokenToId;

        public Dictionary<int, string> IdToToken { get; } = idToToken;

        public bool Has(int id, string token)
            => TokenToId.TryGetValue(token, out var found) && found == id
                && IdToToken.TryGetValue(id, out var text) && string.Equals(text, token, StringComparison.Ordinal);
    }
}
