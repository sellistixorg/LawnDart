using LawnDart.EventSourcing.Postgres;
using Npgsql;

namespace LawnDart.EventSourcing.Postgres.EventStore;

/// <summary>
/// Detects a connection string whose host looks like a transaction pooler.
/// A transaction pooler cannot keep a listen session.
/// </summary>
internal static class PostgresPoolerHost
{
    /// <summary>
    /// True when the host contains <c>pooler</c> or <c>pgbouncer</c>, or the port is 6543.
    /// </summary>
    internal static bool LooksLikeTransactionPooler(string connectionString)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        if (builder.Port == 6543)
            return true;

        var host = builder.Host;
        if (string.IsNullOrEmpty(host))
            return false;

        foreach (var part in host.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            if (part.Contains("pooler", StringComparison.OrdinalIgnoreCase)
                || part.Contains("pgbouncer", StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    /// <summary>
    /// True when stream and tag reads should call PrepareAsync.
    /// <see cref="PostgresEventStoreOptions.PrepareReadCommands"/> wins when set;
    /// otherwise this uses <see cref="LooksLikeTransactionPooler"/>.
    /// </summary>
    internal static bool ShouldPrepareReadCommands(PostgresEventStoreOptions options)
    {
        if (options.PrepareReadCommands is bool prepare)
            return prepare;

        var connection = options.ConnectionString;
        return !string.IsNullOrWhiteSpace(connection)
            && !LooksLikeTransactionPooler(connection);
    }
}
