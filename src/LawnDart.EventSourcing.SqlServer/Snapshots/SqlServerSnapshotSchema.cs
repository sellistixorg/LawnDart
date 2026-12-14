using Microsoft.Data.SqlClient;
using LawnDart.Sql;

namespace LawnDart.EventSourcing.SqlServer.Snapshots;

/// <summary>
/// Idempotent DDL for <c>dcb_snapshots</c> (hashed DCB id) and <c>event_snapshots</c>
/// (stream key). State is stored as UTF-8 bytes. Shared by <see cref="EventStore.SqlServerEventStore.InitializeSchemaAsync"/>
/// and <see cref="SqlServerSnapshotStore.InitializeSchemaAsync"/>.
/// </summary>
internal static class SqlServerSnapshotSchema
{
    internal const string DefaultDcbTable = "dcb_snapshots";
    internal const string DefaultEventTable = "event_snapshots";

    internal static string Quote(string identifier)
        => SqlIdentifier.Escape(identifier);

    internal static string Qualify(string schemaName, string tableName)
        => SqlIdentifier.Qualify(schemaName, tableName);

    /// <summary>
    /// When the events table is renamed (tests / multi-store in one schema) and the snapshot
    /// table is still at its default, derive a unique name so PK objects do not collide.
    /// </summary>
    internal static string ResolveTableName(string configured, string defaultName, string eventsTable)
    {
        if (string.Equals(configured, defaultName, StringComparison.OrdinalIgnoreCase) &&
            !string.Equals(eventsTable, "events", StringComparison.OrdinalIgnoreCase))
        {
            return $"{defaultName}_{eventsTable}";
        }

        return configured;
    }

    internal static async Task EnsureCreatedAsync(
        SqlConnection connection,
        string schemaName,
        string dcbTableName,
        string eventTableName,
        CancellationToken cancellationToken)
    {
        var qDcb = Qualify(schemaName, dcbTableName);
        var qEvent = Qualify(schemaName, eventTableName);
        var pkDcb = Quote($"pk_{dcbTableName}");
        var pkEvent = Quote($"pk_{eventTableName}");

        var sql = $@"
            IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'{SqlIdentifier.Literal(qDcb)}') AND type in (N'U'))
            BEGIN
                CREATE TABLE {qDcb} (
                    [dcb_id] CHAR(64) COLLATE Latin1_General_BIN NOT NULL,
                    [global_position] BIGINT NOT NULL,
                    [taken_at] DATETIME2 NOT NULL,
                    [state_type] NVARCHAR(512) NOT NULL,
                    [state_data] VARBINARY(MAX) NOT NULL,
                    [tags] NVARCHAR(MAX) NULL,
                    [consistency_marker] VARBINARY(512) NULL,
                    [checksum] CHAR(64) COLLATE Latin1_General_BIN NOT NULL,
                    CONSTRAINT [{pkDcb}] PRIMARY KEY CLUSTERED ([dcb_id])
                );
            END

            IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'{SqlIdentifier.Literal(qEvent)}') AND type in (N'U'))
            BEGIN
                CREATE TABLE {qEvent} (
                    [stream_key] BIGINT NOT NULL,
                    [version] BIGINT NOT NULL,
                    [global_position] BIGINT NOT NULL,
                    [taken_at] DATETIME2 NOT NULL,
                    [state_type] NVARCHAR(512) NOT NULL,
                    [state_data] VARBINARY(MAX) NOT NULL,
                    [checksum] CHAR(64) COLLATE Latin1_General_BIN NOT NULL,
                    CONSTRAINT [{pkEvent}] PRIMARY KEY CLUSTERED ([stream_key])
                );
            END";

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}
