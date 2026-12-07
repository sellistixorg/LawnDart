using System.Globalization;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.Sql;
using Microsoft.Data.SqlClient;

namespace LawnDart.EventSourcing.SqlServer.Outbox;

/// <summary>
/// Outbox table for one context schema. Format 7, stamped in <c>schema_info</c>
/// with component <c>outbox</c>. Shared by the writer and the event store.
/// </summary>
/// <remarks>
/// The primary key is clustered on <c>global_position</c>. <c>event_id</c> is not unique.
/// A stamp other than format 7 is refused. Nothing is changed.
/// An earlier release stamped the table with the extended property
/// <c>LawnDart_OutboxSchemaFormat</c>. That value is reported as the found format.
/// </remarks>
internal static class SqlServerOutboxSchema
{
    internal const int CurrentFormat = 7;

    internal const string Component = "outbox";

    /// <summary>Extended property earlier releases wrote on the outbox table. It is only read.</summary>
    internal const string LegacyPropertyName = "LawnDart_OutboxSchemaFormat";

    internal const string PendingPredicate = "processed_at IS NULL AND dead_lettered_at IS NULL";

    internal const string SentPredicate = "processed_at IS NOT NULL";

    internal static string PendingIndex(string table) => "ix_" + table + "_pending";

    internal static string SentIndex(string table) => "ix_" + table + "_sent";

    internal static string PrimaryKey(string table) => "pk_" + table;

    internal static string PublishedToDefault(string table) => "df_" + table + "_published_to";

    /// <summary>
    /// Creates <c>schema_info</c> when it is missing, then the outbox table, its indexes, and the format 7 stamp.
    /// A second call with format 7 creates any missing index and leaves the rows.
    /// Any other stamp is refused and nothing is changed.
    /// </summary>
    internal static async Task EnsureAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string schema,
        string table,
        CancellationToken cancellationToken)
    {
        var qualified = SqlIdentifier.Qualify(schema, table);
        var schemaInfo = SqlIdentifier.Qualify(schema, SqlServerEventStore.SchemaInfoTableName);
        await ExecuteAsync(connection, transaction, LockSql(schema, table), cancellationToken).ConfigureAwait(false);
        await ExecuteAsync(connection, transaction, SchemaInfoSql(schemaInfo), cancellationToken).ConfigureAwait(false);

        var exists = await TableExistsAsync(connection, transaction, qualified, cancellationToken).ConfigureAwait(false);
        var found = await ReadFormatAsync(connection, transaction, schemaInfo, cancellationToken).ConfigureAwait(false);
        if (exists)
        {
            if (found != CurrentFormat)
            {
                var reported = found?.ToString(CultureInfo.InvariantCulture)
                    ?? await ReadLegacyFormatAsync(connection, transaction, qualified, cancellationToken).ConfigureAwait(false);
                throw new IncompatibleOutboxSchemaException(qualified, reported, CurrentFormat.ToString(CultureInfo.InvariantCulture));
            }
        }
        else if (found is not null && found != CurrentFormat)
        {
            throw new IncompatibleOutboxSchemaException(
                qualified,
                found.Value.ToString(CultureInfo.InvariantCulture),
                CurrentFormat.ToString(CultureInfo.InvariantCulture));
        }
        else
        {
            await ExecuteAsync(connection, transaction, CreateTableSql(table, qualified), cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, transaction, StampSql(schemaInfo), cancellationToken).ConfigureAwait(false);
            var stamped = await ReadFormatAsync(connection, transaction, schemaInfo, cancellationToken).ConfigureAwait(false);
            if (stamped != CurrentFormat)
            {
                throw new IncompatibleOutboxSchemaException(
                    qualified,
                    stamped?.ToString(CultureInfo.InvariantCulture),
                    CurrentFormat.ToString(CultureInfo.InvariantCulture));
            }
        }

        await ExecuteAsync(connection, transaction, IndexSql(qualified, table), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads the outbox stamp and the objects this version writes.
    /// Does not create or change objects. Uses the caller's connection.
    /// </summary>
    internal static async Task<OutboxSchemaCheck> CheckAsync(
        SqlConnection connection,
        string schema,
        string table,
        CancellationToken cancellationToken)
    {
        var qualified = SqlIdentifier.Qualify(schema, table);
        var schemaInfo = SqlIdentifier.Qualify(schema, SqlServerEventStore.SchemaInfoTableName);
        var problems = new List<string>();
        var tableExists = await SqlSchemaProbe.ExistsAsync(connection, schema, table, "U", cancellationToken).ConfigureAwait(false);
        if (!tableExists)
            problems.Add(table);
        if (!await SqlSchemaProbe.ExistsAsync(connection, schema, SqlServerEventStore.SchemaInfoTableName, "U", cancellationToken).ConfigureAwait(false))
            problems.Add(SqlServerEventStore.SchemaInfoTableName);

        var pending = PendingIndex(table);
        var sent = SentIndex(table);
        await SqlSchemaProbe.AddMissingIndexAsync(connection, schema, table, pending, problems, cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.AddMissingIndexAsync(connection, schema, table, sent, problems, cancellationToken).ConfigureAwait(false);

        int? found = null;
        if (await SqlSchemaProbe.ExistsAsync(connection, schema, SqlServerEventStore.SchemaInfoTableName, "U", cancellationToken).ConfigureAwait(false))
            found = await ReadFormatAsync(connection, transaction: null, schemaInfo, cancellationToken).ConfigureAwait(false);

        string? reported = found?.ToString(CultureInfo.InvariantCulture);
        if (tableExists && found is null)
            reported = await ReadLegacyFormatAsync(connection, transaction: null, qualified, cancellationToken).ConfigureAwait(false);

        if (tableExists && found != CurrentFormat)
            problems.Add(RecreateText(reported));

        if (tableExists && found == CurrentFormat)
            await AddLayoutProblemsAsync(connection, qualified, table, problems, cancellationToken).ConfigureAwait(false);

        return new OutboxSchemaCheck(reported, found == CurrentFormat, problems);
    }

    internal static string RecreateText(string? found)
        => "outbox format " + (found is null ? "none" : found) + " (recreate the outbox table)";

    private static async Task AddLayoutProblemsAsync(
        SqlConnection connection,
        string qualified,
        string table,
        List<string> problems,
        CancellationToken cancellationToken)
    {
        var sql = """
            SELECT
                (SELECT STRING_AGG(c.name, N',') WITHIN GROUP (ORDER BY ic.key_ordinal)
                 FROM sys.indexes i
                 JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                 WHERE i.object_id = OBJECT_ID(@table) AND i.is_primary_key = 1 AND i.type = 1 AND ic.key_ordinal > 0) AS pk,
                (SELECT COUNT(*)
                 FROM sys.indexes i
                 JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal > 0
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                 WHERE i.object_id = OBJECT_ID(@table) AND i.is_unique = 1 AND i.is_primary_key = 0 AND c.name = N'event_id') AS unique_event_id,
                (SELECT i.filter_definition
                 FROM sys.indexes i
                 WHERE i.object_id = OBJECT_ID(@table) AND i.name = @pending) AS pending_filter,
                (SELECT i.filter_definition
                 FROM sys.indexes i
                 WHERE i.object_id = OBJECT_ID(@table) AND i.name = @sent) AS sent_filter,
                (SELECT COUNT(*)
                 FROM sys.indexes i
                 WHERE i.object_id = OBJECT_ID(@table) AND i.name = @created) AS created_index
            """;
        using var command = new SqlCommand(sql, connection);
        command.Parameters.AddWithValue("@table", qualified);
        command.Parameters.AddWithValue("@pending", PendingIndex(table));
        command.Parameters.AddWithValue("@sent", SentIndex(table));
        command.Parameters.AddWithValue("@created", "IX_" + table + "_CreatedAt");
        using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            return;

        var pk = reader.IsDBNull(0) ? "" : reader.GetString(0);
        if (!string.Equals(pk, "global_position", StringComparison.Ordinal))
            problems.Add("clustered primary key is not on global_position");
        if (!reader.IsDBNull(1) && reader.GetInt32(1) > 0)
            problems.Add("unique index on event_id");

        var pendingFilter = reader.IsDBNull(2) ? "" : reader.GetString(2);
        if (!FilterMatches(pendingFilter, "processed_at", "IS NULL", "dead_lettered_at", "IS NULL"))
            problems.Add(PendingIndex(table) + " filter");
        var sentFilter = reader.IsDBNull(3) ? "" : reader.GetString(3);
        if (!FilterMatches(sentFilter, "processed_at", "IS NOT NULL"))
            problems.Add(SentIndex(table) + " filter");
        if (!reader.IsDBNull(4) && reader.GetInt32(4) > 0)
            problems.Add("IX_" + table + "_CreatedAt");
    }

    private static bool FilterMatches(string filter, params string[] parts)
    {
        var text = filter.Replace("[", "", StringComparison.Ordinal).Replace("]", "", StringComparison.Ordinal);
        foreach (var part in parts)
        {
            if (!text.Contains(part, StringComparison.OrdinalIgnoreCase))
                return false;
        }

        return parts.Length > 0 && text.Length > 0;
    }

    private static string LockSql(string schema, string table)
    {
        var resource = "LawnDart.outbox:" + schema + ":" + table;
        if (resource.Length > 255)
            resource = resource[..255];

        return $"""
            DECLARE @result int;
            EXEC @result = sp_getapplock
                @Resource = N'{SqlIdentifier.Literal(resource)}',
                @LockMode = N'Exclusive',
                @LockOwner = N'Transaction',
                @LockTimeout = 60000;
            IF @result < 0
                THROW 50002, N'Could not lock the outbox schema to create its objects.', 1;
            """;
    }

    private static string SchemaInfoSql(string schemaInfo)
        => $"""
            IF OBJECT_ID(N'{SqlIdentifier.Literal(schemaInfo)}', N'U') IS NULL
            BEGIN
                CREATE TABLE {schemaInfo} (
                    [component] NVARCHAR(128) COLLATE {SqlServerEventStore.TagCollation} NOT NULL,
                    [format] INT NOT NULL,
                    [partition_count] INT NOT NULL,
                    [partitioning] BIT NOT NULL,
                    [updated_at] DATETIME2 NOT NULL,
                    [partition_size] BIGINT NULL,
                    CONSTRAINT {SqlIdentifier.Quote("pk_" + SqlServerEventStore.SchemaInfoTableName)} PRIMARY KEY CLUSTERED ([component])
                );
            END
            """;

    private static string CreateTableSql(string table, string qualified)
        => $"""
            CREATE TABLE {qualified} (
                [global_position] BIGINT NOT NULL,
                [event_id] UNIQUEIDENTIFIER NOT NULL,
                [event_type] NVARCHAR(500) NOT NULL,
                [schema_version] INT NOT NULL,
                [codec_id] TINYINT NOT NULL,
                [payload] VARBINARY(MAX) NOT NULL,
                [metadata] NVARCHAR(MAX) NOT NULL,
                [created_at] DATETIME2 NOT NULL,
                [processed_at] DATETIME2 NULL,
                [attempts] INT NOT NULL,
                [last_error] NVARCHAR(MAX) NULL,
                [last_attempt_at] DATETIME2 NULL,
                [stream_id] NVARCHAR(500) NOT NULL,
                [dead_lettered_at] DATETIME2 NULL,
                [claimed_until] DATETIME2 NULL,
                [published_to] BIGINT NOT NULL CONSTRAINT {SqlIdentifier.Quote(PublishedToDefault(table))} DEFAULT 0,
                CONSTRAINT {SqlIdentifier.Quote(PrimaryKey(table))} PRIMARY KEY CLUSTERED ([global_position])
            );
            """;

    private static string IndexSql(string qualified, string table)
        => $"""
            IF NOT EXISTS (
                SELECT 1 FROM sys.indexes
                WHERE name = N'{SqlIdentifier.Literal(PendingIndex(table))}' AND object_id = OBJECT_ID(N'{SqlIdentifier.Literal(qualified)}'))
                CREATE NONCLUSTERED INDEX {SqlIdentifier.Quote(PendingIndex(table))}
                ON {qualified} ([global_position])
                WHERE processed_at IS NULL AND dead_lettered_at IS NULL;
            IF NOT EXISTS (
                SELECT 1 FROM sys.indexes
                WHERE name = N'{SqlIdentifier.Literal(SentIndex(table))}' AND object_id = OBJECT_ID(N'{SqlIdentifier.Literal(qualified)}'))
                CREATE NONCLUSTERED INDEX {SqlIdentifier.Quote(SentIndex(table))}
                ON {qualified} ([processed_at])
                WHERE processed_at IS NOT NULL;
            """;

    private static string StampSql(string schemaInfo)
        => $"""
            IF NOT EXISTS (SELECT 1 FROM {schemaInfo} WHERE [component] = N'{Component}')
                INSERT INTO {schemaInfo} ([component], [format], [partition_count], [partitioning], [updated_at], [partition_size])
                VALUES (N'{Component}', {CurrentFormat.ToString(CultureInfo.InvariantCulture)}, 0, 0, SYSUTCDATETIME(), NULL);
            """;

    private static async Task<bool> TableExistsAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string qualified,
        CancellationToken cancellationToken)
    {
        var sql = $"SELECT CASE WHEN OBJECT_ID(N'{SqlIdentifier.Literal(qualified)}', N'U') IS NULL THEN 0 ELSE 1 END";
        using var command = new SqlCommand(sql, connection, transaction);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture) == 1;
    }

    private static async Task<int?> ReadFormatAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schemaInfo,
        CancellationToken cancellationToken)
    {
        var sql = $"""
            IF OBJECT_ID(N'{SqlIdentifier.Literal(schemaInfo)}', N'U') IS NULL
                SELECT CAST(NULL AS int)
            ELSE
                SELECT [format] FROM {schemaInfo} WHERE [component] = N'{Component}'
            """;
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is null or DBNull ? null : Convert.ToInt32(result, CultureInfo.InvariantCulture);
    }

    private static async Task<string?> ReadLegacyFormatAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string qualified,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT CAST(value AS nvarchar(128))
            FROM sys.extended_properties
            WHERE major_id = OBJECT_ID(@Table)
              AND name = @Name
              AND minor_id = 0
              AND class = 1
            """;
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("@Table", qualified);
        command.Parameters.AddWithValue("@Name", LegacyPropertyName);
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is null or DBNull ? null : Convert.ToString(result, CultureInfo.InvariantCulture);
    }

    private static async Task ExecuteAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string sql,
        CancellationToken cancellationToken)
    {
        using var command = new SqlCommand(sql, connection, transaction) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    internal readonly record struct OutboxSchemaCheck(string? FoundFormat, bool StampMatches, List<string> Problems);
}
