using LawnDart.EventSourcing.Postgres;
using Npgsql;

namespace LawnDart.EventSourcing.Postgres.Outbox;

/// <summary>
/// Outbox table for one context schema. Format 7. The events stamp is a different row.
/// </summary>
/// <remarks>
/// The primary key is <c>global_position</c>. <c>event_id</c> is not unique.
/// A stamp other than format 7 is refused. Nothing is changed.
/// </remarks>
internal static class PostgresOutboxSchema
{
    internal const int CurrentFormat = 7;

    internal const string Component = "outbox";

    internal const string Fillfactor = "fillfactor=70";

    internal const string VacuumScale = "autovacuum_vacuum_scale_factor=0.01";

    internal const string VacuumThreshold = "autovacuum_vacuum_threshold=1000";

    internal const string AnalyzeScale = "autovacuum_analyze_scale_factor=0.02";

    internal const string AnalyzeThreshold = "autovacuum_analyze_threshold=1000";

    internal const string PendingPredicate = "processed_at IS NULL AND dead_lettered_at IS NULL";

    internal const string SentPredicate = "processed_at IS NOT NULL";

    /// <summary>
    /// Creates the outbox table when it is missing, then sets fillfactor, autovacuum, and the indexes.
    /// A second call with format 7 applies those settings again.
    /// Any other stamp is refused and nothing is changed.
    /// </summary>
    internal static async Task EnsureAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string schema,
        string table,
        CancellationToken cancellationToken)
    {
        var qualified = PgIdentifier.Qualify(schema, table);
        var schemaInfo = PgIdentifier.Qualify(schema, "schema_info");
        var pending = PgIdentifier.Quote(PendingIndex(table));
        var sent = PgIdentifier.Quote(SentIndex(table));

        using (var gate = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended(@key, 0))", connection, transaction))
        {
            gate.Parameters.AddWithValue("key", schema + ":outbox");
            await gate.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await ExecuteAsync(connection, transaction, $"CREATE SCHEMA IF NOT EXISTS {PgIdentifier.Quote(schema)}", cancellationToken)
            .ConfigureAwait(false);
        await ExecuteAsync(connection, transaction, EventStore.PostgresSchema.SchemaInfoTable(schemaInfo), cancellationToken)
            .ConfigureAwait(false);

        var exists = await RegclassExistsAsync(connection, transaction, qualified, cancellationToken).ConfigureAwait(false);
        var found = await ReadFormatAsync(connection, transaction, schemaInfo, cancellationToken).ConfigureAwait(false);
        if (exists)
        {
            if (found != CurrentFormat)
                throw new IncompatibleOutboxSchemaException(qualified, found, CurrentFormat);
        }
        else if (found is not null && found != CurrentFormat)
        {
            throw new IncompatibleOutboxSchemaException(qualified, found, CurrentFormat);
        }
        else
        {
            await ExecuteAsync(connection, transaction, $"""
                CREATE TABLE {qualified} (
                    global_position  bigint      PRIMARY KEY,
                    event_id         uuid        NOT NULL,
                    event_type       text        NOT NULL,
                    schema_version   int         NOT NULL,
                    codec_id         smallint    NOT NULL,
                    payload          bytea       NOT NULL,
                    metadata         jsonb       NOT NULL,
                    created_at       timestamptz NOT NULL,
                    processed_at     timestamptz NULL,
                    attempts         int         NOT NULL,
                    last_error       text        NULL,
                    last_attempt_at  timestamptz NULL,
                    stream_id        text        NOT NULL,
                    dead_lettered_at timestamptz NULL,
                    claimed_until    timestamptz NULL,
                    published_to     bigint      NOT NULL DEFAULT 0
                ) WITH (fillfactor = 70)
                """, cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, transaction, $"""
                INSERT INTO {schemaInfo} (component, format, partition_count, partitioning, partition_size, updated_at)
                VALUES ('{Component}', {CurrentFormat}, 0, false, NULL, clock_timestamp())
                ON CONFLICT (component) DO NOTHING
                """, cancellationToken).ConfigureAwait(false);
            var stamped = await ReadFormatAsync(connection, transaction, schemaInfo, cancellationToken).ConfigureAwait(false);
            if (stamped != CurrentFormat)
                throw new IncompatibleOutboxSchemaException(qualified, stamped, CurrentFormat);
        }

        await ExecuteAsync(connection, transaction, $"""
            CREATE INDEX IF NOT EXISTS {pending}
            ON {qualified} (global_position)
            WHERE processed_at IS NULL AND dead_lettered_at IS NULL
            """, cancellationToken).ConfigureAwait(false);
        await ExecuteAsync(connection, transaction, $"""
            CREATE INDEX IF NOT EXISTS {sent}
            ON {qualified} (processed_at)
            WHERE processed_at IS NOT NULL
            """, cancellationToken).ConfigureAwait(false);
        await ExecuteAsync(connection, transaction, Autovacuum(qualified), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Fillfactor and autovacuum settings for a table whose rows are inserted, claimed, and deleted.
    /// Applied again on every initialize.
    /// </summary>
    internal static string Autovacuum(string qualifiedTable)
        => $"""
            ALTER TABLE {qualifiedTable} SET (
                fillfactor = 70,
                autovacuum_vacuum_scale_factor = 0.01,
                autovacuum_vacuum_threshold = 1000,
                autovacuum_analyze_scale_factor = 0.02,
                autovacuum_analyze_threshold = 1000
            )
            """;

    internal static string PendingIndex(string table) => "ix_" + table + "_pending";

    internal static string SentIndex(string table) => "ix_" + table + "_sent";

    /// <summary>
    /// Reads the outbox stamp and the objects this version writes.
    /// Does not create or change objects.
    /// </summary>
    internal static async Task<OutboxSchemaCheck> CheckAsync(
        NpgsqlConnection connection,
        string schema,
        string table,
        CancellationToken cancellationToken)
    {
        var qualified = PgIdentifier.Qualify(schema, table);
        var schemaInfo = PgIdentifier.Qualify(schema, "schema_info");
        var problems = new List<string>();
        if (!await RegclassExistsAsync(connection, transaction: null, qualified, cancellationToken).ConfigureAwait(false))
            problems.Add(table);
        if (!await RegclassExistsAsync(connection, transaction: null, schemaInfo, cancellationToken).ConfigureAwait(false))
            problems.Add("schema_info");

        var pending = PendingIndex(table);
        var sent = SentIndex(table);
        if (!await RegclassExistsAsync(connection, transaction: null, PgIdentifier.Qualify(schema, pending), cancellationToken).ConfigureAwait(false))
            problems.Add(pending);
        if (!await RegclassExistsAsync(connection, transaction: null, PgIdentifier.Qualify(schema, sent), cancellationToken).ConfigureAwait(false))
            problems.Add(sent);

        var found = await ReadFormatAsync(connection, transaction: null, schemaInfo, cancellationToken).ConfigureAwait(false);
        var tableExists = !problems.Contains(table);
        if (tableExists && found != CurrentFormat)
            problems.Add(RecreateText(found));

        if (tableExists && found == CurrentFormat)
            await AddLayoutProblemsAsync(connection, qualified, table, problems, cancellationToken).ConfigureAwait(false);

        return new OutboxSchemaCheck(found, problems);
    }

    internal static string RecreateText(int? found)
        => "outbox format " + (found is null ? "none" : found.Value.ToString(System.Globalization.CultureInfo.InvariantCulture))
            + " (recreate the outbox table)";

    private static async Task AddLayoutProblemsAsync(
        NpgsqlConnection connection,
        string qualified,
        string table,
        List<string> problems,
        CancellationToken cancellationToken)
    {
        var sql = """
            SELECT
                (SELECT pg_get_constraintdef(c.oid)
                 FROM pg_constraint c
                 WHERE c.conrelid = to_regclass(@table) AND c.contype = 'p') AS pk,
                EXISTS (
                    SELECT 1
                    FROM pg_index i
                    JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
                    WHERE i.indrelid = to_regclass(@table)
                      AND i.indisunique
                      AND NOT i.indisprimary
                      AND a.attname = 'event_id') AS unique_event_id,
                (SELECT reloptions::text FROM pg_class WHERE oid = to_regclass(@table)) AS reloptions,
                (SELECT pg_get_expr(i.indpred, i.indrelid)
                 FROM pg_index i
                 JOIN pg_class c ON c.oid = i.indexrelid
                 WHERE i.indrelid = to_regclass(@table) AND c.relname = @pending) AS pending_pred,
                (SELECT pg_get_expr(i.indpred, i.indrelid)
                 FROM pg_index i
                 JOIN pg_class c ON c.oid = i.indexrelid
                 WHERE i.indrelid = to_regclass(@table) AND c.relname = @sent) AS sent_pred
            """;
        using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue("table", qualified);
        command.Parameters.AddWithValue("pending", PendingIndex(table));
        command.Parameters.AddWithValue("sent", SentIndex(table));
        using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            return;

        var pk = reader.IsDBNull(0) ? "" : reader.GetString(0);
        if (!pk.Contains("global_position", StringComparison.Ordinal) || pk.Contains(',', StringComparison.Ordinal))
            problems.Add("primary key is not on global_position");
        if (!reader.IsDBNull(1) && reader.GetBoolean(1))
            problems.Add("unique index on event_id");

        var options = reader.IsDBNull(2) ? "" : reader.GetString(2);
        foreach (var setting in new[] { Fillfactor, VacuumScale, VacuumThreshold, AnalyzeScale, AnalyzeThreshold })
        {
            if (options.Contains(setting, StringComparison.Ordinal))
                continue;
            problems.Add(setting);
        }

        var pendingPred = reader.IsDBNull(3) ? "" : reader.GetString(3);
        if (!PredicateMatches(pendingPred, "processed_at IS NULL", "dead_lettered_at IS NULL"))
            problems.Add(PendingIndex(table) + " predicate");
        var sentPred = reader.IsDBNull(4) ? "" : reader.GetString(4);
        if (!PredicateMatches(sentPred, "processed_at IS NOT NULL"))
            problems.Add(SentIndex(table) + " predicate");
    }

    private static bool PredicateMatches(string predicate, params string[] parts)
    {
        var text = predicate.Replace("(", "", StringComparison.Ordinal).Replace(")", "", StringComparison.Ordinal);
        foreach (var part in parts)
        {
            if (!text.Contains(part, StringComparison.OrdinalIgnoreCase))
                return false;
        }

        return true;
    }

    private static async Task<int?> ReadFormatAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string schemaInfo,
        CancellationToken cancellationToken)
    {
        if (!await RegclassExistsAsync(connection, transaction, schemaInfo, cancellationToken).ConfigureAwait(false))
            return null;

        using var command = new NpgsqlCommand(
            $"SELECT format FROM {schemaInfo} WHERE component = '{Component}'",
            connection,
            transaction);
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is null or DBNull ? null : Convert.ToInt32(result);
    }

    private static async Task<bool> RegclassExistsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string qualifiedName,
        CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand(
            "SELECT to_regclass(@name)::text",
            connection,
            transaction);
        command.Parameters.AddWithValue("name", qualifiedName);
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is string { Length: > 0 };
    }

    private static async Task ExecuteAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string sql,
        CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand(sql, connection, transaction);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    internal readonly record struct OutboxSchemaCheck(int? FoundFormat, List<string> Problems)
    {
        internal bool Matches => FoundFormat == CurrentFormat && Problems.Count == 0;
    }
}
