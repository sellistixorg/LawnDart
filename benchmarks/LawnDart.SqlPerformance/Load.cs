using System.Data;
using System.Globalization;
using System.Text;
using LawnDart.EventStore;
using LawnDart.Snapshots;
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventSourcing.Postgres.Outbox;
using LawnDart.EventSourcing.Postgres.Snapshots;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventSourcing.SqlServer.Outbox;
using LawnDart.EventSourcing.SqlServer.Snapshots;
using LawnDart.Outbox;
using Microsoft.Data.SqlClient;
using Npgsql;

namespace LawnDart.SqlPerformance;

internal static class StoreFactory
{
    public static SqlServerEventStoreOptions SqlOptions(string connectionString) => new()
    {
        ConnectionString = connectionString,
        SchemaName = EngineNames.SqlSchema,
        ContextName = "sqlperf",
        Tenancy = Tenancy.Shared,
        ValidateNames = true,
        EnableOutbox = false,
        ReadHorizonGracePeriod = TimeSpan.FromMinutes(5),
        PartitionSize = SqlPartitionSize()
    };

    /// <summary>
    /// Events range size for SQL Server runs. <c>LAWNDART_SQLPERF_SQL_PARTITION_SIZE</c> sets a smaller size
    /// so reads cross ranges; the default is the store default.
    /// </summary>
    public static long SqlPartitionSize()
        => long.TryParse(
            Environment.GetEnvironmentVariable("LAWNDART_SQLPERF_SQL_PARTITION_SIZE"),
            NumberStyles.Integer,
            CultureInfo.InvariantCulture,
            out var size) && size > 0
            ? size
            : SqlServerEventStoreOptions.DefaultPartitionSize;

    public static PostgresEventStoreOptions PgOptions(string connectionString) => new()
    {
        ConnectionString = connectionString,
        SchemaName = EngineNames.PgSchema,
        ContextName = "sqlperf",
        Tenancy = Tenancy.Shared,
        ValidateNames = true,
        EnableOutbox = false,
        NotifyOnAppend = true,
        PartitionSize = PgPartitionSize(),
        ReadHorizonGracePeriod = TimeSpan.FromMinutes(5)
    };

    /// <summary>
    /// Events range size for Postgres runs. <c>LAWNDART_SQLPERF_PG_PARTITION_SIZE</c> sets a smaller size
    /// so reads cross ranges; the default is the store default.
    /// </summary>
    public static long PgPartitionSize()
        => long.TryParse(
            Environment.GetEnvironmentVariable("LAWNDART_SQLPERF_PG_PARTITION_SIZE"),
            NumberStyles.Integer,
            CultureInfo.InvariantCulture,
            out var size) && size > 0
            ? size
            : PostgresEventStoreOptions.DefaultPartitionSize;

    public static async Task<SqlServerEventStore> OpenSqlAsync(string connectionString, CancellationToken cancellationToken)
    {
        var store = new SqlServerEventStore(connectionString, options: SqlOptions(connectionString));
        await store.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
        return store;
    }

    public static async Task<PostgresEventStore> OpenPgAsync(string connectionString, CancellationToken cancellationToken)
    {
        var store = new PostgresEventStore(connectionString, options: PgOptions(connectionString));
        await store.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
        return store;
    }

    /// <summary>
    /// Store options for an outbox case. Same settings as <see cref="SqlOptions"/>,
    /// with the outbox on and a schema of its own.
    /// </summary>
    public static SqlServerEventStoreOptions SqlOutboxOptions(string connectionString, string schema, TimeSpan? claimLease)
    {
        var options = SqlOptions(connectionString);
        options.SchemaName = schema;
        options.ContextName = schema;
        options.EnableOutbox = true;
        if (claimLease is not null)
            options.OutboxClaimLease = claimLease.Value;
        return options;
    }

    /// <summary>
    /// Store options for an outbox case. Same settings as <see cref="PgOptions"/>,
    /// with the outbox on and a schema of its own.
    /// </summary>
    public static PostgresEventStoreOptions PgOutboxOptions(
        string connectionString,
        string schema,
        TimeSpan? claimLease,
        bool notifyOnAppend)
    {
        var options = PgOptions(connectionString);
        options.SchemaName = schema;
        options.ContextName = schema;
        options.EnableOutbox = true;
        options.NotifyOnAppend = notifyOnAppend;
        if (claimLease is not null)
            options.OutboxClaimLease = claimLease.Value;
        return options;
    }

    public static IOutboxWriter CreateOutboxWriter(EngineEndpoint endpoint, string schema, TimeSpan? claimLease)
    {
        if (endpoint.Kind == DatabaseKind.Postgres)
        {
            var options = PgOutboxOptions(endpoint.DatabaseConnectionString, schema, claimLease, notifyOnAppend: false);
            return new PostgresOutboxWriter(
                endpoint.DatabaseConnectionString,
                tableName: options.OutboxTableName,
                logger: null,
                schemaName: options.SchemaName,
                claimLease: options.OutboxClaimLease);
        }

        var sql = SqlOutboxOptions(endpoint.DatabaseConnectionString, schema, claimLease);
        return new SqlServerOutboxWriter(
            endpoint.DatabaseConnectionString,
            tableName: sql.OutboxTableName,
            logger: null,
            schemaName: sql.SchemaName,
            claimLease: sql.OutboxClaimLease);
    }

    public static async Task<OutboxBenchStore> OpenOutboxAsync(
        EngineEndpoint endpoint,
        string schema,
        TimeSpan? claimLease,
        bool notifyOnAppend,
        CancellationToken cancellationToken,
        TimeSpan? sentRetention = null)
    {
        if (endpoint.Kind == DatabaseKind.Postgres)
        {
            var options = PgOutboxOptions(endpoint.DatabaseConnectionString, schema, claimLease, notifyOnAppend);
            var store = new PostgresEventStore(endpoint.DatabaseConnectionString, options: options);
            await store.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
            if (sentRetention is not null)
                options.OutboxSentRetention = sentRetention.Value;
            var writer = new PostgresOutboxWriter(
                endpoint.DatabaseConnectionString,
                tableName: options.OutboxTableName,
                logger: null,
                schemaName: options.SchemaName,
                claimLease: options.OutboxClaimLease,
                sentRetention: sentRetention);
            await writer.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
            return new OutboxBenchStore(store, writer);
        }

        var sql = SqlOutboxOptions(endpoint.DatabaseConnectionString, schema, claimLease);
        var sqlStore = new SqlServerEventStore(endpoint.DatabaseConnectionString, options: sql);
        await sqlStore.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
        if (sentRetention is not null)
            sql.OutboxSentRetention = sentRetention.Value;
        var sqlWriter = new SqlServerOutboxWriter(
            endpoint.DatabaseConnectionString,
            tableName: sql.OutboxTableName,
            logger: null,
            schemaName: sql.SchemaName,
            claimLease: sql.OutboxClaimLease,
            sentRetention: sentRetention);
        await sqlWriter.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
        return new OutboxBenchStore(sqlStore, sqlWriter);
    }

    /// <summary>
    /// Builds the statement that refreshes statistics on one outbox table.
    /// Postgres uses <c>ANALYZE</c>. SQL Server uses <c>UPDATE STATISTICS</c>.
    /// The schema and the table are quoted for that engine.
    /// </summary>
    public static string OutboxStatisticsSql(DatabaseKind kind, string schema, string table)
    {
        if (string.IsNullOrWhiteSpace(schema))
            throw new ArgumentException("Schema name is required.", nameof(schema));
        if (string.IsNullOrWhiteSpace(table))
            throw new ArgumentException("Table name is required.", nameof(table));

        if (kind == DatabaseKind.Postgres)
            return "ANALYZE " + DatabaseNames.QuotePostgres(schema) + "." + DatabaseNames.QuotePostgres(table);
        if (kind == DatabaseKind.SqlServer)
            return "UPDATE STATISTICS " + DatabaseNames.QuoteSqlServer(schema) + "." + DatabaseNames.QuoteSqlServer(table);

        throw new ArgumentOutOfRangeException(nameof(kind), kind, "The harness supports Postgres and SQL Server.");
    }

    /// <summary>
    /// Runs <see cref="OutboxStatisticsSql"/> against the outbox table for <paramref name="schema"/>.
    /// The schema and table name come from the outbox store options for <paramref name="endpoint"/>.
    /// </summary>
    public static async Task RefreshOutboxStatisticsAsync(
        EngineEndpoint endpoint,
        string schema,
        CancellationToken cancellationToken)
    {
        if (endpoint.Kind == DatabaseKind.Postgres)
        {
            var options = PgOutboxOptions(endpoint.DatabaseConnectionString, schema, claimLease: null, notifyOnAppend: false);
            var statement = OutboxStatisticsSql(DatabaseKind.Postgres, options.SchemaName, options.OutboxTableName);
            await using var connection = new NpgsqlConnection(endpoint.DatabaseConnectionString);
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var command = new NpgsqlCommand(statement, connection) { CommandTimeout = 0 };
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        var sql = SqlOutboxOptions(endpoint.DatabaseConnectionString, schema, claimLease: null);
        var sqlStatement = OutboxStatisticsSql(endpoint.Kind, sql.SchemaName, sql.OutboxTableName);
        await using var sqlConnection = new SqlConnection(endpoint.DatabaseConnectionString);
        await sqlConnection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var sqlCommand = new SqlCommand(sqlStatement, sqlConnection) { CommandTimeout = 0 };
        await sqlCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}

internal sealed class OutboxBenchStore
{
    public OutboxBenchStore(IEventLog log, IOutboxWriter writer)
    {
        Log = log;
        Writer = writer;
    }

    public IEventLog Log { get; }

    public IOutboxWriter Writer { get; }
}

internal static class Loader
{
    public static async Task LoadAsync(EngineEndpoint endpoint, DatasetPlan plan, CancellationToken cancellationToken)
    {
        if (endpoint.Kind == DatabaseKind.Postgres)
            await LoadPostgresAsync(endpoint, plan, cancellationToken).ConfigureAwait(false);
        else
            await LoadSqlServerAsync(endpoint, plan, cancellationToken).ConfigureAwait(false);
    }

    private static async Task LoadPostgresAsync(EngineEndpoint endpoint, DatasetPlan plan, CancellationToken cancellationToken)
    {
        var created = await StoreFactory.OpenPgAsync(endpoint.DatabaseConnectionString, cancellationToken).ConfigureAwait(false);
        await using var connection = new NpgsqlConnection(endpoint.DatabaseConnectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await ExecAsync(connection, "SET synchronous_commit TO off", cancellationToken).ConfigureAwait(false);
        // Position ranges must exist before rows are copied in.
        await ExecAsync(connection, "SELECT setval('lawndart.event_position', " + plan.Size.ToString(CultureInfo.InvariantCulture) + ", true)", cancellationToken).ConfigureAwait(false);
        await created.EnsurePartitionsAsync(cancellationToken).ConfigureAwait(false);
        var types = await InsertPgTypesAsync(connection, cancellationToken).ConfigureAwait(false);
        var tenantKeys = await LoadTenantKeysAsync(connection, cancellationToken).ConfigureAwait(false);
        var streamKeys = new Dictionary<string, long>(StringComparer.Ordinal);
        var tagIds = new Dictionary<(int TenantKey, string Tag), long>();
        var generator = new EventGenerator(plan);
        long loaded = 0;
        foreach (var batch in generator.Batches(4000))
        {
            await CopyPostgresAsync(connection, batch, types, tenantKeys, streamKeys, tagIds, cancellationToken).ConfigureAwait(false);
            loaded += batch.Events.Count;
            if (plan.Size > DatasetPlan.OneMillion && (loaded % 1_000_000 == 0 || loaded == plan.Size))
                Console.WriteLine("postgres loaded " + loaded.ToString(CultureInfo.InvariantCulture) + " of " + plan.Size.ToString(CultureInfo.InvariantCulture));
        }
        await ExecAsync(connection, """
            ANALYZE lawndart.tenants;
            ANALYZE lawndart.tags;
            ANALYZE lawndart.events;
            ANALYZE lawndart.event_tags;
            ANALYZE lawndart.streams;
            ANALYZE lawndart.stream_tags;
            ANALYZE lawndart.event_snapshots;
            """, cancellationToken).ConfigureAwait(false);
        var count = await ScalarAsync(connection, "SELECT COUNT(*) FROM lawndart.events", cancellationToken).ConfigureAwait(false);
        if (count != plan.Size)
            throw new InvalidOperationException("The loaded event count does not match the requested size.");

        var store = await StoreFactory.OpenPgAsync(endpoint.DatabaseConnectionString, cancellationToken).ConfigureAwait(false);
        var snapshots = new PostgresSnapshotStore(StoreFactory.PgOptions(endpoint.DatabaseConnectionString));
        await ShapeProof.AssertAsync(store, snapshots, generator.Catalog(), cancellationToken).ConfigureAwait(false);
    }

    private static async Task<Dictionary<string, int>> LoadTenantKeysAsync(
        NpgsqlConnection connection,
        CancellationToken cancellationToken)
    {
        var keys = new Dictionary<string, int>(StringComparer.Ordinal);
        var command = new NpgsqlCommand("SELECT tenant_key, tenant_id FROM lawndart.tenants", connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            keys[reader.GetString(1)] = reader.GetInt32(0);
        return keys;
    }

    private static async Task EnsurePgTenantsAsync(
        NpgsqlConnection connection,
        IEnumerable<string> tenants,
        Dictionary<string, int> tenantKeys,
        CancellationToken cancellationToken)
    {
        var missing = tenants.Where(tenant => !tenantKeys.ContainsKey(tenant)).Distinct(StringComparer.Ordinal).ToList();
        if (missing.Count == 0)
            return;

        var insert = new NpgsqlCommand(
            """
            INSERT INTO lawndart.tenants (tenant_id)
            SELECT t FROM unnest(@ids) AS t
            ON CONFLICT (tenant_id) DO NOTHING
            """,
            connection);
        await using (insert.ConfigureAwait(false))
        {
            insert.Parameters.Add(new NpgsqlParameter("ids", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text) { Value = missing.ToArray() });
            await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        var select = new NpgsqlCommand(
            "SELECT tenant_key, tenant_id FROM lawndart.tenants WHERE tenant_id = ANY(@ids)",
            connection);
        await using var selectDisposal = select.ConfigureAwait(false);
        select.Parameters.Add(new NpgsqlParameter("ids", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text) { Value = missing.ToArray() });
        var reader = await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            tenantKeys[reader.GetString(1)] = reader.GetInt32(0);
    }

    private static async Task EnsurePgStreamsAsync(
        NpgsqlConnection connection,
        List<EventRow> fresh,
        Dictionary<string, int> tenantKeys,
        Dictionary<string, long> streamKeys,
        CancellationToken cancellationToken)
    {
        if (fresh.Count == 0)
            return;

        await CopyTextAsync(connection, """
            COPY lawndart.streams (
                tenant_key, stream_id, aggregate_type, aggregate_id, current_version, last_global_position,
                created_at, last_event_at, event_count, status)
            FROM STDIN
            """, fresh, (row, _, line) =>
        {
            line.Append(tenantKeys[row.Tenant].ToString(CultureInfo.InvariantCulture)).Append('\t');
            line.Append(TextEscape.Copy(row.StreamId)).Append('\t');
            line.Append(TextEscape.Copy(row.AggregateType)).Append('\t');
            line.Append(row.AggregateId.ToString("D")).Append('\t');
            line.Append("0\t0\t");
            line.Append(row.StreamOpenedAt.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)).Append("+00\t");
            line.Append(row.StreamOpenedAt.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)).Append("+00\t");
            line.Append("0\tActive");
        }, new Dictionary<string, int>(), cancellationToken).ConfigureAwait(false);

        var ids = fresh.Select(row => row.StreamId).ToArray();
        var select = new NpgsqlCommand(
            "SELECT stream_key, stream_id FROM lawndart.streams WHERE stream_id = ANY(@ids)",
            connection);
        await using var selectDisposal = select.ConfigureAwait(false);
        select.Parameters.Add(new NpgsqlParameter("ids", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text) { Value = ids });
        var reader = await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            streamKeys[reader.GetString(1)] = reader.GetInt64(0);
    }

    /// <summary>
    /// Adds a registry row for each (tenant, tag) pair of the batch that has no id yet,
    /// the same rows <c>append_to_stream</c> would add, and records every id.
    /// </summary>
    private static async Task EnsurePgTagsAsync(
        NpgsqlConnection connection,
        LoadBatch batch,
        Dictionary<string, int> tenantKeys,
        Dictionary<(int TenantKey, string Tag), long> tagIds,
        CancellationToken cancellationToken)
    {
        var missing = new HashSet<(int TenantKey, string Tag)>();
        foreach (var row in batch.Events)
        {
            var tenant = tenantKeys[row.Tenant];
            foreach (var tag in row.Tags.Concat(row.StreamTags))
            {
                if (!tagIds.ContainsKey((tenant, tag)))
                    missing.Add((tenant, tag));
            }
        }

        if (missing.Count == 0)
            return;

        var ordered = missing.OrderBy(pair => pair.Tag, StringComparer.Ordinal).ThenBy(pair => pair.TenantKey).ToArray();
        var insert = new NpgsqlCommand(
            """
            INSERT INTO lawndart.tags (tenant_key, tag)
            SELECT u.tenant_key, u.tag FROM unnest(@keys, @tags) AS u(tenant_key, tag)
            ON CONFLICT (tag, tenant_key) DO NOTHING
            """,
            connection);
        await using (insert.ConfigureAwait(false))
        {
            insert.Parameters.Add(new NpgsqlParameter("keys", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer) { Value = ordered.Select(pair => pair.TenantKey).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter("tags", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text) { Value = ordered.Select(pair => pair.Tag).ToArray() });
            await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        var select = new NpgsqlCommand(
            """
            SELECT g.tenant_key, g.tag, g.tag_id
            FROM lawndart.tags AS g
            JOIN unnest(@keys, @tags) AS u(tenant_key, tag) ON g.tenant_key = u.tenant_key AND g.tag = u.tag
            """,
            connection);
        await using var selectDisposal = select.ConfigureAwait(false);
        select.Parameters.Add(new NpgsqlParameter("keys", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer) { Value = ordered.Select(pair => pair.TenantKey).ToArray() });
        select.Parameters.Add(new NpgsqlParameter("tags", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text) { Value = ordered.Select(pair => pair.Tag).ToArray() });
        var reader = await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            tagIds[(reader.GetInt32(0), reader.GetString(1))] = reader.GetInt64(2);
    }

    private static async Task CopyPostgresAsync(
        NpgsqlConnection connection,
        LoadBatch batch,
        Dictionary<string, int> types,
        Dictionary<string, int> tenantKeys,
        Dictionary<string, long> streamKeys,
        Dictionary<(int TenantKey, string Tag), long> tagIds,
        CancellationToken cancellationToken)
    {
        await EnsurePgTenantsAsync(connection, batch.Events.Select(row => row.Tenant), tenantKeys, cancellationToken).ConfigureAwait(false);
        await EnsurePgTagsAsync(connection, batch, tenantKeys, tagIds, cancellationToken).ConfigureAwait(false);

        var fresh = new List<EventRow>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var row in batch.Events)
        {
            if (row.IsDcb || streamKeys.ContainsKey(row.StreamId) || !seen.Add(row.StreamId))
                continue;
            fresh.Add(row);
        }
        await EnsurePgStreamsAsync(connection, fresh, tenantKeys, streamKeys, cancellationToken).ConfigureAwait(false);

        await CopyTextAsync(connection, """
            COPY lawndart.events (
                stream_key, version, global_position, recorded_at, event_type_id, schema_version,
                partition_hash, codec_id, event_id, tenant_key, data, bdata, metadata, tags)
            FROM STDIN
            """, batch.Events, (row, types, line) =>
        {
            var streamKey = row.IsDcb ? 0L : streamKeys[row.StreamId];
            line.Append(streamKey.ToString(CultureInfo.InvariantCulture)).Append('\t');
            line.Append(row.Version.ToString(CultureInfo.InvariantCulture)).Append('\t');
            line.Append(row.Position.ToString(CultureInfo.InvariantCulture)).Append('\t');
            line.Append(row.Timestamp.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)).Append("+00\t");
            line.Append(types[row.EventType].ToString(CultureInfo.InvariantCulture)).Append('\t');
            line.Append(row.SchemaVersion.ToString(CultureInfo.InvariantCulture)).Append('\t');
            line.Append(row.PartitionHash.ToString(CultureInfo.InvariantCulture)).Append('\t');
            line.Append(row.CodecId.ToString(CultureInfo.InvariantCulture)).Append('\t');
            line.Append(row.EventId.ToString("D")).Append('\t');
            line.Append(tenantKeys[row.Tenant].ToString(CultureInfo.InvariantCulture)).Append('\t');
            line.Append(TextEscape.Copy(Encoding.UTF8.GetString(row.Payload))).Append('\t');
            line.Append("\\N\t");
            line.Append(TextEscape.Copy(row.MetadataJson)).Append('\t');
            AppendPgArray(line, row.Tags);
        }, types, cancellationToken).ConfigureAwait(false);

        var tagged = new List<EventRow>();
        foreach (var row in batch.Events)
        {
            if (row.Tags.Length > 0)
                tagged.Add(row);
        }

        if (tagged.Count > 0)
        {
            await CopyTextAsync(connection, "COPY lawndart.event_tags (tag_id, global_position, event_type_id) FROM STDIN", tagged, (row, types, line) =>
            {
                var tenant = tenantKeys[row.Tenant];
                for (var i = 0; i < row.Tags.Length; i++)
                {
                    if (i > 0)
                        line.Append('\n');
                    line.Append(tagIds[(tenant, row.Tags[i])].ToString(CultureInfo.InvariantCulture)).Append('\t');
                    line.Append(row.Position.ToString(CultureInfo.InvariantCulture)).Append('\t');
                    line.Append(types[row.EventType].ToString(CultureInfo.InvariantCulture));
                }
            }, types, cancellationToken).ConfigureAwait(false);
        }

        var closed = new List<EventRow>();
        foreach (var row in batch.Events)
        {
            if (row.ClosesStream)
                closed.Add(row);
        }

        if (closed.Count > 0)
        {
            var update = new NpgsqlCommand(
                """
                UPDATE lawndart.streams AS s
                SET current_version = u.version,
                    last_global_position = u.position,
                    last_event_at = u.closed_at,
                    event_count = u.event_count
                FROM unnest(@keys, @versions, @positions, @counts, @closed_at)
                    AS u(stream_key, version, position, event_count, closed_at)
                WHERE s.stream_key = u.stream_key
                """,
                connection);
            await using (update.ConfigureAwait(false))
            {
                update.Parameters.Add(new NpgsqlParameter("keys", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bigint)
                {
                    Value = closed.Select(row => streamKeys[row.StreamId]).ToArray()
                });
                update.Parameters.Add(new NpgsqlParameter("versions", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bigint)
                {
                    Value = closed.Select(row => row.StreamVersion).ToArray()
                });
                update.Parameters.Add(new NpgsqlParameter("positions", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bigint)
                {
                    Value = closed.Select(row => row.Position).ToArray()
                });
                update.Parameters.Add(new NpgsqlParameter("counts", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bigint)
                {
                    Value = closed.Select(row => row.StreamEventCount).ToArray()
                });
                update.Parameters.Add(new NpgsqlParameter("closed_at", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.TimestampTz)
                {
                    Value = closed.Select(row => DateTime.SpecifyKind(row.Timestamp, DateTimeKind.Utc)).ToArray()
                });
                await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await CopyTextAsync(connection, "COPY lawndart.stream_tags (tag_id, stream_key) FROM STDIN", closed, (row, _, line) =>
            {
                var tenant = tenantKeys[row.Tenant];
                for (var i = 0; i < row.StreamTags.Length; i++)
                {
                    if (i > 0)
                        line.Append('\n');
                    line.Append(tagIds[(tenant, row.StreamTags[i])].ToString(CultureInfo.InvariantCulture)).Append('\t');
                    line.Append(streamKeys[row.StreamId].ToString(CultureInfo.InvariantCulture));
                }
            }, types, cancellationToken).ConfigureAwait(false);
        }

        var snaps = new List<EventRow>();
        foreach (var row in batch.Events)
        {
            if (row.WritesSnapshot)
                snaps.Add(row);
        }

        if (snaps.Count > 0)
        {
            await CopyTextAsync(connection, """
                COPY lawndart.event_snapshots (
                    stream_key, version, global_position, taken_at, state_type, state_data, checksum)
                FROM STDIN
                """, snaps, (row, _, line) =>
            {
                var state = SnapshotText.For(row.SnapshotVersion);
                line.Append(streamKeys[row.StreamId].ToString(CultureInfo.InvariantCulture)).Append('\t');
                line.Append(row.SnapshotVersion.ToString(CultureInfo.InvariantCulture)).Append('\t');
                line.Append(row.Position.ToString(CultureInfo.InvariantCulture)).Append('\t');
                line.Append(row.Timestamp.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)).Append("+00\t");
                line.Append(TextEscape.Copy(typeof(BenchState).FullName ?? "BenchState")).Append('\t');
                line.Append("\\\\x").Append(Convert.ToHexString(state.Bytes).ToLowerInvariant()).Append('\t');
                line.Append(state.Checksum);
            }, types, cancellationToken).ConfigureAwait(false);
        }
    }

    private static async Task LoadSqlServerAsync(EngineEndpoint endpoint, DatasetPlan plan, CancellationToken cancellationToken)
    {
        var created = await StoreFactory.OpenSqlAsync(endpoint.DatabaseConnectionString, cancellationToken).ConfigureAwait(false);
        await using var connection = new SqlConnection(endpoint.DatabaseConnectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var nextPosition = (plan.Size + 1).ToString(CultureInfo.InvariantCulture);
        // Ranges have to exist before the rows are copied in. A later split of a filled range would move rows.
        await ExecSqlAsync(connection, "ALTER SEQUENCE dbo.event_position RESTART WITH " + nextPosition, cancellationToken).ConfigureAwait(false);
        await created.EnsurePartitionsAsync(cancellationToken).ConfigureAwait(false);
        var types = await InsertSqlTypesAsync(connection, cancellationToken).ConfigureAwait(false);
        var generator = new EventGenerator(plan);
        var streamKeys = new Dictionary<string, long>(StringComparer.Ordinal);
        var tagIds = new Dictionary<(int TenantKey, string Tag), long>();
        var tenantKeys = new Dictionary<string, int>(StringComparer.Ordinal) { ["default"] = 0 };
        long nextStreamKey = 1;
        long loaded = 0;
        foreach (var batch in generator.Batches(4000))
        {
            await EnsureSqlTenantsAsync(connection, batch.Events.Select(row => row.Tenant), tenantKeys, cancellationToken).ConfigureAwait(false);
            nextStreamKey = await CopySqlAsync(connection, batch, types, streamKeys, tagIds, tenantKeys, nextStreamKey, cancellationToken).ConfigureAwait(false);
            loaded += batch.Events.Count;
            if (plan.Size > DatasetPlan.OneMillion && (loaded % 1_000_000 == 0 || loaded == plan.Size))
                Console.WriteLine("sqlserver loaded " + loaded.ToString(CultureInfo.InvariantCulture) + " of " + plan.Size.ToString(CultureInfo.InvariantCulture));
        }

        var next = (plan.Size + 1).ToString(CultureInfo.InvariantCulture);
        await ExecSqlAsync(connection, "ALTER SEQUENCE dbo.event_position RESTART WITH " + next, cancellationToken).ConfigureAwait(false);
        await created.EnsurePartitionsAsync(cancellationToken).ConfigureAwait(false);
        await ExecSqlAsync(
            connection,
            "ALTER SEQUENCE dbo.stream_key_sequence RESTART WITH " + nextStreamKey.ToString(CultureInfo.InvariantCulture),
            cancellationToken).ConfigureAwait(false);
        await ExecSqlAsync(connection, """
            UPDATE STATISTICS dbo.events;
            UPDATE STATISTICS dbo.event_tags;
            UPDATE STATISTICS dbo.tags;
            UPDATE STATISTICS dbo.streams;
            UPDATE STATISTICS dbo.stream_tags;
            UPDATE STATISTICS dbo.event_snapshots;
            """, cancellationToken).ConfigureAwait(false);
        var count = await ScalarSqlAsync(connection, "SELECT COUNT_BIG(*) FROM dbo.events", cancellationToken).ConfigureAwait(false);
        if (count != plan.Size)
            throw new InvalidOperationException("The loaded event count does not match the requested size.");

        var store = await StoreFactory.OpenSqlAsync(endpoint.DatabaseConnectionString, cancellationToken).ConfigureAwait(false);
        var snapshots = new SqlServerSnapshotStore(StoreFactory.SqlOptions(endpoint.DatabaseConnectionString));
        await ShapeProof.AssertAsync(store, snapshots, generator.Catalog(), cancellationToken).ConfigureAwait(false);
    }

    private static async Task<long> CopySqlAsync(
        SqlConnection connection,
        LoadBatch batch,
        Dictionary<string, int> types,
        Dictionary<string, long> streamKeys,
        Dictionary<(int TenantKey, string Tag), long> tagIds,
        Dictionary<string, int> tenantKeys,
        long nextStreamKey,
        CancellationToken cancellationToken)
    {
        var pairs = new List<(int TenantKey, string Tag)>();
        foreach (var row in batch.Events)
        {
            var tenant = tenantKeys[row.Tenant];
            foreach (var tag in row.Tags)
                pairs.Add((tenant, tag));
            if (row.ClosesStream)
            {
                foreach (var tag in row.StreamTags)
                    pairs.Add((tenant, tag));
            }
        }

        await EnsureSqlTagIdsAsync(connection, pairs, tagIds, cancellationToken).ConfigureAwait(false);

        var events = new List<object?[]>(batch.Events.Count);
        var tags = new List<object?[]>();
        var streams = new List<object?[]>();
        var streamTags = new List<object?[]>();
        var snaps = new List<object?[]>();
        var seenEventTags = new HashSet<(long Position, long TagId)>();
        var seenStreamTags = new HashSet<(long TagId, long StreamKey)>();
        foreach (var row in batch.Events)
        {
            long streamKey;
            if (row.IsDcb)
            {
                // A dynamic consistency boundary event has stream key 0 and no streams row.
                streamKey = 0;
            }
            else if (!streamKeys.TryGetValue(row.StreamId, out streamKey))
            {
                streamKey = nextStreamKey++;
                streamKeys[row.StreamId] = streamKey;
            }

            events.Add(
            [
                streamKey,
                tenantKeys[row.Tenant],
                row.Version,
                row.Position,
                types[row.EventType],
                row.Payload,
                row.SchemaVersion,
                row.CodecId,
                row.TagsJson,
                string.IsNullOrEmpty(row.MetadataJson) ? null : Encoding.UTF8.GetBytes(row.MetadataJson),
                row.Timestamp,
                row.PartitionHash,
                row.EventId
            ]);
            foreach (var tag in row.Tags)
            {
                if (string.IsNullOrEmpty(tag))
                    continue;
                var tagId = tagIds[(tenantKeys[row.Tenant], tag)];
                if (!seenEventTags.Add((row.Position, tagId)))
                    continue;
                tags.Add([tagId, row.Position, types[row.EventType]]);
            }
            if (row.WritesSnapshot)
            {
                var state = SnapshotText.For(row.SnapshotVersion);
                snaps.Add(
                [
                    streamKey,
                    row.SnapshotVersion,
                    row.Position,
                    row.Timestamp,
                    typeof(BenchState).FullName ?? "BenchState",
                    state.Bytes,
                    state.Checksum
                ]);
            }

            if (!row.ClosesStream)
                continue;
            streams.Add(
            [
                streamKey,
                tenantKeys[row.Tenant],
                row.StreamId,
                row.AggregateType,
                row.AggregateId,
                row.StreamVersion,
                row.Position,
                row.StreamOpenedAt,
                row.Timestamp,
                row.StreamEventCount,
                "Active"
            ]);
            foreach (var tag in row.StreamTags)
            {
                if (string.IsNullOrEmpty(tag))
                    continue;
                var tagId = tagIds[(tenantKeys[row.Tenant], tag)];
                if (!seenStreamTags.Add((tagId, streamKey)))
                    continue;
                streamTags.Add([tagId, streamKey]);
            }

            streamKeys.Remove(row.StreamId);
        }

        await BulkAsync(connection, "dbo.events",
            ["stream_key", "tenant_key", "version", "global_position", "event_type_id", "payload", "schema_version", "codec_id", "tags", "metadata", "recorded_at", "partition_hash", "event_id"],
            [typeof(long), typeof(int), typeof(long), typeof(long), typeof(int), typeof(byte[]), typeof(int), typeof(byte), typeof(string), typeof(byte[]), typeof(DateTime), typeof(int), typeof(Guid)],
            events, cancellationToken).ConfigureAwait(false);
        await BulkAsync(connection, "dbo.event_tags",
            ["tag_id", "global_position", "event_type_id"],
            [typeof(long), typeof(long), typeof(int)],
            tags, cancellationToken).ConfigureAwait(false);
        await BulkAsync(connection, "dbo.streams",
            ["stream_key", "tenant_key", "stream_id", "aggregate_type", "aggregate_id", "current_version", "last_global_position", "created_at", "last_event_at", "event_count", "status"],
            [typeof(long), typeof(int), typeof(string), typeof(string), typeof(Guid), typeof(long), typeof(long), typeof(DateTime), typeof(DateTime), typeof(long), typeof(string)],
            streams, cancellationToken).ConfigureAwait(false);
        await BulkAsync(connection, "dbo.stream_tags",
            ["tag_id", "stream_key"],
            [typeof(long), typeof(long)],
            streamTags, cancellationToken).ConfigureAwait(false);
        await BulkAsync(connection, "dbo.event_snapshots",
            ["stream_key", "version", "global_position", "taken_at", "state_type", "state_data", "checksum"],
            [typeof(long), typeof(long), typeof(long), typeof(DateTime), typeof(string), typeof(byte[]), typeof(string)],
            snaps, cancellationToken).ConfigureAwait(false);
        return nextStreamKey;
    }

    private static void AppendPgArray(StringBuilder line, string[] values)
    {
        line.Append('{');
        for (var i = 0; i < values.Length; i++)
        {
            if (i > 0)
                line.Append(',');
            line.Append(TextEscape.Copy(values[i]));
        }

        line.Append('}');
    }

    private static async Task CopyTextAsync(
        NpgsqlConnection connection,
        string command,
        List<EventRow> rows,
        Action<EventRow, Dictionary<string, int>, StringBuilder> write,
        Dictionary<string, int> types,
        CancellationToken cancellationToken)
    {
        var text = new StringBuilder();
        for (var i = 0; i < rows.Count; i++)
        {
            if (text.Length > 0)
                text.Append('\n');
            write(rows[i], types, text);
        }

        if (text.Length == 0)
            return;
        text.Append('\n');
        await using var writer = await connection.BeginTextImportAsync(command, cancellationToken).ConfigureAwait(false);
        await writer.WriteAsync(text, cancellationToken).ConfigureAwait(false);
    }

    private static async Task EnsureSqlTenantsAsync(
        SqlConnection connection,
        IEnumerable<string> tenants,
        Dictionary<string, int> tenantKeys,
        CancellationToken cancellationToken)
    {
        foreach (var tenant in tenants.Where(tenant => !tenantKeys.ContainsKey(tenant)).Distinct(StringComparer.Ordinal).ToList())
        {
            await using var command = new SqlCommand("""
                INSERT INTO dbo.tenants (tenant_id) OUTPUT INSERTED.tenant_key VALUES (@tenant)
                """, connection);
            command.Parameters.Add("@tenant", SqlDbType.NVarChar, 100).Value = tenant;
            tenantKeys[tenant] = Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
        }
    }

    private static async Task EnsureSqlTagIdsAsync(
        SqlConnection connection,
        IEnumerable<(int TenantKey, string Tag)> pairs,
        Dictionary<(int TenantKey, string Tag), long> tagIds,
        CancellationToken cancellationToken)
    {
        var missing = new List<(int TenantKey, string Tag)>();
        var seen = new HashSet<(int TenantKey, string Tag)>();
        foreach (var pair in pairs)
        {
            if (string.IsNullOrEmpty(pair.Tag) || tagIds.ContainsKey(pair) || !seen.Add(pair))
                continue;
            missing.Add(pair);
        }

        missing.Sort(static (left, right) =>
        {
            var text = string.CompareOrdinal(left.Tag, right.Tag);
            return text != 0 ? text : left.TenantKey.CompareTo(right.TenantKey);
        });

        const int chunkSize = 200;
        for (var start = 0; start < missing.Count; start += chunkSize)
        {
            var count = Math.Min(chunkSize, missing.Count - start);
            var sql = new StringBuilder("INSERT INTO dbo.tags (tenant_key, tag) OUTPUT INSERTED.tenant_key, INSERTED.tag, INSERTED.tag_id VALUES ");
            await using var command = new SqlCommand { Connection = connection };
            for (var n = 0; n < count; n++)
            {
                if (n > 0)
                    sql.Append(',');
                var pair = missing[start + n];
                var keyName = "@k" + n.ToString(CultureInfo.InvariantCulture);
                var tagName = "@t" + n.ToString(CultureInfo.InvariantCulture);
                sql.Append('(').Append(keyName).Append(", ").Append(tagName).Append(')');
                command.Parameters.Add(keyName, SqlDbType.Int).Value = pair.TenantKey;
                command.Parameters.Add(tagName, SqlDbType.NVarChar, 256).Value = pair.Tag;
            }

            command.CommandText = sql.ToString();
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                tagIds[(reader.GetInt32(0), reader.GetString(1))] = reader.GetInt64(2);
        }
    }

    private static async Task BulkAsync(
        SqlConnection connection,
        string table,
        string[] names,
        Type[] types,
        List<object?[]> rows,
        CancellationToken cancellationToken)
    {
        if (rows.Count == 0)
            return;

        using var reader = new ObjectReader(names, types, rows);
        using var bulk = new SqlBulkCopy(connection, SqlBulkCopyOptions.CheckConstraints | SqlBulkCopyOptions.TableLock, null)
        {
            DestinationTableName = table,
            BatchSize = rows.Count,
            BulkCopyTimeout = 0
        };
        foreach (var name in names)
            bulk.ColumnMappings.Add(name, name);
        await bulk.WriteToServerAsync(reader, cancellationToken).ConfigureAwait(false);
    }

    private static async Task<Dictionary<string, int>> InsertPgTypesAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        foreach (var name in EventGenerator.EventTypeNames)
        {
            await using var command = new NpgsqlCommand(
                "INSERT INTO lawndart.event_types (token) VALUES (@token) ON CONFLICT (token) DO NOTHING", connection);
            command.Parameters.AddWithValue("token", name);
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        var map = new Dictionary<string, int>(StringComparer.Ordinal);
        await using var read = new NpgsqlCommand("SELECT id, token FROM lawndart.event_types", connection);
        await using var reader = await read.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            map[reader.GetString(1)] = reader.GetInt32(0);
        return map;
    }

    private static async Task<Dictionary<string, int>> InsertSqlTypesAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        foreach (var name in EventGenerator.EventTypeNames)
        {
            await using var command = new SqlCommand("""
                IF NOT EXISTS (SELECT 1 FROM dbo.event_types WHERE token = @token)
                    INSERT INTO dbo.event_types (token) VALUES (@token);
                """, connection);
            command.Parameters.AddWithValue("@token", name);
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        var map = new Dictionary<string, int>(StringComparer.Ordinal);
        await using var read = new SqlCommand("SELECT id, token FROM dbo.event_types", connection);
        await using var reader = await read.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            map[reader.GetString(1)] = reader.GetInt32(0);
        return map;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 0 };
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 0 };
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    private static async Task ExecSqlAsync(SqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 0 };
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<long> ScalarSqlAsync(SqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 0 };
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }
}

internal sealed class ObjectReader : IDataReader
{
    private readonly string[] _names;
    private readonly Type[] _types;
    private readonly IReadOnlyList<object?[]> _rows;
    private int _index = -1;

    public ObjectReader(string[] names, Type[] types, IReadOnlyList<object?[]> rows)
    {
        _names = names;
        _types = types;
        _rows = rows;
    }

    public int FieldCount => _names.Length;
    public int Depth => 0;
    public bool IsClosed => false;
    public int RecordsAffected => -1;
    public object this[int i] => GetValue(i);
    public object this[string name] => GetValue(GetOrdinal(name));

    public bool Read()
    {
        _index++;
        return _index < _rows.Count;
    }

    public object GetValue(int i)
    {
        var value = _rows[_index][i];
        return value ?? DBNull.Value;
    }

    public int GetValues(object[] values)
    {
        var count = Math.Min(values.Length, FieldCount);
        for (var i = 0; i < count; i++)
            values[i] = GetValue(i);
        return count;
    }

    public bool IsDBNull(int i) => GetValue(i) is DBNull;
    public string GetName(int i) => _names[i];
    public Type GetFieldType(int i) => _types[i];
    public string GetDataTypeName(int i) => _types[i].Name;
    public int GetOrdinal(string name)
    {
        for (var i = 0; i < _names.Length; i++)
        {
            if (_names[i].Equals(name, StringComparison.OrdinalIgnoreCase))
                return i;
        }

        throw new IndexOutOfRangeException(name);
    }

    public bool NextResult() => false;
    public void Close() { }
    public DataTable? GetSchemaTable() => null;
    public void Dispose() { }
    public bool GetBoolean(int i) => throw new NotSupportedException();
    public byte GetByte(int i) => Convert.ToByte(GetValue(i), CultureInfo.InvariantCulture);
    public long GetBytes(int i, long fieldOffset, byte[]? buffer, int bufferoffset, int length)
    {
        var data = (byte[])GetValue(i);
        if (buffer is null)
            return data.Length;
        var count = Math.Min(length, data.Length - (int)fieldOffset);
        Array.Copy(data, (int)fieldOffset, buffer, bufferoffset, count);
        return count;
    }

    public char GetChar(int i) => throw new NotSupportedException();
    public long GetChars(int i, long fieldoffset, char[]? buffer, int bufferoffset, int length) => throw new NotSupportedException();
    public IDataReader GetData(int i) => throw new NotSupportedException();
    public DateTime GetDateTime(int i) => (DateTime)GetValue(i);
    public decimal GetDecimal(int i) => Convert.ToDecimal(GetValue(i), CultureInfo.InvariantCulture);
    public double GetDouble(int i) => Convert.ToDouble(GetValue(i), CultureInfo.InvariantCulture);
    public float GetFloat(int i) => Convert.ToSingle(GetValue(i), CultureInfo.InvariantCulture);
    public Guid GetGuid(int i) => (Guid)GetValue(i);
    public short GetInt16(int i) => Convert.ToInt16(GetValue(i), CultureInfo.InvariantCulture);
    public int GetInt32(int i) => Convert.ToInt32(GetValue(i), CultureInfo.InvariantCulture);
    public long GetInt64(int i) => Convert.ToInt64(GetValue(i), CultureInfo.InvariantCulture);
    public string GetString(int i) => (string)GetValue(i);
}

internal static class ShapeProof
{
    public static async Task AssertAsync(IEventLog log, ISnapshotStore snapshots, DatasetCatalog catalog, CancellationToken cancellationToken)
    {
        var hot = await log.ReadStreamAsync(StreamId.Parse(catalog.HotStreamId), cancellationToken: cancellationToken).ConfigureAwait(false);
        if (hot.Count != catalog.HotVersion)
            throw new InvalidOperationException("The hot stream does not have its generated events.");

        if (catalog.Streams.Count < 1)
            throw new InvalidOperationException("The catalog has no stream to load.");

        var sample = catalog.Streams[0];
        var loaded = await snapshots.LoadSnapshotAsync<BenchState>(sample.Id, cancellationToken).ConfigureAwait(false);
        if (loaded.State is null || loaded.Info is null || loaded.Info.Version != sample.SnapshotVersion)
            throw new InvalidOperationException("The snapshot did not load.");

        var tail = await log.ReadStreamAsync(StreamId.Parse(sample.Id), sample.SnapshotVersion + 1, cancellationToken: cancellationToken).ConfigureAwait(false);
        if (tail.Count != sample.Version - sample.SnapshotVersion)
            throw new InvalidOperationException("The stream tail does not match the snapshot.");

        var query = await log.ReadByQueryAsync(
            Query.ForAllTenants(QueryItem.ByTypeAndTags([EventGenerator.QueryType], [Tag.Parse(EventGenerator.QueryTag)])),
            limit: 1,
            cancellationToken: cancellationToken).ConfigureAwait(false);
        if (query.Events.Count < 1)
            throw new InvalidOperationException("A tag and type query returned no event.");

        if (catalog.Size >= 2_500)
        {
            var rare = await log.ReadByQueryAsync(
                Query.ForAllTenants(QueryItem.ByTypeAndTags([catalog.RareType], [Tag.Parse(catalog.QueryTag)])),
                limit: 1,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            if (rare.Events.Count < 1)
                throw new InvalidOperationException("A rare type and tag query returned no event.");

            var many = await log.ReadByQueryAsync(
                Query.ForAllTenants(QueryItem.ByTags(catalog.ManyTags.Select(Tag.Parse).ToArray())),
                limit: 1,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            if (many.Events.Count < 1)
                throw new InvalidOperationException("A many-tag query returned no event.");
        }

        await AssertEntityReadAsync(log, catalog.EntityReads5, cancellationToken).ConfigureAwait(false);
        await AssertEntityReadAsync(log, catalog.EntityReads102, cancellationToken).ConfigureAwait(false);
        await AssertEntityReadAsync(log, catalog.EntityReads200, cancellationToken).ConfigureAwait(false);
    }

    private static async Task AssertEntityReadAsync(
        IEventLog log,
        IReadOnlyList<EntityReadSample> entities,
        CancellationToken cancellationToken)
    {
        if (entities.Count < 1)
            return;

        var sample = entities[0];
        var page = await log.ReadByQueryAsync(
            Query.FromItems(QueryItem.ByTags(Tag.Parse(sample.Tag))).ForTenant(sample.Tenant),
            limit: null,
            cancellationToken: cancellationToken).ConfigureAwait(false);
        if (page.Events.Count != sample.EventCount)
        {
            throw new InvalidOperationException(
                "An entity-read query for " + sample.StreamId + " returned "
                + page.Events.Count.ToString(CultureInfo.InvariantCulture) + " events, expected "
                + sample.EventCount.ToString(CultureInfo.InvariantCulture) + ".");
        }
    }
}
