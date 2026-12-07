using System.Globalization;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using LawnDart.EventSourcing.SqlServer.Outbox;
using LawnDart.EventSourcing.SqlServer.Snapshots;
using LawnDart.Sql;

namespace LawnDart.EventSourcing.SqlServer.EventStore;

public partial class SqlServerEventStore
{
    /// <summary>Stream key of every dynamic consistency boundary event. No <c>streams</c> row uses it.</summary>
    internal const long DcbStreamKey = 0;

    /// <summary>Format stamp table. One row per event store, named by its events table.</summary>
    internal const string SchemaInfoTableName = "schema_info";

    /// <summary>
    /// Creates <c>schema_info</c>. The event store and the outbox writer share this statement.
    /// </summary>
    /// <param name="qualified">Schema-qualified table name.</param>
    /// <returns>The <c>CREATE TABLE</c> statement.</returns>
    internal static string SchemaInfoTableSql(string qualified)
        => $"""
            CREATE TABLE {qualified} (
                [component] NVARCHAR(128) COLLATE {TagCollation} NOT NULL,
                [format] INT NOT NULL,
                [partition_count] INT NOT NULL,
                [partitioning] BIT NOT NULL,
                [updated_at] DATETIME2 NOT NULL,
                [partition_size] BIGINT NULL,
                CONSTRAINT {SqlIdentifier.Quote("pk_" + SchemaInfoTableName)} PRIMARY KEY CLUSTERED ([component])
            );
            """;

    /// <summary>Tenant text to whole-number key. Key 0 is the reserved <c>default</c> tenant.</summary>
    internal const string TenantsTableName = "tenants";

    /// <summary>Name of the event position sequence.</summary>
    internal const string EventSequenceName = "event_position";

    /// <summary>Name of the stream key sequence.</summary>
    internal const string StreamKeySequenceName = "stream_key_sequence";

    private string Constraint(string prefix, string table) => SqlIdentifier.Quote(prefix + table);

    /// <summary>
    /// Creates the event store tables, sequences, indexes and the format stamp if they don't exist.
    /// A position range or row compression mismatch throws <see cref="InvalidOperationException"/>.
    /// </summary>
    /// <remarks>
    /// Run this from a deploy job or an admin tool, once per deploy.
    /// Normal app startup should not call it. Everything is created in one transaction,
    /// under a lock, so two nodes that run it together create the objects once.
    /// A database that holds another format is refused with
    /// <see cref="IncompatibleEventStoreSchemaException"/> and is not changed.
    /// A position range or row compression mismatch throws <see cref="InvalidOperationException"/>
    /// and is not changed.
    /// </remarks>
    public async Task InitializeSchemaAsync(CancellationToken cancellationToken = default)
    {
        var schemaSql = $@"
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '{SqlIdentifier.Literal(_schemaName)}')
            BEGIN
                EXEC('CREATE SCHEMA {SqlIdentifier.Literal(SqlIdentifier.Quote(_schemaName))} AUTHORIZATION dbo');
            END";

        var connection = new SqlConnection(_migrationConnectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await ExecuteSchemaAsync(connection, null, schemaSql, cancellationToken).ConfigureAwait(false);
        await ThrowIfDefaultSchemaHidesDboStoreAsync(connection, cancellationToken).ConfigureAwait(false);

        var transaction = connection.BeginTransaction();
        await using var transactionDisposal = transaction.ConfigureAwait(false);
        try
        {
            await ExecuteSchemaAsync(connection, transaction, SchemaLockSql(), cancellationToken).ConfigureAwait(false);
            await ThrowIfIncompatibleAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
            foreach (var statement in CreateStatements())
                await ExecuteSchemaAsync(connection, transaction, statement, cancellationToken).ConfigureAwait(false);
            await SqlServerOutboxSchema.EnsureAsync(
                connection, transaction, _schemaName, _options.OutboxTableName, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            if (transaction.Connection is not null)
            {
                try
                {
                    await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // The transaction is already finished.
                }
            }

            throw;
        }

        var dcbSnapTable = SqlServerSnapshotSchema.ResolveTableName(
            _options.DcbSnapshotsTableName, SqlServerSnapshotSchema.DefaultDcbTable, _tableName);
        var eventSnapTable = SqlServerSnapshotSchema.ResolveTableName(
            _options.EventSnapshotsTableName, SqlServerSnapshotSchema.DefaultEventTable, _tableName);
        await SqlServerSnapshotSchema.EnsureCreatedAsync(
            connection, _schemaName, dcbSnapTable, eventSnapTable, cancellationToken).ConfigureAwait(false);
        await WarmEventTypesAsync(connection, cancellationToken).ConfigureAwait(false);
        await EnsureRangesAsync(_migrationConnectionString, position: null, moveRows: false, cancellationToken).ConfigureAwait(false);

        _logger?.LogInformation("Initialized event store schema for table {TableName}", _tableName);
    }

    private static async Task ExecuteSchemaAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string sql,
        CancellationToken cancellationToken)
    {
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        command.CommandTimeout = 120;
        await using var commandDisposal = command.ConfigureAwait(false);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private string SchemaLockSql()
    {
        var resource = "LawnDart.schema:" + _schemaName + ":" + _tableName;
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
                THROW 50001, N'Could not lock the event store schema to create its objects.', 1;
            """;
    }

    private string IfNoTable(string qualified, string create)
        => $"""
            IF OBJECT_ID(N'{SqlIdentifier.Literal(qualified)}', N'U') IS NULL
            BEGIN
                {create}
            END
            """;

    private string IfNoIndex(string qualifiedTable, string index, string create)
        => $"""
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{SqlIdentifier.Literal(index)}' AND object_id = OBJECT_ID(N'{SqlIdentifier.Literal(qualifiedTable)}'))
            BEGIN
                {create}
            END
            """;

    private IEnumerable<string> CreateStatements()
    {
        yield return $"""
            IF NOT EXISTS (SELECT 1 FROM sys.sequences WHERE name = N'{EventSequenceName}' AND schema_id = SCHEMA_ID(N'{SqlIdentifier.Literal(_schemaName)}'))
                CREATE SEQUENCE {_qSequence} AS BIGINT START WITH 1 INCREMENT BY 1 CACHE 1000;
            IF NOT EXISTS (SELECT 1 FROM sys.sequences WHERE name = N'{StreamKeySequenceName}' AND schema_id = SCHEMA_ID(N'{SqlIdentifier.Literal(_schemaName)}'))
                CREATE SEQUENCE {_qStreamKeySequence} AS BIGINT START WITH 1 INCREMENT BY 1 CACHE 1000;
            """;

        yield return IfNoTable(_qTypes, $"""
            CREATE TABLE {_qTypes} (
                [id] INT IDENTITY(1, 1) NOT NULL,
                [token] NVARCHAR(500) COLLATE {TagCollation} NOT NULL,
                CONSTRAINT {Constraint("pk_", _typesTableName)} PRIMARY KEY CLUSTERED ([id]),
                CONSTRAINT {Constraint("ux_", _typesTableName + "_token")} UNIQUE ([token])
            );
            """);

        yield return IfNoTable(_qSchemaInfo, SchemaInfoTableSql(_qSchemaInfo));

        yield return IfNoTable(_qTenants, $"""
            CREATE TABLE {_qTenants} (
                [tenant_key] INT IDENTITY(1, 1) NOT NULL,
                [tenant_id] NVARCHAR(100) COLLATE {TagCollation} NOT NULL,
                CONSTRAINT {Constraint("pk_", TenantsTableName)} PRIMARY KEY CLUSTERED ([tenant_key]),
                CONSTRAINT {Constraint("ux_", TenantsTableName + "_tenant_id")} UNIQUE ([tenant_id]),
                CONSTRAINT {Constraint("ck_", TenantsTableName + "_tenant_id")} CHECK ([tenant_id] <> N'')
            );
            """);

        yield return $"""
            IF NOT EXISTS (SELECT 1 FROM {_qTenants} WHERE [tenant_key] = 0)
            BEGIN
                SET IDENTITY_INSERT {_qTenants} ON;
                INSERT INTO {_qTenants} ([tenant_key], [tenant_id]) VALUES (0, N'{TenantKey.DefaultTenant}');
                SET IDENTITY_INSERT {_qTenants} OFF;
            END
            """;

        yield return IfNoTable(_qTagRegistry, $"""
            CREATE TABLE {_qTagRegistry} (
                [tag_id] BIGINT IDENTITY(1, 1) NOT NULL,
                [tenant_key] INT NOT NULL,
                [tag] NVARCHAR(256) COLLATE {TagCollation} NOT NULL,
                CONSTRAINT {Constraint("pk_", _tagRegistryTableName)} PRIMARY KEY CLUSTERED ([tag_id]),
                CONSTRAINT {Constraint("ux_", _tagRegistryTableName + "_tag")} UNIQUE ([tag], [tenant_key]),
                CONSTRAINT {Constraint("ck_", _tagRegistryTableName + "_tag")} CHECK ([tag] <> N'')
            );
            """);

        if (_options.UsesPositionPartitions)
            yield return CreatePartitionObjectsSql();

        var eventsOn = OnPositionClause();
        yield return IfNoTable(_qTable, $"""
            CREATE TABLE {_qTable} (
                [global_position] BIGINT NOT NULL,
                [stream_key] BIGINT NOT NULL,
                [version] BIGINT NOT NULL,
                [recorded_at] DATETIME2 NOT NULL,
                [event_type_id] INT NOT NULL,
                [schema_version] INT NOT NULL,
                [partition_hash] INT NOT NULL,
                [codec_id] TINYINT NOT NULL,
                [tenant_key] INT NOT NULL,
                [event_id] UNIQUEIDENTIFIER NOT NULL,
                [row_version] ROWVERSION NOT NULL,
                [payload] VARBINARY(MAX) NOT NULL,
                [metadata] VARBINARY(MAX) NULL,
                [tags] NVARCHAR(MAX) NULL,
                CONSTRAINT {Constraint("pk_", _tableName)} PRIMARY KEY CLUSTERED ([global_position]){RowCompressionClause(_options.RowCompressionOnEvents)}
            ){eventsOn};
            """);

        yield return IfNoIndex(_qTable, StreamKeyIndexName, $"""
            CREATE NONCLUSTERED INDEX [{StreamKeyIndexName}]
                ON {_qTable} ([stream_key], [version])
                INCLUDE ([event_type_id], [schema_version], [codec_id], [recorded_at]){IndexStorage(_options.RowCompressionOnEvents, _options.UsesPositionPartitions)};
            """);

        yield return IfNoIndex(_qTable, TypeIndexName, $"""
            CREATE NONCLUSTERED INDEX [{TypeIndexName}]
                ON {_qTable} ([event_type_id], [global_position]){IndexStorage(_options.RowCompressionOnEvents, _options.UsesPositionPartitions)};
            """);

        if (_options.Tenancy == Tenancy.Shared)
        {
            yield return IfNoIndex(_qTable, TenantIndexName, $"""
                CREATE NONCLUSTERED INDEX [{TenantIndexName}]
                    ON {_qTable} ([tenant_key], [global_position]){IndexStorage(_options.RowCompressionOnEvents, _options.UsesPositionPartitions)};
                """);
        }

        yield return IfNoTable(_qTags, $"""
            CREATE TABLE {_qTags} (
                [tag_id] BIGINT NOT NULL,
                [global_position] BIGINT NOT NULL,
                [event_type_id] INT NOT NULL,
                CONSTRAINT {Constraint("pk_", _tagsTableName)} PRIMARY KEY CLUSTERED ([tag_id], [global_position]){RowCompressionClause(_options.RowCompressionOnEventTags)}
            ){eventsOn};
            """);

        yield return IfNoIndex(_qTags, EventTagsTypeIndexName, $"""
            CREATE NONCLUSTERED INDEX [{EventTagsTypeIndexName}]
                ON {_qTags} ([tag_id], [event_type_id], [global_position]){IndexStorage(_options.RowCompressionOnEventTags, _options.UsesPositionPartitions)};
            """);

        yield return IfNoTable(_qRegistry, $"""
            CREATE TABLE {_qRegistry} (
                [stream_key] BIGINT NOT NULL,
                [tenant_key] INT NOT NULL,
                [stream_id] NVARCHAR(255) COLLATE {TagCollation} NOT NULL,
                [aggregate_type] NVARCHAR(100) COLLATE {TagCollation} NOT NULL,
                [aggregate_id] UNIQUEIDENTIFIER NULL,
                [current_version] BIGINT NOT NULL,
                [last_global_position] BIGINT NOT NULL,
                [created_at] DATETIME2 NOT NULL,
                [last_event_at] DATETIME2 NOT NULL,
                [event_count] BIGINT NOT NULL,
                [status] NVARCHAR(20) NOT NULL CONSTRAINT {Constraint("df_", _registryTableName + "_status")} DEFAULT N'Active',
                CONSTRAINT {Constraint("pk_", _registryTableName)} PRIMARY KEY CLUSTERED ([stream_key]),
                CONSTRAINT {Constraint("ux_", _registryTableName + "_tenant_stream")} UNIQUE ([tenant_key], [stream_id])
            );
            """);

        yield return IfNoIndex(_qRegistry, StreamsAggregateTypeIndexName, $"""
            CREATE NONCLUSTERED INDEX [{StreamsAggregateTypeIndexName}]
                ON {_qRegistry} ([aggregate_type], [stream_id]);
            """);

        yield return IfNoIndex(_qRegistry, StreamsStreamIdIndexName, $"""
            CREATE NONCLUSTERED INDEX [{StreamsStreamIdIndexName}]
                ON {_qRegistry} ([stream_id]);
            """);

        yield return IfNoTable(_qStreamTags, $"""
            CREATE TABLE {_qStreamTags} (
                [tag_id] BIGINT NOT NULL,
                [stream_key] BIGINT NOT NULL,
                CONSTRAINT {Constraint("pk_", _streamTagsTableName)} PRIMARY KEY CLUSTERED ([tag_id], [stream_key]){RowCompressionClause(_options.RowCompressionOnStreamTags)}
            ) ON [PRIMARY];
            """);

        yield return IfNoIndex(_qStreamTags, StreamTagsByStreamIndexName, $"""
            CREATE NONCLUSTERED INDEX [{StreamTagsByStreamIndexName}]
                ON {_qStreamTags} ([stream_key], [tag_id]){IndexStorage(_options.RowCompressionOnStreamTags, partitioned: false)};
            """);

        yield return IfNoTable(_qFence, $"""
            CREATE TABLE {_qFence} (
                [id] BIGINT IDENTITY(1, 1) NOT NULL,
                [fence_version] ROWVERSION NOT NULL,
                CONSTRAINT {Constraint("pk_", AppendFenceTableName)} PRIMARY KEY CLUSTERED ([id])
            );
            """);

        var readable = SqlIdentifier.Qualify(_schemaName, _tableName + "_readable");
        yield return $"""
            IF OBJECT_ID(N'{SqlIdentifier.Literal(readable)}', 'V') IS NULL
                EXEC('CREATE VIEW {SqlIdentifier.Literal(readable)} AS
                    SELECT
                        CASE WHEN e.stream_key = {DcbStreamKey}
                             THEN CASE WHEN n.tenant_id = N''{TenantKey.DefaultTenant}'' THEN N''dcb'' ELSE n.tenant_id + N'':dcb'' END
                             ELSE s.stream_id END AS stream_id,
                        e.version,
                        e.global_position,
                        e.stream_key,
                        e.tenant_key,
                        n.tenant_id,
                        e.event_type_id,
                        t.token AS event_type,
                        CAST(e.payload AS VARCHAR(MAX)) AS event_json,
                        e.schema_version,
                        e.codec_id,
                        e.tags,
                        CAST(e.metadata AS VARCHAR(MAX)) AS metadata,
                        e.recorded_at,
                        e.partition_hash,
                        e.event_id
                    FROM {SqlIdentifier.Literal(_qTable)} e
                    LEFT JOIN {SqlIdentifier.Literal(_qRegistry)} s ON s.stream_key = e.stream_key
                    INNER JOIN {SqlIdentifier.Literal(_qTenants)} n ON n.tenant_key = e.tenant_key
                    INNER JOIN {SqlIdentifier.Literal(_qTypes)} t ON t.id = e.event_type_id');
            """;

        yield return EnsurePartitionsProcedureSql();
        yield return EnsurePartitionsMarkerSql();

        var partitioningBit = _options.UsesPositionPartitions ? "1" : "0";
        var partitionSizeSql = _options.UsesPositionPartitions
            ? _options.PartitionSize.ToString(CultureInfo.InvariantCulture)
            : "NULL";
        var component = "N'" + SqlIdentifier.Literal(_tableName) + "'";
        yield return $"""
            IF NOT EXISTS (SELECT 1 FROM {_qSchemaInfo} WHERE [component] = {component})
                INSERT INTO {_qSchemaInfo} ([component], [format], [partition_count], [partitioning], [updated_at], [partition_size])
                VALUES ({component}, {CurrentSchemaFormat}, 0, {partitioningBit}, SYSUTCDATETIME(), {partitionSizeSql});
            """;
    }

    // ── Refusal by structure ─────────────────────────────────────────────────

    /// <summary>
    /// Refuses a database this process cannot open. Another stamp, no stamp on existing tables,
    /// and a stamp of the current format on another table layout are all refused. Nothing is changed.
    /// </summary>
    private async Task ThrowIfIncompatibleAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var stamp = await ReadStampAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
        if (stamp is { } foundStamp)
        {
            var found = foundStamp.Format.ToString(CultureInfo.InvariantCulture);
            if (!string.Equals(found, CurrentSchemaFormat, StringComparison.Ordinal))
                throw new IncompatibleEventStoreSchemaException(_qTable, found, CurrentSchemaFormat);

            var gaps = await CollectLayoutGapsAsync(connection, transaction, foundStamp, includeHeadRange: false, cancellationToken).ConfigureAwait(false);
            if (gaps.Count > 0)
                throw LayoutGap(found, gaps[0]);
            return;
        }

        if (await AnyStoreTableExistsAsync(connection, transaction, cancellationToken).ConfigureAwait(false))
        {
            var legacy = await ReadLegacyFormatAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
            throw new IncompatibleEventStoreSchemaException(_qTable, legacy, CurrentSchemaFormat);
        }
    }

    private Exception LayoutGap(string found, string gap)
    {
        if (gap.StartsWith("This schema was created with position ranges", StringComparison.Ordinal)
            || gap.StartsWith("row compression on ", StringComparison.Ordinal))
            return new InvalidOperationException(gap);
        var reason = gap.Contains("earlier table layout", StringComparison.Ordinal)
            ? "it has an earlier table layout"
            : gap;
        return new IncompatibleEventStoreSchemaException(_qTable, found, CurrentSchemaFormat, reason);
    }

    private readonly record struct EventStoreStamp(int Format, bool Partitioning, long? PartitionSize);

    private async Task<EventStoreStamp?> ReadStampAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var sql = $"""
            IF OBJECT_ID(N'{SqlIdentifier.Literal(_qSchemaInfo)}', N'U') IS NULL
                SELECT CAST(NULL AS int) AS [format], CAST(NULL AS bit) AS [partitioning], CAST(NULL AS bigint) AS [partition_size]
            ELSE
                SELECT TOP (1) [format], [partitioning], [partition_size]
                FROM {_qSchemaInfo} WHERE [component] = @component
            """;
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new SqlParameter("@component", System.Data.SqlDbType.NVarChar, 128) { Value = _tableName });
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false) || reader.IsDBNull(0))
            return null;
        return new EventStoreStamp(
            reader.GetInt32(0),
            reader.GetBoolean(1),
            reader.IsDBNull(2) ? null : reader.GetInt64(2));
    }

    private async Task<bool> AnyStoreTableExistsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var sql = $"""
            SELECT CASE WHEN
                OBJECT_ID(N'{SqlIdentifier.Literal(_qTable)}', N'U') IS NOT NULL
                OR OBJECT_ID(N'{SqlIdentifier.Literal(_qRegistry)}', N'U') IS NOT NULL
                OR OBJECT_ID(N'{SqlIdentifier.Literal(_qTags)}', N'U') IS NOT NULL
                OR OBJECT_ID(N'{SqlIdentifier.Literal(_qStreamTags)}', N'U') IS NOT NULL
                OR OBJECT_ID(N'{SqlIdentifier.Literal(_qTagRegistry)}', N'U') IS NOT NULL
            THEN 1 ELSE 0 END
            """;
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture) == 1;
    }

    /// <summary>Reads the stamp that earlier releases wrote as an extended property.</summary>
    private async Task<string?> ReadLegacyFormatAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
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
        command.Parameters.AddWithValue("@Table", _qTable);
        command.Parameters.AddWithValue("@Name", LegacySchemaFormatPropertyName);
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is null or DBNull ? null : Convert.ToString(result, CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// True when every table of this format exists and none of the earlier layouts remain:
    /// no <c>streams.tags</c> column, no stream tag trigger, byte metadata, a bigint tag id
    /// on the tag tables, a tenant key on <c>tags</c>, and the new column names on the events table.
    /// </summary>
    private async Task<bool> HasCurrentLayoutAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var sql = $"""
            SELECT CASE WHEN
                OBJECT_ID(N'{SqlIdentifier.Literal(_qTable)}', N'U') IS NOT NULL
                AND OBJECT_ID(N'{SqlIdentifier.Literal(_qRegistry)}', N'U') IS NOT NULL
                AND OBJECT_ID(N'{SqlIdentifier.Literal(_qTenants)}', N'U') IS NOT NULL
                AND OBJECT_ID(N'{SqlIdentifier.Literal(_qTags)}', N'U') IS NOT NULL
                AND OBJECT_ID(N'{SqlIdentifier.Literal(_qStreamTags)}', N'U') IS NOT NULL
                AND OBJECT_ID(N'{SqlIdentifier.Literal(_qTagRegistry)}', N'U') IS NOT NULL
                AND OBJECT_ID(N'{SqlIdentifier.Literal(_qTypes)}', N'U') IS NOT NULL
                AND OBJECT_ID(N'{SqlIdentifier.Literal(_qFence)}', N'U') IS NOT NULL
                AND COL_LENGTH(N'{SqlIdentifier.Literal(_qTable)}', N'global_position') IS NOT NULL
                AND COL_LENGTH(N'{SqlIdentifier.Literal(_qTable)}', N'tenant_key') IS NOT NULL
                AND COL_LENGTH(N'{SqlIdentifier.Literal(_qTable)}', N'payload') IS NOT NULL
                AND COL_LENGTH(N'{SqlIdentifier.Literal(_qTable)}', N'TenantId') IS NULL
                AND COL_LENGTH(N'{SqlIdentifier.Literal(_qRegistry)}', N'tenant_key') IS NOT NULL
                AND COL_LENGTH(N'{SqlIdentifier.Literal(_qRegistry)}', N'tags') IS NULL
                AND COL_LENGTH(N'{SqlIdentifier.Literal(_qRegistry)}', N'StreamIdBin') IS NULL
                AND COL_LENGTH(N'{SqlIdentifier.Literal(_qTags)}', N'tag_id') IS NOT NULL
                AND COL_LENGTH(N'{SqlIdentifier.Literal(_qStreamTags)}', N'tag_id') IS NOT NULL
                AND NOT EXISTS (SELECT 1 FROM sys.triggers WHERE parent_id = OBJECT_ID(N'{SqlIdentifier.Literal(_qRegistry)}'))
                AND EXISTS (
                    SELECT 1 FROM sys.columns c
                    WHERE c.object_id = OBJECT_ID(N'{SqlIdentifier.Literal(_qTable)}') AND c.name = N'metadata'
                      AND c.system_type_id = 165)
                AND COL_LENGTH(N'{SqlIdentifier.Literal(_qTagRegistry)}', N'tenant_key') IS NOT NULL
                AND EXISTS (
                    SELECT 1 FROM sys.columns c
                    WHERE c.object_id = OBJECT_ID(N'{SqlIdentifier.Literal(_qTagRegistry)}') AND c.name = N'tag_id'
                      AND c.system_type_id = 127)
                AND EXISTS (
                    SELECT 1 FROM sys.columns c
                    WHERE c.object_id = OBJECT_ID(N'{SqlIdentifier.Literal(_qTags)}') AND c.name = N'tag_id'
                      AND c.system_type_id = 127)
                AND EXISTS (
                    SELECT 1 FROM sys.columns c
                    WHERE c.object_id = OBJECT_ID(N'{SqlIdentifier.Literal(_qStreamTags)}') AND c.name = N'tag_id'
                      AND c.system_type_id = 127)
            THEN 1 ELSE 0 END
            """;
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture) == 1;
    }

    // ── Default schema guard ─────────────────────────────────────────────────

    /// <summary>
    /// Earlier releases used <c>dbo</c> when <c>SchemaName</c> was not set. When it is still
    /// not set, the new default schema holds no store, and <c>dbo</c> holds one, the app would
    /// quietly open an empty store. Refuse instead and say how to proceed.
    /// </summary>
    private async Task ThrowIfDefaultSchemaHidesDboStoreAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        if (!_options.SchemaNameIsDefault || string.Equals(_schemaName, "dbo", StringComparison.OrdinalIgnoreCase))
            return;

        var dboTable = SqlIdentifier.Qualify("dbo", _tableName);
        var dboInfo = SqlIdentifier.Qualify("dbo", SchemaInfoTableName);
        var sql = $"""
            SELECT CASE WHEN
                OBJECT_ID(N'{SqlIdentifier.Literal(_qTable)}', N'U') IS NULL
                AND OBJECT_ID(N'{SqlIdentifier.Literal(dboTable)}', N'U') IS NOT NULL
                AND (
                    EXISTS (
                        SELECT 1 FROM sys.extended_properties
                        WHERE major_id = OBJECT_ID(N'{SqlIdentifier.Literal(dboTable)}')
                          AND class = 1 AND minor_id = 0 AND name = N'{LegacySchemaFormatPropertyName}')
                    OR (
                        OBJECT_ID(N'{SqlIdentifier.Literal(dboInfo)}', N'U') IS NOT NULL
                        AND EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID(N'{SqlIdentifier.Literal(dboTable)}') AND name = N'global_position')))
            THEN 1 ELSE 0 END
            """;
        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        var hidden = Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture) == 1;
        if (!hidden)
            return;

        throw new InvalidOperationException(
            $"SchemaName is not set, so the event store uses schema '{_schemaName}', and that schema holds no store. " +
            $"Schema 'dbo' holds a LawnDart event store ('{_tableName}'), which earlier releases used by default. " +
            "Set SchemaName to \"dbo\" to keep using it, or recreate the database.");
    }

    // ── Schema check ─────────────────────────────────────────────────────────

    /// <summary>
    /// Reads the format stamp and the tables, sequences and indexes this version writes.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Whether the schema matches, which stamp was found, and any missing objects.</returns>
    /// <remarks>
    /// This method does not create or change objects. Call it at startup.
    /// <see cref="SchemaCheckResult.ThrowIfMismatch"/> throws when the result does not match.
    /// The stamp is the <c>schema_info</c> row for the events table. A database made by an
    /// earlier release has no such row, and its extended property stamp is reported as the found format.
    /// A stamp of the current format on another table layout is reported as a mismatch.
    /// The outbox table, its indexes, and its <c>schema_info</c> row are part of the same check.
    /// An outbox stamp that is not format 7 is listed as a missing entry that says to recreate the outbox table.
    /// It also throws <see cref="InvalidOperationException"/> when <c>SchemaName</c> is not set,
    /// the default schema holds no store, and <c>dbo</c> holds one.
    /// </remarks>
    public async Task<SchemaCheckResult> VerifySchemaAsync(CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var disposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.RequireViewDefinitionAsync(connection, _schemaName, cancellationToken).ConfigureAwait(false);
        await ThrowIfDefaultSchemaHidesDboStoreAsync(connection, cancellationToken).ConfigureAwait(false);

        var missing = new List<string>();
        string? found = null;
        var tableExists = await SqlSchemaProbe.ExistsAsync(connection, _schemaName, _tableName, "U", cancellationToken).ConfigureAwait(false);
        if (!tableExists)
            missing.Add(_tableName);

        var stamp = await ReadStampAsync(connection, null, cancellationToken).ConfigureAwait(false);
        if (stamp is { } stamped)
            found = stamped.Format.ToString(CultureInfo.InvariantCulture);
        else if (tableExists)
            found = await ReadLegacyFormatAsync(connection, null, cancellationToken).ConfigureAwait(false);

        foreach (var name in new[] { _typesTableName, _tagsTableName, _tagRegistryTableName, _registryTableName, _streamTagsTableName, _tenantsTableName, SchemaInfoTableName, AppendFenceTableName })
            await SqlSchemaProbe.AddMissingAsync(connection, _schemaName, name, "U", missing, cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.AddMissingAsync(connection, _schemaName, EventSequenceName, "SO", missing, cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.AddMissingAsync(connection, _schemaName, StreamKeySequenceName, "SO", missing, cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.AddMissingIndexAsync(connection, _schemaName, _tableName, "pk_" + _tableName, missing, cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.AddMissingIndexAsync(connection, _schemaName, _tableName, StreamKeyIndexName, missing, cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.AddMissingIndexAsync(connection, _schemaName, _tableName, TypeIndexName, missing, cancellationToken).ConfigureAwait(false);
        if (_options.Tenancy == Tenancy.Shared)
            await SqlSchemaProbe.AddMissingIndexAsync(connection, _schemaName, _tableName, TenantIndexName, missing, cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.AddMissingIndexAsync(connection, _schemaName, _registryTableName, StreamsAggregateTypeIndexName, missing, cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.AddMissingIndexAsync(connection, _schemaName, _registryTableName, StreamsStreamIdIndexName, missing, cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.AddMissingIndexAsync(connection, _schemaName, _streamTagsTableName, StreamTagsByStreamIndexName, missing, cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.AddMissingIndexAsync(connection, _schemaName, _tagsTableName, EventTagsTypeIndexName, missing, cancellationToken).ConfigureAwait(false);

        var dcb = SqlServerSnapshotSchema.ResolveTableName(
            _options.DcbSnapshotsTableName, SqlServerSnapshotSchema.DefaultDcbTable, _tableName);
        var events = SqlServerSnapshotSchema.ResolveTableName(
            _options.EventSnapshotsTableName, SqlServerSnapshotSchema.DefaultEventTable, _tableName);
        await SqlSchemaProbe.AddMissingAsync(connection, _schemaName, dcb, "U", missing, cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.AddMissingAsync(connection, _schemaName, events, "U", missing, cancellationToken).ConfigureAwait(false);

        if (string.Equals(found, CurrentSchemaFormat, StringComparison.Ordinal) && stamp is { } current)
        {
            foreach (var gap in await CollectLayoutGapsAsync(connection, null, current, includeHeadRange: true, cancellationToken).ConfigureAwait(false))
                missing.Add(gap);
        }

        var outbox = await SqlServerOutboxSchema.CheckAsync(
            connection, _schemaName, _options.OutboxTableName, cancellationToken).ConfigureAwait(false);
        foreach (var problem in outbox.Problems)
            missing.Add(problem);

        return SqlSchemaProbe.Finish(CurrentSchemaFormat, found, missing);
    }

    private async Task<List<string>> CollectLayoutGapsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        EventStoreStamp stamp,
        bool includeHeadRange,
        CancellationToken cancellationToken)
    {
        var gaps = new List<string>();
        if (!await HasCurrentLayoutAsync(connection, transaction, cancellationToken).ConfigureAwait(false)
            || !await HasEnsureMarkerAsync(connection, transaction, cancellationToken).ConfigureAwait(false))
        {
            gaps.Add("format " + CurrentSchemaFormat + " with an earlier table layout (recreate the database)");
            return gaps;
        }

        var wanted = _options.UsesPositionPartitions;
        if (stamp.Partitioning != wanted || (wanted && stamp.PartitionSize != _options.PartitionSize))
        {
            gaps.Add(PositionRangeMismatchMessage(stamp));
            return gaps;
        }

        await AddCompressionGapsAsync(connection, transaction, gaps, cancellationToken).ConfigureAwait(false);
        await AddPartitionGapsAsync(connection, transaction, gaps, includeHeadRange, cancellationToken).ConfigureAwait(false);
        return gaps;
    }

    private string PositionRangeMismatchMessage(EventStoreStamp stamp)
    {
        var wanted = _options.UsesPositionPartitions;
        return "This schema was created with position ranges "
            + (stamp.Partitioning ? "on, " + RangeSizeText(stamp.PartitionSize) : "off")
            + ". This store has position ranges "
            + (wanted ? "on, " + RangeSizeText(_options.PartitionSize) : "off")
            + ". Set PositionPartitioning and PartitionSize to the stamped values. "
            + LayoutChangeDoc;
    }

    /// <summary>Doc file and heading for keeping rows when ranges, size, or compression change.</summary>
    private const string LayoutChangeDoc =
        "See docs/POSITION_RANGES.md, Changing the layout of an existing store.";

    private static string RangeSizeText(long? size)
        => size is { } value ? value.ToString("N0", CultureInfo.InvariantCulture) + " positions each" : "no size";

    private async Task<bool> HasEnsureMarkerAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var sql = $"""
            SELECT CASE WHEN EXISTS (
                SELECT 1
                FROM sys.extended_properties ep
                INNER JOIN sys.objects o ON o.object_id = ep.major_id
                INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
                WHERE ep.class = 1 AND ep.minor_id = 0
                  AND ep.name = N'{SqlIdentifier.Literal(EnsurePartitionsMarkerName)}'
                  AND s.name = N'{SqlIdentifier.Literal(_schemaName)}'
                  AND o.name = N'{SqlIdentifier.Literal(EnsurePartitionsProcedureName)}'
                  AND o.type = N'P')
            THEN 1 ELSE 0 END
            """;
        return await ScalarFlagAsync(connection, transaction, sql, cancellationToken).ConfigureAwait(false);
    }

    private async Task AddCompressionGapsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        List<string> gaps,
        CancellationToken cancellationToken)
    {
        await AddCompressionGapAsync(connection, transaction, gaps, _qTable, "events", _options.RowCompressionOnEvents, cancellationToken).ConfigureAwait(false);
        await AddCompressionGapAsync(connection, transaction, gaps, _qTags, "event_tags", _options.RowCompressionOnEventTags, cancellationToken).ConfigureAwait(false);
        await AddCompressionGapAsync(connection, transaction, gaps, _qStreamTags, "stream_tags", _options.RowCompressionOnStreamTags, cancellationToken).ConfigureAwait(false);
    }

    private async Task AddCompressionGapAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        List<string> gaps,
        string qualified,
        string label,
        bool compressed,
        CancellationToken cancellationToken)
    {
        var sql = $"""
            SELECT p.data_compression
            FROM sys.indexes i
            INNER JOIN sys.partitions p ON p.object_id = i.object_id AND p.index_id = i.index_id
            WHERE i.object_id = OBJECT_ID(N'{SqlIdentifier.Literal(qualified)}')
              AND i.index_id > 0
              AND i.is_hypothetical = 0
            """;
        List<int>? values;
        try
        {
            values = await ReadIntsAsync(connection, transaction, sql, cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number is 229 or 230)
        {
            return;
        }

        if (values.Count == 0)
            return;
        var expected = compressed ? 1 : 0;
        if (values.Any(value => value != expected))
            gaps.Add("row compression on " + label + " does not match. " + LayoutChangeDoc);
    }

    private async Task AddPartitionGapsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        List<string> gaps,
        bool includeHeadRange,
        CancellationToken cancellationToken)
    {
        if (_options.UsesPositionPartitions)
        {
            if (!await PartitionFunctionMatchesAsync(connection, transaction, cancellationToken).ConfigureAwait(false))
                gaps.Add(PartitionFunctionName);
            if (!await PartitionSchemeMatchesAsync(connection, transaction, cancellationToken).ConfigureAwait(false))
                gaps.Add(PartitionSchemeName);
            await AddAlignmentGapAsync(connection, transaction, gaps, _qTable, "events", aligned: true, cancellationToken).ConfigureAwait(false);
            await AddAlignmentGapAsync(connection, transaction, gaps, _qTags, "event_tags", aligned: true, cancellationToken).ConfigureAwait(false);
            if (includeHeadRange)
                await AddHeadRangeGapAsync(connection, transaction, gaps, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await AddAlignmentGapAsync(connection, transaction, gaps, _qTable, "events", aligned: false, cancellationToken).ConfigureAwait(false);
            await AddAlignmentGapAsync(connection, transaction, gaps, _qTags, "event_tags", aligned: false, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task<bool> PartitionFunctionMatchesAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var sql = """
            SELECT CASE WHEN EXISTS (
                SELECT 1
                FROM sys.partition_functions pf
                INNER JOIN sys.partition_parameters pp ON pp.function_id = pf.function_id
                INNER JOIN sys.types ty ON ty.system_type_id = pp.system_type_id AND ty.user_type_id = ty.system_type_id
                WHERE pf.name = @name
                  AND pf.boundary_value_on_right = 1
                  AND ty.name = N'bigint')
            THEN 1 ELSE 0 END
            """;
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new SqlParameter("@name", PartitionFunctionName));
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is not null and not DBNull && Convert.ToInt32(result, CultureInfo.InvariantCulture) == 1;
    }

    private async Task<bool> PartitionSchemeMatchesAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var sql = """
            SELECT CASE WHEN EXISTS (
                SELECT 1
                FROM sys.partition_schemes ps
                INNER JOIN sys.partition_functions pf ON pf.function_id = ps.function_id
                WHERE ps.name = @scheme AND pf.name = @function)
                AND NOT EXISTS (
                    SELECT 1
                    FROM sys.partition_schemes ps
                    INNER JOIN sys.destination_data_spaces dds ON dds.partition_scheme_id = ps.data_space_id
                    INNER JOIN sys.filegroups fg ON fg.data_space_id = dds.data_space_id
                    WHERE ps.name = @scheme AND fg.name <> N'PRIMARY')
            THEN 1 ELSE 0 END
            """;
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new SqlParameter("@scheme", PartitionSchemeName));
        command.Parameters.Add(new SqlParameter("@function", PartitionFunctionName));
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is not null and not DBNull && Convert.ToInt32(result, CultureInfo.InvariantCulture) == 1;
    }

    private async Task AddAlignmentGapAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        List<string> gaps,
        string qualified,
        string label,
        bool aligned,
        CancellationToken cancellationToken)
    {
        var sql = aligned
            ? $"""
                SELECT i.name
                FROM sys.indexes i
                INNER JOIN sys.data_spaces ds ON ds.data_space_id = i.data_space_id
                WHERE i.object_id = OBJECT_ID(N'{SqlIdentifier.Literal(qualified)}')
                  AND i.index_id > 0 AND i.is_hypothetical = 0
                  AND NOT (ds.type = N'PS' AND ds.name = @scheme)
                """
            : $"""
                SELECT i.name
                FROM sys.indexes i
                INNER JOIN sys.data_spaces ds ON ds.data_space_id = i.data_space_id
                WHERE i.object_id = OBJECT_ID(N'{SqlIdentifier.Literal(qualified)}')
                  AND i.index_id > 0 AND i.is_hypothetical = 0
                  AND ds.type = N'PS'
                """;
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        if (aligned)
            command.Parameters.Add(new SqlParameter("@scheme", PartitionSchemeName));
        var names = new List<string>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            names.Add(reader.GetString(0));
        if (names.Count > 0)
            gaps.Add(label + " index " + names[0] + (aligned ? " is not aligned" : " is partitioned"));
    }

    private async Task AddHeadRangeGapAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        List<string> gaps,
        CancellationToken cancellationToken)
    {
        var newest = await NewestPositionAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
        if (newest is not { } position)
            return;

        var boundaries = await ReadBoundariesAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
        AddMissingRangeGaps(gaps, position, _options.PartitionSize, boundaries);
    }

    /// <summary>How many missing ranges <see cref="AddMissingRangeGaps"/> names before it counts the rest.</summary>
    internal const int MaxReportedMissingRanges = 8;

    /// <summary>
    /// Reports ranges whose boundary is absent, from the boundaries that exist.
    /// Names at most <see cref="MaxReportedMissingRanges"/> of them, then a count of the rest.
    /// </summary>
    internal static void AddMissingRangeGaps(List<string> gaps, long position, long size, IEnumerable<long> boundaries)
    {
        if (size < 1)
            return;

        var head = (Math.Max(position, 1) - 1) / size;
        var present = new List<long>();
        var nextBoundary = NextHeadBoundary(head, size);
        var hasNext = false;
        foreach (var boundary in boundaries)
        {
            if (nextBoundary is { } expected && boundary == expected)
                hasNext = true;
            if (boundary < 1 || (boundary - 1) % size != 0)
                continue;
            var range = (boundary - 1) / size;
            if (range >= 0 && range <= head)
                present.Add(range);
        }

        present.Sort();
        long next = 0;
        var reported = 0;
        long hidden = 0;
        foreach (var range in present)
        {
            if (range < next)
                continue;
            AddRangeGapSpan(gaps, next, range - 1, ref reported, ref hidden);
            next = range + 1;
        }

        if (next <= head)
            AddRangeGapSpan(gaps, next, head, ref reported, ref hidden);
        if (hidden == 1)
            gaps.Add("1 more position range is missing");
        else if (hidden > 1)
            gaps.Add(hidden.ToString(CultureInfo.InvariantCulture) + " more position ranges are missing");

        if (position >= 1 && nextBoundary is { } required && !hasNext)
            gaps.Add("position range " + head.ToString(CultureInfo.InvariantCulture) + " is the last range and it holds rows");
    }

    private static long? NextHeadBoundary(long head, long size)
    {
        if (head < 0 || size < 1 || head > (long.MaxValue / size) - 1)
            return null;
        return ((head + 1) * size) + 1;
    }

    private static void AddRangeGapSpan(List<string> gaps, long from, long to, ref int reported, ref long hidden)
    {
        if (to < from)
            return;
        var count = to - from;
        if (count < long.MaxValue)
            count++;
        var room = MaxReportedMissingRanges - reported;
        if (room < 0)
            room = 0;
        var show = count < room ? (int)count : room;
        for (var i = 0; i < show; i++)
            gaps.Add("position range " + (from + i).ToString(CultureInfo.InvariantCulture) + " is missing");
        reported += show;
        hidden += count - show;
    }

    private async Task<HashSet<long>> ReadBoundariesAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT CONVERT(bigint, rv.value)
            FROM sys.partition_range_values rv
            INNER JOIN sys.partition_functions pf ON pf.function_id = rv.function_id
            WHERE pf.name = @name
            """;
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new SqlParameter("@name", PartitionFunctionName));
        var values = new HashSet<long>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            values.Add(reader.GetInt64(0));
        return values;
    }

    private async Task<long?> NewestPositionAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        long? sequence = null;
        long? stored = null;
        if (await HasObjectPermissionAsync(connection, transaction, _qSequence, "SELECT", cancellationToken).ConfigureAwait(false))
        {
            var sql = $"""
                SELECT
                    last_used_value,
                    CONVERT(bigint, current_value),
                    CONVERT(bigint, start_value),
                    CONVERT(bigint, increment)
                FROM sys.sequences
                WHERE object_id = OBJECT_ID(N'{SqlIdentifier.Literal(_qSequence)}')
                """;
            var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
            await using var commandDisposal = command.ConfigureAwait(false);
            var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await using var readerDisposal = reader.ConfigureAwait(false);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                if (!reader.IsDBNull(0))
                    sequence = Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture);
                else if (!reader.IsDBNull(2) && reader.GetInt64(2) > 1)
                    sequence = reader.GetInt64(2) - (reader.IsDBNull(3) ? 1 : reader.GetInt64(3));
                else
                    sequence = 0;
            }
        }

        if (await HasObjectPermissionAsync(connection, transaction, _qTable, "SELECT", cancellationToken).ConfigureAwait(false))
        {
            var sql = $"SELECT ISNULL(MAX([global_position]), 0) FROM {_qTable}";
            var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
            await using var commandDisposal = command.ConfigureAwait(false);
            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (result is not null and not DBNull)
                stored = Convert.ToInt64(result, CultureInfo.InvariantCulture);
        }

        if (sequence is null && stored is null)
            return null;
        return Math.Max(sequence ?? 0, stored ?? 0);
    }

    private async Task<bool> HasObjectPermissionAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string qualified,
        string permission,
        CancellationToken cancellationToken)
    {
        const string sql = "SELECT HAS_PERMS_BY_NAME(@name, N'OBJECT', @permission)";
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new SqlParameter("@name", qualified));
        command.Parameters.Add(new SqlParameter("@permission", permission));
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is not null and not DBNull && Convert.ToInt32(result, CultureInfo.InvariantCulture) == 1;
    }

    private static async Task<bool> ScalarFlagAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string sql,
        CancellationToken cancellationToken)
    {
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is not null and not DBNull && Convert.ToInt32(result, CultureInfo.InvariantCulture) == 1;
    }

    private static async Task<List<int>> ReadIntsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string sql,
        CancellationToken cancellationToken)
    {
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        var values = new List<int>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            values.Add(Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture));
        return values;
    }
}
