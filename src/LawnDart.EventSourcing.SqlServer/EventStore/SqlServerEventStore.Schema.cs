using System.Globalization;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using LawnDart.EventSourcing.SqlServer.Snapshots;
using LawnDart.Sql;

namespace LawnDart.EventSourcing.SqlServer.EventStore;

public partial class SqlServerEventStore
{
    /// <summary>Stream key of every dynamic consistency boundary event. No <c>streams</c> row uses it.</summary>
    internal const long DcbStreamKey = 0;

    /// <summary>Format stamp table. One row per event store, named by its events table.</summary>
    internal const string SchemaInfoTableName = "schema_info";

    /// <summary>Tenant text to whole-number key. Key 0 is the reserved <c>default</c> tenant.</summary>
    internal const string TenantsTableName = "tenants";

    /// <summary>Name of the event position sequence.</summary>
    internal const string EventSequenceName = "event_position";

    /// <summary>Name of the stream key sequence.</summary>
    internal const string StreamKeySequenceName = "stream_key_sequence";

    private string Constraint(string prefix, string table) => SqlIdentifier.Quote(prefix + table);

    /// <summary>
    /// Creates the event store tables, sequences, indexes and the format stamp if they don't exist.
    /// </summary>
    /// <remarks>
    /// Run this from a deploy job or an admin tool, once per deploy.
    /// Normal app startup should not call it. Everything is created in one transaction,
    /// under a lock, so two nodes that run it together create the objects once.
    /// A database that holds another format, or the same format with another table
    /// layout, is refused with <see cref="IncompatibleEventStoreSchemaException"/> and is not changed.
    /// </remarks>
    public async Task InitializeSchemaAsync(CancellationToken cancellationToken = default)
    {
        var schemaSql = $@"
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '{SqlIdentifier.Literal(_schemaName)}')
            BEGIN
                EXEC('CREATE SCHEMA {SqlIdentifier.Literal(SqlIdentifier.Quote(_schemaName))} AUTHORIZATION dbo');
            END";

        var connection = new SqlConnection(_connectionString);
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

        yield return IfNoTable(_qSchemaInfo, $"""
            CREATE TABLE {_qSchemaInfo} (
                [component] NVARCHAR(128) COLLATE {TagCollation} NOT NULL,
                [format] INT NOT NULL,
                [partition_count] INT NOT NULL,
                [partitioning] BIT NOT NULL,
                [updated_at] DATETIME2 NOT NULL,
                [partition_size] BIGINT NULL,
                CONSTRAINT {Constraint("pk_", SchemaInfoTableName)} PRIMARY KEY CLUSTERED ([component])
            );
            """);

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
                CONSTRAINT {Constraint("pk_", _tableName)} PRIMARY KEY CLUSTERED ([global_position])
            );
            """);

        yield return IfNoIndex(_qTable, StreamKeyIndexName, $"""
            CREATE NONCLUSTERED INDEX [{StreamKeyIndexName}]
                ON {_qTable} ([stream_key], [version])
                INCLUDE ([event_type_id], [schema_version], [codec_id], [recorded_at]);
            """);

        yield return IfNoIndex(_qTable, TypeIndexName, $"""
            CREATE NONCLUSTERED INDEX [{TypeIndexName}]
                ON {_qTable} ([event_type_id], [global_position]);
            """);

        if (_options.Tenancy == Tenancy.Shared)
        {
            yield return IfNoIndex(_qTable, TenantIndexName, $"""
                CREATE NONCLUSTERED INDEX [{TenantIndexName}]
                    ON {_qTable} ([tenant_key], [global_position]);
                """);
        }

        yield return IfNoTable(_qTags, $"""
            CREATE TABLE {_qTags} (
                [tag_id] BIGINT NOT NULL,
                [global_position] BIGINT NOT NULL,
                [event_type_id] INT NOT NULL,
                CONSTRAINT {Constraint("pk_", _tagsTableName)} PRIMARY KEY CLUSTERED ([tag_id], [global_position])
            );
            """);

        yield return IfNoIndex(_qTags, EventTagsTypeIndexName, $"""
            CREATE NONCLUSTERED INDEX [{EventTagsTypeIndexName}]
                ON {_qTags} ([tag_id], [event_type_id], [global_position]);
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
                CONSTRAINT {Constraint("pk_", _streamTagsTableName)} PRIMARY KEY CLUSTERED ([tag_id], [stream_key])
            );
            """);

        yield return IfNoIndex(_qStreamTags, StreamTagsByStreamIndexName, $"""
            CREATE NONCLUSTERED INDEX [{StreamTagsByStreamIndexName}]
                ON {_qStreamTags} ([stream_key], [tag_id]);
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

        yield return $"""
            IF NOT EXISTS (SELECT 1 FROM {_qSchemaInfo} WHERE [component] = @component)
                INSERT INTO {_qSchemaInfo} ([component], [format], [partition_count], [partitioning], [updated_at], [partition_size])
                VALUES (@component, {CurrentSchemaFormat}, 0, 0, SYSUTCDATETIME(), NULL);
            """.Replace("@component", "N'" + SqlIdentifier.Literal(_tableName) + "'", StringComparison.Ordinal);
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
        var stamp = await ReadStampedFormatAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
        if (stamp is not null)
        {
            var found = stamp.Value.ToString(CultureInfo.InvariantCulture);
            if (!string.Equals(found, CurrentSchemaFormat, StringComparison.Ordinal))
                throw new IncompatibleEventStoreSchemaException(_qTable, found, CurrentSchemaFormat);

            if (!await HasCurrentLayoutAsync(connection, transaction, cancellationToken).ConfigureAwait(false))
                throw new IncompatibleEventStoreSchemaException(
                    _qTable, found, CurrentSchemaFormat, "it has an earlier table layout");
            return;
        }

        if (await AnyStoreTableExistsAsync(connection, transaction, cancellationToken).ConfigureAwait(false))
        {
            var legacy = await ReadLegacyFormatAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
            throw new IncompatibleEventStoreSchemaException(_qTable, legacy, CurrentSchemaFormat);
        }
    }

    private async Task<int?> ReadStampedFormatAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var sql = $"""
            IF OBJECT_ID(N'{SqlIdentifier.Literal(_qSchemaInfo)}', N'U') IS NULL
                SELECT CAST(NULL AS INT)
            ELSE
                SELECT TOP (1) [format] FROM {_qSchemaInfo} WHERE [component] = @component
            """;
        var command = transaction is null ? new SqlCommand(sql, connection) : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new SqlParameter("@component", System.Data.SqlDbType.NVarChar, 128) { Value = _tableName });
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is null or DBNull ? null : Convert.ToInt32(result, CultureInfo.InvariantCulture);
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

        var stamped = await ReadStampedFormatAsync(connection, null, cancellationToken).ConfigureAwait(false);
        if (stamped is not null)
            found = stamped.Value.ToString(CultureInfo.InvariantCulture);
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

        if (missing.Count == 0
            && string.Equals(found, CurrentSchemaFormat, StringComparison.Ordinal)
            && !await HasCurrentLayoutAsync(connection, null, cancellationToken).ConfigureAwait(false))
        {
            missing.Add("format " + CurrentSchemaFormat + " with an earlier table layout (recreate the database)");
        }

        return SqlSchemaProbe.Finish(CurrentSchemaFormat, found, missing);
    }
}
