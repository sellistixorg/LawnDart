using System.Data;
using System.Globalization;
using LawnDart;
using LawnDart.Sql;
using Microsoft.Data.SqlClient;

namespace LawnDart.Projections.Lightweight.SqlServer;

/// <summary>
/// Projection tables for one context schema. Format 7, stamped in <c>schema_info</c>
/// with component <c>projections</c>.
/// </summary>
internal static class SqlServerProjectionSchema
{
    internal const int CurrentFormat = 7;

    internal const string Component = "projections";

    internal const string SchemaInfoTableName = "schema_info";

    internal const string ViewsTable = "projection_views";

    internal const string CheckpointsTable = "projection_checkpoints";

    internal const string ViewsIndex = "ix_projection_views_type_updated";

    internal const string ViewsPrimaryKey = "pk_projection_views";

    internal const string CheckpointsPrimaryKey = "pk_projection_checkpoints";

    internal const string LeaderEpochDefault = "df_projection_checkpoints_leader_epoch";

    internal const string LegacyViewsTable = "ProjectionViews";

    internal const string LegacyCheckpointsTable = "ProjectionCheckpoints";

    internal const string DefaultSchemaName = "lawndart";

    private const string SchemaInfoCollation = "Latin1_General_100_BIN2";

    private static readonly (string Name, string Type)[] ViewColumns =
    [
        ("projection_type", "nvarchar"),
        ("instance_id", "nvarchar"),
        ("view_data", "nvarchar"),
        ("checkpoint", "bigint"),
        ("last_updated", "datetime2")
    ];

    private static readonly (string Name, string Type)[] CheckpointColumns =
    [
        ("projection_type", "nvarchar"),
        ("node_id", "int"),
        ("last_position", "bigint"),
        ("last_updated", "datetime2"),
        ("total_events", "bigint"),
        ("leader_epoch", "bigint")
    ];

    internal static string SchemaForContext(string contextName)
        => string.IsNullOrWhiteSpace(contextName)
            || string.Equals(contextName, LawnDart.LawnDartNames.DefaultContextName, StringComparison.Ordinal)
                ? DefaultSchemaName
                : contextName;

    internal static string FormatText()
        => CurrentFormat.ToString(CultureInfo.InvariantCulture);

    internal static string RecreateText(string? found)
        => "projections format " + (found is null ? "none" : found) + " (recreate the projection tables)";

    /// <summary>
    /// Creates <c>schema_info</c> when it is missing, then the projection tables, the view index,
    /// and the format 7 stamp. A second call with format 7 leaves the rows.
    /// Any other stamp, a format 7 stamp with a different layout, or the older
    /// <c>ProjectionViews</c> / <c>ProjectionCheckpoints</c> tables without a format 7 stamp,
    /// is refused and nothing is changed.
    /// </summary>
    internal static async Task EnsureAsync(
        SqlConnection connection,
        string schema,
        CancellationToken cancellationToken)
    {
        await ExecuteAsync(connection, transaction: null, CreateSchemaSql(schema), cancellationToken).ConfigureAwait(false);

        var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using var transactionDisposal = transaction.ConfigureAwait(false);
        try
        {
            await ExecuteAsync(connection, transaction, "SET XACT_ABORT ON;", cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, transaction, LockSql(schema), cancellationToken).ConfigureAwait(false);
            var state = await ReadStateAsync(connection, transaction, schema, cancellationToken).ConfigureAwait(false);
            RefuseIfIncompatible(schema, state);

            if (!state.ViewsExist)
                await ExecuteAsync(connection, transaction, CreateViewsSql(schema), cancellationToken).ConfigureAwait(false);
            if (!state.CheckpointsExist)
                await ExecuteAsync(connection, transaction, CreateCheckpointsSql(schema), cancellationToken).ConfigureAwait(false);

            await ExecuteAsync(connection, transaction, SchemaInfoSql(schema), cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, transaction, StampSql(schema), cancellationToken).ConfigureAwait(false);

            var stamped = await ReadFormatAsync(connection, transaction, schema, cancellationToken).ConfigureAwait(false);
            if (stamped != CurrentFormat)
            {
                throw new IncompatibleProjectionSchemaException(
                    schema,
                    stamped?.ToString(CultureInfo.InvariantCulture),
                    FormatText());
            }

            var layout = await LayoutProblemsAsync(connection, transaction, schema, viewsExist: true, checkpointsExist: true, cancellationToken).ConfigureAwait(false);
            if (layout.Count > 0)
                throw new IncompatibleProjectionSchemaException(schema, FormatText(), FormatText(), layoutMismatch: true);

            await ExecuteAsync(connection, transaction, IndexSql(schema), cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            try
            {
                await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (SqlException)
            {
                // The transaction is already finished.
            }

            throw;
        }
    }

    /// <summary>
    /// Reads the projection stamp and the objects this version writes.
    /// Does not create or change objects.
    /// </summary>
    internal static async Task<SchemaCheckResult> VerifyAsync(
        SqlConnection connection,
        string schema,
        CancellationToken cancellationToken)
    {
        await SqlSchemaProbe.RequireViewDefinitionAsync(connection, schema, cancellationToken).ConfigureAwait(false);

        var missing = new List<string>();
        var viewsExist = await TableExistsBinaryAsync(connection, transaction: null, schema, ViewsTable, cancellationToken).ConfigureAwait(false);
        var checkpointsExist = await TableExistsBinaryAsync(connection, transaction: null, schema, CheckpointsTable, cancellationToken).ConfigureAwait(false);
        var schemaInfoExists = await TableExistsBinaryAsync(connection, transaction: null, schema, SchemaInfoTableName, cancellationToken).ConfigureAwait(false);
        if (!viewsExist)
            missing.Add(ViewsTable);
        if (!checkpointsExist)
            missing.Add(CheckpointsTable);
        if (!schemaInfoExists)
            missing.Add(SchemaInfoTableName);

        if (viewsExist && !await IndexExistsBinaryAsync(connection, schema, ViewsTable, ViewsIndex, cancellationToken).ConfigureAwait(false))
            missing.Add(ViewsIndex);
        if (viewsExist && !await PrimaryKeyMatchesAsync(connection, transaction: null, schema, ViewsTable, "projection_type,instance_id", cancellationToken).ConfigureAwait(false))
            missing.Add(ViewsPrimaryKey);
        if (checkpointsExist && !await PrimaryKeyMatchesAsync(connection, transaction: null, schema, CheckpointsTable, "projection_type,node_id", cancellationToken).ConfigureAwait(false))
            missing.Add(CheckpointsPrimaryKey);

        int? found = null;
        if (schemaInfoExists)
            found = await ReadFormatAsync(connection, transaction: null, schema, cancellationToken).ConfigureAwait(false);

        var reported = found?.ToString(CultureInfo.InvariantCulture);
        if (found != CurrentFormat)
            missing.Add(RecreateText(reported));

        if (checkpointsExist && !await ColumnExistsBinaryAsync(connection, transaction: null, schema, CheckpointsTable, "leader_epoch", cancellationToken).ConfigureAwait(false))
            missing.Add("leader_epoch");

        if (viewsExist || checkpointsExist)
        {
            var layout = await LayoutProblemsAsync(connection, transaction: null, schema, viewsExist, checkpointsExist, cancellationToken).ConfigureAwait(false);
            foreach (var problem in layout)
            {
                if (!missing.Contains(problem, StringComparer.Ordinal))
                    missing.Add(problem);
            }
        }

        return SchemaCheckResult.FromRead(FormatText(), reported, missing);
    }

    private static void RefuseIfIncompatible(string schema, ProjectionSchemaState state)
    {
        if (state.Found is not null && state.Found != CurrentFormat)
        {
            throw new IncompatibleProjectionSchemaException(
                schema,
                state.Found.Value.ToString(CultureInfo.InvariantCulture),
                FormatText());
        }

        if (state.CaseVariantViews || state.CaseVariantCheckpoints)
        {
            throw new IncompatibleProjectionSchemaException(
                schema,
                state.Found?.ToString(CultureInfo.InvariantCulture),
                FormatText());
        }

        if ((state.LegacyViews || state.LegacyCheckpoints) && state.Found != CurrentFormat)
        {
            throw new IncompatibleProjectionSchemaException(
                schema,
                state.Found?.ToString(CultureInfo.InvariantCulture),
                FormatText());
        }

        if ((state.ViewsExist || state.CheckpointsExist) && state.Found != CurrentFormat)
        {
            throw new IncompatibleProjectionSchemaException(
                schema,
                state.Found?.ToString(CultureInfo.InvariantCulture),
                FormatText());
        }

        if (state.Found == CurrentFormat && state.Layout.Count > 0)
            throw new IncompatibleProjectionSchemaException(schema, FormatText(), FormatText(), layoutMismatch: true);
    }

    private static async Task<ProjectionSchemaState> ReadStateAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string schema,
        CancellationToken cancellationToken)
    {
        var views = await TableExistsBinaryAsync(connection, transaction, schema, ViewsTable, cancellationToken).ConfigureAwait(false);
        var checkpoints = await TableExistsBinaryAsync(connection, transaction, schema, CheckpointsTable, cancellationToken).ConfigureAwait(false);
        var legacyViews = await TableExistsBinaryAsync(connection, transaction, schema, LegacyViewsTable, cancellationToken).ConfigureAwait(false);
        var legacyCheckpoints = await TableExistsBinaryAsync(connection, transaction, schema, LegacyCheckpointsTable, cancellationToken).ConfigureAwait(false);
        var caseVariantViews = await CaseVariantExistsAsync(connection, transaction, schema, ViewsTable, cancellationToken).ConfigureAwait(false);
        var caseVariantCheckpoints = await CaseVariantExistsAsync(connection, transaction, schema, CheckpointsTable, cancellationToken).ConfigureAwait(false);
        var found = await ReadFormatAsync(connection, transaction, schema, cancellationToken).ConfigureAwait(false);
        var layout = new List<string>();
        if (found == CurrentFormat && (views || checkpoints))
            layout = await LayoutProblemsAsync(connection, transaction, schema, views, checkpoints, cancellationToken).ConfigureAwait(false);
        return new ProjectionSchemaState(
            views, checkpoints, legacyViews, legacyCheckpoints, caseVariantViews, caseVariantCheckpoints, found, layout);
    }

    private static async Task<List<string>> LayoutProblemsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schema,
        bool viewsExist,
        bool checkpointsExist,
        CancellationToken cancellationToken)
    {
        var problems = new List<string>();
        if (viewsExist)
        {
            await AddColumnProblemsAsync(connection, transaction, schema, ViewsTable, ViewColumns, problems, cancellationToken).ConfigureAwait(false);
            if (!await PrimaryKeyMatchesAsync(connection, transaction, schema, ViewsTable, "projection_type,instance_id", cancellationToken).ConfigureAwait(false))
                problems.Add(ViewsPrimaryKey);
        }

        if (checkpointsExist)
        {
            await AddColumnProblemsAsync(connection, transaction, schema, CheckpointsTable, CheckpointColumns, problems, cancellationToken).ConfigureAwait(false);
            if (!await ColumnExistsBinaryAsync(connection, transaction, schema, CheckpointsTable, "leader_epoch", cancellationToken).ConfigureAwait(false)
                && !problems.Contains("leader_epoch", StringComparer.Ordinal))
                problems.Add("leader_epoch");
            if (!await DefaultExistsAsync(connection, transaction, schema, CheckpointsTable, cancellationToken).ConfigureAwait(false))
                problems.Add(LeaderEpochDefault);
            if (!await PrimaryKeyMatchesAsync(connection, transaction, schema, CheckpointsTable, "projection_type,node_id", cancellationToken).ConfigureAwait(false))
                problems.Add(CheckpointsPrimaryKey);
        }

        return problems;
    }

    private static async Task AddColumnProblemsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schema,
        string table,
        (string Name, string Type)[] expected,
        List<string> problems,
        CancellationToken cancellationToken)
    {
        var actual = await ReadColumnsAsync(connection, transaction, schema, table, cancellationToken).ConfigureAwait(false);
        if (actual.Count != expected.Length)
            problems.Add(table + " layout");

        foreach (var column in expected)
        {
            if (!actual.TryGetValue(column.Name, out var typeName))
            {
                if (column.Name == "leader_epoch")
                    problems.Add("leader_epoch");
                else if (!problems.Contains(table + " layout", StringComparer.Ordinal))
                    problems.Add(table + " layout");
                continue;
            }

            if (!string.Equals(typeName, column.Type, StringComparison.OrdinalIgnoreCase)
                && !problems.Contains(table + " layout", StringComparer.Ordinal))
                problems.Add(table + " layout");
        }
    }

    private static async Task<Dictionary<string, string>> ReadColumnsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schema,
        string table,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT c.name, ty.name
            FROM sys.columns c
            INNER JOIN sys.tables t ON t.object_id = c.object_id
            INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
            INNER JOIN sys.types ty ON ty.user_type_id = c.user_type_id
            WHERE s.name = @schema
              AND t.name COLLATE Latin1_General_100_BIN2 = @table
              AND c.is_nullable = 0
            """;
        var command = transaction is null
            ? new SqlCommand(sql, connection)
            : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add("@schema", SqlDbType.NVarChar, 128).Value = schema;
        command.Parameters.Add("@table", SqlDbType.NVarChar, 128).Value = table;
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        var columns = new Dictionary<string, string>(StringComparer.Ordinal);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            columns[reader.GetString(0)] = reader.GetString(1);
        return columns;
    }

    private static async Task<bool> PrimaryKeyMatchesAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schema,
        string table,
        string expected,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT STRING_AGG(c.name, N',') WITHIN GROUP (ORDER BY ic.key_ordinal)
            FROM sys.indexes i
            INNER JOIN sys.tables t ON t.object_id = i.object_id
            INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
            INNER JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
            INNER JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            WHERE s.name = @schema
              AND t.name COLLATE Latin1_General_100_BIN2 = @table
              AND i.is_primary_key = 1
              AND ic.key_ordinal > 0
            """;
        var command = transaction is null
            ? new SqlCommand(sql, connection)
            : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add("@schema", SqlDbType.NVarChar, 128).Value = schema;
        command.Parameters.Add("@table", SqlDbType.NVarChar, 128).Value = table;
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        var pk = result is null or DBNull ? "" : Convert.ToString(result, CultureInfo.InvariantCulture) ?? "";
        return string.Equals(pk, expected, StringComparison.Ordinal);
    }

    private static async Task<bool> DefaultExistsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schema,
        string table,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT 1
            FROM sys.default_constraints d
            INNER JOIN sys.tables t ON t.object_id = d.parent_object_id
            INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
            WHERE s.name = @schema
              AND t.name COLLATE Latin1_General_100_BIN2 = @table
              AND d.name COLLATE Latin1_General_100_BIN2 = @constraint
            """;
        var command = transaction is null
            ? new SqlCommand(sql, connection)
            : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add("@schema", SqlDbType.NVarChar, 128).Value = schema;
        command.Parameters.Add("@table", SqlDbType.NVarChar, 128).Value = table;
        command.Parameters.Add("@constraint", SqlDbType.NVarChar, 128).Value = LeaderEpochDefault;
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is not null and not DBNull;
    }

    private static async Task<bool> ColumnExistsBinaryAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schema,
        string table,
        string column,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT 1
            FROM sys.columns c
            INNER JOIN sys.tables t ON t.object_id = c.object_id
            INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
            WHERE s.name = @schema
              AND t.name COLLATE Latin1_General_100_BIN2 = @table
              AND c.name COLLATE Latin1_General_100_BIN2 = @column
            """;
        var command = transaction is null
            ? new SqlCommand(sql, connection)
            : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add("@schema", SqlDbType.NVarChar, 128).Value = schema;
        command.Parameters.Add("@table", SqlDbType.NVarChar, 128).Value = table;
        command.Parameters.Add("@column", SqlDbType.NVarChar, 128).Value = column;
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is not null and not DBNull;
    }

    private static async Task<bool> IndexExistsBinaryAsync(
        SqlConnection connection,
        string schema,
        string table,
        string index,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT 1
            FROM sys.indexes i
            INNER JOIN sys.tables t ON t.object_id = i.object_id
            INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
            WHERE s.name = @schema
              AND t.name COLLATE Latin1_General_100_BIN2 = @table
              AND i.name COLLATE Latin1_General_100_BIN2 = @index
            """;
        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add("@schema", SqlDbType.NVarChar, 128).Value = schema;
        command.Parameters.Add("@table", SqlDbType.NVarChar, 128).Value = table;
        command.Parameters.Add("@index", SqlDbType.NVarChar, 128).Value = index;
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is not null and not DBNull;
    }

    private static async Task<bool> TableExistsBinaryAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schema,
        string table,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT 1
            FROM sys.tables t
            INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
            WHERE s.name = @schema
              AND t.name COLLATE Latin1_General_100_BIN2 = @table
            """;
        var command = transaction is null
            ? new SqlCommand(sql, connection)
            : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add("@schema", SqlDbType.NVarChar, 128).Value = schema;
        command.Parameters.Add("@table", SqlDbType.NVarChar, 128).Value = table;
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is not null and not DBNull;
    }

    private static async Task<int?> ReadFormatAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schema,
        CancellationToken cancellationToken)
    {
        var schemaInfo = SqlIdentifier.Qualify(schema, SchemaInfoTableName);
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

    private static string CreateSchemaSql(string schema)
        => $"""
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = N'{SqlIdentifier.Literal(schema)}')
                EXEC('CREATE SCHEMA {SqlIdentifier.Literal(SqlIdentifier.Quote(schema))} AUTHORIZATION dbo');
            """;

    private static string LockSql(string schema)
    {
        var resource = "LawnDart.projections:" + schema;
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
                THROW 50013, N'Could not lock the projection schema to create its objects.', 1;
            """;
    }

    private static string SchemaInfoSql(string schema)
    {
        var qualified = SqlIdentifier.Qualify(schema, SchemaInfoTableName);
        return $"""
            IF OBJECT_ID(N'{SqlIdentifier.Literal(qualified)}', N'U') IS NULL
            BEGIN
                CREATE TABLE {qualified} (
                    [component] NVARCHAR(128) COLLATE {SchemaInfoCollation} NOT NULL,
                    [format] INT NOT NULL,
                    [partition_count] INT NOT NULL,
                    [partitioning] BIT NOT NULL,
                    [updated_at] DATETIME2 NOT NULL,
                    [partition_size] BIGINT NULL,
                    CONSTRAINT {SqlIdentifier.Quote("pk_" + SchemaInfoTableName)} PRIMARY KEY CLUSTERED ([component])
                );
            END
            """;
    }

    private static string CreateViewsSql(string schema)
    {
        var qualified = SqlIdentifier.Qualify(schema, ViewsTable);
        return $"""
            CREATE TABLE {qualified} (
                [projection_type] NVARCHAR(200) NOT NULL,
                [instance_id] NVARCHAR(500) NOT NULL,
                [view_data] NVARCHAR(MAX) NOT NULL,
                [checkpoint] BIGINT NOT NULL,
                [last_updated] DATETIME2 NOT NULL,
                CONSTRAINT {SqlIdentifier.Quote(ViewsPrimaryKey)} PRIMARY KEY CLUSTERED ([projection_type], [instance_id])
            );
            """;
    }

    private static string CreateCheckpointsSql(string schema)
    {
        var qualified = SqlIdentifier.Qualify(schema, CheckpointsTable);
        return $"""
            CREATE TABLE {qualified} (
                [projection_type] NVARCHAR(200) NOT NULL,
                [node_id] INT NOT NULL,
                [last_position] BIGINT NOT NULL,
                [last_updated] DATETIME2 NOT NULL,
                [total_events] BIGINT NOT NULL DEFAULT 0,
                [leader_epoch] BIGINT NOT NULL CONSTRAINT {SqlIdentifier.Quote(LeaderEpochDefault)} DEFAULT 0,
                CONSTRAINT {SqlIdentifier.Quote(CheckpointsPrimaryKey)} PRIMARY KEY CLUSTERED ([projection_type], [node_id])
            );
            """;
    }

    private static string IndexSql(string schema)
    {
        var qualified = SqlIdentifier.Qualify(schema, ViewsTable);
        return $"""
            IF NOT EXISTS (
                SELECT 1
                FROM sys.indexes i
                INNER JOIN sys.tables t ON t.object_id = i.object_id
                INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
                WHERE s.name = N'{SqlIdentifier.Literal(schema)}'
                  AND t.name COLLATE Latin1_General_100_BIN2 = N'{ViewsTable}'
                  AND i.name COLLATE Latin1_General_100_BIN2 = N'{ViewsIndex}')
                CREATE NONCLUSTERED INDEX {SqlIdentifier.Quote(ViewsIndex)}
                ON {qualified} ([projection_type], [last_updated] DESC);
            """;
    }

    private static string StampSql(string schema)
    {
        var schemaInfo = SqlIdentifier.Qualify(schema, SchemaInfoTableName);
        return $"""
            IF NOT EXISTS (SELECT 1 FROM {schemaInfo} WHERE [component] = N'{Component}')
                INSERT INTO {schemaInfo} ([component], [format], [partition_count], [partitioning], [updated_at], [partition_size])
                VALUES (N'{Component}', {CurrentFormat.ToString(CultureInfo.InvariantCulture)}, 0, 0, SYSUTCDATETIME(), NULL);
            """;
    }

    private static async Task ExecuteAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string sql,
        CancellationToken cancellationToken)
    {
        var command = transaction is null
            ? new SqlCommand(sql, connection) { CommandTimeout = 120 }
            : new SqlCommand(sql, connection, transaction) { CommandTimeout = 120 };
        using var commandDisposal = command;
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<bool> CaseVariantExistsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schema,
        string table,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT 1
            FROM sys.tables t
            INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
            WHERE s.name = @schema
              AND t.name = @table
              AND t.name COLLATE Latin1_General_100_BIN2 <> @table
            """;
        var command = transaction is null
            ? new SqlCommand(sql, connection)
            : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add("@schema", SqlDbType.NVarChar, 128).Value = schema;
        command.Parameters.Add("@table", SqlDbType.NVarChar, 128).Value = table;
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is not null and not DBNull;
    }

    private readonly record struct ProjectionSchemaState(
        bool ViewsExist,
        bool CheckpointsExist,
        bool LegacyViews,
        bool LegacyCheckpoints,
        bool CaseVariantViews,
        bool CaseVariantCheckpoints,
        int? Found,
        List<string> Layout);
}
