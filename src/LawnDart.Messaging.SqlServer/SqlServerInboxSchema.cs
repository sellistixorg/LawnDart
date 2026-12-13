using System.Data;
using System.Globalization;
using LawnDart.Sql;
using Microsoft.Data.SqlClient;

namespace LawnDart.Messaging.SqlServer;

/// <summary>
/// Inbox table for one context schema. Format 7, stamped in <c>schema_info</c>
/// with component <c>inbox</c>.
/// </summary>
/// <remarks>
/// The primary key is clustered on <c>id</c>. <c>message_id</c> has a unique nonclustered index.
/// A stamp other than format 7 is refused. Nothing is changed.
/// An earlier release stamped the table with the extended property
/// <c>LawnDart_InboxSchemaFormat</c>. That value is reported as the found format.
/// </remarks>
internal static class SqlServerInboxSchema
{
    internal const int CurrentFormat = 7;

    internal const string Component = "inbox";

    /// <summary>Extended property earlier releases wrote on the inbox table. It is only read.</summary>
    internal const string LegacyPropertyName = "LawnDart_InboxSchemaFormat";

    internal const string SchemaInfoTableName = "schema_info";

    internal const int PurgeBatchSize = 1000;

    /// <summary>Same collation the SQL Server event store uses on <c>schema_info.component</c>.</summary>
    private const string SchemaInfoCollation = "Latin1_General_100_BIN2";

    internal static string PrimaryKey(string table) => "pk_" + table;

    internal static string MessageIdUnique(string table) => "ux_" + table + "_message_id";

    internal static string ProcessedAtIndex(string table) => "ix_" + table + "_processed_at";

    /// <summary>
    /// Creates <c>schema_info</c>. The columns and the primary key match the SQL Server event store,
    /// so whichever runs first creates the table and the other leaves it.
    /// </summary>
    internal static string SchemaInfoTableSql(string qualified)
        => $"""
            CREATE TABLE {qualified} (
                [component] NVARCHAR(128) COLLATE {SchemaInfoCollation} NOT NULL,
                [format] INT NOT NULL,
                [partition_count] INT NOT NULL,
                [partitioning] BIT NOT NULL,
                [updated_at] DATETIME2 NOT NULL,
                [partition_size] BIGINT NULL,
                CONSTRAINT {SqlIdentifier.Quote("pk_" + SchemaInfoTableName)} PRIMARY KEY CLUSTERED ([component])
            );
            """;

    /// <summary>
    /// Creates <c>schema_info</c> when it is missing, then the inbox table, its index, and the format 7 stamp.
    /// A second call with format 7 creates a missing <c>processed_at</c> index and leaves the rows.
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
        var schemaInfo = SqlIdentifier.Qualify(schema, SchemaInfoTableName);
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
                throw new IncompatibleInboxSchemaException(qualified, reported, FormatText());
            }

            var layout = new List<string>();
            await AddLayoutProblemsAsync(connection, transaction, qualified, layout, cancellationToken).ConfigureAwait(false);
            if (layout.Count > 0)
                throw new IncompatibleInboxSchemaException(qualified, FormatText(), FormatText(), layoutMismatch: true);
        }
        else if (found is not null && found != CurrentFormat)
        {
            throw new IncompatibleInboxSchemaException(
                qualified,
                found.Value.ToString(CultureInfo.InvariantCulture),
                FormatText());
        }
        else
        {
            await ExecuteAsync(connection, transaction, CreateTableSql(table, qualified), cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, transaction, StampSql(schemaInfo), cancellationToken).ConfigureAwait(false);
            var stamped = await ReadFormatAsync(connection, transaction, schemaInfo, cancellationToken).ConfigureAwait(false);
            if (stamped != CurrentFormat)
            {
                throw new IncompatibleInboxSchemaException(
                    qualified,
                    stamped?.ToString(CultureInfo.InvariantCulture),
                    FormatText());
            }
        }

        await ExecuteAsync(connection, transaction, IndexSql(qualified, table), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads the inbox stamp and the objects this version writes.
    /// Does not create or change objects. Uses the caller's connection.
    /// </summary>
    internal static async Task<InboxSchemaCheck> CheckAsync(
        SqlConnection connection,
        string schema,
        string table,
        CancellationToken cancellationToken)
    {
        var qualified = SqlIdentifier.Qualify(schema, table);
        var schemaInfo = SqlIdentifier.Qualify(schema, SchemaInfoTableName);
        var problems = new List<string>();
        var tableExists = await SqlSchemaProbe.ExistsAsync(connection, schema, table, "U", cancellationToken).ConfigureAwait(false);
        if (!tableExists)
            problems.Add(table);
        var schemaInfoExists = await SqlSchemaProbe.ExistsAsync(
            connection, schema, SchemaInfoTableName, "U", cancellationToken).ConfigureAwait(false);
        if (!schemaInfoExists)
            problems.Add(SchemaInfoTableName);

        await SqlSchemaProbe.AddMissingIndexAsync(
            connection, schema, table, ProcessedAtIndex(table), problems, cancellationToken).ConfigureAwait(false);

        int? found = null;
        if (schemaInfoExists)
            found = await ReadFormatAsync(connection, transaction: null, schemaInfo, cancellationToken).ConfigureAwait(false);

        string? reported = found?.ToString(CultureInfo.InvariantCulture);
        if (tableExists && found is null)
            reported = await ReadLegacyFormatAsync(connection, transaction: null, qualified, cancellationToken).ConfigureAwait(false);

        if (tableExists && found != CurrentFormat)
            problems.Add(RecreateText(reported));

        if (tableExists && found == CurrentFormat)
            await AddLayoutProblemsAsync(connection, transaction: null, qualified, problems, cancellationToken).ConfigureAwait(false);

        return new InboxSchemaCheck(reported, found == CurrentFormat, problems);
    }

    internal static string RecreateText(string? found)
        => "inbox format " + (found is null ? "none" : found) + " (recreate the inbox table)";

    internal static string FormatText()
        => CurrentFormat.ToString(CultureInfo.InvariantCulture);

    private static async Task AddLayoutProblemsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string qualified,
        List<string> problems,
        CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT
                (SELECT STRING_AGG(c.name, N',') WITHIN GROUP (ORDER BY ic.key_ordinal)
                 FROM sys.indexes i
                 JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                 WHERE i.object_id = OBJECT_ID(@table) AND i.is_primary_key = 1 AND i.type = 1 AND ic.key_ordinal > 0) AS pk,
                (SELECT COUNT(*)
                 FROM sys.indexes i
                 WHERE i.object_id = OBJECT_ID(@table)
                   AND i.is_unique = 1
                   AND i.is_primary_key = 0
                   AND i.type = 2
                   AND EXISTS (
                       SELECT 1
                       FROM sys.index_columns ic
                       JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                       WHERE ic.object_id = i.object_id
                         AND ic.index_id = i.index_id
                         AND ic.key_ordinal = 1
                         AND c.name = N'message_id')
                   AND NOT EXISTS (
                       SELECT 1
                       FROM sys.index_columns ic2
                       WHERE ic2.object_id = i.object_id AND ic2.index_id = i.index_id AND ic2.key_ordinal > 1)) AS unique_message_id
            """;
        var command = transaction is null
            ? new SqlCommand(sql, connection)
            : new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add("@table", SqlDbType.NVarChar, 776).Value = qualified;
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            problems.Add("clustered primary key is not on id");
            problems.Add("unique nonclustered index on message_id");
            return;
        }

        var pk = reader.IsDBNull(0) ? "" : reader.GetString(0);
        if (!string.Equals(pk, "id", StringComparison.Ordinal))
            problems.Add("clustered primary key is not on id");
        var unique = reader.IsDBNull(1) ? 0 : reader.GetInt32(1);
        if (unique < 1)
            problems.Add("unique nonclustered index on message_id");
    }

    private static string LockSql(string schema, string table)
    {
        var resource = "LawnDart.inbox:" + schema + ":" + table;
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
                THROW 50003, N'Could not lock the inbox schema to create its objects.', 1;
            """;
    }

    private static string SchemaInfoSql(string schemaInfo)
        => $"""
            IF OBJECT_ID(N'{SqlIdentifier.Literal(schemaInfo)}', N'U') IS NULL
            BEGIN
                {SchemaInfoTableSql(schemaInfo)}
            END
            """;

    private static string CreateTableSql(string table, string qualified)
        => $"""
            CREATE TABLE {qualified} (
                [id] BIGINT IDENTITY(1, 1) NOT NULL,
                [message_id] NVARCHAR(256) NOT NULL,
                [processed_at] DATETIMEOFFSET(7) NULL,
                [claimed_at] DATETIMEOFFSET(7) NULL,
                CONSTRAINT {SqlIdentifier.Quote(PrimaryKey(table))} PRIMARY KEY CLUSTERED ([id]),
                CONSTRAINT {SqlIdentifier.Quote(MessageIdUnique(table))} UNIQUE NONCLUSTERED ([message_id])
            );
            """;

    private static string IndexSql(string qualified, string table)
    {
        var index = ProcessedAtIndex(table);
        return $"""
            IF NOT EXISTS (
                SELECT 1 FROM sys.indexes
                WHERE name = N'{SqlIdentifier.Literal(index)}' AND object_id = OBJECT_ID(N'{SqlIdentifier.Literal(qualified)}'))
                CREATE NONCLUSTERED INDEX {SqlIdentifier.Quote(index)}
                ON {qualified} ([processed_at]);
            """;
    }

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
        command.Parameters.Add("@Table", SqlDbType.NVarChar, 776).Value = qualified;
        command.Parameters.Add("@Name", SqlDbType.NVarChar, 128).Value = LegacyPropertyName;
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

    internal readonly record struct InboxSchemaCheck(string? FoundFormat, bool StampMatches, List<string> Problems);
}
