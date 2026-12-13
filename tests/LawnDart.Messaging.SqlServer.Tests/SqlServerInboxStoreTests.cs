using System.Text;
using LawnDart;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace LawnDart.Messaging.SqlServer.Tests;

[Collection(SqlInboxCollection.Name)]
[Trait("Category", "Integration")]
public class SqlServerInboxStoreTests
{
    private readonly SqlInboxFixture _fixture;

    public SqlServerInboxStoreTests(SqlInboxFixture fixture) => _fixture = fixture;

    [Fact]
    public async Task Fresh_initialize_creates_format_7_and_a_second_call_keeps_rows()
    {
        var schema = NewSchema();
        var store = CreateStore(schema, "inbox");
        await store.InitializeSchemaAsync();

        Assert.Equal("id", await ScalarStringAsync(ClusteredPrimaryKeySql(), store.QualifiedTableName));
        Assert.Equal(1, await ScalarIntAsync(UniqueMessageIdSql(), store.QualifiedTableName));
        Assert.Equal(1, await IndexCountAsync(store.QualifiedTableName, SqlServerInboxSchema.ProcessedAtIndex("inbox")));
        Assert.Equal(7, await ScalarIntAsync(
            $"SELECT [format] FROM {store.QualifiedSchemaInfo} WHERE [component] = N'inbox'"));
        Assert.Equal(0, await ScalarIntAsync(
            $"SELECT [partition_count] FROM {store.QualifiedSchemaInfo} WHERE [component] = N'inbox'"));
        Assert.False(await ScalarBoolAsync(
            $"SELECT [partitioning] FROM {store.QualifiedSchemaInfo} WHERE [component] = N'inbox'"));
        Assert.True(await ScalarIsNullAsync(
            $"SELECT [partition_size] FROM {store.QualifiedSchemaInfo} WHERE [component] = N'inbox'"));
        Assert.Equal(0, await ExtendedPropertyCountAsync(store.QualifiedTableName));
        Assert.Equal("nvarchar", await ColumnTypeAsync(store.QualifiedTableName, "message_id"));
        Assert.Equal(512, await ColumnMaxLengthAsync(store.QualifiedTableName, "message_id"));
        var collation = await ScalarStringAsync(
            "SELECT CONVERT(nvarchar(128), DATABASEPROPERTYEX(DB_NAME(), 'Collation'))");
        Assert.Equal(collation, await ColumnCollationAsync(store.QualifiedTableName, "message_id"));
        Assert.Equal(7, await ColumnScaleAsync(store.QualifiedTableName, "processed_at"));
        Assert.Equal(7, await ColumnScaleAsync(store.QualifiedTableName, "claimed_at"));
        Assert.Equal(1, await ColumnIdentityAsync(store.QualifiedTableName, "id"));

        await store.MarkProcessedAsync("kept", DateTimeOffset.UtcNow);
        await store.InitializeSchemaAsync();
        Assert.True(await store.IsProcessedAsync("kept"));
        Assert.Equal(1, await CountRowsAsync(store.QualifiedTableName));
        Assert.Equal(1, await ScalarIntAsync(
            $"SELECT COUNT(*) FROM {store.QualifiedSchemaInfo} WHERE [component] = N'inbox'"));
        Assert.True((await store.VerifySchemaAsync()).Matches);
    }

    [Theory]
    [InlineData("2")]
    [InlineData("1")]
    public async Task Extended_property_stamp_is_refused_and_keeps_rows(string format)
    {
        var schema = NewSchema();
        var table = "inbox";
        await CreateLegacyTableAsync(schema, table, format, includeClaimedAt: format == "2");
        var store = CreateStore(schema, table);
        var before = await CatalogAsync(schema);

        var ex = await Assert.ThrowsAsync<IncompatibleInboxSchemaException>(() => store.InitializeSchemaAsync());

        Assert.Equal(format, ex.FoundFormat);
        Assert.Equal("7", ex.RequiredFormat);
        Assert.Contains($"found '{format}'", ex.Message, StringComparison.Ordinal);
        Assert.Contains("Recreate the inbox table", ex.Message, StringComparison.Ordinal);
        Assert.Equal(before, await CatalogAsync(schema));
        Assert.Equal(1, await CountRowsAsync(store.QualifiedTableName));
        Assert.True(await ColumnExistsAsync(store.QualifiedTableName, "MessageId"));
        Assert.False(await ColumnExistsAsync(store.QualifiedTableName, "message_id"));
        Assert.Equal(0, await ObjectCountAsync(schema, "schema_info"));
    }

    [Fact]
    public async Task Unstamped_table_is_refused_and_left_unchanged()
    {
        var schema = NewSchema();
        var table = "inbox";
        await EnsureSchemaAsync(schema);
        await ExecuteAsync($"CREATE TABLE [{schema}].[{table}] (Id INT NOT NULL PRIMARY KEY);");
        var store = CreateStore(schema, table);
        var before = await CatalogAsync(schema);

        var ex = await Assert.ThrowsAsync<IncompatibleInboxSchemaException>(() => store.InitializeSchemaAsync());

        Assert.Null(ex.FoundFormat);
        Assert.Equal("7", ex.RequiredFormat);
        Assert.Contains("no format stamp", ex.Message, StringComparison.Ordinal);
        Assert.Contains("Recreate the inbox table", ex.Message, StringComparison.Ordinal);
        Assert.Equal(before, await CatalogAsync(schema));
        Assert.True(await ColumnExistsAsync(store.QualifiedTableName, "Id"));
        Assert.False(await ColumnExistsAsync(store.QualifiedTableName, "id"));
        Assert.False(await ColumnExistsAsync(store.QualifiedTableName, "message_id"));
    }

    [Fact]
    public async Task Format_7_stamp_with_the_old_clustered_message_id_layout_is_refused()
    {
        var schema = NewSchema();
        var table = "inbox";
        await EnsureSchemaAsync(schema);
        var qualifiedInfo = "[" + schema + "].[schema_info]";
        await ExecuteAsync(SqlServerInboxSchema.SchemaInfoTableSql(qualifiedInfo));
        await ExecuteAsync($"""
            INSERT INTO {qualifiedInfo} ([component], [format], [partition_count], [partitioning], [updated_at], [partition_size])
            VALUES (N'inbox', 7, 0, 0, SYSUTCDATETIME(), NULL);
            CREATE TABLE [{schema}].[{table}] (
                MessageId NVARCHAR(256) NOT NULL,
                ProcessedAt DATETIMEOFFSET(7) NULL,
                ClaimedAt DATETIMEOFFSET(7) NULL,
                CONSTRAINT [PK_{table}] PRIMARY KEY CLUSTERED (MessageId)
            );
            INSERT INTO [{schema}].[{table}] (MessageId, ProcessedAt) VALUES (N'kept', SYSUTCDATETIME());
            """);
        var store = CreateStore(schema, table);
        var before = await CatalogAsync(schema);
        var check = await store.VerifySchemaAsync();
        Assert.False(check.Matches);
        Assert.Equal("7", check.FoundFormat);
        Assert.Contains(check.Missing, item => item.Contains("clustered primary key is not on id", StringComparison.Ordinal));
        Assert.Equal(before, await CatalogAsync(schema));

        var ex = await Assert.ThrowsAsync<IncompatibleInboxSchemaException>(() => store.InitializeSchemaAsync());

        Assert.Equal("7", ex.FoundFormat);
        Assert.Equal("7", ex.RequiredFormat);
        Assert.Contains("found '7'", ex.Message, StringComparison.Ordinal);
        Assert.Contains("The table layout does not match format 7.", ex.Message, StringComparison.Ordinal);
        Assert.Contains("Recreate the inbox table", ex.Message, StringComparison.Ordinal);
        Assert.Equal(before, await CatalogAsync(schema));
        Assert.Equal(1, await CountRowsAsync(store.QualifiedTableName));
        Assert.True(await ColumnExistsAsync(store.QualifiedTableName, "MessageId"));
        Assert.Equal(7, await ScalarIntAsync($"SELECT [format] FROM {qualifiedInfo} WHERE [component] = N'inbox'"));
    }

    [Fact]
    public async Task Missing_table_with_another_stamp_is_refused()
    {
        var schema = NewSchema();
        await EnsureSchemaAsync(schema);
        var qualifiedInfo = "[" + schema + "].[schema_info]";
        await ExecuteAsync(SqlServerInboxSchema.SchemaInfoTableSql(qualifiedInfo));
        await ExecuteAsync($"""
            INSERT INTO {qualifiedInfo} ([component], [format], [partition_count], [partitioning], [updated_at], [partition_size])
            VALUES (N'inbox', 2, 0, 0, SYSUTCDATETIME(), NULL);
            """);
        var store = CreateStore(schema, "inbox");

        var ex = await Assert.ThrowsAsync<IncompatibleInboxSchemaException>(() => store.InitializeSchemaAsync());

        Assert.Equal("2", ex.FoundFormat);
        Assert.Equal("7", ex.RequiredFormat);
        Assert.Contains("Recreate the inbox table", ex.Message, StringComparison.Ordinal);
        Assert.Equal(0, await ObjectCountAsync(schema, "inbox"));
        Assert.Equal(2, await ScalarIntAsync($"SELECT [format] FROM {qualifiedInfo} WHERE [component] = N'inbox'"));
    }

    [Fact]
    public async Task Verify_matches_format_7_reports_a_legacy_stamp_and_a_missing_index_and_does_not_change_the_catalog()
    {
        var schema = NewSchema();
        var store = CreateStore(schema, "inbox");
        await store.InitializeSchemaAsync();
        var ready = await store.VerifySchemaAsync();
        Assert.True(ready.Matches, string.Join(", ", ready.Missing));
        Assert.Equal("7", ready.ExpectedFormat);
        Assert.Equal("7", ready.FoundFormat);

        var legacySchema = NewSchema();
        await CreateLegacyTableAsync(legacySchema, "inbox", "2", includeClaimedAt: true);
        var legacy = CreateStore(legacySchema, "inbox");
        var legacyBefore = await CatalogAsync(legacySchema);
        var legacyResult = await legacy.VerifySchemaAsync();
        Assert.False(legacyResult.Matches);
        Assert.Equal("2", legacyResult.FoundFormat);
        Assert.Contains(legacyResult.Missing, item => item.Contains("inbox format 2 (recreate the inbox table)", StringComparison.Ordinal));
        Assert.Equal(legacyBefore, await CatalogAsync(legacySchema));

        await ExecuteAsync($"DROP INDEX {store.QuotedProcessedAtIndex} ON {store.QualifiedTableName}");
        var missingBefore = await CatalogAsync(schema);
        var missing = await store.VerifySchemaAsync();
        Assert.False(missing.Matches);
        Assert.Equal("7", missing.FoundFormat);
        Assert.Contains(SqlServerInboxSchema.ProcessedAtIndex("inbox"), missing.Missing);
        Assert.Equal(missingBefore, await CatalogAsync(schema));

        await store.MarkProcessedAsync("kept", DateTimeOffset.UtcNow);
        await store.InitializeSchemaAsync();
        Assert.True((await store.VerifySchemaAsync()).Matches);
        Assert.True(await store.IsProcessedAsync("kept"));
    }

    [Fact]
    public async Task Verify_works_for_a_read_only_login()
    {
        var schema = NewSchema();
        var store = CreateStore(schema, "inbox");
        await store.InitializeSchemaAsync();
        var reader = await ReaderConnectionAsync(schema, store.QualifiedTableName);
        var read = new SqlServerInboxStore(
            Options.Create(new SqlServerInboxStoreOptions
            {
                ConnectionString = reader,
                SchemaName = schema,
                TableName = "inbox"
            }),
            Options.Create(new MessagingOptions()));
        var before = await CatalogAsync(schema);

        var result = await read.VerifySchemaAsync();

        Assert.True(result.Matches, string.Join(", ", result.Missing));
        Assert.Equal("7", result.FoundFormat);
        Assert.Equal(before, await CatalogAsync(schema));

        await using var connection = new SqlConnection(reader);
        await connection.OpenAsync();
        await using var write = new SqlCommand(
            $"INSERT INTO {store.QualifiedTableName} ([message_id]) VALUES (N'nope')",
            connection);
        await Assert.ThrowsAsync<SqlException>(() => write.ExecuteNonQueryAsync());
    }

    [Fact]
    public async Task Parallel_marks_of_one_message_id_leave_one_row()
    {
        var store = await CreateReadyStoreAsync();
        var processedAt = DateTimeOffset.UtcNow;
        var tasks = Enumerable.Range(0, 20).Select(_ => store.MarkProcessedAsync("same-id", processedAt));
        await Task.WhenAll(tasks);

        Assert.Equal(1, await CountRowsAsync(store.QualifiedTableName));
        Assert.True(await store.IsProcessedAsync("same-id"));
    }

    [Fact]
    public async Task Purge_deletes_expired_rows_across_batches_and_keeps_fresh_and_claimed_rows()
    {
        var store = await CreateReadyStoreAsync(window: TimeSpan.FromHours(1));
        var expired = DateTimeOffset.UtcNow.AddHours(-2);
        await using (var connection = new SqlConnection(_fixture.ConnectionString))
        {
            await connection.OpenAsync();
            await using var insert = new SqlCommand($"""
                WITH n AS (
                    SELECT TOP (2500) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i
                    FROM sys.all_objects a CROSS JOIN sys.all_objects b
                )
                INSERT INTO {store.QualifiedTableName} ([message_id], [processed_at])
                SELECT CONCAT(N'expired-', i), @Old FROM n
                """, connection);
            insert.Parameters.AddWithValue("@Old", expired);
            Assert.Equal(2500, await insert.ExecuteNonQueryAsync());
        }

        await store.MarkProcessedAsync("fresh", DateTimeOffset.UtcNow);
        Assert.True(await store.TryClaimAsync("claimed"));

        Assert.Equal(2500, await store.PurgeExpiredAsync());
        Assert.Equal(2, await CountRowsAsync(store.QualifiedTableName));
        Assert.Equal(1, await ScalarIntAsync(
            $"SELECT COUNT(*) FROM {store.QualifiedTableName} WHERE [message_id] = N'fresh' AND [processed_at] IS NOT NULL"));
        Assert.Equal(1, await ScalarIntAsync(
            $"SELECT COUNT(*) FROM {store.QualifiedTableName} WHERE [message_id] = N'claimed' AND [processed_at] IS NULL"));
        Assert.Equal(0, await store.PurgeExpiredAsync());
    }

    [Fact]
    public async Task Purge_skips_a_locked_row_and_deletes_it_after_the_lock_releases()
    {
        var store = await CreateReadyStoreAsync(window: TimeSpan.FromHours(1));
        var expired = DateTimeOffset.UtcNow.AddHours(-2);
        await store.MarkProcessedAsync("locked", expired);
        await store.MarkProcessedAsync("free", expired);

        await using var held = new SqlConnection(_fixture.ConnectionString);
        await held.OpenAsync();
        await using var transaction = (SqlTransaction)await held.BeginTransactionAsync();
        await using (var lockRow = new SqlCommand(
            $"""
            SELECT [processed_at], [claimed_at]
            FROM {store.QualifiedTableName} WITH (UPDLOCK, HOLDLOCK)
            WHERE [message_id] = N'locked'
            """,
            held,
            transaction))
        {
            await using var reader = await lockRow.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync());
        }

        using var cancel = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        Assert.Equal(1, await store.PurgeExpiredAsync(cancel.Token));
        Assert.Equal(1, await CountRowsAsync(store.QualifiedTableName));
        Assert.Equal("locked", await ScalarStringAsync(
            $"SELECT [message_id] FROM {store.QualifiedTableName}"));

        await transaction.CommitAsync();
        Assert.Equal(1, await store.PurgeExpiredAsync());
        Assert.Equal(0, await CountRowsAsync(store.QualifiedTableName));
    }

    [Fact]
    public async Task Inbox_and_event_store_initialize_in_either_order()
    {
        var inboxFirst = NewSchema();
        var inbox = CreateStore(inboxFirst, "inbox");
        await inbox.InitializeSchemaAsync();
        var storeAfter = new SqlServerEventStore(
            _fixture.ConnectionString,
            options: new SqlServerEventStoreOptions
            {
                SchemaName = inboxFirst,
                Tenancy = Tenancy.Single,
                PositionPartitioning = false
            });
        await storeAfter.InitializeSchemaAsync();
        Assert.True((await inbox.VerifySchemaAsync()).Matches);
        Assert.True((await storeAfter.VerifySchemaAsync()).Matches);
        Assert.Equal(7, await ScalarIntAsync(
            $"SELECT [format] FROM [{inboxFirst}].[schema_info] WHERE [component] = N'inbox'"));
        Assert.Equal(7, await ScalarIntAsync(
            $"SELECT [format] FROM [{inboxFirst}].[schema_info] WHERE [component] = N'events'"));

        var eventsFirst = NewSchema();
        var storeFirst = new SqlServerEventStore(
            _fixture.ConnectionString,
            options: new SqlServerEventStoreOptions
            {
                SchemaName = eventsFirst,
                Tenancy = Tenancy.Single,
                PositionPartitioning = false
            });
        await storeFirst.InitializeSchemaAsync();
        var inboxSecond = CreateStore(eventsFirst, "inbox");
        await inboxSecond.InitializeSchemaAsync();
        Assert.True((await inboxSecond.VerifySchemaAsync()).Matches);
        Assert.True((await storeFirst.VerifySchemaAsync()).Matches);
        Assert.Equal(7, await ScalarIntAsync(
            $"SELECT [format] FROM [{eventsFirst}].[schema_info] WHERE [component] = N'inbox'"));
    }

    [Fact]
    public async Task Schema_and_table_names_with_bracket_and_quote_initialize_mark_and_purge()
    {
        var store = new SqlServerInboxStore(
            Options.Create(new SqlServerInboxStoreOptions
            {
                ConnectionString = _fixture.ConnectionString,
                SchemaName = "a]'b",
                TableName = "In]'box"
            }),
            Options.Create(new MessagingOptions { InboxDeduplicationWindow = TimeSpan.FromHours(1) }));

        await store.InitializeSchemaAsync();
        await store.MarkProcessedAsync("odd", DateTimeOffset.UtcNow);
        await store.MarkProcessedAsync("old", DateTimeOffset.UtcNow.AddHours(-2));
        Assert.True(await store.IsProcessedAsync("odd"));
        Assert.Equal(1, await store.PurgeExpiredAsync());
        Assert.True(await store.IsProcessedAsync("odd"));
        Assert.Equal(1, await CountRowsAsync(store.QualifiedTableName));
        Assert.Equal(1, await IndexCountAsync(store.QualifiedTableName, SqlServerInboxSchema.PrimaryKey("In]'box")));
        Assert.Equal(1, await IndexCountAsync(store.QualifiedTableName, SqlServerInboxSchema.MessageIdUnique("In]'box")));
        Assert.Equal(1, await IndexCountAsync(store.QualifiedTableName, SqlServerInboxSchema.ProcessedAtIndex("In]'box")));
    }

    [Fact]
    public async Task InitializeSqlInboxStoreAsync_creates_the_registered_table()
    {
        var table = NewTable();
        var services = new ServiceCollection();
        services.AddSqlInboxStore(_fixture.ConnectionString, options => options.TableName = table);
        using var provider = services.BuildServiceProvider();

        await provider.InitializeSqlInboxStoreAsync();

        var store = provider.GetRequiredService<SqlServerInboxStore>();
        await store.MarkProcessedAsync("from-di", DateTimeOffset.UtcNow);
        Assert.True(await store.IsProcessedAsync("from-di"));
    }

    private async Task<SqlServerInboxStore> CreateReadyStoreAsync(TimeSpan? window = null)
    {
        var store = CreateStore(table: NewTable(), window: window);
        await store.InitializeSchemaAsync();
        return store;
    }

    private SqlServerInboxStore CreateStore(string? schema = null, string? table = null, TimeSpan? window = null)
    {
        table ??= NewTable();
        var options = new SqlServerInboxStoreOptions
        {
            ConnectionString = _fixture.ConnectionString,
            TableName = table
        };
        if (schema is not null)
            options.SchemaName = schema;
        return new SqlServerInboxStore(
            Options.Create(options),
            Options.Create(new MessagingOptions
            {
                InboxDeduplicationWindow = window ?? TimeSpan.FromHours(24),
                InboxClaimLease = TimeSpan.FromSeconds(30)
            }));
    }

    private async Task CreateLegacyTableAsync(string schema, string table, string format, bool includeClaimedAt)
    {
        await EnsureSchemaAsync(schema);
        var claimed = includeClaimedAt ? "ClaimedAt DATETIMEOFFSET(7) NULL," : "";
        var processedNull = includeClaimedAt ? "NULL" : "NOT NULL";
        await ExecuteAsync($"""
            CREATE TABLE [{schema}].[{table}] (
                MessageId NVARCHAR(256) NOT NULL,
                ProcessedAt DATETIMEOFFSET(7) {processedNull},
                {claimed}
                CONSTRAINT [PK_{table}] PRIMARY KEY CLUSTERED (MessageId)
            );
            EXEC sys.sp_addextendedproperty
                @name = N'{SqlServerInboxSchema.LegacyPropertyName}',
                @value = N'{format}',
                @level0type = N'SCHEMA', @level0name = N'{schema}',
                @level1type = N'TABLE', @level1name = N'{table}';
            INSERT INTO [{schema}].[{table}] (MessageId, ProcessedAt) VALUES (N'kept', SYSUTCDATETIME());
            """);
    }

    private async Task EnsureSchemaAsync(string schema)
    {
        await ExecuteAsync($"""
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = N'{schema}')
                EXEC('CREATE SCHEMA [{schema}]');
            """);
    }

    private async Task<string> ReaderConnectionAsync(string schema, string qualifiedTable)
    {
        await ExecuteAsync("""
            IF SUSER_ID(N'lawndart_inbox_reader') IS NULL
                CREATE LOGIN lawndart_inbox_reader WITH PASSWORD = N'LawnDart_Inbox1a', CHECK_POLICY = OFF;
            IF DATABASE_PRINCIPAL_ID(N'lawndart_inbox_reader') IS NULL
                CREATE USER lawndart_inbox_reader FOR LOGIN lawndart_inbox_reader;
            """);
        await ExecuteAsync($"GRANT VIEW DEFINITION ON SCHEMA::[{schema}] TO lawndart_inbox_reader;");
        await ExecuteAsync($"GRANT SELECT ON [{schema}].[schema_info] TO lawndart_inbox_reader;");
        await ExecuteAsync($"GRANT SELECT ON {qualifiedTable} TO lawndart_inbox_reader;");
        var builder = new SqlConnectionStringBuilder(_fixture.ConnectionString)
        {
            UserID = "lawndart_inbox_reader",
            Password = "LawnDart_Inbox1a",
            IntegratedSecurity = false
        };
        return builder.ConnectionString;
    }

    private static string NewSchema() => "ibx" + Guid.NewGuid().ToString("N")[..8];

    private static string NewTable() => "In" + Guid.NewGuid().ToString("N");

    private static string ClusteredPrimaryKeySql()
        => """
            SELECT c.name
            FROM sys.indexes i
            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal = 1
            JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            WHERE i.object_id = OBJECT_ID(@table) AND i.is_primary_key = 1 AND i.type = 1
            """;

    private static string UniqueMessageIdSql()
        => """
            SELECT COUNT(*)
            FROM sys.indexes i
            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal = 1
            JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            WHERE i.object_id = OBJECT_ID(@table)
              AND i.is_unique = 1 AND i.is_primary_key = 0 AND i.type = 2 AND c.name = N'message_id'
            """;

    private async Task<int> CountRowsAsync(string qualified)
        => await ScalarIntAsync($"SELECT COUNT(*) FROM {qualified}");

    private async Task<int> IndexCountAsync(string qualified, string indexName)
    {
        await using var connection = new SqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(
            "SELECT COUNT(*) FROM sys.indexes WHERE object_id = OBJECT_ID(@table) AND name = @name",
            connection);
        command.Parameters.AddWithValue("@table", qualified);
        command.Parameters.AddWithValue("@name", indexName);
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private async Task<int> ExtendedPropertyCountAsync(string qualified)
    {
        await using var connection = new SqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.extended_properties
            WHERE major_id = OBJECT_ID(@table) AND name = @name AND minor_id = 0 AND class = 1
            """,
            connection);
        command.Parameters.AddWithValue("@table", qualified);
        command.Parameters.AddWithValue("@name", SqlServerInboxSchema.LegacyPropertyName);
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private async Task<bool> ColumnExistsAsync(string qualified, string column)
        => await ScalarIntAsync(
            """
            SELECT COUNT(*)
            FROM sys.columns
            WHERE object_id = OBJECT_ID(@table)
              AND name COLLATE Latin1_General_100_BIN2 = @column
            """,
            qualified,
            column) == 1;

    private async Task<string> ColumnTypeAsync(string qualified, string column)
        => await ScalarStringAsync(
            """
            SELECT ty.name
            FROM sys.columns c
            JOIN sys.types ty ON ty.user_type_id = c.user_type_id
            WHERE c.object_id = OBJECT_ID(@table) AND c.name = @column
            """,
            qualified,
            column);

    private async Task<int> ColumnMaxLengthAsync(string qualified, string column)
        => await ScalarIntAsync(
            "SELECT c.max_length FROM sys.columns c WHERE c.object_id = OBJECT_ID(@table) AND c.name = @column",
            qualified,
            column);

    private async Task<string?> ColumnCollationAsync(string qualified, string column)
        => await ScalarStringAsync(
            "SELECT c.collation_name FROM sys.columns c WHERE c.object_id = OBJECT_ID(@table) AND c.name = @column",
            qualified,
            column);

    private async Task<int> ColumnScaleAsync(string qualified, string column)
        => await ScalarIntAsync(
            "SELECT c.scale FROM sys.columns c WHERE c.object_id = OBJECT_ID(@table) AND c.name = @column",
            qualified,
            column);

    private async Task<int> ColumnIdentityAsync(string qualified, string column)
        => await ScalarIntAsync(
            "SELECT CONVERT(int, c.is_identity) FROM sys.columns c WHERE c.object_id = OBJECT_ID(@table) AND c.name = @column",
            qualified,
            column);

    private async Task<int> ObjectCountAsync(string schema, string name)
    {
        await using var connection = new SqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.objects o
            JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE s.name = @schema AND o.name = @name
            """,
            connection);
        command.Parameters.AddWithValue("@schema", schema);
        command.Parameters.AddWithValue("@name", name);
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private async Task<string> CatalogAsync(string schema)
    {
        await using var connection = new SqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        var builder = new StringBuilder();
        await AppendCatalogAsync(connection, builder, """
            SELECT CONVERT(nvarchar(20), RTRIM(o.type)) + N' ' + o.name COLLATE DATABASE_DEFAULT
                + N' ' + CONVERT(nvarchar(23), o.modify_date, 121)
            FROM sys.objects o
            INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE s.name = @schema
            ORDER BY o.type, o.name
            """, schema);
        await AppendCatalogAsync(connection, builder, """
            SELECT o.name COLLATE DATABASE_DEFAULT + N' ' + i.name COLLATE DATABASE_DEFAULT
            FROM sys.indexes i
            INNER JOIN sys.objects o ON o.object_id = i.object_id
            INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE s.name = @schema AND i.name IS NOT NULL
            ORDER BY o.name, i.name
            """, schema);
        await AppendCatalogAsync(connection, builder, """
            SELECT o.name COLLATE DATABASE_DEFAULT + N' ' + ep.name COLLATE DATABASE_DEFAULT
                + N' ' + CONVERT(nvarchar(200), ep.value)
            FROM sys.extended_properties ep
            INNER JOIN sys.objects o ON o.object_id = ep.major_id
            INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE s.name = @schema AND ep.minor_id = 0 AND ep.class = 1
            ORDER BY o.name, ep.name
            """, schema);
        return builder.ToString();
    }

    private static async Task AppendCatalogAsync(SqlConnection connection, StringBuilder builder, string sql, string schema)
    {
        await using var command = new SqlCommand(sql, connection);
        command.Parameters.AddWithValue("@schema", schema);
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            builder.Append(reader.GetString(0));
            builder.Append('\n');
        }
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var connection = new SqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private async Task<int> ScalarIntAsync(string sql, string? qualified = null, string? column = null)
        => Convert.ToInt32(await ScalarAsync(sql, qualified, column));

    private async Task<string> ScalarStringAsync(string sql, string? qualified = null, string? column = null)
        => (string)(await ScalarAsync(sql, qualified, column))!;

    private async Task<bool> ScalarBoolAsync(string sql)
        => (bool)(await ScalarAsync(sql))!;

    private async Task<bool> ScalarIsNullAsync(string sql)
    {
        var value = await ScalarAsync(sql);
        return value is null or DBNull;
    }

    private async Task<object?> ScalarAsync(string sql, string? qualified = null, string? column = null)
    {
        await using var connection = new SqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        if (qualified is not null)
            command.Parameters.AddWithValue("@table", qualified);
        if (column is not null)
            command.Parameters.AddWithValue("@column", column);
        return await command.ExecuteScalarAsync();
    }
}
