using System.Text;
using LawnDart;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventSourcing.SqlServer.Outbox;
using LawnDart.EventSourcing.SqlServer.Snapshots;
using LawnDart.Messaging;
using LawnDart.Messaging.SqlServer;
using LawnDart.Projections;
using LawnDart.Projections.Lightweight.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Testcontainers.MsSql;

namespace LawnDart.Backends.Contract.Tests;

[Trait("Category", "Integration")]
[Collection("SchemaCheck")]
public sealed class SqlServerSchemaCheckTests(SqlServerSchemaCheckFixture fixture)
    : IClassFixture<SqlServerSchemaCheckFixture>
{
    [Fact]
    public async Task VerifySchemaAsync_MatchesAfterSetup()
    {
        var bundle = await fixture.CreateAsync("chk_match");

        AssertMatch(await bundle.Store.VerifySchemaAsync(), SqlServerEventStore.CurrentSchemaFormat);
        AssertMatch(await bundle.Outbox.VerifySchemaAsync(), "7");
        AssertMatch(await bundle.Snapshots.VerifySchemaAsync(), null);
        AssertMatch(await bundle.Views.VerifySchemaAsync(), "7");
        AssertMatch(await bundle.Checkpoints.VerifySchemaAsync(), "7");
        AssertMatch(await bundle.Inbox.VerifySchemaAsync(), "7");

        var services = new ServiceCollection();
        services.AddSqlProjectionStores("default", fixture.AdminConnectionString, bundle.Schema);
        services.AddSqlInboxStore(fixture.AdminConnectionString, options => options.SchemaName = bundle.Schema);
        await using var provider = services.BuildServiceProvider();
        AssertMatch(await provider.VerifySqlProjectionStoresAsync("default"), "7");
        AssertMatch(await provider.VerifySqlInboxStoreAsync(), "7");
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesWhenATableIsMissing()
    {
        var bundle = await fixture.CreateAsync("chk_miss");
        await fixture.ExecuteAsync($"DROP TABLE {Qualify(bundle.Schema, "event_tags")}");

        var result = await bundle.Store.VerifySchemaAsync();

        Assert.False(result.Matches);
        Assert.Equal(SqlServerEventStore.CurrentSchemaFormat, result.ExpectedFormat);
        Assert.Equal(SqlServerEventStore.CurrentSchemaFormat, result.FoundFormat);
        Assert.Contains("event_tags", result.Missing);
        Assert.Throws<SchemaMismatchException>(result.ThrowIfMismatch);
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesWhenAKeyIndexOrColumnIsMissing()
    {
        var bundle = await fixture.CreateAsync("chk_idx");
        var events = Qualify(bundle.Schema, "events");
        var streams = Qualify(bundle.Schema, "streams");
        var streamTags = Qualify(bundle.Schema, "stream_tags");
        await fixture.ExecuteAsync($"""
            DROP INDEX [ix_events_stream] ON {events};
            DROP INDEX [ix_events_type] ON {events};
            ALTER TABLE {events} DROP CONSTRAINT [pk_events];
            DROP INDEX [ix_streams_stream_id] ON {streams};
            DROP INDEX [ix_streams_aggregate_type] ON {streams};
            DROP INDEX [ix_stream_tags_stream] ON {streamTags};
            """);

        var result = await bundle.Store.VerifySchemaAsync();

        Assert.False(result.Matches);
        Assert.Contains("pk_events", result.Missing);
        Assert.Contains("ix_events_stream", result.Missing);
        Assert.Contains("ix_events_type", result.Missing);
        Assert.Contains("ix_streams_stream_id", result.Missing);
        Assert.Contains("ix_streams_aggregate_type", result.Missing);
        Assert.Contains("ix_stream_tags_stream", result.Missing);
    }

    [Fact]
    public async Task VerifySchemaAsync_ThrowsWhenTheLoginCannotReadTheSchemaDefinition()
    {
        var bundle = await fixture.CreateAsync("chk_perm");
        await fixture.ExecuteAsync("""
            IF SUSER_ID(N'lawndart_schema_none') IS NULL
                CREATE LOGIN lawndart_schema_none WITH PASSWORD = N'LawnDart_None1a', CHECK_POLICY = OFF;
            IF DATABASE_PRINCIPAL_ID(N'lawndart_schema_none') IS NULL
                CREATE USER lawndart_schema_none FOR LOGIN lawndart_schema_none;
            IF SUSER_ID(N'lawndart_schema_select') IS NULL
                CREATE LOGIN lawndart_schema_select WITH PASSWORD = N'LawnDart_Select1a', CHECK_POLICY = OFF;
            IF DATABASE_PRINCIPAL_ID(N'lawndart_schema_select') IS NULL
                CREATE USER lawndart_schema_select FOR LOGIN lawndart_schema_select;
            ALTER ROLE db_datareader ADD MEMBER lawndart_schema_select;
            """);

        var none = fixture.Open(fixture.ConnectionFor("lawndart_schema_none", "LawnDart_None1a"), bundle.Schema);
        var select = fixture.Open(fixture.ConnectionFor("lawndart_schema_select", "LawnDart_Select1a"), bundle.Schema);

        var noneError = await Assert.ThrowsAsync<InvalidOperationException>(() => none.Store.VerifySchemaAsync());
        var selectError = await Assert.ThrowsAsync<InvalidOperationException>(() => select.Store.VerifySchemaAsync());

        Assert.Contains("lacks permission to read the schema definition", noneError.Message, StringComparison.Ordinal);
        Assert.Contains("lacks permission to read the schema definition", selectError.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("event_position", selectError.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task VerifySchemaAsync_SaysWhenTheSchemaDoesNotExist()
    {
        var store = fixture.Open(fixture.AdminConnectionString, "chk_absent");

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => store.Store.VerifySchemaAsync());

        Assert.Contains("Schema 'chk_absent' does not exist, or the login cannot read its definition.", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task VerifySchemaAsync_RefusesAnEarlierFormat7Layout()
    {
        var bundle = await fixture.CreateAsync("chk_7b");
        await fixture.ExecuteAsync($"DROP PROCEDURE {Qualify(bundle.Schema, SqlServerEventStore.EnsurePartitionsProcedureName)}");
        await fixture.ExecuteAsync($"""
            ALTER INDEX ALL ON {Qualify(bundle.Schema, "events")} REBUILD WITH (DATA_COMPRESSION = NONE);
            ALTER INDEX ALL ON {Qualify(bundle.Schema, "event_tags")} REBUILD WITH (DATA_COMPRESSION = NONE);
            ALTER INDEX ALL ON {Qualify(bundle.Schema, "stream_tags")} REBUILD WITH (DATA_COMPRESSION = NONE);
            UPDATE {Qualify(bundle.Schema, "schema_info")}
            SET [partitioning] = 0, [partition_size] = NULL
            WHERE [component] = N'events';
            """);

        var result = await bundle.Store.VerifySchemaAsync();
        Assert.False(result.Matches);
        Assert.Contains(result.Missing, item => item.Contains("recreate the database", StringComparison.Ordinal));

        var again = fixture.Open(fixture.AdminConnectionString, bundle.Schema);
        var error = await Assert.ThrowsAsync<IncompatibleEventStoreSchemaException>(() => again.Store.InitializeSchemaAsync());
        Assert.Contains("earlier table layout", error.Message, StringComparison.Ordinal);
        Assert.Contains("recreate", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesOnAnOlderStamp()
    {
        var bundle = await fixture.CreateAsync("chk_stamp");
        await fixture.ExecuteAsync($"""
            UPDATE {Qualify(bundle.Schema, "schema_info")} SET [format] = 6 WHERE [component] = N'events';
            UPDATE {Qualify(bundle.Schema, "schema_info")} SET [format] = 1 WHERE [component] = N'outbox';
            UPDATE {Qualify(bundle.Schema, "schema_info")} SET [format] = 1 WHERE [component] = N'inbox';
            """);

        var events = await bundle.Store.VerifySchemaAsync();
        var outbox = await bundle.Outbox.VerifySchemaAsync();
        var inbox = await bundle.Inbox.VerifySchemaAsync();

        Assert.False(events.Matches);
        Assert.Equal(SqlServerEventStore.CurrentSchemaFormat, events.ExpectedFormat);
        Assert.Equal("6", events.FoundFormat);
        Assert.False(outbox.Matches);
        Assert.Equal("7", outbox.ExpectedFormat);
        Assert.Equal("1", outbox.FoundFormat);
        Assert.Contains(outbox.Missing, item => item.Contains("recreate the outbox table", StringComparison.Ordinal));
        Assert.False(inbox.Matches);
        Assert.Equal("7", inbox.ExpectedFormat);
        Assert.Equal("1", inbox.FoundFormat);
        Assert.Contains(inbox.Missing, item => item.Contains("recreate the inbox table", StringComparison.Ordinal));
    }

    [Fact]
    public async Task VerifySchemaAsync_DoesNotChangeTheCatalog()
    {
        var bundle = await fixture.CreateAsync("chk_still");
        var before = await fixture.CatalogAsync(bundle.Schema);

        await bundle.Store.VerifySchemaAsync();
        await bundle.Outbox.VerifySchemaAsync();
        await bundle.Snapshots.VerifySchemaAsync();
        await bundle.Views.VerifySchemaAsync();
        await bundle.Checkpoints.VerifySchemaAsync();
        await bundle.Inbox.VerifySchemaAsync();

        var after = await fixture.CatalogAsync(bundle.Schema);
        Assert.Equal(before, after);
    }

    [Fact]
    public async Task VerifySchemaAsync_WorksForAReadOnlyLogin()
    {
        var bundle = await fixture.CreateAsync("chk_read");
        var reader = await fixture.ReaderConnectionAsync(bundle.Schema);
        var read = fixture.Open(reader, bundle.Schema);
        var before = await fixture.CatalogAsync(bundle.Schema);

        AssertMatch(await read.Store.VerifySchemaAsync(), SqlServerEventStore.CurrentSchemaFormat);
        AssertMatch(await read.Outbox.VerifySchemaAsync(), "7");
        AssertMatch(await read.Snapshots.VerifySchemaAsync(), null);
        AssertMatch(await read.Views.VerifySchemaAsync(), "7");
        AssertMatch(await read.Checkpoints.VerifySchemaAsync(), "7");
        AssertMatch(await read.Inbox.VerifySchemaAsync(), "7");

        var after = await fixture.CatalogAsync(bundle.Schema);
        Assert.Equal(before, after);

        await using var connection = new SqlConnection(reader);
        await connection.OpenAsync();
        await using var write = new SqlCommand(
            $"UPDATE {Qualify(bundle.Schema, "events")} SET [global_position] = [global_position]",
            connection);
        await Assert.ThrowsAsync<SqlException>(() => write.ExecuteNonQueryAsync());
    }

    [Fact]
    public async Task ProjectionVerify_ReportsAMissingLeaderEpoch()
    {
        var bundle = await fixture.CreateAsync("chk_epoch");
        var table = Qualify(bundle.Schema, "projection_checkpoints");
        await fixture.ExecuteAsync($"""
            ALTER TABLE {table} DROP CONSTRAINT [df_projection_checkpoints_leader_epoch];
            ALTER TABLE {table} DROP COLUMN [leader_epoch];
            """);

        var result = await bundle.Checkpoints.VerifySchemaAsync();

        Assert.False(result.Matches);
        Assert.Equal("7", result.ExpectedFormat);
        Assert.Equal("7", result.FoundFormat);
        Assert.Contains("leader_epoch", result.Missing);

        var again = fixture.Open(fixture.AdminConnectionString, bundle.Schema);
        var error = await Assert.ThrowsAsync<IncompatibleProjectionSchemaException>(() => again.Views.InitializeSchemaAsync());
        Assert.Contains("layout does not match format 7", error.Message, StringComparison.Ordinal);
        Assert.Contains("Recreate the projection tables", error.Message, StringComparison.Ordinal);
        Assert.Contains("Views rebuild from the event log", error.Message, StringComparison.Ordinal);
        Assert.Equal("7", error.FoundFormat);
        Assert.Equal("7", error.RequiredFormat);
        Assert.False(await ColumnExistsAsync(bundle.Schema, "projection_checkpoints", "leader_epoch"));
    }

    [Fact]
    public async Task ProjectionVerify_ReportsAMissingProjectionsStamp()
    {
        var bundle = await fixture.CreateAsync("chk_pstamp");
        await fixture.ExecuteAsync($"""
            DELETE FROM {Qualify(bundle.Schema, "schema_info")} WHERE [component] = N'projections';
            """);

        var result = await bundle.Views.VerifySchemaAsync();

        Assert.False(result.Matches);
        Assert.Equal("7", result.ExpectedFormat);
        Assert.Null(result.FoundFormat);
        Assert.Contains(result.Missing, item => item.Contains("projections format none", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ProjectionInitialize_RefusesANon7StampAndLeavesTheDatabase()
    {
        var bundle = await fixture.CreateAsync("chk_p6");
        var views = Qualify(bundle.Schema, "projection_views");
        await fixture.ExecuteAsync($"""
            INSERT INTO {views} (projection_type, instance_id, view_data, [checkpoint], last_updated)
            VALUES (N'Cart:v1', N'a', N'kept', 4, SYSUTCDATETIME());
            UPDATE {Qualify(bundle.Schema, "schema_info")} SET [format] = 6 WHERE [component] = N'projections';
            """);

        var error = await Assert.ThrowsAsync<IncompatibleProjectionSchemaException>(() => bundle.Checkpoints.InitializeSchemaAsync());

        Assert.Equal("6", error.FoundFormat);
        Assert.Equal("7", error.RequiredFormat);
        Assert.Contains("Recreate the projection tables", error.Message, StringComparison.Ordinal);
        Assert.Contains("Views rebuild from the event log", error.Message, StringComparison.Ordinal);
        Assert.Equal(6, await ScalarAsync<int>($"SELECT [format] FROM {Qualify(bundle.Schema, "schema_info")} WHERE [component] = N'projections'"));
        Assert.Equal("kept", await ScalarAsync<string>($"SELECT view_data FROM {views} WHERE instance_id = N'a'"));
    }

    [Fact]
    public async Task ProjectionInitialize_RefusesLegacyPascalCaseTablesAndLeavesThem()
    {
        const string schema = "chk_legacy";
        await fixture.ExecuteAsync($"""
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = N'{schema}')
                EXEC('CREATE SCHEMA [{schema}] AUTHORIZATION dbo');
            CREATE TABLE [{schema}].[ProjectionViews] (
                [ProjectionType] NVARCHAR(200) NOT NULL,
                [InstanceId] NVARCHAR(500) NOT NULL,
                [ViewData] NVARCHAR(MAX) NOT NULL,
                [Checkpoint] BIGINT NOT NULL,
                [LastUpdated] DATETIME2 NOT NULL,
                CONSTRAINT [PK_ProjectionViews] PRIMARY KEY ([ProjectionType], [InstanceId])
            );
            CREATE TABLE [{schema}].[ProjectionCheckpoints] (
                [ProjectionType] NVARCHAR(200) NOT NULL,
                [NodeId] INT NOT NULL,
                [LastSequencePosition] BIGINT NOT NULL,
                [LastUpdated] DATETIME2 NOT NULL,
                [TotalEventsProcessed] BIGINT NOT NULL DEFAULT 0,
                CONSTRAINT [PK_ProjectionCheckpoints] PRIMARY KEY ([ProjectionType], [NodeId])
            );
            INSERT INTO [{schema}].[ProjectionViews] (ProjectionType, InstanceId, ViewData, [Checkpoint], LastUpdated)
            VALUES (N'Cart:v1', N'a', N'kept', 1, SYSUTCDATETIME());
            """);
        var views = new SqlViewStore(fixture.AdminConnectionString, schemaName: schema);

        var error = await Assert.ThrowsAsync<IncompatibleProjectionSchemaException>(() => views.InitializeSchemaAsync());

        Assert.Null(error.FoundFormat);
        Assert.Equal("7", error.RequiredFormat);
        Assert.Contains("Recreate the projection tables", error.Message, StringComparison.Ordinal);
        Assert.Equal(1, await ScalarAsync<int>($"SELECT COUNT(*) FROM [{schema}].[ProjectionViews]"));
        Assert.Equal("kept", await ScalarAsync<string>($"SELECT ViewData FROM [{schema}].[ProjectionViews]"));
        Assert.False(await BinaryTableExistsAsync(schema, "projection_views"));
        Assert.False(await BinaryTableExistsAsync(schema, "projection_checkpoints"));
        var stampTable = await ScalarAsync<int>(
            $"SELECT CASE WHEN OBJECT_ID(N'[{schema}].[schema_info]', N'U') IS NULL THEN 0 ELSE 1 END");
        if (stampTable == 1)
        {
            Assert.Equal(0, await ScalarAsync<int>(
                $"SELECT COUNT(*) FROM [{schema}].[schema_info] WHERE [component] = N'projections'"));
        }
    }

    [Fact]
    public async Task ProjectionInitialize_EitherStoreCallCreatesBothTables()
    {
        var viewsOnly = new SqlViewStore(fixture.AdminConnectionString, schemaName: "chk_views_only");
        await viewsOnly.InitializeSchemaAsync();
        AssertMatch(await viewsOnly.VerifySchemaAsync(), "7");
        Assert.True(await BinaryTableExistsAsync("chk_views_only", "projection_views"));
        Assert.True(await BinaryTableExistsAsync("chk_views_only", "projection_checkpoints"));

        var views = new SqlViewStore(fixture.AdminConnectionString, schemaName: "chk_ckpt_only");
        var checkpointsOnly = new SqlCheckpointStore(fixture.AdminConnectionString, views, schemaName: "chk_ckpt_only");
        await checkpointsOnly.InitializeSchemaAsync();
        AssertMatch(await checkpointsOnly.VerifySchemaAsync(), "7");
        Assert.True(await BinaryTableExistsAsync("chk_ckpt_only", "projection_views"));
        Assert.True(await BinaryTableExistsAsync("chk_ckpt_only", "projection_checkpoints"));
    }

    [Fact]
    public async Task ProjectionInitialize_Again_KeepsRows()
    {
        var bundle = await fixture.CreateAsync("chk_keep");
        var views = Qualify(bundle.Schema, "projection_views");
        var checkpoints = Qualify(bundle.Schema, "projection_checkpoints");
        await fixture.ExecuteAsync($"""
            INSERT INTO {views} (projection_type, instance_id, view_data, [checkpoint], last_updated)
            VALUES (N'Cart:v1', N'a', N'kept', 3, SYSUTCDATETIME());
            INSERT INTO {checkpoints} (projection_type, node_id, last_position, last_updated, total_events, leader_epoch)
            VALUES (N'Cart:v1', 0, 3, SYSUTCDATETIME(), 3, 2);
            """);

        await bundle.Views.InitializeSchemaAsync();
        await bundle.Checkpoints.InitializeSchemaAsync();

        Assert.Equal("kept", await ScalarAsync<string>($"SELECT view_data FROM {views} WHERE instance_id = N'a'"));
        Assert.Equal(3L, await ScalarAsync<long>($"SELECT last_position FROM {checkpoints} WHERE node_id = 0"));
        Assert.Equal(2L, await ScalarAsync<long>($"SELECT leader_epoch FROM {checkpoints} WHERE node_id = 0"));
    }

    [Fact]
    public async Task AtomicFlush_ManyViews_CommitsRowsAndCheckpointTogether()
    {
        var bundle = await fixture.CreateAsync("chk_many");
        var rows = new List<(string InstanceId, string ViewData, long Checkpoint)>(600);
        for (var i = 0; i < 600; i++)
            rows.Add(($"id-{i:D4}", "row-" + i.ToString(), i));

        await bundle.Checkpoints.SaveViewsAndCheckpointAsync(
            "Many:v1",
            rows,
            new ProjectionCheckpoint
            {
                ProjectionType = "Many:v1",
                NodeId = 0,
                LastSequencePosition = 600,
                LastUpdated = DateTime.UtcNow,
                TotalEventsProcessed = 600
            });

        var table = Qualify(bundle.Schema, "projection_views");
        Assert.Equal(600, await ScalarAsync<int>($"SELECT COUNT(*) FROM {table} WHERE projection_type = N'Many:v1'"));
        Assert.Equal("row-0", await ScalarAsync<string>($"SELECT view_data FROM {table} WHERE projection_type = N'Many:v1' AND instance_id = N'id-0000'"));
        Assert.Equal("row-599", await ScalarAsync<string>($"SELECT view_data FROM {table} WHERE projection_type = N'Many:v1' AND instance_id = N'id-0599'"));
        var stored = await bundle.Checkpoints.GetCheckpointAsync("Many:v1", 0);
        Assert.NotNull(stored);
        Assert.Equal(600, stored!.LastSequencePosition);
        Assert.Equal(600, stored.TotalEventsProcessed);
    }

    [Fact]
    public async Task ProjectionInitialize_RefusesACaseVariantTableNameAndLeavesIt()
    {
        const string schema = "chk_case";
        await fixture.ExecuteAsync($"""
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = N'{schema}')
                EXEC('CREATE SCHEMA [{schema}] AUTHORIZATION dbo');
            CREATE TABLE [{schema}].[PROJECTION_VIEWS] (
                [projection_type] NVARCHAR(200) NOT NULL,
                [instance_id] NVARCHAR(500) NOT NULL,
                [view_data] NVARCHAR(MAX) NOT NULL,
                [checkpoint] BIGINT NOT NULL,
                [last_updated] DATETIME2 NOT NULL
            );
            INSERT INTO [{schema}].[PROJECTION_VIEWS] (projection_type, instance_id, view_data, [checkpoint], last_updated)
            VALUES (N'Cart:v1', N'a', N'kept', 1, SYSUTCDATETIME());
            """);
        var views = new SqlViewStore(fixture.AdminConnectionString, schemaName: schema);

        var error = await Assert.ThrowsAsync<IncompatibleProjectionSchemaException>(() => views.InitializeSchemaAsync());

        Assert.Null(error.FoundFormat);
        Assert.Equal("7", error.RequiredFormat);
        Assert.Contains("Recreate the projection tables", error.Message, StringComparison.Ordinal);
        Assert.Equal("kept", await ScalarAsync<string>($"SELECT view_data FROM [{schema}].[PROJECTION_VIEWS] WHERE instance_id = N'a'"));
        Assert.True(await BinaryTableExistsAsync(schema, "PROJECTION_VIEWS"));
        Assert.False(await BinaryTableExistsAsync(schema, "projection_views"));
        Assert.False(await BinaryTableExistsAsync(schema, "projection_checkpoints"));
    }

    [Fact]
    public async Task ProjectionSchema_DefaultsToLawndart_NamedContext_OrExplicitDbo()
    {
        var services = new ServiceCollection();
        services.AddSqlProjectionStores("default", fixture.AdminConnectionString);
        services.AddSqlProjectionStores("ordering", fixture.AdminConnectionString);
        services.AddSqlProjectionStores("catalog", fixture.AdminConnectionString, schemaName: "dbo");
        await using var provider = services.BuildServiceProvider();

        Assert.Equal("lawndart", provider.GetRequiredKeyedService<SqlProjectionStoreOptions>("default").SchemaName);
        Assert.Equal("ordering", provider.GetRequiredKeyedService<SqlProjectionStoreOptions>("ordering").SchemaName);
        Assert.Equal("dbo", provider.GetRequiredKeyedService<SqlProjectionStoreOptions>("catalog").SchemaName);

        await provider.InitializeSqlProjectionStoresAsync("default");
        await provider.InitializeSqlProjectionStoresAsync("ordering");
        await provider.InitializeSqlProjectionStoresAsync("catalog");

        Assert.True(await BinaryTableExistsAsync("lawndart", "projection_views"));
        Assert.True(await BinaryTableExistsAsync("ordering", "projection_checkpoints"));
        Assert.True(await BinaryTableExistsAsync("dbo", "projection_views"));
        Assert.Equal(7, await ScalarAsync<int>("SELECT [format] FROM [lawndart].[schema_info] WHERE [component] = N'projections'"));
        Assert.Equal(7, await ScalarAsync<int>("SELECT [format] FROM [ordering].[schema_info] WHERE [component] = N'projections'"));
        Assert.Equal(7, await ScalarAsync<int>("SELECT [format] FROM [dbo].[schema_info] WHERE [component] = N'projections'"));
    }

    private async Task<T> ScalarAsync<T>(string sql)
    {
        await using var connection = new SqlConnection(fixture.AdminConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        var result = await command.ExecuteScalarAsync();
        return (T)Convert.ChangeType(result, typeof(T))!;
    }

    private async Task<bool> ColumnExistsAsync(string schema, string table, string column)
    {
        await using var connection = new SqlConnection(fixture.AdminConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(
            """
            SELECT 1
            FROM sys.columns c
            INNER JOIN sys.tables t ON t.object_id = c.object_id
            INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
            WHERE s.name = @schema AND t.name = @table AND c.name = @column
            """,
            connection);
        command.Parameters.AddWithValue("@schema", schema);
        command.Parameters.AddWithValue("@table", table);
        command.Parameters.AddWithValue("@column", column);
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    private async Task<bool> BinaryTableExistsAsync(string schema, string table)
    {
        await using var connection = new SqlConnection(fixture.AdminConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(
            """
            SELECT 1
            FROM sys.tables t
            INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
            WHERE s.name = @schema
              AND t.name COLLATE Latin1_General_100_BIN2 = @table
            """,
            connection);
        command.Parameters.AddWithValue("@schema", schema);
        command.Parameters.AddWithValue("@table", table);
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    private static void AssertMatch(SchemaCheckResult result, string? format)
    {
        Assert.True(
            result.Matches,
            $"expected {format}, found {result.FoundFormat}, missing {string.Join(", ", result.Missing)}");
        Assert.Equal(format, result.ExpectedFormat);
        Assert.Equal(format, result.FoundFormat);
        Assert.Empty(result.Missing);
        result.ThrowIfMismatch();
    }

    private static string Qualify(string schema, string table)
        => "[" + schema.Replace("]", "]]", StringComparison.Ordinal) + "].["
            + table.Replace("]", "]]", StringComparison.Ordinal) + "]";
}

public sealed class SqlServerSchemaCheckFixture : IAsyncLifetime
{
    private MsSqlContainer? _container;

    public string AdminConnectionString { get; private set; } = "";

    public async Task InitializeAsync()
    {
        _container = await MsSqlContainerStartup.StartAsync(() =>
            new MsSqlBuilder(MsSqlTestImage.Server2025)
                .WithPassword("Test123!")
                .Build());
        AdminConnectionString = _container.GetConnectionString();
        await ExecuteAsync("""
            IF SUSER_ID(N'lawndart_schema_reader') IS NULL
                CREATE LOGIN lawndart_schema_reader WITH PASSWORD = N'LawnDart_Reader1a', CHECK_POLICY = OFF;
            IF DATABASE_PRINCIPAL_ID(N'lawndart_schema_reader') IS NULL
                CREATE USER lawndart_schema_reader FOR LOGIN lawndart_schema_reader;
            """);
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
            await _container.DisposeAsync();
    }

    public SqlBundle Open(string connectionString, string schema)
    {
        var options = new SqlServerEventStoreOptions
        {
            ConnectionString = connectionString,
            SchemaName = schema
        };
        var views = new SqlViewStore(connectionString, schemaName: schema);
        return new SqlBundle(
            schema,
            new SqlServerEventStore(connectionString, options: options),
            new SqlServerOutboxWriter(connectionString, schemaName: schema),
            new SqlServerSnapshotStore(options),
            views,
            new SqlCheckpointStore(connectionString, views, schemaName: schema),
            new SqlServerInboxStore(
                Options.Create(new SqlServerInboxStoreOptions
                {
                    ConnectionString = connectionString,
                    SchemaName = schema
                }),
                Options.Create(new MessagingOptions())));
    }

    public async Task<SqlBundle> CreateAsync(string schema)
    {
        var bundle = Open(AdminConnectionString, schema);
        await bundle.Store.InitializeSchemaAsync();
        await bundle.Outbox.InitializeSchemaAsync();
        await bundle.Snapshots.InitializeSchemaAsync();
        await bundle.Views.InitializeSchemaAsync();
        await bundle.Checkpoints.InitializeSchemaAsync();
        await bundle.Inbox.InitializeSchemaAsync();
        return bundle;
    }

    public async Task<string> ReaderConnectionAsync(string schema)
    {
        var escaped = schema.Replace("]", "]]", StringComparison.Ordinal);
        await ExecuteAsync($"GRANT VIEW DEFINITION ON SCHEMA::[{escaped}] TO lawndart_schema_reader;");
        await ExecuteAsync($"IF OBJECT_ID(N'[{escaped}].[schema_info]', N'U') IS NOT NULL GRANT SELECT ON [{escaped}].[schema_info] TO lawndart_schema_reader;");
        return ConnectionFor("lawndart_schema_reader", "LawnDart_Reader1a");
    }

    public string ConnectionFor(string user, string password)
    {
        var builder = new SqlConnectionStringBuilder(AdminConnectionString)
        {
            UserID = user,
            Password = password,
            IntegratedSecurity = false
        };
        return builder.ConnectionString;
    }

    public async Task ExecuteAsync(string sql)
    {
        await using var connection = new SqlConnection(AdminConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    public async Task<string> CatalogAsync(string schema)
    {
        await using var connection = new SqlConnection(AdminConnectionString);
        await connection.OpenAsync();
        var builder = new StringBuilder();
        await AppendAsync(connection, builder, """
            SELECT CONVERT(nvarchar(20), RTRIM(o.type)) + N' ' + o.name COLLATE DATABASE_DEFAULT
                + N' ' + CONVERT(nvarchar(23), o.modify_date, 121)
            FROM sys.objects o
            INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE s.name = @schema
            ORDER BY o.type, o.name
            """, schema);
        await AppendAsync(connection, builder, """
            SELECT o.name COLLATE DATABASE_DEFAULT + N' ' + i.name COLLATE DATABASE_DEFAULT
            FROM sys.indexes i
            INNER JOIN sys.objects o ON o.object_id = i.object_id
            INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE s.name = @schema AND i.name IS NOT NULL
            ORDER BY o.name, i.name
            """, schema);
        await AppendAsync(connection, builder, """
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

    private static async Task AppendAsync(
        SqlConnection connection,
        StringBuilder builder,
        string sql,
        string schema)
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
}

public sealed record SqlBundle(
    string Schema,
    SqlServerEventStore Store,
    SqlServerOutboxWriter Outbox,
    SqlServerSnapshotStore Snapshots,
    SqlViewStore Views,
    SqlCheckpointStore Checkpoints,
    SqlServerInboxStore Inbox);
