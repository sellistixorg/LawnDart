using System.Data;
using System.Text;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using LawnDart.EventSourcing.Serialization;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventStore;
using LawnDart.Metadata;
using Testcontainers.MsSql;
using Xunit;

namespace LawnDart.EventSourcing.SqlServer.Tests.EventStore;

[Trait("Category", "Integration")]
public class SqlServerEventStoreTests : IAsyncLifetime
{
    private MsSqlContainer? _sqlContainer;
    private SqlServerEventStore? _eventStore;
    private string? _connectionString;
    private readonly string _tableName = $"events_{Guid.NewGuid():N}";

    public async Task InitializeAsync()
    {
        _sqlContainer = await MsSqlContainerStartup.StartAsync(() =>
            new MsSqlBuilder(MsSqlTestImage.Server2025)
                .WithPassword("Test123!")
                .Build());
        _connectionString = _sqlContainer.GetConnectionString();
        
        var loggerFactory = LoggerFactory.Create(builder => builder.AddConsole().SetMinimumLevel(LogLevel.Warning));
        var logger = loggerFactory.CreateLogger<SqlServerEventStore>();
        
        _eventStore = new SqlServerEventStore(_connectionString, null, _tableName, "streams", new SqlServerEventStoreOptions { Tenancy = Tenancy.Shared }, null, logger);
        await _eventStore.InitializeSchemaAsync();
    }

    public async Task DisposeAsync()
    {
        if (_sqlContainer is not null)
            await _sqlContainer.DisposeAsync();
    }



























    [Fact]
    public async Task GetCurrentSequenceAsync_ReturnsMaxCommittedSequence_NotSequenceAllocatorHead()
    {
        var streamId = "test-tenant:TestAggregate:seq-head";
        await _eventStore!.AppendAsync(StreamId.Parse(streamId), new IEvent[]
        {
            new TestEvent(Guid.NewGuid(), DateTime.UtcNow),
            new TestEvent(Guid.NewGuid(), DateTime.UtcNow),
            new TestEvent(Guid.NewGuid(), DateTime.UtcNow),
        });

        await using (var connection = new SqlConnection(_connectionString))
        {
            await connection.OpenAsync();
            await using var burn = new SqlCommand(
                """
                DECLARE @i INT = 0;
                WHILE @i < 1000
                BEGIN
                    SELECT NEXT VALUE FOR [lawndart].[event_position];
                    SET @i = @i + 1;
                END
                """,
                connection);
            await burn.ExecuteNonQueryAsync();
        }

        var append = await _eventStore!.AppendAsync(StreamId.Parse(streamId), new IEvent[]
        {
            new TestEvent(Guid.NewGuid(), DateTime.UtcNow),
        });

        var lastCommitted = append.SequencePositions[^1];
        Assert.True(lastCommitted > 100, "Expected CACHE jump to produce a sequence gap before the final append");

        var head = await _eventStore!.GetCurrentSequenceAsync();
        Assert.Equal(lastCommitted, head);

        await using (var connection = new SqlConnection(_connectionString))
        {
            await connection.OpenAsync();
            await using var seqCmd = new SqlCommand(
                """
                SELECT CAST(current_value AS BIGINT)
                FROM sys.sequences
                WHERE name = 'event_position' AND schema_id = SCHEMA_ID('lawndart')
                """,
                connection);
            var allocatorHead = Convert.ToInt64(await seqCmd.ExecuteScalarAsync());
            Assert.True(allocatorHead >= lastCommitted);
        }
    }







    [Fact]
    public async Task New_append_writes_payload_and_codec_id()
    {
        var streamId = "test-tenant:TestAggregate:binary-column";
        await _eventStore!.AppendAsync(StreamId.Parse(streamId), [new TestEvent(Guid.NewGuid(), DateTime.UtcNow)]);

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(
            $"""
            SELECT e.payload, e.schema_version, e.codec_id
            FROM [lawndart].[{_tableName}] e
            INNER JOIN [lawndart].[streams] s ON s.stream_key = e.stream_key
            WHERE s.stream_id = @StreamId
            """,
            connection);
        command.Parameters.AddWithValue("@StreamId", streamId.ToString());

        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        Assert.False(reader.IsDBNull("payload"));
        Assert.IsType<byte[]>(reader.GetValue("payload"));
        Assert.Equal(1, reader.GetInt32("schema_version"));
        Assert.Equal(EventCodec.Json, reader.GetByte("codec_id"));

        var stored = Assert.Single(await _eventStore!.ReadStreamAsync(StreamId.Parse(streamId)));
        Assert.NotNull(stored.Metadata.CommitTimestamp);
        Assert.Equal(1, stored.Metadata.SchemaVersion);
    }

    [Fact]
    public async Task Events_table_layout_is_varbinary_codec_id_no_defaults()
    {
        var qTable = $"[lawndart].[{_tableName}]";
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();

        var columns = new Dictionary<string, (string Type, short MaxLength)>(StringComparer.OrdinalIgnoreCase);
        await using (var cmd = new SqlCommand(
            """
            SELECT c.name, t.name AS type_name, c.max_length
            FROM sys.columns c
            JOIN sys.types t ON t.user_type_id = c.user_type_id
            WHERE c.object_id = OBJECT_ID(@Table)
            """,
            connection))
        {
            cmd.Parameters.AddWithValue("@Table", qTable);
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                columns[reader.GetString(0)] = (reader.GetString(1), reader.GetInt16(2));
        }

        Assert.False(columns.ContainsKey("EventPayload"));
        Assert.False(columns.ContainsKey("ContentType"));
        Assert.False(columns.ContainsKey("event_type"));
        Assert.False(columns.ContainsKey("stream_id"));
        Assert.Equal("bigint", columns["global_position"].Type);
        Assert.Equal("bigint", columns["stream_key"].Type);
        Assert.Equal("int", columns["tenant_key"].Type);
        Assert.Equal("varbinary", columns["payload"].Type);
        Assert.Equal("varbinary", columns["metadata"].Type);
        Assert.Equal("nvarchar", columns["tags"].Type);
        Assert.Equal("tinyint", columns["codec_id"].Type);
        Assert.Equal("int", columns["schema_version"].Type);
        Assert.Equal("int", columns["event_type_id"].Type);
        Assert.Equal("uniqueidentifier", columns["event_id"].Type);

        await using (var cmd = new SqlCommand(
            """
            SELECT c.name
            FROM sys.default_constraints dc
            JOIN sys.columns c
                ON c.object_id = dc.parent_object_id AND c.column_id = dc.parent_column_id
            WHERE dc.parent_object_id = OBJECT_ID(@Table)
              AND c.name IN (N'schema_version', N'codec_id', N'event_type_id')
            """,
            connection))
        {
            cmd.Parameters.AddWithValue("@Table", qTable);
            var defaults = new List<string>();
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                defaults.Add(reader.GetString(0));
            Assert.Empty(defaults);
        }

        await using (var cmd = new SqlCommand(
            "SELECT [format] FROM [lawndart].[schema_info] WHERE [component] = @Component",
            connection))
        {
            cmd.Parameters.AddWithValue("@Component", _tableName);
            Assert.Equal(SqlServerEventStore.CurrentSchemaFormat, Convert.ToString(await cmd.ExecuteScalarAsync()));
        }

        Assert.True(await ObjectExistsAsync(connection, $"[lawndart].[{_tableName}_readable]", "V"));
        Assert.True(await ObjectExistsAsync(connection, $"[lawndart].[{_eventStore!.EventTypesTableName}]", "U"));
    }

    [Fact]
    public async Task Stream_index_covers_the_event_header_and_no_max_column()
    {
        var qTable = $"[lawndart].[{_tableName}]";
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var cmd = new SqlCommand(
            """
            SELECT c.name, c.max_length
            FROM sys.indexes i
            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
            JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            WHERE i.object_id = OBJECT_ID(@Table)
              AND i.name = @IndexName
              AND ic.is_included_column = 1
            """,
            connection);
        cmd.Parameters.AddWithValue("@Table", qTable);
        cmd.Parameters.AddWithValue("@IndexName", SqlServerEventStore.StreamKeyIndexName);

        var included = new Dictionary<string, short>(StringComparer.OrdinalIgnoreCase);
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            included[reader.GetString(0)] = reader.GetInt16(1);

        Assert.Contains("codec_id", included.Keys);
        Assert.Contains("schema_version", included.Keys);
        Assert.Contains("event_type_id", included.Keys);
        Assert.Contains("recorded_at", included.Keys);
        Assert.DoesNotContain("payload", included.Keys);
        Assert.DoesNotContain("tags", included.Keys);
        Assert.DoesNotContain("metadata", included.Keys);
        Assert.All(included.Values, maxLength => Assert.NotEqual((short)-1, maxLength));
    }

    [Fact]
    public async Task Write_path_does_not_parameterize_a_mime_string()
    {
        var streamId = "test-tenant:TestAggregate:no-mime";
        await _eventStore!.AppendAsync(StreamId.Parse(streamId), [new TestEvent(Guid.NewGuid(), DateTime.UtcNow)]);

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();

        await using (var cmd = new SqlCommand(
            $"""
            SELECT e.event_type_id, e.tags, e.metadata, e.codec_id
            FROM [lawndart].[{_tableName}] e
            INNER JOIN [lawndart].[streams] s ON s.stream_key = e.stream_key
            WHERE s.stream_id = @StreamId
            """,
            connection))
        {
            cmd.Parameters.AddWithValue("@StreamId", streamId.ToString());
            await using var reader = await cmd.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync());
            Assert.Equal(EventCodec.Json, reader.GetByte("codec_id"));
            Assert.True(reader.GetInt32("event_type_id") > 0);
            Assert.DoesNotContain(EventCodec.JsonMime, reader.GetString("tags"));
            var metadata = reader.IsDBNull("metadata") ? string.Empty : Encoding.UTF8.GetString((byte[])reader.GetValue("metadata"));
            Assert.DoesNotContain(EventCodec.JsonMime, metadata);
            Assert.DoesNotContain(EventCodec.MemoryPackMime, metadata);
        }

        await using (var cmd = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.columns
            WHERE object_id = OBJECT_ID(@Table) AND name = N'ContentType'
            """,
            connection))
        {
            cmd.Parameters.AddWithValue("@Table", $"[lawndart].[{_tableName}]");
            Assert.Equal(0, (int)(await cmd.ExecuteScalarAsync())!);
        }
    }

    [Fact]
    public async Task Pre_stamp_table_throws_wipe_exception_and_is_not_altered()
    {
        var tableName = $"Events_PreStamp_{Guid.NewGuid():N}";
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using (var create = new SqlCommand(
            $"""
            CREATE TABLE [dbo].[{tableName}] (
                StreamId NVARCHAR(255) NOT NULL,
                Version BIGINT NOT NULL,
                PRIMARY KEY (StreamId, Version)
            )
            """,
            connection))
        {
            await create.ExecuteNonQueryAsync();
        }

        var store = new SqlServerEventStore(
            _connectionString!,
            tableName: tableName,
            registryTableName: $"streams_{tableName}",
            options: new SqlServerEventStoreOptions { Tenancy = Tenancy.Shared, SchemaName = "dbo" });

        var ex = await Assert.ThrowsAsync<IncompatibleEventStoreSchemaException>(
            () => store.InitializeSchemaAsync());
        Assert.Null(ex.FoundFormat);
        Assert.Equal(SqlServerEventStore.CurrentSchemaFormat, ex.RequiredFormat);
        Assert.Contains("Drop and recreate", ex.Message, StringComparison.Ordinal);

        await using var cmd = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.columns
            WHERE object_id = OBJECT_ID(@Table) AND name = N'CodecId'
            """,
            connection);
        cmd.Parameters.AddWithValue("@Table", $"[dbo].[{tableName}]");
        Assert.Equal(0, (int)(await cmd.ExecuteScalarAsync())!);
        Assert.False(await ObjectExistsAsync(connection, $"[dbo].[{store.EventTypesTableName}]", "U"));
    }

    [Fact]
    public async Task Format_1_stamped_table_throws_wipe_exception_and_is_not_altered()
    {
        var tableName = $"Events_Fmt1_{Guid.NewGuid():N}";
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using (var create = new SqlCommand(
            $"""
            CREATE TABLE [dbo].[{tableName}] (
                StreamId NVARCHAR(255) NOT NULL,
                Version BIGINT NOT NULL,
                EventType NVARCHAR(500) NOT NULL,
                PRIMARY KEY (StreamId, Version)
            );
            EXEC sys.sp_addextendedproperty
                @name = N'{SqlServerEventStore.LegacySchemaFormatPropertyName}',
                @value = N'1',
                @level0type = N'SCHEMA', @level0name = N'dbo',
                @level1type = N'TABLE',  @level1name = N'{tableName}';
            """,
            connection))
        {
            await create.ExecuteNonQueryAsync();
        }

        var store = new SqlServerEventStore(
            _connectionString!,
            tableName: tableName,
            registryTableName: $"streams_{tableName}",
            options: new SqlServerEventStoreOptions { Tenancy = Tenancy.Shared, SchemaName = "dbo" });

        var ex = await Assert.ThrowsAsync<IncompatibleEventStoreSchemaException>(
            () => store.InitializeSchemaAsync());
        Assert.Equal("1", ex.FoundFormat);
        Assert.Equal(SqlServerEventStore.CurrentSchemaFormat, ex.RequiredFormat);

        await using var cmd = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.columns
            WHERE object_id = OBJECT_ID(@Table) AND name = N'EventTypeId'
            """,
            connection);
        cmd.Parameters.AddWithValue("@Table", $"[dbo].[{tableName}]");
        Assert.Equal(0, (int)(await cmd.ExecuteScalarAsync())!);
        Assert.False(await ObjectExistsAsync(connection, $"[dbo].[{store.EventTypesTableName}]", "U"));
    }

    [Fact]
    public async Task Concurrent_foreign_token_appends_produce_one_event_types_row()
    {
        var token = $"foreign-concurrent.{Guid.NewGuid():N}";
        var streamA = $"test-tenant:Foreign:{Guid.NewGuid():N}";
        var streamB = $"test-tenant:Foreign:{Guid.NewGuid():N}";
        var log = (IEventLog)_eventStore!;

        await Task.WhenAll(
            log.AppendAsync(StreamId.Parse(streamA), [new AppendEvent(token, new byte[] { 1 })]),
            log.AppendAsync(StreamId.Parse(streamB), [new AppendEvent(token, new byte[] { 2 })]));

        Assert.Equal(token, Assert.Single(await log.ReadStreamAsync(StreamId.Parse(streamA))).EventType);
        Assert.Equal(token, Assert.Single(await log.ReadStreamAsync(StreamId.Parse(streamB))).EventType);

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var cmd = new SqlCommand(
            $"""
            SELECT COUNT(*) FROM [lawndart].[{_eventStore!.EventTypesTableName}] WHERE token = @Token
            """,
            connection);
        cmd.Parameters.AddWithValue("@Token", token);
        Assert.Equal(1, (int)(await cmd.ExecuteScalarAsync())!);
    }

    [Fact]
    public async Task Schema_init_warms_event_types_from_the_scoped_catalog()
    {
        var tableName = $"Events_Warm_{Guid.NewGuid():N}";
        var catalog = EventTypeCatalog.Materialize([typeof(TestEvent), typeof(AnotherEvent)]);
        var store = new SqlServerEventStore(
            _connectionString!,
            tableName: tableName,
            registryTableName: $"Streams_{tableName}",
            options: new SqlServerEventStoreOptions { Tenancy = Tenancy.Shared },
            session: new EventSession(new JsonEventSerializer(), catalog));
        await store.InitializeSchemaAsync();

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var cmd = new SqlCommand(
            $"""
            SELECT token FROM [lawndart].[{store.EventTypesTableName}] ORDER BY Token
            """,
            connection);
        var tokens = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            tokens.Add(reader.GetString(0));

        Assert.Contains("sql-server-event-store-tests.test-event", tokens);
        Assert.Contains("sql-server-event-store-tests.another-event", tokens);
    }

    [Fact]
    public async Task Unknown_token_query_returns_empty_without_sql()
    {
        var built = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
            "[lawndart].[tags]",
            Query.FromItems(QueryItem.ByType("no-such-family")),
            _ => null,
            _ => null,
            fromSequencePosition: null,
            toSequencePosition: null,
            toTimestamp: null,
            limit: null,
            DcbQuerySql.Mode.Events);

        Assert.True(built.ShortCircuited);
        Assert.Equal("", built.Sql);

        var result = await ((IEventLog)_eventStore!).ReadByQueryAsync(
            Query.ForAllTenants(QueryItem.ByType($"unknown-family.{Guid.NewGuid():N}")));
        Assert.Empty(result.Events);
    }

    [Fact]
    public async Task Append_round_trips_schema_version_one_and_two()
    {
        var catalog = EventTypeCatalog.Materialize(
            [typeof(TestEvent), typeof(SchemaV1), typeof(SchemaCurrent)]);
        var store = new SqlServerEventStore(
            _connectionString!,
            tableName: _tableName,
            options: new SqlServerEventStoreOptions { Tenancy = Tenancy.Shared },
            session: new EventSession(new JsonEventSerializer(), catalog));
        await store.InitializeSchemaAsync();

        var streamV1 = "test-tenant:Schema:v1";
        var streamV2 = "test-tenant:Schema:v2";
        await store.AppendAsync(StreamId.Parse(streamV1), [new TestEvent(Guid.NewGuid(), DateTime.UtcNow)]);
        await store.AppendAsync(StreamId.Parse(streamV2), [new SchemaCurrent(Guid.NewGuid(), DateTime.UtcNow, "Ada", "bio")]);

        var typedV1 = Assert.Single(await store.ReadStreamAsync(StreamId.Parse(streamV1)));
        Assert.IsType<TestEvent>(typedV1.Event);
        Assert.Equal(1, typedV1.Metadata.SchemaVersion);
        Assert.Equal(1, Assert.Single(await ((IEventLog)store).ReadStreamAsync(StreamId.Parse(streamV1))).SchemaVersion);

        var typedV2 = Assert.Single(await store.ReadStreamAsync(StreamId.Parse(streamV2)));
        Assert.IsType<SchemaCurrent>(typedV2.Event);
        Assert.Equal(2, typedV2.Metadata.SchemaVersion);
        Assert.Equal(2, Assert.Single(await ((IEventLog)store).ReadStreamAsync(StreamId.Parse(streamV2))).SchemaVersion);

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(
            $"""
            SELECT e.schema_version
            FROM [lawndart].[{_tableName}] e
            INNER JOIN [lawndart].[streams] s ON s.stream_key = e.stream_key
            WHERE s.stream_id = @StreamId
            """,
            connection);
        command.Parameters.AddWithValue("@StreamId", streamV2.ToString());
        Assert.Equal(2, (int)(await command.ExecuteScalarAsync())!);
    }

    private SqlServerEventStore StoreIn(string schema, string tableName, Tenancy tenancy = Tenancy.Single)
        => new(
            _connectionString!,
            tableName: tableName,
            options: new SqlServerEventStoreOptions { Tenancy = tenancy, SchemaName = schema });

    private async Task ExecAsync(string sql)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private async Task<object?> ScalarAsync(string sql)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        return await command.ExecuteScalarAsync();
    }

    [Fact]
    public async Task Init_stamps_format_7_in_schema_info_and_a_second_call_returns()
    {
        var table = $"events_{Guid.NewGuid():N}";
        var store = StoreIn("fmt7ok", table);
        await store.InitializeSchemaAsync();
        await store.InitializeSchemaAsync();

        Assert.Equal("7", SqlServerEventStore.CurrentSchemaFormat);
        Assert.Equal(7, Convert.ToInt32(await ScalarAsync($"SELECT [format] FROM [fmt7ok].[schema_info] WHERE [component] = N'{table}'")));
        Assert.Equal(7, Convert.ToInt32(await ScalarAsync("SELECT [format] FROM [fmt7ok].[schema_info] WHERE [component] = N'outbox'")));
        Assert.Equal(2, Convert.ToInt32(await ScalarAsync("SELECT COUNT(*) FROM [fmt7ok].[schema_info]")));
        Assert.True((await store.VerifySchemaAsync()).Matches);
    }

    [Fact]
    public async Task Another_stamp_is_refused_and_the_schema_is_not_altered()
    {
        var table = $"events_{Guid.NewGuid():N}";
        var store = StoreIn("fmt6", table);
        await store.InitializeSchemaAsync();
        await ExecAsync($"UPDATE [fmt6].[schema_info] SET [format] = 6 WHERE [component] = N'{table}'");

        var ex = await Assert.ThrowsAsync<IncompatibleEventStoreSchemaException>(
            () => StoreIn("fmt6", table).InitializeSchemaAsync());

        Assert.Equal("6", ex.FoundFormat);
        Assert.Equal("7", ex.RequiredFormat);
        Assert.Contains("Drop and recreate", ex.Message, StringComparison.Ordinal);
        Assert.Equal(6, Convert.ToInt32(await ScalarAsync($"SELECT [format] FROM [fmt6].[schema_info] WHERE [component] = N'{table}'")));
        var check = await StoreIn("fmt6", table).VerifySchemaAsync();
        Assert.False(check.Matches);
        Assert.Equal("6", check.FoundFormat);
    }

    [Fact]
    public async Task Format_7_stamp_on_an_earlier_layout_is_refused()
    {
        var table = $"events_{Guid.NewGuid():N}";
        var store = StoreIn("fmt7old", table);
        await store.InitializeSchemaAsync();
        await ExecAsync("ALTER TABLE [fmt7old].[streams] ADD [tags] NVARCHAR(MAX) NULL");

        var ex = await Assert.ThrowsAsync<IncompatibleEventStoreSchemaException>(
            () => StoreIn("fmt7old", table).InitializeSchemaAsync());

        Assert.Equal("7", ex.FoundFormat);
        Assert.Contains("earlier table layout", ex.Message, StringComparison.Ordinal);
        Assert.Contains("Drop and recreate", ex.Message, StringComparison.Ordinal);
        Assert.False((await StoreIn("fmt7old", table).VerifySchemaAsync()).Matches);
        Assert.Equal(1, Convert.ToInt32(await ScalarAsync(
            "SELECT COUNT(*) FROM sys.columns WHERE object_id = OBJECT_ID(N'[fmt7old].[streams]') AND name = N'tags'")));
    }

    [Fact]
    public async Task Tables_without_a_stamp_are_refused_and_the_stamp_is_not_written()
    {
        var table = $"events_{Guid.NewGuid():N}";
        await ExecAsync("IF SCHEMA_ID(N'nostamp') IS NULL EXEC('CREATE SCHEMA [nostamp]')");
        await ExecAsync($"CREATE TABLE [nostamp].[{table}] (global_position BIGINT NOT NULL PRIMARY KEY)");

        var ex = await Assert.ThrowsAsync<IncompatibleEventStoreSchemaException>(
            () => StoreIn("nostamp", table).InitializeSchemaAsync());

        Assert.Null(ex.FoundFormat);
        Assert.Equal(0, Convert.ToInt32(await ScalarAsync("SELECT CASE WHEN OBJECT_ID(N'[nostamp].[schema_info]', N'U') IS NULL THEN 0 ELSE 1 END")));
        Assert.Equal(0, Convert.ToInt32(await ScalarAsync("SELECT CASE WHEN OBJECT_ID(N'[nostamp].[tenants]', N'U') IS NULL THEN 0 ELSE 1 END")));
    }

    [Fact]
    public void Default_schema_is_lawndart_for_the_default_context_and_the_context_name_otherwise()
    {
        var defaultStore = new SqlServerEventStore(_connectionString!, options: new SqlServerEventStoreOptions());
        var named = new SqlServerEventStore(_connectionString!, options: new SqlServerEventStoreOptions { ContextName = "ordering" });
        var explicitDbo = new SqlServerEventStore(_connectionString!, options: new SqlServerEventStoreOptions { SchemaName = "dbo" });

        Assert.StartsWith("[lawndart].", defaultStore.QualifiedEventsTable, StringComparison.Ordinal);
        Assert.StartsWith("[ordering].", named.QualifiedEventsTable, StringComparison.Ordinal);
        Assert.StartsWith("[dbo].", explicitDbo.QualifiedEventsTable, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Default_schema_guard_refuses_when_dbo_holds_an_earlier_store()
    {
        var table = $"events_{Guid.NewGuid():N}";
        await ExecAsync($"""
            CREATE TABLE [dbo].[{table}] (StreamId NVARCHAR(255) NOT NULL, Version BIGINT NOT NULL, PRIMARY KEY (StreamId, Version));
            EXEC sys.sp_addextendedproperty
                @name = N'{SqlServerEventStore.LegacySchemaFormatPropertyName}', @value = N'6',
                @level0type = N'SCHEMA', @level0name = N'dbo',
                @level1type = N'TABLE', @level1name = N'{table}';
            """);
        var store = new SqlServerEventStore(
            _connectionString!, tableName: table, options: new SqlServerEventStoreOptions { Tenancy = Tenancy.Single });

        var init = await Assert.ThrowsAsync<InvalidOperationException>(() => store.InitializeSchemaAsync());
        var verify = await Assert.ThrowsAsync<InvalidOperationException>(() => store.VerifySchemaAsync());

        Assert.Contains("SchemaName", init.Message, StringComparison.Ordinal);
        Assert.Contains("\"dbo\"", init.Message, StringComparison.Ordinal);
        Assert.Contains("\"dbo\"", verify.Message, StringComparison.Ordinal);
        Assert.Equal(0, Convert.ToInt32(await ScalarAsync(
            $"SELECT CASE WHEN OBJECT_ID(N'[lawndart].[{table}]', N'U') IS NULL THEN 0 ELSE 1 END")));
    }

    [Fact]
    public async Task Keys_a_stream_row_per_tenant_and_stream_with_binary_ids_and_no_row_for_dcb()
    {
        var table = $"events_{Guid.NewGuid():N}";
        var store = StoreIn("keys7", table, Tenancy.Shared);
        await store.InitializeSchemaAsync();

        await store.AppendAsync(StreamId.Parse("acme:order:1"), [new TestEvent(Guid.NewGuid(), DateTime.UtcNow)]);
        await store.AppendAsync(StreamId.Parse("acme:Order:1"), [new TestEvent(Guid.NewGuid(), DateTime.UtcNow)]);
        await store.AppendAsync(StreamId.Parse("Acme:order:1"), [new TestEvent(Guid.NewGuid(), DateTime.UtcNow)]);
        await store.AppendAsync(StreamId.Dcb("acme"), [new TestEvent(Guid.NewGuid(), DateTime.UtcNow)]);

        Assert.Equal("default", await ScalarAsync("SELECT tenant_id FROM [keys7].[tenants] WHERE tenant_key = 0"));
        Assert.Equal(3, Convert.ToInt32(await ScalarAsync("SELECT COUNT(*) FROM [keys7].[tenants]")));
        Assert.Equal(3, Convert.ToInt32(await ScalarAsync("SELECT COUNT(*) FROM [keys7].[streams]")));
        Assert.Equal(1, Convert.ToInt32(await ScalarAsync($"SELECT COUNT(*) FROM [keys7].[{table}] WHERE stream_key = 0")));
        Assert.Equal(0, Convert.ToInt32(await ScalarAsync("SELECT COUNT(*) FROM [keys7].[streams] WHERE stream_key = 0")));
        Assert.Equal(1, Convert.ToInt32(await ScalarAsync(
            "SELECT COUNT(*) FROM sys.indexes WHERE object_id = OBJECT_ID(N'[keys7].[streams]') AND is_unique = 1 AND is_primary_key = 0")));
        Assert.Equal(1, Convert.ToInt32(await ScalarAsync(
            "SELECT COUNT(*) FROM sys.indexes WHERE object_id = OBJECT_ID(N'[keys7].[streams]') AND is_primary_key = 1 AND type = 1")));

        Assert.Single(await store.ReadStreamAsync(StreamId.Parse("acme:order:1")));
        Assert.Single(await store.ReadStreamAsync(StreamId.Parse("acme:Order:1")));
        Assert.Single(await store.ReadStreamAsync(StreamId.Parse("Acme:order:1")));
    }

    [Fact]
    public async Task Event_ids_are_not_unique_and_no_trigger_exists()
    {
        var table = $"events_{Guid.NewGuid():N}";
        var store = StoreIn("ids7", table);
        await store.InitializeSchemaAsync();
        var id = Guid.NewGuid();

        await store.AppendAsync(StreamId.Parse("ids:s1"), [new TestEvent(id, DateTime.UtcNow)]);
        await store.AppendAsync(StreamId.Parse("ids:s2"), [new TestEvent(id, DateTime.UtcNow)]);

        Assert.Equal(2, Convert.ToInt32(await ScalarAsync($"SELECT COUNT(*) FROM [ids7].[{table}] WHERE event_id = '{id}'")));
        Assert.Equal(0, Convert.ToInt32(await ScalarAsync(
            $"SELECT COUNT(*) FROM sys.indexes WHERE object_id = OBJECT_ID(N'[ids7].[{table}]') AND is_unique = 1 AND is_primary_key = 0")));
        Assert.Equal(0, Convert.ToInt32(await ScalarAsync(
            "SELECT COUNT(*) FROM sys.triggers WHERE parent_id = OBJECT_ID(N'[ids7].[streams]')")));
    }

    private static async Task<bool> ObjectExistsAsync(SqlConnection connection, string qualifiedName, string type)
    {
        await using var cmd = new SqlCommand(
            "SELECT CASE WHEN OBJECT_ID(@Name, @Type) IS NULL THEN 0 ELSE 1 END",
            connection);
        cmd.Parameters.AddWithValue("@Name", qualifiedName);
        cmd.Parameters.AddWithValue("@Type", type);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync()) == 1;
    }

    [EventTypeName("sql-server-event-store-tests.test-event")]
    private record TestEvent(Guid Id, DateTime Timestamp) : IEvent;
    [EventTypeName("sql-server-event-store-tests.another-event")]
    private record AnotherEvent(Guid Id, DateTime Timestamp) : IEvent;
    [EventTypeName("sql-server-event-store-tests.event-with-properties")]
    private record EventWithProperties(Guid Id, DateTime Timestamp, string ProductId, int Quantity) : IEvent;
    [EventTypeName("tests.sql.alias-event")]
    private record SqlAliasedEvent(Guid Id, DateTime Timestamp) : IEvent;

    [EventTypeName("sql-server-event-store-tests.schema-evolved", version: 1)]
    private record SchemaV1(Guid Id, DateTime Timestamp, string Name) : IEvent;

    [EventTypeName("sql-server-event-store-tests.schema-evolved", version: 2, current: true)]
    private record SchemaCurrent(Guid Id, DateTime Timestamp, string Name, string Bio) : IEvent;
}

