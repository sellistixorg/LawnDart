using LawnDart;
using LawnDart.EventSourcing.Serialization;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventStore;
using Microsoft.Data.SqlClient;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>
/// Copy to a new schema, and rebuild ranges and compression in place.
/// The statements are the ones in docs/POSITION_RANGES.md.
/// </summary>
[Collection("SqlServerContract")]
[Trait("Category", "Integration")]
public sealed class SqlServerLayoutChangeTests
{
    private const long Small = 10;
    private const long Larger = 20;

    private readonly SqlServerContractFixture _fixture;

    public SqlServerLayoutChangeTests(SqlServerContractFixture fixture) => _fixture = fixture;

    [Theory]
    [InlineData(Tenancy.Shared)]
    [InlineData(Tenancy.Single)]
    public async Task Copy_OffToOn_KeepsPositionsIdsAndReads(Tenancy tenancy)
    {
        var source = await SeedAsync(tenancy, ranges: false, size: Small, compress: true);
        var target = await OpenAsync(tenancy, ranges: true, size: Small, compress: true);
        await CopyAsync(source, target, rangesOn: true);
        await AssertCopyAsync(source, target, Small, rangesOn: true);
    }

    [Fact]
    public async Task Copy_OnToOff_AndToADifferentSize_KeepsPositionsIdsAndReads()
    {
        var source = await SeedAsync(Tenancy.Shared, ranges: true, size: Small, compress: true);
        var off = await OpenAsync(Tenancy.Shared, ranges: false, size: Small, compress: false);
        await CopyAsync(source, off, rangesOn: false);
        await AssertCopyAsync(source, off, Small, rangesOn: false);

        var resized = await OpenAsync(Tenancy.Shared, ranges: true, size: Larger, compress: false);
        await CopyAsync(source, resized, rangesOn: true);
        await AssertCopyAsync(source, resized, Larger, rangesOn: true);
    }

    [Fact]
    public async Task Rebuild_OffToOn_ThenOnToOff_KeepsReadsAndAppends()
    {
        var opened = await SeedAsync(Tenancy.Shared, ranges: false, size: Small, compress: true);
        var before = await SnapshotAsync(opened.Store);
        var schema = opened.SchemaName;
        var scheme = SqlServerEventStoreOptions.PartitionSchemeName(schema, "events");
        var function = SqlServerEventStoreOptions.PartitionFunctionName(schema, "events");

        await using (var connection = await ConnectAsync())
        {
            await ExecAsync(connection, CreateFunctionSql(schema, Small));
            await ExecAsync(connection, MoveIndexesSql(schema, scheme, compression: "ROW", ontoScheme: true));
            await ExecAsync(connection, StampSql(schema, partitioning: true, Small));
        }

        var on = NewStore(schema, Tenancy.Shared, ranges: true, size: Small, compress: true);
        await on.InitializeSchemaAsync();
        await on.EnsurePartitionsAsync();
        var check = await on.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        await AssertReadsAsync(on, before);
        Assert.Contains("SPLIT", await ProcedureTextAsync(schema), StringComparison.Ordinal);
        await AssertAppendAsync(on, schema, before, Small, rangesOn: true);
        before = await SnapshotAsync(on);

        await using (var connection = await ConnectAsync())
        {
            await ExecAsync(connection, MoveIndexesSql(schema, scheme, compression: "ROW", ontoScheme: false));
            await ExecAsync(connection, StampSql(schema, partitioning: false, size: null));
            await ExecAsync(connection, "DROP PARTITION SCHEME " + Quote(scheme));
            await ExecAsync(connection, "DROP PARTITION FUNCTION " + Quote(function));
        }

        var off = NewStore(schema, Tenancy.Shared, ranges: false, size: Small, compress: true);
        await off.InitializeSchemaAsync();
        await off.EnsurePartitionsAsync();
        check = await off.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        await AssertReadsAsync(off, before);
        Assert.Contains("CAST(NULL AS bigint)", await ProcedureTextAsync(schema), StringComparison.Ordinal);
        Assert.DoesNotContain("SPLIT", await ProcedureTextAsync(schema), StringComparison.Ordinal);
        await AssertAppendAsync(off, schema, before, Small, rangesOn: false);
        Assert.False(await IsPartitionedAsync(schema + ".events"));
        Assert.False(await IsPartitionedAsync(schema + ".event_tags"));
    }

    [Fact]
    public async Task Rebuild_CompressionOffAndBack_KeepsReadsAndAppends()
    {
        var opened = await SeedAsync(Tenancy.Shared, ranges: true, size: Small, compress: true);
        var before = await SnapshotAsync(opened.Store);
        var schema = opened.SchemaName;

        await using (var connection = await ConnectAsync())
            await ExecAsync(connection, CompressionSql(schema, "NONE"));

        var off = NewStore(schema, Tenancy.Shared, ranges: true, size: Small, compress: false);
        await off.InitializeSchemaAsync();
        await off.EnsurePartitionsAsync();
        var check = await off.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        Assert.Equal(new[] { 0, 0, 0 }, await CompressionAsync(schema));
        await AssertReadsAsync(off, before);

        await using (var connection = await ConnectAsync())
            await ExecAsync(connection, CompressionSql(schema, "ROW"));

        var on = NewStore(schema, Tenancy.Shared, ranges: true, size: Small, compress: true);
        await on.InitializeSchemaAsync();
        await on.EnsurePartitionsAsync();
        check = await on.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        Assert.Equal(new[] { 1, 1, 1 }, await CompressionAsync(schema));
        await AssertReadsAsync(on, before);
        await AssertAppendAsync(on, schema, before, Small, rangesOn: true);
    }

    [Fact]
    public async Task Rebuild_SingleTenancy_OffToOn_OmitsTheTenantIndex()
    {
        var opened = await SeedAsync(Tenancy.Single, ranges: false, size: Small, compress: true);
        var before = await SnapshotAsync(opened.Store);
        var schema = opened.SchemaName;
        var scheme = SqlServerEventStoreOptions.PartitionSchemeName(schema, "events");

        await using (var connection = await ConnectAsync())
        {
            await ExecAsync(connection, CreateFunctionSql(schema, Small));
            await ExecAsync(connection, MoveIndexesSql(schema, scheme, "ROW", ontoScheme: true, includeTenant: false));
            await ExecAsync(connection, StampSql(schema, partitioning: true, Small));
        }

        var on = NewStore(schema, Tenancy.Single, ranges: true, size: Small, compress: true);
        await on.InitializeSchemaAsync();
        await on.EnsurePartitionsAsync();
        var check = await on.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        Assert.Equal(0, await IndexCountAsync(schema, "events", "ix_events_tenant"));
        await AssertReadsAsync(on, before);
        await AssertAppendAsync(on, schema, before, Small, rangesOn: true);
    }

    [Fact]
    public async Task Rebuild_OffToOn_AtADifferentSize_KeepsReadsAndAppends()
    {
        var opened = await SeedAsync(Tenancy.Shared, ranges: false, size: Small, compress: true);
        var before = await SnapshotAsync(opened.Store);
        var schema = opened.SchemaName;
        var scheme = SqlServerEventStoreOptions.PartitionSchemeName(schema, "events");

        await using (var connection = await ConnectAsync())
        {
            await ExecAsync(connection, CreateFunctionSql(schema, Larger));
            await ExecAsync(connection, MoveIndexesSql(schema, scheme, "ROW", ontoScheme: true));
            await ExecAsync(connection, StampSql(schema, partitioning: true, Larger));
        }

        var on = NewStore(schema, Tenancy.Shared, ranges: true, size: Larger, compress: true);
        await on.InitializeSchemaAsync();
        await on.EnsurePartitionsAsync();
        var check = await on.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        Assert.Contains("DECLARE @size bigint = " + Larger.ToString(System.Globalization.CultureInfo.InvariantCulture) + ";", await ProcedureTextAsync(schema), StringComparison.Ordinal);
        await AssertReadsAsync(on, before);
        await AssertAppendAsync(on, schema, before, Larger, rangesOn: true);
    }

    private async Task CopyAsync(Opened source, Opened target, bool rangesOn)
    {
        var old = Quote(source.SchemaName);
        var next = Quote(target.SchemaName);
        await using var connection = await ConnectAsync();
        var sourceTypes = await TextRowsAsync(connection, $"SELECT [id], [token] FROM {old}.[event_types] ORDER BY [id]");
        var prefilled = await TextRowsAsync(connection, $"SELECT [id], [token] FROM {next}.[event_types] ORDER BY [id]");
        Assert.NotEqual(sourceTypes, prefilled);
        await ExecAsync(connection, IdentityCopySql(source.SchemaName, target.SchemaName));
        Assert.Equal(sourceTypes, await TextRowsAsync(connection, $"SELECT [id], [token] FROM {next}.[event_types] ORDER BY [id]"));
        if (rangesOn)
            await target.Log.EnsurePartitionsAsync();
        var max = await ScalarAsync(connection, $"SELECT ISNULL(MAX([global_position]), 0) FROM {old}.[events]");
        await ExecAsync(connection, $"""
            DECLARE @from bigint = 1, @to bigint = {max};
            INSERT INTO {next}.[events]
                ([global_position], [stream_key], [version], [recorded_at], [event_type_id],
                 [schema_version], [partition_hash], [codec_id], [tenant_key], [event_id],
                 [payload], [metadata], [tags])
            SELECT [global_position], [stream_key], [version], [recorded_at], [event_type_id],
                 [schema_version], [partition_hash], [codec_id], [tenant_key], [event_id],
                 [payload], [metadata], [tags]
            FROM {old}.[events]
            WHERE [global_position] BETWEEN @from AND @to
            ORDER BY [global_position];
            INSERT INTO {next}.[event_tags] ([tag_id], [global_position], [event_type_id])
            SELECT [tag_id], [global_position], [event_type_id]
            FROM {old}.[event_tags]
            WHERE [global_position] BETWEEN @from AND @to
            ORDER BY [global_position];
            """);
    }

    private static string IdentityCopySql(string oldName, string nextName)
    {
        var old = Quote(oldName);
        var next = Quote(nextName);
        return $"""
        DELETE FROM {next}.[event_types];
        SET IDENTITY_INSERT {next}.[event_types] ON;
        INSERT INTO {next}.[event_types] ([id], [token])
        SELECT [id], [token] FROM {old}.[event_types];
        SET IDENTITY_INSERT {next}.[event_types] OFF;
        DBCC CHECKIDENT (N'{nextName}.event_types', RESEED);

        SET IDENTITY_INSERT {next}.[tenants] ON;
        INSERT INTO {next}.[tenants] ([tenant_key], [tenant_id])
        SELECT [tenant_key], [tenant_id] FROM {old}.[tenants] WHERE [tenant_key] <> 0;
        SET IDENTITY_INSERT {next}.[tenants] OFF;
        DBCC CHECKIDENT (N'{nextName}.tenants', RESEED);

        SET IDENTITY_INSERT {next}.[tags] ON;
        INSERT INTO {next}.[tags] ([tag_id], [tenant_key], [tag])
        SELECT [tag_id], [tenant_key], [tag] FROM {old}.[tags];
        SET IDENTITY_INSERT {next}.[tags] OFF;
        DBCC CHECKIDENT (N'{nextName}.tags', RESEED);

        INSERT INTO {next}.[streams]
            ([stream_key], [tenant_key], [stream_id], [aggregate_type], [aggregate_id],
             [current_version], [last_global_position], [created_at], [last_event_at],
             [event_count], [status])
        SELECT [stream_key], [tenant_key], [stream_id], [aggregate_type], [aggregate_id],
             [current_version], [last_global_position], [created_at], [last_event_at],
             [event_count], [status]
        FROM {old}.[streams];
        INSERT INTO {next}.[stream_tags] ([tag_id], [stream_key])
        SELECT [tag_id], [stream_key] FROM {old}.[stream_tags];

        DECLARE @nextPosition bigint = (SELECT ISNULL(MAX([global_position]), 0) + 1 FROM {old}.[events]);
        DECLARE @nextStream bigint = (SELECT ISNULL(MAX([stream_key]), 0) + 1 FROM {old}.[streams]);
        DECLARE @positionSql nvarchar(300) = N'ALTER SEQUENCE {next}.[event_position] RESTART WITH ' + CAST(@nextPosition AS nvarchar(20));
        DECLARE @streamSql nvarchar(300) = N'ALTER SEQUENCE {next}.[stream_key_sequence] RESTART WITH ' + CAST(@nextStream AS nvarchar(20));
        EXEC (@positionSql);
        EXEC (@streamSql);
        """;
    }

    private async Task AssertCopyAsync(Opened source, Opened target, long size, bool rangesOn)
    {
        var check = await target.Log.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        await using var connection = await ConnectAsync();
        Assert.Equal(await RowsAsync(connection, source.SchemaName, "events"), await RowsAsync(connection, target.SchemaName, "events"));
        Assert.Equal(await RowsAsync(connection, source.SchemaName, "event_tags"), await RowsAsync(connection, target.SchemaName, "event_tags"));
        Assert.Equal(await ContentAsync(connection, source.SchemaName), await ContentAsync(connection, target.SchemaName));
        Assert.Equal(await CountAsync(connection, source.SchemaName, "events"), await CountAsync(connection, target.SchemaName, "events"));
        Assert.Equal(await CountAsync(connection, source.SchemaName, "streams"), await CountAsync(connection, target.SchemaName, "streams"));
        var before = await SnapshotAsync(source.Store);
        var reader = NewStore(target.SchemaName, target.Tenancy, target.Ranges, target.Size, target.Compress);
        await AssertReadsAsync(reader, before);
        await AssertSubscriptionAsync(source.Subscriptions, reader, before);
        await AssertAppendAsync(reader, target.SchemaName, before, size, rangesOn);
    }

    private async Task AssertReadsAsync(SqlServerEventStore store, Snapshot before)
    {
        foreach (var stream in before.Streams)
        {
            var read = await store.ReadStreamAsync(stream.Id);
            Assert.Equal(stream.Positions, read.Select(row => row.SequencePosition).ToArray());
        }

        var byTag = await store.ReadByQueryAsync(before.TagQuery);
        Assert.Equal(before.TagPositions, byTag.Events.Select(row => row.SequencePosition).ToArray());
        var byType = await store.ReadByQueryAsync(before.TypeQuery);
        Assert.Equal(before.TypePositions, byType.Events.Select(row => row.SequencePosition).ToArray());
        var all = await store.ReadByQueryAsync(before.AllQuery);
        Assert.Equal(before.AllPositions, all.Events.Select(row => row.SequencePosition).ToArray());
        if (before.TenantPositions.Length > 0)
        {
            var tenant = await store.ReadByQueryAsync(Query.All().ForTenant("acme"));
            Assert.Equal(before.TenantPositions, tenant.Events.Select(row => row.SequencePosition).ToArray());
        }
    }

    private static async Task AssertSubscriptionAsync(
        IEventStoreSubscriptions source,
        IEventStoreSubscriptions target,
        Snapshot before)
    {
        var checkpoint = before.AllPositions[before.AllPositions.Length / 2];
        var expected = before.AllPositions.Where(position => position >= checkpoint).ToArray();
        var resumed = await ReadPositionsAsync(target, checkpoint, expected.Length);
        Assert.Equal(expected, resumed);
        var original = await ReadPositionsAsync(source, checkpoint, expected.Length);
        Assert.Equal(expected, original);
    }

    private async Task AssertAppendAsync(SqlServerEventStore store, string schema, Snapshot before, long size, bool rangesOn)
    {
        var stream = before.Streams[0].Id;
        var appended = await store.AppendAsync(stream, [new TaggedEvent(ContractEvent.Tick(), [before.FreshTag])]);
        var position = appended.SequencePositions[0];
        Assert.Equal(before.AllPositions[^1] + 1, position);
        var read = await store.ReadStreamAsync(stream);
        Assert.Contains(position, read.Select(row => row.SequencePosition));
        if (!rangesOn)
        {
            Assert.False(await IsPartitionedAsync(schema + ".events"));
            return;
        }

        // The append starts a background split of later position ranges. That split
        // takes a schema lock on events while this lookup reads the same table.
        // Wait until the split is idle. If the two still meet, this session keeps
        // the locks and the split is the one that stops, then the lookup tries again.
        await store.WaitForRangesAheadAsync();
        var range = (position - 1) / size;
        var function = store.PartitionFunctionName;
        var sql = "SET DEADLOCK_PRIORITY HIGH; SELECT $PARTITION."
            + Quote(function)
            + "([global_position]) FROM "
            + Quote(schema)
            + ".[events] WHERE [global_position] = @position";
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await using var connection = await ConnectAsync();
                await using var command = new SqlCommand(sql, connection);
                command.Parameters.AddWithValue("@position", position);
                var partition = Convert.ToInt32(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
                Assert.Equal(range + 2, partition);
                return;
            }
            catch (SqlException ex) when (ex.Number == 1205 && attempt < 3)
            {
                await store.WaitForRangesAheadAsync();
            }
        }
    }

    private async Task<Opened> SeedAsync(Tenancy tenancy, bool ranges, long size, bool compress)
    {
        var opened = await OpenAsync(tenancy, ranges, size, compress, sourceCatalog: true);
        var tagA = Tag.Parse("order:" + Guid.NewGuid().ToString("N"));
        var tagB = Tag.Parse("paid:" + Guid.NewGuid().ToString("N"));
        if (tenancy == Tenancy.Shared)
        {
            await AppendManyAsync(opened.Store, StreamId.For("acme", "Order", "1"), tagA, 8);
            await AppendManyAsync(opened.Store, StreamId.For("acme", "Order", "2"), tagB, 7);
            await AppendManyAsync(opened.Store, StreamId.For("beta", "Order", "1"), tagA, 8);
            await AppendManyAsync(opened.Store, StreamId.For("beta", "Order", "2"), tagB, 7);
        }
        else
        {
            await AppendManyAsync(opened.Store, StreamId.For("Order", "1"), tagA, 16);
            await AppendManyAsync(opened.Store, StreamId.For("Order", "2"), tagB, 14);
        }

        return opened;
    }

    private static async Task AppendManyAsync(IEventStore store, StreamId stream, Tag tag, int count)
    {
        for (var i = 0; i < count; i++)
            await store.AppendAsync(stream, [new TaggedEvent(i % 2 == 0 ? ContractEvent.Tick() : new ContractAnotherEvent(Guid.NewGuid(), DateTime.UtcNow), [tag])]);
    }

    private async Task<Opened> OpenAsync(Tenancy tenancy, bool ranges, long size, bool compress, bool sourceCatalog = false)
    {
        var options = ContractStores.Isolated(tenancy: tenancy, eventTypes: sourceCatalog ? SourceTypes : TargetTypes);
        var opened = await ((SqlServerContractBackend)_fixture.Backend).OpenEventStoreAsync(options, configure =>
        {
            configure.PartitionSize = size;
            configure.AllowTinyPartitionsForTests = true;
            configure.PositionPartitioning = ranges;
            configure.RowCompressionOnEvents = compress;
            configure.RowCompressionOnEventTags = compress;
            configure.RowCompressionOnStreamTags = compress;
        });
        return new Opened(opened.SchemaName, opened.Store, (SqlServerEventStore)opened.Log, opened.Subscriptions!, tenancy, ranges, size, compress);
    }

    private SqlServerEventStore NewStore(string schema, Tenancy tenancy, bool ranges, long size, bool compress)
    {
        var options = new SqlServerEventStoreOptions
        {
            SchemaName = schema,
            ContextName = schema,
            Tenancy = tenancy,
            PartitionSize = size,
            AllowTinyPartitionsForTests = true,
            PositionPartitioning = ranges,
            RowCompressionOnEvents = compress,
            RowCompressionOnEventTags = compress,
            RowCompressionOnStreamTags = compress
        };
        return new SqlServerEventStore(_fixture.ConnectionString, session: Session(TargetTypes), options: options);
    }

    private static async Task<Snapshot> SnapshotAsync(IEventStore store)
    {
        var all = await store.ReadByQueryAsync(Query.ForAllTenants());
        var positions = all.Events.Select(row => row.SequencePosition).ToArray();
        var type = "backend-contract.tick";
        var tag = all.Events.SelectMany(row => row.Tags).First();
        var streams = all.Events.GroupBy(row => row.StreamId).Select(group => new StreamSnap(group.Key, group.Select(row => row.SequencePosition).ToArray())).ToArray();
        var byTag = await store.ReadByQueryAsync(Query.ForAllTenants(QueryItem.ByTags(tag)));
        var byType = await store.ReadByQueryAsync(Query.ForAllTenants(QueryItem.ByType(type)));
        var tenantPositions = all.Events.Where(row => row.StreamId.TenantId == "acme").Select(row => row.SequencePosition).ToArray();
        return new Snapshot(
            streams,
            byTag.Events.Select(row => row.SequencePosition).ToArray(),
            byType.Events.Select(row => row.SequencePosition).ToArray(),
            positions,
            tenantPositions,
            Query.ForAllTenants(QueryItem.ByTags(tag)),
            Query.ForAllTenants(QueryItem.ByType(type)),
            Query.ForAllTenants(),
            Tag.Parse("fresh:" + Guid.NewGuid().ToString("N")));
    }

    private static async Task<long[]> ReadPositionsAsync(IEventStoreSubscriptions subscriptions, long from, int count)
    {
        await using var handle = subscriptions.Subscribe("layout-" + from, from);
        var found = new List<long>();
        using var cancel = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        while (found.Count < count && await handle.Events.WaitToReadAsync(cancel.Token))
        {
            while (found.Count < count && handle.Events.TryRead(out var row))
                found.Add(row.SequencePosition);
        }

        return found.ToArray();
    }

    private static string CreateFunctionSql(string schema, long size)
    {
        var function = Quote(SqlServerEventStoreOptions.PartitionFunctionName(schema, "events"));
        var scheme = Quote(SqlServerEventStoreOptions.PartitionSchemeName(schema, "events"));
        return $"""
            CREATE PARTITION FUNCTION {function} (BIGINT)
                AS RANGE RIGHT FOR VALUES (1, {size + 1}, {(2 * size) + 1});
            CREATE PARTITION SCHEME {scheme}
                AS PARTITION {function} ALL TO ([PRIMARY]);
            """;
    }

    private static string MoveIndexesSql(string schema, string scheme, string compression, bool ontoScheme, bool includeTenant = true)
    {
        var events = Quote(schema) + ".[events]";
        var tags = Quote(schema) + ".[event_tags]";
        var on = ontoScheme
            ? " ON " + Quote(scheme) + " ([global_position])"
            : " ON [PRIMARY]";
        var with = "WITH (DROP_EXISTING = ON, DATA_COMPRESSION = " + compression + ")";
        var tenant = includeTenant
            ? $"""
            CREATE NONCLUSTERED INDEX [ix_events_tenant] ON {events} ([tenant_key], [global_position])
                {with}{on};
            """
            : "";
        return $"""
            CREATE UNIQUE CLUSTERED INDEX [pk_events] ON {events} ([global_position])
                {with}{on};
            CREATE NONCLUSTERED INDEX [ix_events_stream] ON {events} ([stream_key], [version])
                INCLUDE ([event_type_id], [schema_version], [codec_id], [recorded_at])
                {with}{on};
            CREATE NONCLUSTERED INDEX [ix_events_type] ON {events} ([event_type_id], [global_position])
                {with}{on};
            {tenant}
            CREATE UNIQUE CLUSTERED INDEX [pk_event_tags] ON {tags} ([tag_id], [global_position])
                {with}{on};
            CREATE NONCLUSTERED INDEX [ix_event_tags_type] ON {tags} ([tag_id], [event_type_id], [global_position])
                {with}{on};
            """;
    }

    private static string CompressionSql(string schema, string compression)
    {
        var events = Quote(schema) + ".[events]";
        var tags = Quote(schema) + ".[event_tags]";
        var streamTags = Quote(schema) + ".[stream_tags]";
        return $"""
            ALTER INDEX ALL ON {events} REBUILD WITH (DATA_COMPRESSION = {compression});
            ALTER INDEX ALL ON {tags} REBUILD WITH (DATA_COMPRESSION = {compression});
            ALTER INDEX ALL ON {streamTags} REBUILD WITH (DATA_COMPRESSION = {compression});
            """;
    }

    private static string StampSql(string schema, bool partitioning, long? size)
    {
        var value = size is { } number ? number.ToString(System.Globalization.CultureInfo.InvariantCulture) : "NULL";
        var bit = partitioning ? "1" : "0";
        return $"""
            UPDATE {Quote(schema)}.[schema_info]
            SET [partitioning] = {bit}, [partition_size] = {value}, [updated_at] = SYSUTCDATETIME()
            WHERE [component] = N'events';
            """;
    }

    private async Task<SqlConnection> ConnectAsync()
    {
        var connection = new SqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        return connection;
    }

    private static async Task ExecAsync(SqlConnection connection, string sql)
    {
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<long> ScalarAsync(SqlConnection connection, string sql)
    {
        await using var command = new SqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountAsync(SqlConnection connection, string schema, string table)
    {
        return await ScalarAsync(connection, "SELECT COUNT_BIG(*) FROM " + Quote(schema) + "." + Quote(table));
    }

    private static async Task<string> RowsAsync(SqlConnection connection, string schema, string table)
    {
        var sql = table == "events"
            ? "SELECT [global_position], [stream_key], [version], [event_type_id] FROM " + Quote(schema) + ".[events] ORDER BY [global_position]"
            : "SELECT [tag_id], [global_position], [event_type_id] FROM " + Quote(schema) + ".[event_tags] ORDER BY [global_position], [tag_id]";
        await using var command = new SqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync();
        var lines = new List<string>();
        while (await reader.ReadAsync())
        {
            var parts = new string[reader.FieldCount];
            for (var i = 0; i < reader.FieldCount; i++)
                parts[i] = reader.GetValue(i).ToString() ?? "";
            lines.Add(string.Join(',', parts));
        }

        return string.Join('\n', lines);
    }

    private static Task<string> ContentAsync(SqlConnection connection, string schema)
        => TextRowsAsync(connection, $"""
            SELECT CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varbinary(max), CONCAT(
                CONVERT(varchar(30), [global_position]), N'|',
                CONVERT(varchar(20), [tenant_key]), N'|',
                CONVERT(varchar(20), [schema_version]), N'|',
                CONVERT(varchar(10), [codec_id]), N'|',
                CONVERT(varchar(40), [recorded_at], 127), N'|',
                CONVERT(varchar(max), [payload], 2), N'|',
                ISNULL([tags], N'')
            ))), 2)
            FROM {Quote(schema)}.[events]
            ORDER BY [global_position]
            """);

    private static async Task<string> TextRowsAsync(SqlConnection connection, string sql)
    {
        await using var command = new SqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync();
        var lines = new List<string>();
        while (await reader.ReadAsync())
        {
            var parts = new string[reader.FieldCount];
            for (var i = 0; i < reader.FieldCount; i++)
                parts[i] = reader.IsDBNull(i) ? "" : reader.GetValue(i)?.ToString() ?? "";
            lines.Add(string.Join('|', parts));
        }

        return string.Join('\n', lines);
    }

    private async Task<string> ProcedureTextAsync(string schema)
    {
        await using var connection = await ConnectAsync();
        await using var command = new SqlCommand("SELECT OBJECT_DEFINITION(OBJECT_ID(@name))", connection);
        command.Parameters.AddWithValue("@name", schema + ".ensure_event_partitions");
        return (string)(await command.ExecuteScalarAsync() ?? "");
    }

    private async Task<int> IndexCountAsync(string schema, string table, string index)
    {
        await using var connection = await ConnectAsync();
        await using var command = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.indexes
            WHERE object_id = OBJECT_ID(@table) AND name = @index
            """,
            connection);
        command.Parameters.AddWithValue("@table", schema + "." + table);
        command.Parameters.AddWithValue("@index", index);
        return Convert.ToInt32(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
    }

    private async Task<bool> IsPartitionedAsync(string qualified)
    {
        await using var connection = await ConnectAsync();
        await using var command = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.indexes i
            INNER JOIN sys.data_spaces ds ON ds.data_space_id = i.data_space_id
            WHERE i.object_id = OBJECT_ID(@name) AND i.index_id > 0 AND ds.type = N'PS'
            """,
            connection);
        command.Parameters.AddWithValue("@name", qualified);
        return Convert.ToInt32(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture) > 0;
    }

    private async Task<int[]> CompressionAsync(string schema)
    {
        await using var connection = await ConnectAsync();
        var values = new int[3];
        var tables = new[] { "events", "event_tags", "stream_tags" };
        for (var i = 0; i < tables.Length; i++)
        {
            await using var command = new SqlCommand(
                """
                SELECT MIN(p.data_compression)
                FROM sys.partitions p
                INNER JOIN sys.indexes i ON i.object_id = p.object_id AND i.index_id = p.index_id
                WHERE i.object_id = OBJECT_ID(@name) AND i.index_id > 0
                """,
                connection);
            command.Parameters.AddWithValue("@name", schema + "." + tables[i]);
            values[i] = Convert.ToInt32(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
        }

        return values;
    }

    private static string Quote(string name) => "[" + name.Replace("]", "]]", StringComparison.Ordinal) + "]";

    private static readonly Type[] SourceTypes = [typeof(LayoutExtraEvent), typeof(ContractTestEvent), typeof(ContractAnotherEvent)];

    private static readonly Type[] TargetTypes = [typeof(ContractTestEvent), typeof(ContractAnotherEvent)];

    private static EventSession Session(Type[] types)
        => new(new JsonEventSerializer(), EventTypeCatalog.Materialize(types));

    private sealed record Opened(
        string SchemaName,
        IEventStore Store,
        SqlServerEventStore Log,
        IEventStoreSubscriptions Subscriptions,
        Tenancy Tenancy,
        bool Ranges,
        long Size,
        bool Compress);

    private sealed record StreamSnap(StreamId Id, long[] Positions);

    private sealed record Snapshot(
        StreamSnap[] Streams,
        long[] TagPositions,
        long[] TypePositions,
        long[] AllPositions,
        long[] TenantPositions,
        Query TagQuery,
        Query TypeQuery,
        Query AllQuery,
        Tag FreshTag);

    [EventTypeName("aaa.layout.extra")]
    private sealed record LayoutExtraEvent(Guid Id, DateTime Timestamp) : IEvent;
}
