using LawnDart;
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventSourcing.Serialization;
using LawnDart.EventStore;
using Npgsql;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>
/// Copy to a new schema. The statements are the ones in docs/POSITION_RANGES.md.
/// A Postgres table cannot change between partitioned and plain in place.
/// </summary>
[Collection("PostgresContract")]
[Trait("Category", "Integration")]
public sealed class PostgresLayoutChangeTests
{
    private const long Small = 10;
    private const long Larger = 20;

    private readonly PostgresContractFixture _fixture;

    public PostgresLayoutChangeTests(PostgresContractFixture fixture) => _fixture = fixture;

    [Theory]
    [InlineData(Tenancy.Shared)]
    [InlineData(Tenancy.Single)]
    public async Task Copy_OffToOn_KeepsPositionsIdsAndReads(Tenancy tenancy)
    {
        var source = await SeedAsync(tenancy, ranges: false, size: Small);
        var target = await OpenAsync(tenancy, ranges: true, size: Small);
        await CopyAsync(source, target, rangesOn: true);
        await AssertCopyAsync(source, target, Small, rangesOn: true);
    }

    [Fact]
    public async Task Copy_OnToOff_AndToADifferentSize_KeepsPositionsIdsAndReads()
    {
        var source = await SeedAsync(Tenancy.Shared, ranges: true, size: Small);
        var off = await OpenAsync(Tenancy.Shared, ranges: false, size: Small);
        await CopyAsync(source, off, rangesOn: false);
        await AssertCopyAsync(source, off, Small, rangesOn: false);

        var resized = await OpenAsync(Tenancy.Shared, ranges: true, size: Larger);
        await CopyAsync(source, resized, rangesOn: true);
        await AssertCopyAsync(source, resized, Larger, rangesOn: true);
    }

    private async Task CopyAsync(Opened source, Opened target, bool rangesOn)
    {
        var old = Quote(source.SchemaName);
        var next = Quote(target.SchemaName);
        await using var connection = await ConnectAsync();
        var sourceTypes = await TextRowsAsync(connection, $"SELECT id, token FROM {old}.event_types ORDER BY id");
        var prefilled = await TextRowsAsync(connection, $"SELECT id, token FROM {next}.event_types ORDER BY id");
        Assert.NotEqual(sourceTypes, prefilled);
        await ExecAsync(connection, $"""
            DELETE FROM {next}.event_types;
            INSERT INTO {next}.event_types OVERRIDING SYSTEM VALUE
            SELECT * FROM {old}.event_types;
            SELECT setval(pg_get_serial_sequence('{target.SchemaName}.event_types', 'id'),
                          (SELECT max(id) FROM {next}.event_types));

            INSERT INTO {next}.tenants SELECT * FROM {old}.tenants WHERE tenant_key <> 0;
            SELECT setval(
                pg_get_serial_sequence('{target.SchemaName}.tenants', 'tenant_key'),
                GREATEST(COALESCE((SELECT max(tenant_key) FROM {next}.tenants), 1), 1),
                COALESCE((SELECT max(tenant_key) FROM {next}.tenants), 0) > 0);

            INSERT INTO {next}.tags OVERRIDING SYSTEM VALUE SELECT * FROM {old}.tags;
            SELECT setval(pg_get_serial_sequence('{target.SchemaName}.tags', 'tag_id'),
                          (SELECT max(tag_id) FROM {next}.tags));

            INSERT INTO {next}.streams OVERRIDING SYSTEM VALUE SELECT * FROM {old}.streams;
            SELECT setval(pg_get_serial_sequence('{target.SchemaName}.streams', 'stream_key'),
                          (SELECT max(stream_key) FROM {next}.streams));
            INSERT INTO {next}.stream_tags SELECT * FROM {old}.stream_tags;

            SELECT setval('{target.SchemaName}.event_position',
                          (SELECT max(global_position) FROM {old}.events), true);
            """);
        if (rangesOn)
            await target.Log.EnsurePartitionsAsync();
        var max = await ScalarAsync(connection, $"SELECT COALESCE(MAX(global_position), 0) FROM {old}.events");
        await ExecAsync(connection, $"""
            INSERT INTO {next}.events
            SELECT * FROM {old}.events
            WHERE global_position BETWEEN 1 AND {max}
            ORDER BY global_position;
            INSERT INTO {next}.event_tags
            SELECT * FROM {old}.event_tags
            WHERE global_position BETWEEN 1 AND {max}
            ORDER BY global_position;
            ANALYZE {next}.events;
            ANALYZE {next}.event_tags;
            ANALYZE {next}.streams;
            ANALYZE {next}.stream_tags;
            """);
        Assert.Equal(sourceTypes, await TextRowsAsync(connection, $"SELECT id, token FROM {next}.event_types ORDER BY id"));
    }

    private async Task AssertCopyAsync(Opened source, Opened target, long size, bool rangesOn)
    {
        var check = await target.Log.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        await using var connection = await ConnectAsync();
        Assert.Equal(await RowsAsync(connection, source.SchemaName, "events"), await RowsAsync(connection, target.SchemaName, "events"));
        Assert.Equal(await RowsAsync(connection, source.SchemaName, "event_tags"), await RowsAsync(connection, target.SchemaName, "event_tags"));
        Assert.Equal(await ContentAsync(connection, source.SchemaName), await ContentAsync(connection, target.SchemaName));
        var before = await SnapshotAsync(source.Store);
        var reader = NewStore(target.SchemaName, target.Tenancy, target.Ranges, target.Size);
        await AssertReadsAsync(reader, before);
        await AssertSubscriptionAsync(source.Subscriptions, reader, before);
        await AssertAppendAsync(reader, target.SchemaName, before, size, rangesOn);
    }

    private async Task AssertReadsAsync(PostgresEventStore store, Snapshot before)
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
        Assert.Equal(expected, await ReadPositionsAsync(target, checkpoint, expected.Length));
        Assert.Equal(expected, await ReadPositionsAsync(source, checkpoint, expected.Length));
    }

    private async Task AssertAppendAsync(PostgresEventStore store, string schema, Snapshot before, long size, bool rangesOn)
    {
        var stream = before.Streams[0].Id;
        var appended = await store.AppendAsync(stream, [new TaggedEvent(ContractEvent.Tick(), [before.FreshTag])]);
        var position = appended.SequencePositions[0];
        Assert.Equal(before.AllPositions[^1] + 1, position);
        await using var connection = await ConnectAsync();
        var table = await ScalarTextAsync(
            connection,
            $"""
            SELECT c.relname
            FROM {Quote(schema)}.events e
            JOIN pg_class c ON c.oid = e.tableoid
            WHERE e.global_position = {position}
            """);
        if (rangesOn)
            Assert.Equal("events_p" + ((position - 1) / size).ToString(System.Globalization.CultureInfo.InvariantCulture), table);
        else
            Assert.Equal("events", table);
    }

    private async Task<Opened> SeedAsync(Tenancy tenancy, bool ranges, long size)
    {
        var opened = await OpenAsync(tenancy, ranges, size, sourceCatalog: true);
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

    private async Task<Opened> OpenAsync(Tenancy tenancy, bool ranges, long size, bool sourceCatalog = false)
    {
        var options = ContractStores.Isolated(tenancy: tenancy, eventTypes: sourceCatalog ? SourceTypes : TargetTypes);
        var opened = await ((PostgresContractBackend)_fixture.Backend).OpenEventStoreAsync(options, configure =>
        {
            configure.PartitionSize = size;
            configure.AllowTinyPartitionsForTests = true;
            configure.PositionPartitioning = ranges;
        });
        return new Opened(opened.SchemaName, opened.Store, (PostgresEventStore)opened.Log, opened.Subscriptions!, tenancy, ranges, size);
    }

    private PostgresEventStore NewStore(string schema, Tenancy tenancy, bool ranges, long size)
    {
        var options = new PostgresEventStoreOptions
        {
            ConnectionString = _fixture.ConnectionString,
            SchemaName = schema,
            Tenancy = tenancy,
            PartitionSize = size,
            AllowTinyPartitionsForTests = true,
            PositionPartitioning = ranges
        };
        return new PostgresEventStore(
            _fixture.ConnectionString,
            new JsonEventSerializer(),
            options,
            session: new EventSession(new JsonEventSerializer(), EventTypeCatalog.Materialize(TargetTypes)));
    }

    private static async Task<Snapshot> SnapshotAsync(IEventStore store)
    {
        var all = await store.ReadByQueryAsync(Query.ForAllTenants());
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
            all.Events.Select(row => row.SequencePosition).ToArray(),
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

    private async Task<NpgsqlConnection> ConnectAsync()
    {
        var connection = new NpgsqlConnection(_fixture.AdminConnectionString);
        await connection.OpenAsync();
        return connection;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task<string> ScalarTextAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (string)(await command.ExecuteScalarAsync())!;
    }

    private static async Task<string> RowsAsync(NpgsqlConnection connection, string schema, string table)
    {
        var sql = table == "events"
            ? $"SELECT global_position, stream_key, version, event_type_id FROM {Quote(schema)}.events ORDER BY global_position"
            : $"SELECT tag_id, global_position, event_type_id FROM {Quote(schema)}.event_tags ORDER BY global_position, tag_id";
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync();
        var lines = new List<string>();
        while (await reader.ReadAsync())
        {
            var parts = new string[reader.FieldCount];
            for (var i = 0; i < reader.FieldCount; i++)
                parts[i] = reader.GetValue(i)?.ToString() ?? "";
            lines.Add(string.Join(',', parts));
        }

        return string.Join('\n', lines);
    }

    private static Task<string> ContentAsync(NpgsqlConnection connection, string schema)
        => TextRowsAsync(connection, $"""
            SELECT md5(
                global_position::text || '|' ||
                tenant_key::text || '|' ||
                schema_version::text || '|' ||
                codec_id::text || '|' ||
                recorded_at::text || '|' ||
                COALESCE(encode(bdata, 'hex'), data::text, '') || '|' ||
                COALESCE(array_to_string(tags, ','), ''))
            FROM {Quote(schema)}.events
            ORDER BY global_position
            """);

    private static async Task<string> TextRowsAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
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

    private static string Quote(string name) => "\"" + name.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";

    private static readonly Type[] SourceTypes = [typeof(LayoutExtraEvent), typeof(ContractTestEvent), typeof(ContractAnotherEvent)];

    private static readonly Type[] TargetTypes = [typeof(ContractTestEvent), typeof(ContractAnotherEvent)];

    private sealed record Opened(
        string SchemaName,
        IEventStore Store,
        PostgresEventStore Log,
        IEventStoreSubscriptions Subscriptions,
        Tenancy Tenancy,
        bool Ranges,
        long Size);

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
