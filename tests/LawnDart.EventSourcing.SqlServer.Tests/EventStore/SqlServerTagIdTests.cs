using System.Data;
using LawnDart;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventStore;
using Microsoft.Data.SqlClient;
using Testcontainers.MsSql;

namespace LawnDart.EventSourcing.SqlServer.Tests.EventStore;

/// <summary>
/// SQL Server tag ids: one registry row per tag and tenant, a bounded cache filled
/// only from committed rows, and reads that resolve a miss in the same command.
/// </summary>
[Trait("Category", "Integration")]
public sealed class SqlServerTagIdTests : IAsyncLifetime
{
    private static readonly byte[] Payload = "{}"u8.ToArray();
    private MsSqlContainer? _container;
    private string _connectionString = "";

    public async Task InitializeAsync()
    {
        _container = await MsSqlContainerStartup.StartAsync(() =>
            new MsSqlBuilder(MsSqlTestImage.Server2025)
                .WithPassword("Test123!")
                .Build());
        _connectionString = _container.GetConnectionString();
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
            await _container.DisposeAsync();
    }

    [Fact]
    public async Task SameTagInTwoTenants_GetsTwoIds_AndReadsStayInTheirTenant()
    {
        var schema = SchemaName();
        var store = await OpenAsync(schema, Tenancy.Shared);
        var tag = Tag.Parse("sku:" + Guid.NewGuid().ToString("N"));
        var acme = await store.AppendAsync(StreamId.Parse("acme:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", tag)]);
        var beta = await store.AppendAsync(StreamId.Parse("beta:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", tag)]);

        var rows = await RegistryRowsAsync(schema, tag.ToString());
        Assert.Equal(2, rows.Count);
        Assert.Equal(2, rows.Select(row => row.TenantKey).Distinct().Count());
        Assert.NotEqual(rows[0].TagId, rows[1].TagId);

        var item = QueryItem.ByTags(tag);
        Assert.Equal([acme.SequencePositions[0]], await PositionsAsync(store, Query.FromItems(item).ForTenant("acme")));
        Assert.Equal([beta.SequencePositions[0]], await PositionsAsync(store, Query.FromItems(item).ForTenant("beta")));
        Assert.Equal([acme.SequencePositions[0], beta.SequencePositions[0]], await PositionsAsync(store, Query.ForAllTenants(item)));
        Assert.Empty(await PositionsAsync(store, Query.FromItems(item).ForTenant("gamma")));

        var fresh = Store(schema, Tenancy.Shared);
        Assert.Equal(beta.SequencePositions[0], await fresh.GetMaxSequencePositionAsync(Query.ForAllTenants(item)));
        Assert.Equal(acme.SequencePositions[0], await fresh.GetMaxSequencePositionAsync(Query.FromItems(item).ForTenant("acme")));
    }

    [Fact]
    public async Task Startup_LeavesTheCacheEmpty_AndAMissIsNotCached()
    {
        var schema = SchemaName();
        var writer = await OpenAsync(schema, Tenancy.Shared);
        Assert.Equal(0, writer.TagIds.Count);
        var tag = Tag.Parse("sku:" + Guid.NewGuid().ToString("N"));
        var written = await writer.AppendAsync(StreamId.Parse("acme:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", tag)]);

        var reader = Store(schema, Tenancy.Shared);
        Assert.Equal(0, reader.TagIds.Count);
        var missing = Query.FromItems(QueryItem.ByTags(Tag.Parse("missing:" + Guid.NewGuid().ToString("N")))).ForTenant("acme");
        Assert.Empty(await PositionsAsync(reader, missing));
        Assert.Equal(0, reader.TagIds.Count);

        var query = Query.FromItems(QueryItem.ByTags(tag)).ForTenant("acme");
        Assert.Equal([written.SequencePositions[0]], await PositionsAsync(reader, query));
        var acmeKey = (await RegistryRowsAsync(schema, tag.ToString())).Single().TenantKey;
        Assert.Equal((await RegistryRowsAsync(schema, tag.ToString())).Single().TagId, reader.TagIds.FindId(acmeKey, tag.ToString()));
    }

    [Fact]
    public async Task Append_CachesTagIdsOnlyAfterCommit_AndAKnownTagDrawsNoIdentity()
    {
        var schema = SchemaName();
        var store = await OpenAsync(schema, Tenancy.Single);
        var held = Tag.Parse("held:" + Guid.NewGuid().ToString("N"));
        long? seenBeforeCommit = -1;
        store.BeforeAppendCommit = _ =>
        {
            seenBeforeCommit = store.TagIds.FindId(0, held.ToString());
            return Task.CompletedTask;
        };
        var streamId = StreamId.Parse("Order:" + Guid.NewGuid().ToString("N"));
        await store.AppendAsync(streamId, [Event("order.placed", held)]);
        store.BeforeAppendCommit = null;

        Assert.Null(seenBeforeCommit);
        var row = Assert.Single(await RegistryRowsAsync(schema, held.ToString()));
        Assert.Equal(row.TagId, store.TagIds.FindId(0, held.ToString()));

        var before = await TagIdentityAsync(schema);
        await store.AppendAsync(streamId, [Event("order.placed", held)], expectedVersion: 1);
        await Store(schema, Tenancy.Single).AppendAsync(streamId, [Event("order.placed", held)], expectedVersion: 2);
        Assert.Equal(before, await TagIdentityAsync(schema));

        var rolled = Tag.Parse("rb:" + Guid.NewGuid().ToString("N"));
        store.CommitHook = async (transaction, token) =>
        {
            await transaction.RollbackAsync(token);
            throw new InvalidOperationException("rolled back");
        };
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            store.AppendAsync(streamId, [Event("order.placed", rolled)], expectedVersion: 3));
        Assert.Null(store.TagIds.FindId(0, rolled.ToString()));
        Assert.Empty(await RegistryRowsAsync(schema, rolled.ToString()));
    }

    [Fact]
    public async Task NewTags_AreInsertedInTextOrder_AndGetOneIdEach()
    {
        var schema = SchemaName();
        var store = await OpenAsync(schema, Tenancy.Single);
        var run = Guid.NewGuid().ToString("N");
        var b = Tag.Parse("b:" + run);
        var a = Tag.Parse("a:" + run);
        var streamId = StreamId.Parse("Order:" + Guid.NewGuid().ToString("N"));
        await store.AppendAsync(streamId, [Event("order.placed", b, a)]);

        var aId = Assert.Single(await RegistryRowsAsync(schema, a.ToString())).TagId;
        var bId = Assert.Single(await RegistryRowsAsync(schema, b.ToString())).TagId;
        Assert.True(aId < bId);
        Assert.Equal(aId, store.TagIds.FindId(0, a.ToString()));
        Assert.Equal(bId, store.TagIds.FindId(0, b.ToString()));
    }

    [Fact]
    public async Task PassedTagId_OfAnotherText_IsIgnored()
    {
        var schema = SchemaName();
        var store = await OpenAsync(schema, Tenancy.Single);
        var other = Tag.Parse("other:" + Guid.NewGuid().ToString("N"));
        await store.AppendAsync(StreamId.Parse("Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", other)]);
        var otherId = Assert.Single(await RegistryRowsAsync(schema, other.ToString())).TagId;

        var tag = Tag.Parse("real:" + Guid.NewGuid().ToString("N"));
        var ghost = Tag.Parse("ghost:" + Guid.NewGuid().ToString("N"));
        store.TagIds.Add(0, tag.ToString(), otherId);
        store.TagIds.Add(0, ghost.ToString(), 9_000_000_000);
        var streamId = StreamId.Parse("Order:" + Guid.NewGuid().ToString("N"));
        var written = await store.AppendAsync(streamId, [Event("order.placed", tag, ghost)]);

        var realId = Assert.Single(await RegistryRowsAsync(schema, tag.ToString())).TagId;
        Assert.NotEqual(otherId, realId);
        Assert.Single(await RegistryRowsAsync(schema, ghost.ToString()));
        var fresh = Store(schema, Tenancy.Single);
        Assert.Equal([written.SequencePositions[0]], await PositionsAsync(fresh, Query.FromItems(QueryItem.ByTags(tag, ghost))));
        Assert.DoesNotContain(written.SequencePositions[0], await PositionsAsync(fresh, Query.FromItems(QueryItem.ByTags(other))));
    }

    [Fact]
    public async Task PassedTagId_OfAnotherTenant_IsIgnored()
    {
        var schema = SchemaName();
        var store = await OpenAsync(schema, Tenancy.Shared);
        var tag = Tag.Parse("sku:" + Guid.NewGuid().ToString("N"));
        var seed = Tag.Parse("seed:" + Guid.NewGuid().ToString("N"));
        var acme = await store.AppendAsync(StreamId.Parse("acme:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", tag)]);
        await store.AppendAsync(StreamId.Parse("beta:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", seed)]);
        var acmeRow = Assert.Single(await RegistryRowsAsync(schema, tag.ToString()));
        var betaKey = Assert.Single(await RegistryRowsAsync(schema, seed.ToString())).TenantKey;
        Assert.NotEqual(acmeRow.TenantKey, betaKey);

        store.TagIds.Add(betaKey, tag.ToString(), acmeRow.TagId);
        var beta = await store.AppendAsync(StreamId.Parse("beta:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", tag)]);

        var rows = await RegistryRowsAsync(schema, tag.ToString());
        Assert.Equal(2, rows.Count);
        var betaId = rows.Single(row => row.TenantKey == betaKey).TagId;
        Assert.NotEqual(acmeRow.TagId, betaId);
        var fresh = Store(schema, Tenancy.Shared);
        var item = QueryItem.ByTags(tag);
        Assert.Equal([acme.SequencePositions[0]], await PositionsAsync(fresh, Query.FromItems(item).ForTenant("acme")));
        Assert.Equal([beta.SequencePositions[0]], await PositionsAsync(fresh, Query.FromItems(item).ForTenant("beta")));
        Assert.Equal([acme.SequencePositions[0], beta.SequencePositions[0]], await PositionsAsync(fresh, Query.ForAllTenants(item)));
    }

    [Fact]
    public async Task Condition_OnATagTheWriterHasNotSeen_FailsWhenAnotherWriterCommittedIt()
    {
        var schema = SchemaName();
        var writerA = await OpenAsync(schema, Tenancy.Shared);
        var writerB = Store(schema, Tenancy.Shared);
        var metadata = """{"TenantId":"acme"}"""u8.ToArray();
        var seed = await writerA.AppendAsync(
            StreamId.Parse("acme:Order:" + Guid.NewGuid().ToString("N")),
            [Event("order.placed", Tag.Parse("seed:1"))]);
        var tag = Tag.Parse("new:" + Guid.NewGuid().ToString("N"));
        await writerB.AppendAsync(StreamId.Parse("acme:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", tag)]);
        var acmeKey = (await RegistryRowsAsync(schema, tag.ToString())).Single().TenantKey;
        Assert.Null(writerA.TagIds.FindId(acmeKey, tag.ToString()));

        await Assert.ThrowsAsync<ConcurrencyException>(() => writerA.AppendAsync(
            [new AppendEvent("order.checked", Payload, metadata, tags: [Tag.Parse("check:1")])],
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(tag)).ForTenant("acme"), seed.SequencePositions[0])));
        Assert.Null(writerA.TagIds.FindId(acmeKey, tag.ToString()));

        await Assert.ThrowsAsync<ConcurrencyException>(() => Store(schema, Tenancy.Shared).AppendAsync(
            [new AppendEvent("order.checked", Payload, metadata)],
            AppendCondition.FailIfMatches(Query.ForAllTenants(QueryItem.ByTags(tag)), seed.SequencePositions[0])));
    }

    [Fact]
    public async Task TagStreamPage_JoinsOnTheText_AndGetStreamsByTag_RequiresTheTenant()
    {
        var schema = SchemaName();
        var store = await OpenAsync(schema, Tenancy.Shared);
        var tag = Tag.Parse("kind:" + Guid.NewGuid().ToString("N"));
        var other = Tag.Parse("other:" + Guid.NewGuid().ToString("N"));
        var acmeId = StreamId.Parse("acme:Order:" + Guid.NewGuid().ToString("N"));
        var betaId = StreamId.Parse("beta:Order:" + Guid.NewGuid().ToString("N"));
        await store.AppendAsync(acmeId, [Event("order.placed", tag)]);
        await store.AppendAsync(betaId, [Event("order.placed", other)]);

        var page = await store.ListStreamsAsync(new StreamListFilter { Tag = tag });
        Assert.Equal([acmeId], page.Streams.Select(stream => stream.StreamId).ToArray());
        Assert.Equal([acmeId], (await store.GetStreamsByTagAsync(tag)).Select(stream => stream.StreamId).ToArray());

        var acmeTagId = Assert.Single(await RegistryRowsAsync(schema, tag.ToString())).TagId;
        await ExecAsync($"""
            INSERT INTO [{schema}].[stream_tags] (tag_id, stream_key)
            SELECT {acmeTagId}, stream_key FROM [{schema}].[streams] WHERE stream_id = N'{betaId}'
            """);

        Assert.Equal([acmeId], (await store.GetStreamsByTagAsync(tag)).Select(stream => stream.StreamId).ToArray());
        var listed = await store.ListStreamsAsync(new StreamListFilter { Tag = tag });
        Assert.Equal(
            new[] { acmeId.ToString(), betaId.ToString() }.Order(StringComparer.Ordinal),
            listed.Streams.Select(stream => stream.StreamId.ToString()).Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task Format7_WithAnIntTagId_AndNoTenantKey_IsRefusedWithoutAlteration()
    {
        var schema = SchemaName();
        await ExecAsync($"""
            EXEC('CREATE SCHEMA [{schema}]');
            CREATE TABLE [{schema}].[schema_info] (
                [component] NVARCHAR(128) NOT NULL PRIMARY KEY,
                [format] INT NOT NULL,
                [partition_count] INT NOT NULL,
                [partitioning] BIT NOT NULL,
                [updated_at] DATETIME2 NOT NULL,
                [partition_size] BIGINT NULL);
            INSERT INTO [{schema}].[schema_info] ([component], [format], [partition_count], [partitioning], [updated_at], [partition_size])
            VALUES (N'events', 7, 0, 0, SYSUTCDATETIME(), NULL);
            CREATE TABLE [{schema}].[tags] (
                [tag_id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY,
                [tag] NVARCHAR(256) NOT NULL UNIQUE);
            """);

        var store = Store(schema, Tenancy.Single);
        var ex = await Assert.ThrowsAsync<IncompatibleEventStoreSchemaException>(() => store.InitializeSchemaAsync());
        Assert.Equal("7", ex.FoundFormat);
        Assert.Contains("earlier table layout", ex.Message, StringComparison.Ordinal);
        Assert.Equal(56, Convert.ToInt32(await ScalarAsync($"""
            SELECT c.system_type_id FROM sys.columns c
            WHERE c.object_id = OBJECT_ID(N'[{schema}].[tags]') AND c.name = N'tag_id'
            """)));
        Assert.Equal(0, Convert.ToInt32(await ScalarAsync($"""
            SELECT COUNT(*) FROM sys.columns
            WHERE object_id = OBJECT_ID(N'[{schema}].[tags]') AND name = N'tenant_key'
            """)));

        var check = await store.VerifySchemaAsync();
        Assert.False(check.Matches);
        Assert.Equal("7", check.FoundFormat);
    }

    [Fact]
    public async Task TypeIndex_IsCreated_AndVerifyReportsItWhenItIsMissing()
    {
        var schema = SchemaName();
        var store = await OpenAsync(schema, Tenancy.Single);
        Assert.Equal(1, Convert.ToInt32(await ScalarAsync($"""
            SELECT COUNT(*) FROM sys.indexes
            WHERE name = N'ix_event_tags_type' AND object_id = OBJECT_ID(N'[{schema}].[event_tags]')
            """)));
        Assert.True((await store.VerifySchemaAsync()).Matches);

        await ExecAsync($"DROP INDEX [ix_event_tags_type] ON [{schema}].[event_tags]");
        var check = await store.VerifySchemaAsync();
        Assert.False(check.Matches);
        Assert.Contains("ix_event_tags_type", check.Missing);
    }

    private async Task<SqlServerEventStore> OpenAsync(string schema, Tenancy tenancy)
    {
        var store = Store(schema, tenancy);
        await store.InitializeSchemaAsync();
        return store;
    }

    private SqlServerEventStore Store(string schema, Tenancy tenancy)
        => new(_connectionString, options: new SqlServerEventStoreOptions { SchemaName = schema, Tenancy = tenancy });

    private static AppendEvent Event(string type, params Tag[] tags)
        => new(type, Payload, tags: tags);

    private static async Task<List<long>> PositionsAsync(IEventLog log, Query query)
        => (await log.ReadByQueryAsync(query)).Events.Select(e => e.SequencePosition).ToList();

    private async Task<List<(long TagId, int TenantKey)>> RegistryRowsAsync(string schema, string tag)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(
            $"SELECT tag_id, tenant_key FROM [{schema}].[tags] WHERE tag = @tag ORDER BY tag_id",
            connection);
        command.Parameters.Add("@tag", SqlDbType.NVarChar, 256).Value = tag;
        var rows = new List<(long, int)>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            rows.Add((reader.GetInt64(0), reader.GetInt32(1)));
        return rows;
    }

    private async Task<long> TagIdentityAsync(string schema)
    {
        var value = await ScalarAsync($"SELECT CONVERT(bigint, IDENT_CURRENT(N'[{schema}].[tags]'))");
        return Convert.ToInt64(value);
    }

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

    private static string SchemaName()
        => "t" + Guid.NewGuid().ToString("N");
}
