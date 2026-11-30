using System.Text;
using LawnDart;
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventStore;
using Npgsql;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>
/// Tag ids on Postgres: one registry row per tag and tenant, a bounded process
/// cache that only holds committed ids, and conditions that look up any tag the
/// caller does not know after the append locks.
/// </summary>
[Collection("PostgresContract")]
[Trait("Category", "Integration")]
public sealed class PostgresTagIdTests
{
    private static readonly byte[] Payload = "{}"u8.ToArray();
    private readonly PostgresContractFixture _fixture;

    public PostgresTagIdTests(PostgresContractFixture fixture) => _fixture = fixture;

    [Fact]
    public async Task SameTagInTwoTenants_GetsTwoIds_AndReadsStayInTheirTenant()
    {
        var schema = await OpenSchemaAsync(Tenancy.Shared);
        var store = Store(schema, Tenancy.Shared);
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
    public async Task ATagAnotherStoreWrites_IsFoundAfterAMiss_AndTheMissIsNotCached()
    {
        var schema = await OpenSchemaAsync(Tenancy.Shared);
        var reader = Store(schema, Tenancy.Shared);
        var writer = Store(schema, Tenancy.Shared);
        await writer.AppendAsync(StreamId.Parse("acme:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", Tag.Parse("seed:1"))]);
        var tag = Tag.Parse("fresh:" + Guid.NewGuid().ToString("N"));
        var query = Query.FromItems(QueryItem.ByTags(tag)).ForTenant("acme");

        Assert.Empty(await PositionsAsync(reader, query));
        var before = reader.TagIds.Count;

        var written = await writer.AppendAsync(StreamId.Parse("acme:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", tag)]);

        Assert.Equal(before, reader.TagIds.Count);
        Assert.Equal([written.SequencePositions[0]], await PositionsAsync(reader, query));
        var acmeKey = (await RegistryRowsAsync(schema, tag.ToString())).Single().TenantKey;
        Assert.NotNull(reader.TagIds.FindId(acmeKey, tag.ToString()));
        Assert.Equal([written.SequencePositions[0]], await PositionsAsync(Store(schema, Tenancy.Shared), Query.ForAllTenants(QueryItem.ByTags(tag))));
    }

    [Fact]
    public async Task Append_CachesTagIdsOnlyAfterCommit()
    {
        var schema = await OpenSchemaAsync(Tenancy.Single);
        var store = Store(schema, Tenancy.Single);
        var rolledBack = Tag.Parse("rb:" + Guid.NewGuid().ToString("N"));
        await store.AppendAndRollbackAsync("Order:" + Guid.NewGuid().ToString("N"), [Event("order.placed", rolledBack)]);
        Assert.Null(store.TagIds.FindId(0, rolledBack.ToString()));
        Assert.Empty(await RegistryRowsAsync(schema, rolledBack.ToString()));

        var held = Tag.Parse("held:" + Guid.NewGuid().ToString("N"));
        long? seenBeforeCommit = -1;
        store.BeforeAppendCommit = _ =>
        {
            seenBeforeCommit = store.TagIds.FindId(0, held.ToString());
            return Task.CompletedTask;
        };
        await store.AppendAsync(StreamId.Parse("Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", held)]);
        store.BeforeAppendCommit = null;

        Assert.Null(seenBeforeCommit);
        var row = Assert.Single(await RegistryRowsAsync(schema, held.ToString()));
        Assert.Equal(row.TagId, store.TagIds.FindId(0, held.ToString()));

        // A condition failure writes nothing and caches nothing.
        var refused = Tag.Parse("refused:" + Guid.NewGuid().ToString("N"));
        await Assert.ThrowsAsync<ConcurrencyException>(() => store.AppendAsync(
            [Event("order.placed", refused)],
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(held)))));
        Assert.Null(store.TagIds.FindId(0, refused.ToString()));
        Assert.Empty(await RegistryRowsAsync(schema, refused.ToString()));
    }

    [Fact]
    public async Task AKnownTag_DrawsNoIdentityValue()
    {
        var schema = await OpenSchemaAsync(Tenancy.Single);
        var store = Store(schema, Tenancy.Single);
        var tag = Tag.Parse("known:" + Guid.NewGuid().ToString("N"));
        var streamId = StreamId.Parse("Order:" + Guid.NewGuid().ToString("N"));
        await store.AppendAsync(streamId, [Event("order.placed", tag)]);
        var before = await TagIdentityAsync(schema);

        await store.AppendAsync(streamId, [Event("order.placed", tag)], expectedVersion: 1);
        await Store(schema, Tenancy.Single).AppendAsync(streamId, [Event("order.placed", tag)], expectedVersion: 2);

        Assert.Equal(before, await TagIdentityAsync(schema));
    }

    [Fact]
    public async Task NewTagsRepeatedAcrossTheEventsOfOneAppend_GetOneIdEach()
    {
        var schema = await OpenSchemaAsync(Tenancy.Single);
        var store = Store(schema, Tenancy.Single);
        var a = Tag.Parse("a:" + Guid.NewGuid().ToString("N"));
        var b = Tag.Parse("b:" + Guid.NewGuid().ToString("N"));
        var c = Tag.Parse("c:" + Guid.NewGuid().ToString("N"));
        var streamId = StreamId.Parse("Order:" + Guid.NewGuid().ToString("N"));

        var written = await store.AppendAsync(streamId, [Event("order.placed", a, b), Event("order.placed", b, c), Event("order.placed", a)]);

        var ids = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var tag in new[] { a, b, c })
        {
            ids[tag.ToString()] = Assert.Single(await RegistryRowsAsync(schema, tag.ToString())).TagId;
            Assert.Equal(ids[tag.ToString()], store.TagIds.FindId(0, tag.ToString()));
        }

        Assert.Equal(3, ids.Values.Distinct().Count());
        var p = written.SequencePositions;
        var fresh = Store(schema, Tenancy.Single);
        Assert.Equal([p[0], p[2]], await PositionsAsync(fresh, Query.FromItems(QueryItem.ByTags(a))));
        Assert.Equal([p[0], p[1]], await PositionsAsync(fresh, Query.FromItems(QueryItem.ByTags(b))));
        Assert.Equal([p[1]], await PositionsAsync(fresh, Query.FromItems(QueryItem.ByTags(c))));
        Assert.Equal([p[0]], await PositionsAsync(fresh, Query.FromItems(QueryItem.ByTags(a, b))));
        var meta = await fresh.GetStreamAsync(streamId);
        Assert.Equal(new[] { a.ToString(), b.ToString(), c.ToString() }.Order(StringComparer.Ordinal), meta!.Tags.Select(t => t.ToString()));
    }

    [Fact]
    public async Task PassedTagIds_AreCheckedAgainstTheRegistry()
    {
        var schema = await OpenSchemaAsync(Tenancy.Single);
        var store = Store(schema, Tenancy.Single);
        var other = Tag.Parse("other:" + Guid.NewGuid().ToString("N"));
        await store.AppendAsync(StreamId.Parse("Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", other)]);
        var otherId = Assert.Single(await RegistryRowsAsync(schema, other.ToString())).TagId;

        // The cache claims the new tag has the id of another tag, and a second
        // tag has an id with no row.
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
        var meta = await fresh.GetStreamAsync(streamId);
        Assert.Equal(new[] { ghost.ToString(), tag.ToString() }.Order(StringComparer.Ordinal), meta!.Tags.Select(t => t.ToString()));

        // A condition with a wrong cached id still finds the real tag.
        await Assert.ThrowsAsync<ConcurrencyException>(() => store.AppendAsync(
            [Event("order.placed")],
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(tag)), written.SequencePositions[0] - 1)));
    }

    [Fact]
    public async Task PassedTagIdOfAnotherTenant_IsNotTrusted()
    {
        var schema = await OpenSchemaAsync(Tenancy.Shared);
        var store = Store(schema, Tenancy.Shared);
        var tag = Tag.Parse("sku:" + Guid.NewGuid().ToString("N"));
        var seed = Tag.Parse("seed:" + Guid.NewGuid().ToString("N"));
        var acme = await store.AppendAsync(StreamId.Parse("acme:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", tag)]);
        await store.AppendAsync(StreamId.Parse("beta:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", seed)]);
        var acmeRow = Assert.Single(await RegistryRowsAsync(schema, tag.ToString()));
        var betaKey = Assert.Single(await RegistryRowsAsync(schema, seed.ToString())).TenantKey;
        Assert.NotEqual(acmeRow.TenantKey, betaKey);

        // The cache claims the tag has the acme id in beta. The text matches, the tenant does not.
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

    [Theory]
    [InlineData(Tenancy.Single)]
    [InlineData(Tenancy.Shared)]
    public async Task ConditionOnATagTheWriterHasNotSeen_FailsWhenAnotherWriterCommittedIt(Tenancy tenancy)
    {
        var schema = await OpenSchemaAsync(tenancy);
        var writerA = Store(schema, tenancy);
        var writerB = Store(schema, tenancy);
        var metadata = tenancy == Tenancy.Shared ? Encoding.UTF8.GetBytes("""{"TenantId":"acme"}""") : default;
        var prefix = tenancy == Tenancy.Shared ? "acme:" : "";
        var seed = await writerA.AppendAsync(StreamId.Parse(prefix + "Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", Tag.Parse("seed:1"))]);
        var after = seed.SequencePositions[0];

        var tag = Tag.Parse("new:" + Guid.NewGuid().ToString("N"));
        await writerB.AppendAsync(StreamId.Parse(prefix + "Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", tag)]);
        Assert.Null(writerA.TagIds.FindId(tenancy == Tenancy.Shared ? 1 : 0, tag.ToString()));

        var query = tenancy == Tenancy.Shared
            ? Query.FromItems(QueryItem.ByTags(tag)).ForTenant("acme")
            : Query.FromItems(QueryItem.ByTags(tag));
        await Assert.ThrowsAsync<ConcurrencyException>(() => writerA.AppendAsync(
            [new AppendEvent("order.checked", Payload, metadata, tags: [Tag.Parse("check:1")])],
            AppendCondition.FailIfMatches(query, after)));

        if (tenancy == Tenancy.Shared)
        {
            await Assert.ThrowsAsync<ConcurrencyException>(() => Store(schema, tenancy).AppendAsync(
                [new AppendEvent("order.checked", Payload, metadata)],
                AppendCondition.FailIfMatches(Query.ForAllTenants(QueryItem.ByTags(tag)), after)));

            // The same tag in another tenant does not match a condition for this tenant.
            var otherMetadata = Encoding.UTF8.GetBytes("""{"TenantId":"beta"}""");
            await Store(schema, tenancy).AppendAsync(
                [new AppendEvent("order.checked", Payload, otherMetadata)],
                AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(tag)).ForTenant("beta"), after));
        }
    }

    [Fact]
    public async Task AReadAcrossTenants_FindsATenantThatRegisteredTheTagAfterItsIdsWereCached()
    {
        var schema = await OpenSchemaAsync(Tenancy.Shared);
        var reader = Store(schema, Tenancy.Shared);
        var writer = Store(schema, Tenancy.Shared);
        var tag = Tag.Parse("late:" + Guid.NewGuid().ToString("N"));
        var item = QueryItem.ByTags(tag);
        async Task<long> Append(string tenant, Tag written)
            => (await writer.AppendAsync(StreamId.Parse(tenant + ":Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", written)])).SequencePositions[0];

        var acme = await Append("acme", tag);
        var beta = await Append("beta", tag);
        Assert.Equal([acme, beta], await PositionsAsync(reader, Query.ForAllTenants(item), limit: 50));
        Assert.Equal(2, reader.TagTextIds.Find(tag.ToString())!.Count);

        // The cached list misses gamma. Only gamma's event is after the start, so the
        // page would be empty without the registry count.
        var gamma = await Append("gamma", tag);
        Assert.Equal([gamma], await PositionsAsync(reader, Query.ForAllTenants(item), limit: 50, from: gamma));
        Assert.Equal(3, reader.TagTextIds.Find(tag.ToString())!.Count);

        // A page with rows carries the count in its own rows.
        var delta = await Append("delta", tag);
        Assert.Equal([acme, beta, gamma, delta], await PositionsAsync(reader, Query.ForAllTenants(item), limit: 50));
        Assert.Equal([acme, beta, gamma, delta], await PositionsAsync(reader, Query.ForAllTenants(item)));
        Assert.Equal(4, reader.TagTextIds.Find(tag.ToString())!.Count);

        var epsilon = await Append("epsilon", tag);
        Assert.Equal(epsilon, await reader.GetMaxSequencePositionAsync(Query.ForAllTenants(item)));
        Assert.Equal(5, reader.TagTextIds.Find(tag.ToString())!.Count);

        // A list that claims too much is also caught: an id of another text never
        // matches this text's events, and the count differs.
        var other = Tag.Parse("other:" + Guid.NewGuid().ToString("N"));
        var otherPosition = await Append("acme", other);
        var otherId = (await RegistryRowsAsync(schema, other.ToString())).Single();
        reader.TagTextIds.Set(tag.ToString(), [.. reader.TagTextIds.Find(tag.ToString())!, new(otherId.TenantKey, otherId.TagId)]);
        var all = await PositionsAsync(reader, Query.ForAllTenants(item), limit: 50);
        Assert.Equal([acme, beta, gamma, delta, epsilon], all);
        Assert.DoesNotContain(otherPosition, all);
    }

    [Fact]
    public async Task TagIdsAboveTheIntRange_AreWrittenReadAndChecked()
    {
        var schema = await OpenSchemaAsync(Tenancy.Shared);
        await using (var connection = new NpgsqlConnection(_fixture.AdminConnectionString))
        {
            await connection.OpenAsync();
            await using var restart = new NpgsqlCommand($"ALTER TABLE {Quote(schema)}.tags ALTER COLUMN tag_id RESTART WITH 3000000000", connection);
            await restart.ExecuteNonQueryAsync();
        }

        var store = Store(schema, Tenancy.Shared);
        var tag = Tag.Parse("big:" + Guid.NewGuid().ToString("N"));
        var second = Tag.Parse("big2:" + Guid.NewGuid().ToString("N"));
        var streamId = StreamId.Parse("acme:Order:" + Guid.NewGuid().ToString("N"));
        var first = await store.AppendAsync(streamId, [Event("order.placed", tag, second)]);
        var row = Assert.Single(await RegistryRowsAsync(schema, tag.ToString()));
        Assert.True(row.TagId > int.MaxValue);
        Assert.Equal(row.TagId, store.TagIds.FindId(row.TenantKey, tag.ToString()));

        // The cached id goes back to the function on the next append.
        var next = await store.AppendAsync(streamId, [Event("order.placed", tag)], expectedVersion: 1);
        Assert.Single(await RegistryRowsAsync(schema, tag.ToString()));

        var fresh = Store(schema, Tenancy.Shared);
        var expected = new List<long> { first.SequencePositions[0], next.SequencePositions[0] };
        Assert.Equal(expected, await PositionsAsync(fresh, Query.FromItems(QueryItem.ByTags(tag)).ForTenant("acme")));
        Assert.Equal(expected, await PositionsAsync(fresh, Query.ForAllTenants(QueryItem.ByTags(tag)), limit: 10));
        Assert.Equal([first.SequencePositions[0]], await PositionsAsync(fresh, Query.ForAllTenants(QueryItem.ByTags(tag, second)), limit: 10));
        var acmeMetadata = Encoding.UTF8.GetBytes("""{"TenantId":"acme"}""");
        await Assert.ThrowsAsync<ConcurrencyException>(() => fresh.AppendAsync(
            [new AppendEvent("order.checked", Payload, acmeMetadata, tags: [Tag.Parse("x:" + Guid.NewGuid().ToString("N"))])],
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(tag, second)).ForTenant("acme"), first.SequencePositions[0] - 1)));
        await Assert.ThrowsAsync<ConcurrencyException>(() => fresh.AppendAsync(
            [new AppendEvent("order.checked", Payload, acmeMetadata)],
            AppendCondition.FailIfMatches(Query.ForAllTenants(QueryItem.ByTags(tag)), next.SequencePositions[0] - 1)));
    }

    [Fact]
    public async Task ManyTags_ReadsAndConditions()
    {
        var schema = await OpenSchemaAsync(Tenancy.Shared);
        var store = Store(schema, Tenancy.Shared);
        var run = Guid.NewGuid().ToString("N")[..8];
        var tags = Enumerable.Range(1, 16).Select(i => Tag.Parse("m" + i + ":" + run)).ToArray();
        var rare = tags[15];
        var common = tags[..15];
        var missing = Tag.Parse("missing:" + run);

        var acme = "acme:Order:" + Guid.NewGuid().ToString("N");
        var start = await store.AppendAsync(StreamId.Parse(acme), [Event("order.placed", Tag.Parse("start:" + run))]);
        var after = start.SequencePositions[0];
        var all = await store.AppendAsync(StreamId.Parse(acme), [Event("order.placed", tags)], expectedVersion: 1);
        await store.AppendAsync(StreamId.Parse(acme), [Event("order.placed", common), Event("order.placed", common)], expectedVersion: 2);
        var shipped = await store.AppendAsync(StreamId.Parse(acme), [Event("order.shipped", tags)], expectedVersion: 4);
        var beta = await store.AppendAsync(StreamId.Parse("beta:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", tags)]);

        // Half the tags in one tenant and half in another: no single event has all of them.
        await store.AppendAsync(StreamId.Parse("gamma:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", Tag.Parse("s:" + run))]);
        await store.AppendAsync(StreamId.Parse("delta:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", Tag.Parse("t:" + run))]);
        var su = await store.AppendAsync(StreamId.Parse("delta:Order:" + Guid.NewGuid().ToString("N")), [Event("order.placed", Tag.Parse("s:" + run), Tag.Parse("u:" + run))]);
        var split = QueryItem.ByTags(Tag.Parse("s:" + run), Tag.Parse("t:" + run));

        foreach (var reader in new[] { store, Store(schema, Tenancy.Shared) })
        {
            Assert.Equal([all.SequencePositions[0], shipped.SequencePositions[0]], await PositionsAsync(reader, Query.FromItems(QueryItem.ByTags(tags)).ForTenant("acme")));
            Assert.Equal(4, (await PositionsAsync(reader, Query.FromItems(QueryItem.ByTags(common)).ForTenant("acme"))).Count);
            Assert.Equal([all.SequencePositions[0], shipped.SequencePositions[0]], await PositionsAsync(reader, Query.FromItems(QueryItem.ByTags([.. common, rare])).ForTenant("acme")));
            Assert.Empty(await PositionsAsync(reader, Query.FromItems(QueryItem.ByTags([.. tags, missing])).ForTenant("acme")));
            Assert.Equal([shipped.SequencePositions[0]], await PositionsAsync(reader, Query.FromItems(QueryItem.ByTypeAndTags(["order.shipped"], tags)).ForTenant("acme")));
            Assert.Equal([all.SequencePositions[0], shipped.SequencePositions[0], beta.SequencePositions[0]], await PositionsAsync(reader, Query.ForAllTenants(QueryItem.ByTags(tags))));
            Assert.Equal([shipped.SequencePositions[0]], await PositionsAsync(reader, Query.ForAllTenants(QueryItem.ByTypeAndTags(["order.shipped"], tags))));
            Assert.Empty(await PositionsAsync(reader, Query.ForAllTenants(QueryItem.ByTags([.. tags, missing]))));
            Assert.Empty(await PositionsAsync(reader, Query.ForAllTenants(split)));
            Assert.Equal([su.SequencePositions[0]], await PositionsAsync(reader, Query.ForAllTenants(QueryItem.ByTags(Tag.Parse("s:" + run), Tag.Parse("u:" + run)))));
            Assert.Equal(beta.SequencePositions[0], await reader.GetMaxSequencePositionAsync(Query.ForAllTenants(QueryItem.ByTags(tags))));
            Assert.Equal([all.SequencePositions[0]], await PositionsAsync(reader, Query.FromItems(QueryItem.ByTags(tags)).ForTenant("acme"), limit: 1));
            // Across tenants the outer read takes the page in position order.
            Assert.Equal([all.SequencePositions[0], shipped.SequencePositions[0]], await PositionsAsync(reader, Query.ForAllTenants(QueryItem.ByTags(tags)), limit: 2));
            Assert.Equal([shipped.SequencePositions[0], beta.SequencePositions[0]], await PositionsAsync(reader, Query.ForAllTenants(QueryItem.ByTags(tags)), from: all.SequencePositions[0] + 1, limit: 2));
            Assert.Equal([beta.SequencePositions[0]], await PositionsAsync(reader, Query.ForAllTenants(QueryItem.ByTags(tags[0])), from: shipped.SequencePositions[0] + 1, limit: 1));
            Assert.Equal([shipped.SequencePositions[0]], await PositionsAsync(reader, Query.FromItems(QueryItem.ByTags(tags)).ForTenant("acme"), from: all.SequencePositions[0] + 1));
        }

        var acmeMetadata = Encoding.UTF8.GetBytes("""{"TenantId":"acme"}""");
        var gammaMetadata = Encoding.UTF8.GetBytes("""{"TenantId":"gamma"}""");
        Task<AppendResult> Check(Query query, long? position, byte[]? metadata = null)
            => Store(schema, Tenancy.Shared).AppendAsync(
                [new AppendEvent("order.checked", Payload, metadata ?? acmeMetadata)],
                AppendCondition.FailIfMatches(query, position));

        await Assert.ThrowsAsync<ConcurrencyException>(() => Check(Query.FromItems(QueryItem.ByTags(tags)).ForTenant("acme"), after));
        await Assert.ThrowsAsync<ConcurrencyException>(() => Check(Query.FromItems(QueryItem.ByTags([.. common, rare])).ForTenant("acme"), all.SequencePositions[0]));
        await Assert.ThrowsAsync<ConcurrencyException>(() => Check(Query.FromItems(QueryItem.ByTypeAndTags(["order.shipped"], tags)).ForTenant("acme"), after));
        await Assert.ThrowsAsync<ConcurrencyException>(() => Check(Query.ForAllTenants(QueryItem.ByTags(tags)), shipped.SequencePositions[0]));
        await Check(Query.FromItems(QueryItem.ByTags(tags)).ForTenant("acme"), shipped.SequencePositions[0]);
        await Check(Query.FromItems(QueryItem.ByTags([.. tags, missing])).ForTenant("acme"), after);
        await Check(Query.FromItems(QueryItem.ByTypeAndTags(["order.shipped"], tags)).ForTenant("acme"), shipped.SequencePositions[0]);
        await Check(Query.ForAllTenants(QueryItem.ByTags([.. tags, missing])), after);
        await Check(Query.ForAllTenants(split), after, gammaMetadata);
        await Assert.ThrowsAsync<ConcurrencyException>(() => Check(
            Query.ForAllTenants(QueryItem.ByTags(Tag.Parse("s:" + run), Tag.Parse("u:" + run))), after, gammaMetadata));
    }

    private async Task<string> OpenSchemaAsync(Tenancy tenancy)
        => (await _fixture.Backend.OpenEventStoreAsync(ContractStores.Isolated(tenancy: tenancy))).SchemaName;

    private PostgresEventStore Store(string schema, Tenancy tenancy) => new(
        _fixture.ConnectionString,
        options: new PostgresEventStoreOptions
        {
            ConnectionString = _fixture.ConnectionString,
            MigrationConnectionString = _fixture.AdminConnectionString,
            SchemaName = schema,
            Tenancy = tenancy,
            PartitionSize = PostgresContractBackend.TestPartitionSize,
            AllowTinyPartitionsForTests = true
        });

    private static AppendEvent Event(string type, params Tag[] tags)
        => new(type, Payload, tags: tags);

    private static async Task<List<long>> PositionsAsync(IEventLog log, Query query, int? limit = null, long? from = null)
        => (await log.ReadByQueryAsync(query, fromSequencePosition: from, limit: limit)).Events.Select(e => e.SequencePosition).ToList();

    private async Task<List<(long TagId, int TenantKey)>> RegistryRowsAsync(string schema, string tag)
    {
        await using var connection = new NpgsqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            $"SELECT tag_id, tenant_key FROM {Quote(schema)}.tags WHERE tag = @tag ORDER BY tag_id",
            connection);
        command.Parameters.AddWithValue("tag", tag);
        var rows = new List<(long, int)>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            rows.Add((reader.GetInt64(0), reader.GetInt32(1)));
        return rows;
    }

    private async Task<long?> TagIdentityAsync(string schema)
    {
        await using var connection = new NpgsqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            "SELECT pg_catalog.pg_sequence_last_value(pg_get_serial_sequence(format('%I.tags', @schema::text), 'tag_id')::regclass)",
            connection);
        command.Parameters.AddWithValue("schema", schema);
        var value = await command.ExecuteScalarAsync();
        return value is long number ? number : null;
    }

    private static string Quote(string identifier)
        => "\"" + identifier.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
}
