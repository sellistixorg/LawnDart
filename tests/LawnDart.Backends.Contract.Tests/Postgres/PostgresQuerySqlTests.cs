using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventStore;
using Entry = LawnDart.EventSourcing.Postgres.EventStore.PostgresTagIntersect.TagIdEntry;

namespace LawnDart.Backends.Contract.Tests;

public sealed class PostgresQuerySqlTests
{
    private static readonly PostgresNames Names = new(new PostgresEventStoreOptions { ConnectionString = "Host=localhost" });

    private static PostgresQuerySql.Result Build(Query query, Func<string, IReadOnlyList<Entry>> tagIds, int? tenantKey = null, int? limit = 50)
        => PostgresQuerySql.Build(Names, query, _ => 1, tagIds, tenantKey, null, null, null, limit, PostgresQuerySql.Mode.Events);

    private static Func<string, IReadOnlyList<Entry>> Ids(Dictionary<string, Entry[]> ids)
        => tag => ids.TryGetValue(tag, out var found) ? found : [];

    [Fact]
    public void ATagWithNoId_MatchesNothing_AndNoQueryIsBuilt()
    {
        var result = Build(Query.ForAllTenants(QueryItem.ByTags(Tag.Parse("order:1"))), _ => []);

        Assert.True(result.ShortCircuited);
        Assert.Equal("", result.Sql);
    }

    [Fact]
    public void AnItemWithAnUnknownTag_IsLeftOut_AndTheOtherItemStays()
    {
        var ids = Ids(new(StringComparer.Ordinal) { ["order:1"] = [new(1, 11)] });
        var result = Build(
            Query.ForAllTenants(QueryItem.ByTags(Tag.Parse("order:1")), QueryItem.ByTags(Tag.Parse("order:1"), Tag.Parse("order:2"))),
            ids);

        Assert.False(result.ShortCircuited);
        Assert.DoesNotContain("UNION", result.Sql, StringComparison.Ordinal);
        Assert.Contains("t0.tag_id = ANY(@tag_0_0)", result.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("@tag_1_", result.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void AReadAcrossTenants_MatchesEachTagOnAnyTenantsId()
    {
        // order:1 exists in tenants 1 and 2, order:2 only in tenant 2. Each tag is matched
        // on its own ids, so a position needs a row for both tags, and one position is one
        // event in one tenant.
        var ids = Ids(new(StringComparer.Ordinal)
        {
            ["order:1"] = [new(1, 11), new(2, 21)],
            ["order:2"] = [new(2, 22)]
        });
        var result = Build(Query.ForAllTenants(QueryItem.ByTags(Tag.Parse("order:1"), Tag.Parse("order:2"))), ids);

        Assert.DoesNotContain("UNION", result.Sql, StringComparison.Ordinal);
        Assert.Contains("WHERE t0.tag_id = ANY(@tag_0_0)", result.Sql, StringComparison.Ordinal);
        Assert.Contains("t1.global_position = t0.global_position AND t1.tag_id = ANY(@tag_0_1)", result.Sql, StringComparison.Ordinal);
        Assert.Equal(new[] { 11L, 21L }, (long[])result.Parameters.Single(p => p.ParameterName == "tag_0_0").Value!);
        Assert.Equal(new[] { 22L }, (long[])result.Parameters.Single(p => p.ParameterName == "tag_0_1").Value!);

        // A split across tenants still builds the join on position, which no event can satisfy.
        var split = Build(
            Query.ForAllTenants(QueryItem.ByTags(Tag.Parse("order:1"), Tag.Parse("order:2"))),
            Ids(new(StringComparer.Ordinal) { ["order:1"] = [new(1, 11)], ["order:2"] = [new(2, 22)] }));
        Assert.False(split.ShortCircuited);
        Assert.Contains("t1.global_position = t0.global_position AND t1.tag_id = ANY(@tag_0_1)", split.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void ATenantRead_IsOneId_AndAReadAcrossTenantsIsOneStatement()
    {
        var tenant = Build(Query.FromItems(QueryItem.ByTags(Tag.Parse("order:1"))).ForTenant("acme"), _ => [new(3, 5)], tenantKey: 3);
        Assert.Contains("t0.tag_id = @tag_0_0", tenant.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("ANY(@tag_", tenant.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("UNION", tenant.Sql, StringComparison.Ordinal);
        Assert.Equal(5L, tenant.Parameters.Single(p => p.ParameterName == "tag_0_0").Value);
        Assert.Single(tenant.Parameters, p => p.ParameterName == "lim");

        var across = Build(Query.ForAllTenants(QueryItem.ByTags(Tag.Parse("order:1"))), _ => [new(2, 9), new(1, 5)]);
        Assert.DoesNotContain("UNION", across.Sql, StringComparison.Ordinal);
        Assert.Contains("t0.tag_id = ANY(@tag_0_0)", across.Sql, StringComparison.Ordinal);
        Assert.Equal(1, CountOf(across.Sql, "LIMIT"));
        Assert.DoesNotContain("ORDER BY t0.global_position", across.Sql, StringComparison.Ordinal);
        Assert.EndsWith("ORDER BY e.global_position LIMIT @lim", across.Sql, StringComparison.Ordinal);
        Assert.Single(across.Parameters, p => p.ParameterName == "lim");
        Assert.Equal(new[] { 9L, 5L }, (long[])across.Parameters.Single(p => p.ParameterName == "tag_0_0").Value!);

        // The statement text does not depend on how many tenants have the tag.
        var oneTenant = Build(Query.ForAllTenants(QueryItem.ByTags(Tag.Parse("order:1"))), _ => [new(1, 5)]);
        Assert.Equal(across.Sql, oneTenant.Sql);

        var unlimited = Build(Query.ForAllTenants(QueryItem.ByTags(Tag.Parse("order:1"))), _ => [new(2, 9), new(1, 5)], limit: null);
        Assert.DoesNotContain("LIMIT", unlimited.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void ACountingReadAcrossTenants_CountsOncePerText_AndTheOuterReadTakesThePage()
    {
        var tags = Enumerable.Range(0, PostgresTagIntersect.CountShapeMinTags).Select(i => Tag.Parse("t" + i + ":x")).ToArray();
        var next = 100L;
        var result = Build(Query.ForAllTenants(QueryItem.ByTags(tags)), _ => [new(1, next++), new(2, next++)]);

        Assert.DoesNotContain("UNION", result.Sql, StringComparison.Ordinal);
        Assert.Equal(1, CountOf(result.Sql, "t0.tag_id = ANY(@tag_0_ids)"));
        Assert.Equal(1, CountOf(result.Sql, "HAVING count(*) = " + tags.Length));
        Assert.Equal(tags.Length * 2, ((long[])result.Parameters.Single(p => p.ParameterName == "tag_0_ids").Value!).Length);
        Assert.DoesNotContain("ORDER BY t0.global_position", result.Sql, StringComparison.Ordinal);
        Assert.Equal(1, CountOf(result.Sql, "LIMIT"));
        Assert.EndsWith("ORDER BY e.global_position LIMIT @lim", result.Sql, StringComparison.Ordinal);
        Assert.Single(result.Parameters, p => p.ParameterName == "lim");
    }

    [Fact]
    public void AGuard_CountsRegistryRowsInTheSameStatement()
    {
        var query = Query.ForAllTenants(QueryItem.ByTags(Tag.Parse("order:1")));
        var guard = new PostgresQuerySql.TagGuard(["order:1"], 2);

        var events = PostgresQuerySql.Build(Names, query, _ => 1, _ => [new(2, 9), new(1, 5)], null, null, null, null, 50, PostgresQuerySql.Mode.Events, guard);
        Assert.Equal(PostgresQuerySql.EventColumnCount, events.GuardOrdinal);
        Assert.Contains("AS tag_guard", events.Sql, StringComparison.Ordinal);
        Assert.Contains("g.tag = ANY(@guard_tags)", events.Sql, StringComparison.Ordinal);
        Assert.Equal(new[] { "order:1" }, (string[])events.Parameters.Single(p => p.ParameterName == "guard_tags").Value!);

        var max = PostgresQuerySql.Build(Names, query, _ => 1, _ => [new(2, 9), new(1, 5)], null, null, null, null, null, PostgresQuerySql.Mode.MaxSequence, guard);
        Assert.Equal(1, max.GuardOrdinal);
        Assert.StartsWith("SELECT COALESCE(MAX(e.global_position), 0),", max.Sql, StringComparison.Ordinal);

        var unguarded = Build(query, _ => [new(2, 9), new(1, 5)]);
        Assert.Null(unguarded.GuardOrdinal);
        Assert.DoesNotContain("tag_guard", unguarded.Sql, StringComparison.Ordinal);

        // No query runs when no item can match, so there is nothing to guard.
        var empty = PostgresQuerySql.Build(Names, query, _ => 1, _ => [], null, null, null, null, 50, PostgresQuerySql.Mode.Events, guard);
        Assert.True(empty.ShortCircuited);
    }

    [Fact]
    public void RepeatedTags_CountOnce()
    {
        var slots = PostgresQuerySql.TagSlots([Tag.Parse("order:1"), Tag.Parse("order:1"), Tag.Parse("order:2")], tag => [new(1, tag.Length)]);

        Assert.NotNull(slots);
        Assert.Equal(2, slots!.Count);

        var tags = Enumerable.Range(0, PostgresTagIntersect.CountShapeMinTags).Select(i => Tag.Parse("t" + i + ":x")).ToList();
        tags.Add(tags[0]);
        var next = 100L;
        var result = Build(Query.ForAllTenants(QueryItem.ByTags(tags.ToArray())), _ => [new(1, next++), new(2, next++)]);
        Assert.Contains("HAVING count(*) = " + PostgresTagIntersect.CountShapeMinTags, result.Sql, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(16)]
    public void ManyTags_UseTheShapeForTheirCount(int count)
    {
        var tags = Enumerable.Range(0, count).Select(i => Tag.Parse("t" + i + ":x")).ToArray();
        var next = 100L;
        var result = Build(Query.ForAllTenants(QueryItem.ByTags(tags)), _ => [new(1, next++)]);

        if (PostgresTagIntersect.UsesCountShape(count))
        {
            Assert.Contains("HAVING count(*) = " + count, result.Sql, StringComparison.Ordinal);
            Assert.DoesNotContain(" t1 ON", result.Sql, StringComparison.Ordinal);
        }
        else
        {
            Assert.Contains(" t" + (count - 1) + " ON", result.Sql, StringComparison.Ordinal);
            Assert.Equal(count, CountOf(result.Sql, ".tag_id = ANY(@tag_0_"));
            Assert.DoesNotContain("HAVING", result.Sql, StringComparison.Ordinal);
        }
    }

    private static int CountOf(string text, string part)
    {
        var count = 0;
        for (var at = text.IndexOf(part, StringComparison.Ordinal); at >= 0; at = text.IndexOf(part, at + part.Length, StringComparison.Ordinal))
            count++;
        return count;
    }
}
