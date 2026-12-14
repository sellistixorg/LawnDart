using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventStore;

namespace LawnDart.EventSourcing.SqlServer.Tests.EventStore;

public class SqlServerTagConditionSqlTests
{
    [Fact]
    public void Empty_after_tag_condition_reads_the_tags_table()
    {
        var (sql, _) = Store().PreviewAppendCondition(
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(Tag.Parse("course:1")))));

        Assert.Contains("event_tags", sql, StringComparison.Ordinal);
        Assert.Contains("tag_id", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("global_position >", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("[events]", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Tag_and_type_condition_filters_the_tag_row()
    {
        var (sql, _) = Store().PreviewAppendCondition(
            AppendCondition.FailIfMatches(Query.FromItems(
                QueryItem.ByTypeAndTags(["note-added"], [Tag.Parse("course:1")]))));

        Assert.Contains("et0.event_type_id IN", sql, StringComparison.Ordinal);
        Assert.Contains("INDEX(ix_event_tags_type), FORCESEEK", sql, StringComparison.Ordinal);
        Assert.Contains("et0.tag_id = cg0.tag_id", sql, StringComparison.Ordinal);
        Assert.Contains("cg0.tag = @CTag0 COLLATE Latin1_General_100_BIN2", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("IN (SELECT tag_id", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("[events]", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Several_tags_and_any_of_stay_on_the_tags_table()
    {
        var (sql, _) = Store().PreviewAppendCondition(
            AppendCondition.FailIfMatches(Query.FromItems(
                QueryItem.ByTags(Tag.Parse("course:1"), Tag.Parse("student:1")),
                QueryItem.ByTags(Tag.Parse("course:2")))));

        Assert.Contains("et1.tag_id", sql, StringComparison.Ordinal);
        Assert.Contains(" OR ", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("[events]", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Recent_after_still_bounds_the_tag_position()
    {
        var (sql, _) = Store().PreviewAppendCondition(
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(Tag.Parse("course:1"))), after: 40));

        Assert.Contains("et0.global_position > @After", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("[events]", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Types_only_condition_reads_events()
    {
        var (sql, _) = Store().PreviewAppendCondition(
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByType("note-added"))));

        Assert.Contains("[events]", sql, StringComparison.Ordinal);
        Assert.Contains("e.event_type_id IN", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Tenant_condition_resolves_the_id_in_the_statement()
    {
        var (sql, _) = Store().PreviewAppendCondition(
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(Tag.Parse("course:1")))),
            "acme");

        Assert.Contains(
            "tenant_key = @condTenantKey AND tag = @CTag0 COLLATE Latin1_General_100_BIN2",
            sql,
            StringComparison.Ordinal);
        Assert.Contains("et0.tag_id = @CId0", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("IN (SELECT tag_id", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("[events]", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Tenant_condition_checks_a_passed_id_against_the_tenant_and_the_text()
    {
        var store = Store();
        store.TenantKeys.Add(4, "acme");
        store.TagIds.Add(4, "course:1", 90);
        var (sql, parameters) = store.PreviewAppendCondition(
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(Tag.Parse("course:1")))),
            "acme");

        Assert.Contains("tag_id = @CPassed0", sql, StringComparison.Ordinal);
        Assert.Contains("tenant_key = @condTenantKey AND tag = @CTag0 COLLATE Latin1_General_100_BIN2", sql, StringComparison.Ordinal);
        Assert.Equal(90L, parameters.Single(p => p.ParameterName == "@CPassed0").Value);
        Assert.DoesNotContain("IN (SELECT tag_id", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("[events]", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Across_tenant_condition_seeks_each_id_and_ignores_the_cache()
    {
        var store = Store();
        store.TagIds.Add(0, "course:1", 90);
        var (sql, parameters) = store.PreviewAppendCondition(
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(Tag.Parse("course:1")))));

        Assert.Contains("cg0.tag = @CTag0 COLLATE Latin1_General_100_BIN2", sql, StringComparison.Ordinal);
        Assert.Contains("et0.tag_id = cg0.tag_id", sql, StringComparison.Ordinal);
        Assert.Contains("WITH (INDEX(1), FORCESEEK)", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("IN (SELECT tag_id", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("@CPassed", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("@CId", sql, StringComparison.Ordinal);
        Assert.DoesNotContain(parameters, p => p.ParameterName.StartsWith("@CPassed", StringComparison.Ordinal));
        Assert.DoesNotContain("[events]", sql, StringComparison.Ordinal);
    }

    private static SqlServerEventStore Store()
        => new("Server=localhost;Database=test;");
}
