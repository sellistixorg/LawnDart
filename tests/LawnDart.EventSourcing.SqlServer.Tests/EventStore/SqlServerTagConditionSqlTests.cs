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
        Assert.Contains("[tags]", sql, StringComparison.Ordinal);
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

    private static SqlServerEventStore Store()
        => new("Server=localhost;Database=test;");
}
