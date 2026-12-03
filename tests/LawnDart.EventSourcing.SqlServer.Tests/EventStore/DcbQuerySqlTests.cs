using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventStore;

namespace LawnDart.EventSourcing.SqlServer.Tests.EventStore;

public class DcbQuerySqlTests
{
    [Fact]
    public void Two_tag_query_intersects_event_tags_and_never_reads_e_Tags()
    {
        var built = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
            Query.FromItems(QueryItem.ByTags(Tag.Parse("tag:alpha"), Tag.Parse("tag:beta"))),
            _ => null,
            TagId,
            fromSequencePosition: null,
            toSequencePosition: null,
            toTimestamp: null,
            limit: null,
            DcbQuerySql.Mode.Events);

        Assert.False(built.ShortCircuited);
        Assert.Contains("INNER LOOP JOIN [lawndart].[event_tags] et0_1 WITH (FORCESEEK)", built.Sql, StringComparison.Ordinal);
        Assert.Contains("LEFT LOOP JOIN [lawndart].[streams]", built.Sql, StringComparison.Ordinal);
        Assert.Contains("[lawndart].[event_tags] et0_0 WITH (FORCESEEK)", built.Sql, StringComparison.Ordinal);
        Assert.Contains("et0_0.tag_id = @Tag0_0", built.Sql, StringComparison.Ordinal);
        Assert.Contains("et0_1.tag_id = @Tag0_1", built.Sql, StringComparison.Ordinal);
        Assert.Equal(1, built.Parameters.Single(p => p.ParameterName == "@Tag0_0").Value);
        Assert.Equal(2, built.Parameters.Single(p => p.ParameterName == "@Tag0_1").Value);
        Assert.DoesNotContain("OPENJSON", built.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("OPENJSON(e.tags)", built.Sql, StringComparison.Ordinal);
        var where = built.Sql.Contains("WHERE", StringComparison.Ordinal)
            ? built.Sql[built.Sql.IndexOf("WHERE", StringComparison.Ordinal)..]
            : built.Sql;
        Assert.DoesNotContain("e.tags", where, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Tenant_tag_read_looks_events_up_by_the_clustered_position_key(bool applyStableHorizon)
    {
        var built = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
            Query.FromItems(QueryItem.ByTags(Tag.Parse("tag:alpha"))),
            _ => null,
            TagId,
            fromSequencePosition: null,
            toSequencePosition: null,
            toTimestamp: null,
            limit: null,
            DcbQuerySql.Mode.Events,
            applyStableHorizon,
            tenantKey: 3);

        Assert.False(built.ShortCircuited);
        var hint = applyStableHorizon ? "WITH (INDEX(1), FORCESEEK)" : "WITH (READPAST, INDEX(1), FORCESEEK)";
        Assert.Contains("INNER LOOP JOIN [lawndart].[events] e " + hint + " ON e.global_position = et0_0.global_position", built.Sql, StringComparison.Ordinal);
        Assert.Contains("e.tenant_key = @TenantKey", built.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Type_query_uses_event_type_id_in_list_and_has_no_like()
    {
        var built = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
            Query.FromItems(QueryItem.ByType("order-placed", "order-cancelled")),
            token => token switch
            {
                "order-placed" => 7,
                "order-cancelled" => 11,
                _ => null
            },
            _ => null,
            fromSequencePosition: null,
            toSequencePosition: null,
            toTimestamp: null,
            limit: null,
            DcbQuerySql.Mode.Events);

        Assert.False(built.ShortCircuited);
        Assert.Contains("e.event_type_id IN (@Type0_0, @Type0_1)", built.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("LIKE", built.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("e.EventType ", built.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("e.EventType=", built.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("NVARCHAR", built.Sql, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(7, built.Parameters.Single(p => p.ParameterName == "@Type0_0").Value);
        Assert.Equal(11, built.Parameters.Single(p => p.ParameterName == "@Type0_1").Value);
        Assert.All(built.Parameters, p => Assert.IsNotType<string>(p.Value));
    }

    [Fact]
    public void Unknown_type_item_short_circuits_without_sql()
    {
        var built = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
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
        Assert.Empty(built.Parameters);
    }

    [Fact]
    public void Reads_stop_at_the_stable_rowversion_horizon()
    {
        var all = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
            Query.All(),
            _ => null,
            _ => null,
            fromSequencePosition: 1,
            toSequencePosition: null,
            toTimestamp: null,
            limit: null,
            DcbQuerySql.Mode.Events);
        Assert.Contains(DcbQuerySql.StableHorizon, all.Sql, StringComparison.Ordinal);

        var tags = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
            Query.FromItems(QueryItem.ByTags(Tag.Parse("Customer:ABC"))),
            _ => null,
            TagId,
            fromSequencePosition: null,
            toSequencePosition: null,
            toTimestamp: null,
            limit: null,
            DcbQuerySql.Mode.Events);
        Assert.Contains(DcbQuerySql.StableHorizon, tags.Sql, StringComparison.Ordinal);

        var max = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
            Query.FromItems(QueryItem.ByType("order-placed")),
            token => token == "order-placed" ? 4 : null,
            _ => null,
            fromSequencePosition: null,
            toSequencePosition: null,
            toTimestamp: null,
            limit: null,
            DcbQuerySql.Mode.MaxSequence);
        Assert.Contains("MIN_ACTIVE_ROWVERSION()", max.Sql, StringComparison.Ordinal);

        var advanced = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
            Query.All(),
            _ => null,
            _ => null,
            fromSequencePosition: 1,
            toSequencePosition: 4,
            toTimestamp: null,
            limit: null,
            DcbQuerySql.Mode.Events,
            applyStableHorizon: false);
        Assert.DoesNotContain("MIN_ACTIVE_ROWVERSION()", advanced.Sql, StringComparison.Ordinal);
        Assert.Contains("READPAST", advanced.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Tag_and_type_filters_the_tag_row_and_fetches_events_by_position()
    {
        var built = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
            Query.FromItems(QueryItem.ByTypeAndTags(["note-added"], [Tag.Parse("sku:0")])),
            token => token == "note-added" ? 4 : null,
            TagId,
            fromSequencePosition: null,
            toSequencePosition: null,
            toTimestamp: null,
            limit: 50,
            DcbQuerySql.Mode.Events);

        Assert.Contains("et0_0.tag_id = @Tag0_0", built.Sql, StringComparison.Ordinal);
        Assert.Contains("et0_0.event_type_id IN (@Type0_0)", built.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("e.event_type_id IN", built.Sql, StringComparison.Ordinal);
        Assert.Contains("FORCESEEK", built.Sql, StringComparison.Ordinal);
        Assert.Contains("e.global_position = et0_0.global_position", built.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Unknown_tag_item_short_circuits_without_sql()
    {
        var built = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
            Query.FromItems(QueryItem.ByTags(Tag.Parse("tag:missing"))),
            _ => null,
            _ => null,
            fromSequencePosition: null,
            toSequencePosition: null,
            toTimestamp: null,
            limit: null,
            DcbQuerySql.Mode.Events);

        Assert.True(built.ShortCircuited);
        Assert.Equal("", built.Sql);
    }

    [Fact]
    public void Any_of_items_union_tag_positions()
    {
        var built = DcbQuerySql.Build(
            "[lawndart].[events]",
            "[lawndart].[event_tags]",
            "[lawndart].[streams]",
            Query.FromItems(QueryItem.ByTags(Tag.Parse("tag:alpha")), QueryItem.ByTags(Tag.Parse("tag:beta"))),
            _ => null,
            TagId,
            fromSequencePosition: null,
            toSequencePosition: null,
            toTimestamp: null,
            limit: null,
            DcbQuerySql.Mode.Events);

        Assert.Contains("UNION", built.Sql, StringComparison.Ordinal);
        Assert.Contains("et0_0.tag_id = @Tag0_0", built.Sql, StringComparison.Ordinal);
        Assert.Contains("et1_0.tag_id = @Tag1_0", built.Sql, StringComparison.Ordinal);
        Assert.Contains("FORCESEEK", built.Sql, StringComparison.Ordinal);
    }

    private static int? TagId(string tag) => tag switch
    {
        "tag:alpha" => 1,
        "tag:beta" => 2,
        "Customer:ABC" => 3,
        "sku:0" => 4,
        _ => null
    };
}
