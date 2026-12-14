using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;

namespace LawnDart.Backends.Contract.Tests;

public class PostgresFunctionMarkerTests
{
    [Fact]
    public void MarkerVersion_MatchesOnlyTheExactNumber()
    {
        const string prefix = "LawnDart:append_to_stream:";
        Assert.True(PostgresSchemaProbe.MarkerVersionIs("-- " + prefix + "1", prefix, 1));
        Assert.False(PostgresSchemaProbe.MarkerVersionIs("-- " + prefix + "2", prefix, 1));
        Assert.False(PostgresSchemaProbe.MarkerVersionIs("-- " + prefix + "10", prefix, 1));
        Assert.Equal(7, PostgresAppendSql.BodyMarkerVersion);
        Assert.Equal(prefix + "7", PostgresAppendSql.BodyMarker);
    }

    [Fact]
    public void AppendFunction_Takes40ArgumentsAndReturnsTagIds()
    {
        var options = new PostgresEventStoreOptions { ConnectionString = "Host=localhost" };
        var sql = PostgresAppendSql.CreateFunction(new PostgresNames(options), options);
        var start = sql.IndexOf('(', StringComparison.Ordinal);
        var end = sql.IndexOf(") RETURNS TABLE", StringComparison.Ordinal);
        var arguments = sql[(start + 1)..end]
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        Assert.Equal(40, arguments.Length);
        Assert.Contains("p_tag_ids bigint[]", arguments);
        Assert.Contains("p_stream_tag_ids bigint[]", arguments);
        Assert.Contains("p_tag_ids_cond bigint[]", arguments);
        Assert.Contains(
            "RETURNS TABLE (global_position bigint, version bigint, assigned_tenant_key int, assigned_tag_ids bigint[])",
            sql,
            StringComparison.Ordinal);
    }
}
