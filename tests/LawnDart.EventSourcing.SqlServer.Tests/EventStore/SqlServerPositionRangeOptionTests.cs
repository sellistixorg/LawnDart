using LawnDart;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;

namespace LawnDart.EventSourcing.SqlServer.Tests.EventStore;

public class SqlServerPositionRangeOptionTests
{
    [Theory]
    [InlineData(Tenancy.Single, null, true)]
    [InlineData(Tenancy.Shared, null, true)]
    [InlineData(Tenancy.Isolated, null, false)]
    [InlineData(Tenancy.Shared, false, false)]
    [InlineData(Tenancy.Isolated, true, true)]
    public void RangesAreOnUnlessIsolated(Tenancy tenancy, bool? setting, bool expected)
        => Assert.Equal(
            expected,
            new SqlServerEventStoreOptions { Tenancy = tenancy, PositionPartitioning = setting }.UsesPositionPartitions);

    [Theory]
    [InlineData(0L)]
    [InlineData(-5L)]
    [InlineData(9_999L)]
    [InlineData(1_000_000_000_000_001L)]
    public void PartitionSize_OutsideTheBounds_IsRefused(long size)
    {
        var options = new SqlServerEventStoreOptions { PartitionSize = size };
        var ex = Assert.Throws<ArgumentOutOfRangeException>(options.EnsureValid);
        Assert.Equal(nameof(SqlServerEventStoreOptions.PartitionSize), ex.ParamName);
    }

    [Theory]
    [InlineData(10_000L)]
    [InlineData(1_000_000_000_000_000L)]
    public void PartitionSize_AtTheBounds_IsAllowed(long size)
        => new SqlServerEventStoreOptions { PartitionSize = size }.EnsureValid();

    [Fact]
    public void PartitionSize_TinyIsOnlyForTests()
        => new SqlServerEventStoreOptions { PartitionSize = 3, AllowTinyPartitionsForTests = true }.EnsureValid();

    [Fact]
    public void DefaultPartitionSize_IsOneHundredMillion()
        => Assert.Equal(100_000_000, SqlServerEventStoreOptions.DefaultPartitionSize);

    [Fact]
    public void PartitionFunctionName_TooLong_IsRefused()
    {
        var options = new SqlServerEventStoreOptions
        {
            SchemaName = new string('s', 80),
            EventsTableName = new string('e', 50)
        };
        var ex = Assert.Throws<ArgumentException>(options.EnsureValid);
        Assert.Contains("128", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void PartitionFunctionName_IncludesSchemaAndEventsTable()
    {
        Assert.Equal(
            "pf_lawndart_events_position",
            SqlServerEventStoreOptions.PartitionFunctionName("lawndart", "events"));
        Assert.Equal(
            "ps_billing_orders_position",
            SqlServerEventStoreOptions.PartitionSchemeName("billing", "orders"));
    }

    [Fact]
    public void MissingRanges_AreReadFromTheBoundaries_AndTheRestAreCounted()
    {
        var gaps = new List<string>();
        SqlServerEventStore.AddMissingRangeGaps(gaps, position: 55, size: 10, boundaries: [1L, 11L, 21L]);
        Assert.Contains("position range 3 is missing", gaps);
        Assert.Contains("position range 4 is missing", gaps);
        Assert.Contains("position range 5 is missing", gaps);
        Assert.Contains("position range 5 is the last range and it holds rows", gaps);
        Assert.DoesNotContain(gaps, item => item.Contains("more position range", StringComparison.Ordinal));

        gaps.Clear();
        var far = 1 + (1000 * 10);
        SqlServerEventStore.AddMissingRangeGaps(gaps, far, 10, [1L, 11L, 21L]);
        var named = gaps.Count(item => item.EndsWith("is missing", StringComparison.Ordinal));
        Assert.Equal(SqlServerEventStore.MaxReportedMissingRanges, named);
        Assert.Contains("990 more position ranges are missing", gaps);
        Assert.Contains("position range 1000 is the last range and it holds rows", gaps);
    }
}
