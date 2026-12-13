using LawnDart.Projections.Lightweight.SqlServer;

namespace LawnDart.Projections.Lightweight.SqlServer.Tests.Unit;

public class SqlProjectionStoreOptionsTests
{
    [Fact]
    public void EnsureValid_AcceptsAConnectionStringAndTheDefaults()
    {
        var options = new SqlProjectionStoreOptions { ConnectionString = "Server=." };

        options.EnsureValid();

        Assert.Equal("lawndart", options.SchemaName);
        Assert.True(options.EnableSingleRunnerLock);
        Assert.Equal(TimeSpan.FromSeconds(2), options.LockProbeInterval);
    }

    [Fact]
    public void EnsureValid_RejectsAMissingConnectionString()
    {
        var options = new SqlProjectionStoreOptions();

        var error = Assert.Throws<ArgumentException>(() => options.EnsureValid());

        Assert.Equal("ConnectionString", error.ParamName);
    }

    [Fact]
    public void EnsureValid_RejectsABlankSchema()
    {
        var options = new SqlProjectionStoreOptions
        {
            ConnectionString = "Server=.",
            SchemaName = " "
        };

        var error = Assert.Throws<ArgumentException>(() => options.EnsureValid());

        Assert.Equal("SchemaName", error.ParamName);
    }

    [Fact]
    public void EnsureValid_RejectsANonPositiveProbeInterval()
    {
        var zero = new SqlProjectionStoreOptions
        {
            ConnectionString = "Server=.",
            LockProbeInterval = TimeSpan.Zero
        };
        var negative = new SqlProjectionStoreOptions
        {
            ConnectionString = "Server=.",
            LockProbeInterval = TimeSpan.FromMilliseconds(-1)
        };

        Assert.Throws<ArgumentOutOfRangeException>(() => zero.EnsureValid());
        Assert.Throws<ArgumentOutOfRangeException>(() => negative.EnsureValid());
    }
}
