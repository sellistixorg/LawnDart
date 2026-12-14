using System.Security.Cryptography;
using System.Text;
using LawnDart.Projections.Lightweight.SqlServer;

namespace LawnDart.Projections.Lightweight.SqlServer.Tests.Unit;

public class SqlProjectionLockResourceTests
{
    [Fact]
    public void For_KeepsAShortNameWithin255Characters()
    {
        var name = SqlProjectionLockResource.For("lawndart", "OrderSummary:v1", 0);

        Assert.Equal("lawndart.projection:lawndart:OrderSummary:v1:0", name);
        Assert.True(name.Length <= 255);
    }

    [Fact]
    public void For_SuffixesASha256WhenTheNameExceeds255Characters()
    {
        var type = new string('a', 300);
        var full = "lawndart.projection:lawndart:" + type + ":3";
        var name = SqlProjectionLockResource.For("lawndart", type, 3);
        var hash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(full))).ToLowerInvariant();

        Assert.True(full.Length > 255);
        Assert.Equal(255, name.Length);
        Assert.Equal(full[..190] + ":" + hash, name);
        Assert.Equal(hash, hash.ToLowerInvariant());
    }

    [Fact]
    public void For_IsCaseSensitive()
    {
        var left = SqlProjectionLockResource.For("Lawndart", "Order:v1", 0);
        var right = SqlProjectionLockResource.For("lawndart", "order:v1", 0);

        Assert.NotEqual(left, right);
    }

    [Fact]
    public void For_DiffersByNodeAndSchema()
    {
        var node0 = SqlProjectionLockResource.For("lawndart", "Order:v1", 0);
        var node1 = SqlProjectionLockResource.For("lawndart", "Order:v1", 1);
        var otherSchema = SqlProjectionLockResource.For("ordering", "Order:v1", 0);

        Assert.NotEqual(node0, node1);
        Assert.NotEqual(node0, otherSchema);
    }
}
