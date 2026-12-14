using LawnDart.EventSourcing.Postgres.EventStore;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>
/// A reload of the tenant or event type cache must not hide a pair that was
/// already cached from a lookup that runs at the same time.
/// </summary>
public sealed class PostgresKeyCacheTests
{
    [Fact]
    public void TenantKeyCache_LookupWhileAReloadReadsRows_SeesTheEarlierMap()
    {
        var cache = new TenantKeyCache();
        cache.ReplaceAll([(1, "acme")]);
        int? seenKey = null;
        var seenId = false;

        IEnumerable<(int Key, string Id)> Rows()
        {
            seenKey = cache.FindKey("acme");
            seenId = cache.TryGetId(1, out _);
            yield return (1, "acme");
            yield return (2, "beta");
        }

        cache.ReplaceAll(Rows());
        Assert.Equal(1, seenKey);
        Assert.True(seenId);
        Assert.Equal(2, cache.FindKey("beta"));
    }

    [Fact]
    public void EventTypeIdCache_LookupWhileAReloadReadsRows_SeesTheEarlierMap()
    {
        var cache = new EventTypeIdCache();
        cache.ReplaceAll([(1, "order.placed")]);
        int? seenId = null;
        var seenToken = false;

        IEnumerable<(int Id, string Token)> Rows()
        {
            seenId = cache.FindId("order.placed");
            seenToken = cache.TryGetToken(1, out _);
            yield return (1, "order.placed");
            yield return (2, "order.shipped");
        }

        cache.ReplaceAll(Rows());
        Assert.Equal(1, seenId);
        Assert.True(seenToken);
        Assert.Equal(2, cache.FindId("order.shipped"));
    }

    [Fact]
    public void Add_KeepsEarlierPairs_AndReplaceAllDropsPairsNotInTheRows()
    {
        var tenants = new TenantKeyCache();
        tenants.Add(1, "a");
        tenants.Add(2, "b");
        tenants.Add(2, "b");
        Assert.Equal(1, tenants.FindKey("a"));
        Assert.Equal(2, tenants.FindKey("b"));
        tenants.ReplaceAll([(1, "a")]);
        Assert.Null(tenants.FindKey("b"));
        Assert.False(tenants.TryGetId(2, out _));

        var types = new EventTypeIdCache();
        types.Add(5, "x");
        types.ReplaceAll([(6, "y")]);
        Assert.Null(types.FindId("x"));
        Assert.Equal(6, types.FindId("y"));
    }
}
