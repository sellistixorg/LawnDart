using LawnDart.Dcb;
using LawnDart.EventStore;
using LawnDart.Metadata;
using Xunit;

namespace LawnDart.Tests.EventStore;

/// <summary>
/// Turns a caller tenant and an all-tenants flag into one <see cref="Query"/>.
/// The two flags are never both set. Whether the caller may ask for every tenant
/// is the host's authorization decision.
/// </summary>
public static class TenantQuery
{
    /// <summary>
    /// Builds one query for a caller. <paramref name="allTenants"/> reads every tenant.
    /// Otherwise the query is <see cref="Query.ForTenant"/> for <see cref="ITenantContextProvider.GetTenantIdRequired"/>.
    /// </summary>
    public static Query ForCaller(ITenantContextProvider tenants, bool allTenants)
    {
        if (allTenants)
            return Query.ForAllTenants();

        return Query.All().ForTenant(tenants.GetTenantIdRequired());
    }
}

public class TenantQueryScopeTests
{
    [Fact]
    public void ForCaller_SetsOneScope()
    {
        var tenants = new FixedTenantContextProvider("acme");

        var one = TenantQuery.ForCaller(tenants, allTenants: false);
        Assert.Equal("acme", one.TenantId);
        Assert.False(one.AllTenants);

        var all = TenantQuery.ForCaller(tenants, allTenants: true);
        Assert.Null(all.TenantId);
        Assert.True(all.AllTenants);
    }

    [Fact]
    public void ForTenant_RejectsAnAllTenantsQuery()
    {
        var query = Query.ForAllTenants();

        Assert.Throws<InvalidOperationException>(() => query.ForTenant("acme"));
    }

    [Fact]
    public void SnapshotId_ChangesWhenTheQueryIsScoped()
    {
        var open = DcbSnapshotId.FromQuery(Query.All());
        var one = DcbSnapshotId.FromQuery(Query.All().ForTenant("acme"));
        var all = DcbSnapshotId.FromQuery(Query.ForAllTenants());

        Assert.NotEqual(open, one);
        Assert.NotEqual(open, all);
        Assert.NotEqual(one, all);
    }
}
