using LawnDart;
using LawnDart.EventStore;
using Microsoft.Extensions.DependencyInjection;

namespace LawnDart.EventSourcing.SqlServer.Tests.MultiContext;

/// <summary>
/// Two contexts must not resolve to one schema on one database. The check runs at registration,
/// so no server is needed.
/// </summary>
public class SqlServerSharedSchemaTests
{
    private const string Database = "Server=localhost;Database=TestDb;User Id=sa;Password=Test123!;TrustServerCertificate=True;";

    [Fact]
    public void TwoContextsWithTheSameExplicitSchema_Throw()
    {
        var services = new ServiceCollection();
        services.AddBoundedContext("ordering").UseSqlServer(o => { o.ConnectionString = Database; o.SchemaName = "shared"; });

        var ex = Assert.Throws<InvalidOperationException>(() =>
            services.AddBoundedContext("catalog").UseSqlServer(o => { o.ConnectionString = Database; o.SchemaName = "SHARED"; }));

        Assert.Contains("ordering", ex.Message, StringComparison.Ordinal);
        Assert.Contains("catalog", ex.Message, StringComparison.Ordinal);
        Assert.Contains("shared", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ContextsThatLeaveTheSchemaUnset_UseTheirOwnNames()
    {
        var services = new ServiceCollection();
        services.AddBoundedContext("ordering").UseSqlServer(o => o.ConnectionString = Database);
        services.AddBoundedContext("catalog").UseSqlServer(o => o.ConnectionString = Database);
    }

    [Fact]
    public void AnExplicitSchemaThatEqualsAnotherContextsName_Throws()
    {
        var services = new ServiceCollection();
        services.AddBoundedContext("ordering").UseSqlServer(o => o.ConnectionString = Database);

        Assert.Throws<InvalidOperationException>(() =>
            services.AddBoundedContext("catalog").UseSqlServer(o => { o.ConnectionString = Database; o.SchemaName = "ordering"; }));
    }

    [Fact]
    public void TheSameSchemaOnAnotherDatabase_IsAllowed()
    {
        var services = new ServiceCollection();
        services.AddBoundedContext("ordering").UseSqlServer(o => { o.ConnectionString = Database; o.SchemaName = "shared"; });
        services.AddBoundedContext("catalog").UseSqlServer(o => { o.ConnectionString = Database.Replace("TestDb", "OtherDb", StringComparison.Ordinal); o.SchemaName = "shared"; });
    }

    [Fact]
    public void TheDefaultContextUsesTheLawndartSchema()
    {
        var services = new ServiceCollection();
        services.AddBoundedContext("default").UseSqlServer(o => o.ConnectionString = Database);

        Assert.Throws<InvalidOperationException>(() =>
            services.AddBoundedContext("catalog").UseSqlServer(o => { o.ConnectionString = Database; o.SchemaName = "lawndart"; }));
    }
}
