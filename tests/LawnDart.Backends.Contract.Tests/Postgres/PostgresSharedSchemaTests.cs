using LawnDart;
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventStore;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace LawnDart.Backends.Contract.Tests.Postgres;

/// <summary>
/// Two contexts must not resolve to one schema on one database. The check runs at registration,
/// so no server is needed.
/// </summary>
public class PostgresSharedSchemaTests
{
    private const string Database = "Host=localhost;Database=lawndart;Username=postgres;Password=postgres";

    [Fact]
    public void TwoContextsWithTheSameExplicitSchema_Throw()
    {
        var services = new ServiceCollection();
        services.AddBoundedContext("ordering").UsePostgres(o => { o.ConnectionString = Database; o.SchemaName = "shared"; });

        var ex = Assert.Throws<InvalidOperationException>(() =>
            services.AddBoundedContext("catalog").UsePostgres(o => { o.ConnectionString = Database; o.SchemaName = "shared"; }));

        Assert.Contains("ordering", ex.Message, StringComparison.Ordinal);
        Assert.Contains("catalog", ex.Message, StringComparison.Ordinal);
        Assert.Contains("shared", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ContextsThatLeaveTheSchemaUnset_UseTheirOwnNames()
    {
        var services = new ServiceCollection();
        services.AddBoundedContext("ordering").UsePostgres(o => o.ConnectionString = Database);
        services.AddBoundedContext("catalog").UsePostgres(o => o.ConnectionString = Database);
    }

    [Fact]
    public void TheDefaultContextAndAnExplicitLawndartSchema_Throw()
    {
        var services = new ServiceCollection();
        services.AddBoundedContext("default").UsePostgres(o => o.ConnectionString = Database);

        Assert.Throws<InvalidOperationException>(() =>
            services.AddBoundedContext("catalog").UsePostgres(o => { o.ConnectionString = Database; o.SchemaName = "lawndart"; }));
    }

    [Fact]
    public void TheSameSchemaOnAnotherDatabase_IsAllowed()
    {
        var services = new ServiceCollection();
        services.AddBoundedContext("ordering").UsePostgres(o => { o.ConnectionString = Database; o.SchemaName = "shared"; });
        services.AddBoundedContext("catalog").UsePostgres(o => { o.ConnectionString = Database.Replace("Database=lawndart", "Database=other", StringComparison.Ordinal); o.SchemaName = "shared"; });
    }

    [Fact]
    public void SchemaNamesThatDifferOnlyByCase_AreDifferentOnPostgres()
    {
        var services = new ServiceCollection();
        services.AddBoundedContext("ordering").UsePostgres(o => { o.ConnectionString = Database; o.SchemaName = "shared"; });
        services.AddBoundedContext("catalog").UsePostgres(o => { o.ConnectionString = Database; o.SchemaName = "Shared"; });
    }
}
