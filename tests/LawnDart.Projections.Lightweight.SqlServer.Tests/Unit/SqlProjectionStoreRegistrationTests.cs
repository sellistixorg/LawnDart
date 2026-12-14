using LawnDart.Projections.Checkpoints;
using LawnDart.Projections.Lightweight.Hosting;
using LawnDart.Projections.Lightweight.SqlServer;
using LawnDart.Projections.Storage;
using Microsoft.Extensions.DependencyInjection;

namespace LawnDart.Projections.Lightweight.SqlServer.Tests.Unit;

public class SqlProjectionStoreRegistrationTests
{
    private const string ConnectionString = "Server=.;Database=x;TrustServerCertificate=true";

    [Fact]
    public void AddSqlProjectionStores_RegistersOneStoreAndALock()
    {
        var services = new ServiceCollection();
        services.AddSqlProjectionStores("default", ConnectionString);
        using var provider = services.BuildServiceProvider();

        var store = provider.GetRequiredKeyedService<SqlProjectionStore>("default");
        var views = provider.GetRequiredKeyedService<IViewStore>("default");
        var checkpoints = provider.GetRequiredKeyedService<ICheckpointStore>("default");
        var flush = provider.GetRequiredKeyedService<IAtomicProjectionFlush>("default");

        Assert.Same(store, views);
        Assert.Same(store, checkpoints);
        Assert.Same(store, flush);
        Assert.IsType<SqlProjectionRunnerLock>(provider.GetRequiredKeyedService<IProjectionRunnerLock>("default"));
        Assert.Equal("lawndart", provider.GetRequiredKeyedService<SqlProjectionStoreOptions>("default").SchemaName);
        Assert.Same(store.Views, provider.GetRequiredKeyedService<SqlViewStore>("default"));
        Assert.Same(store.Checkpoints, provider.GetRequiredKeyedService<SqlCheckpointStore>("default"));
    }

    [Fact]
    public void AddSqlProjectionStores_NamedContext_UsesTheContextName()
    {
        var services = new ServiceCollection();
        services.AddSqlProjectionStores("ordering", ConnectionString);
        using var provider = services.BuildServiceProvider();

        Assert.Equal("ordering", provider.GetRequiredKeyedService<SqlProjectionStoreOptions>("ordering").SchemaName);
    }

    [Fact]
    public void AddSqlProjectionStores_ExplicitDbo_KeepsThatSchema()
    {
        var services = new ServiceCollection();
        services.AddSqlProjectionStores("default", ConnectionString, schemaName: "dbo");
        using var provider = services.BuildServiceProvider();

        Assert.Equal("dbo", provider.GetRequiredKeyedService<SqlProjectionStoreOptions>("default").SchemaName);
    }

    [Fact]
    public void AddSqlProjectionStores_LockOff_DoesNotRegisterTheLock()
    {
        var services = new ServiceCollection();
        services.AddSqlProjectionStores(
            "default",
            ConnectionString,
            configure: options => options.EnableSingleRunnerLock = false);
        using var provider = services.BuildServiceProvider();

        var views = provider.GetRequiredKeyedService<IViewStore>("default");
        var checkpoints = provider.GetRequiredKeyedService<ICheckpointStore>("default");
        Assert.Same(views, checkpoints);
        Assert.IsType<SqlProjectionStore>(views);
        Assert.Null(provider.GetKeyedService<IProjectionRunnerLock>("default"));
    }
}
