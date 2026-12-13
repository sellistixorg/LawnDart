using LawnDart;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using LawnDart.Projections.Checkpoints;
using LawnDart.Projections.Lightweight.Hosting;
using LawnDart.Projections.Storage;

namespace LawnDart.Projections.Lightweight.SqlServer;

/// <summary>
/// Registers SQL Server projection view and checkpoint stores.
/// </summary>
public static class SqlProjectionStoreExtensions
{
    /// <summary>
    /// Registers keyed SQL Server <see cref="IViewStore"/>, <see cref="ICheckpointStore"/>,
    /// and, unless opted out, <see cref="IProjectionRunnerLock"/>.
    /// </summary>
    /// <remarks>
    /// Call this before <c>WithProjections</c>. When <paramref name="schemaName"/> is null
    /// or whitespace, the <c>default</c> context uses schema <c>lawndart</c> and any other
    /// context uses its own name. Pass <c>dbo</c> to keep that schema.
    /// <paramref name="configure"/> can set <see cref="SqlProjectionStoreOptions.EnableSingleRunnerLock"/>.
    /// The single-runner lock is on unless that flag is set false.
    /// The view store, the checkpoint store, and <see cref="IAtomicProjectionFlush"/> are one
    /// <see cref="SqlProjectionStore"/>.
    /// Call <see cref="InitializeSqlProjectionStoresAsync"/> from a deploy or admin
    /// step, once per deploy, so the tables exist before runners start.
    /// </remarks>
    /// <param name="services">The service collection.</param>
    /// <param name="contextName">The bounded context name (dependency injection key).</param>
    /// <param name="connectionString">SQL Server connection string for reads and writes.</param>
    /// <param name="schemaName">Optional schema. See the remarks for the default.</param>
    /// <param name="configure">Optional override for lock and connection settings.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddSqlProjectionStores(
        this IServiceCollection services,
        string contextName,
        string connectionString,
        string? schemaName = null,
        Action<SqlProjectionStoreOptions>? configure = null)
    {
        LawnDartNames.RequireContextName(services, contextName, nameof(contextName));
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new ArgumentException("Connection string must not be null or whitespace.", nameof(connectionString));

        var options = new SqlProjectionStoreOptions
        {
            ConnectionString = connectionString,
            SchemaName = string.IsNullOrWhiteSpace(schemaName)
                ? SqlServerProjectionSchema.SchemaForContext(contextName)
                : schemaName
        };
        configure?.Invoke(options);
        options.EnsureValid();

        services.AddKeyedSingleton(contextName, options);
        services.AddKeyedSingleton<SqlViewStore>(contextName, (sp, _) =>
            new SqlViewStore(
                options.ConnectionString!,
                sp.GetService<ILogger<SqlViewStore>>(),
                options.SchemaName));
        services.AddKeyedSingleton<SqlCheckpointStore>(contextName, (sp, key) =>
            new SqlCheckpointStore(
                options.ConnectionString!,
                sp.GetRequiredKeyedService<SqlViewStore>(key!),
                sp.GetService<ILogger<SqlCheckpointStore>>(),
                options.SchemaName));
        services.AddKeyedSingleton<SqlProjectionStore>(contextName, (sp, key) =>
            new SqlProjectionStore(
                sp.GetRequiredKeyedService<SqlViewStore>(key!),
                sp.GetRequiredKeyedService<SqlCheckpointStore>(key!)));
        services.AddKeyedSingleton<IViewStore>(contextName, (sp, key) =>
            sp.GetRequiredKeyedService<SqlProjectionStore>(key!));
        services.AddKeyedSingleton<ICheckpointStore>(contextName, (sp, key) =>
            sp.GetRequiredKeyedService<SqlProjectionStore>(key!));
        services.AddKeyedSingleton<IAtomicProjectionFlush>(contextName, (sp, key) =>
            sp.GetRequiredKeyedService<SqlProjectionStore>(key!));

        if (options.EnableSingleRunnerLock)
        {
            services.AddKeyedSingleton<IProjectionRunnerLock>(contextName, (sp, key) =>
                new SqlProjectionRunnerLock(
                    sp.GetRequiredKeyedService<SqlCheckpointStore>(key!),
                    options,
                    sp.GetService<ILogger<SqlProjectionRunnerLock>>()));
        }

        return services;
    }

    /// <summary>
    /// Creates the keyed SQL Server view and checkpoint tables registered by
    /// <see cref="AddSqlProjectionStores"/>.
    /// </summary>
    /// <remarks>
    /// Run this from a deploy job, a migration step, or an admin tool, once per deploy.
    /// Normal app startup should not call it. After the tables exist, a later call
    /// does not create them again and leaves the rows.
    /// </remarks>
    /// <param name="services">Built service provider.</param>
    /// <param name="contextName">Bounded context dependency injection key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public static async Task InitializeSqlProjectionStoresAsync(
        this IServiceProvider services,
        string contextName,
        CancellationToken cancellationToken = default)
    {
        var store = ResolveStore(services, contextName, nameof(InitializeSqlProjectionStoresAsync));
        await store.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads the keyed SQL Server projection schema registered by <see cref="AddSqlProjectionStores"/>.
    /// </summary>
    /// <param name="services">Built service provider.</param>
    /// <param name="contextName">Bounded context dependency injection key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Whether the projection schema matches format 7.</returns>
    /// <remarks>
    /// This method does not create or change objects. Call it at startup.
    /// <see cref="SchemaCheckResult.ThrowIfMismatch"/> throws when the result does not match.
    /// </remarks>
    public static async Task<SchemaCheckResult> VerifySqlProjectionStoresAsync(
        this IServiceProvider services,
        string contextName,
        CancellationToken cancellationToken = default)
    {
        var store = ResolveStore(services, contextName, nameof(VerifySqlProjectionStoresAsync));
        return await store.VerifySchemaAsync(cancellationToken).ConfigureAwait(false);
    }

    private static SqlProjectionStore ResolveStore(IServiceProvider services, string contextName, string caller)
    {
        if (string.IsNullOrWhiteSpace(contextName))
            throw new ArgumentException("Context name must not be null or whitespace.", nameof(contextName));

        var views = services.GetRequiredKeyedService<IViewStore>(contextName);
        if (views is not SqlProjectionStore store)
        {
            throw new InvalidOperationException(
                $"Keyed IViewStore '{contextName}' is {views.GetType().Name}, not SqlProjectionStore. " +
                $"Call AddSqlProjectionStores before {caller}.");
        }

        return store;
    }
}
