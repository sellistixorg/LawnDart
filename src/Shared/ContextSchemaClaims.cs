using Microsoft.Extensions.DependencyInjection;

namespace LawnDart.Sql;

/// <summary>
/// Remembers which bounded context uses which schema on which database, so a second
/// context that resolves to the same schema is refused at registration.
/// </summary>
/// <remarks>
/// One instance lives in each service collection. Contexts registered in separate
/// service collections do not see each other.
/// </remarks>
internal sealed class ContextSchemaClaims
{
    private readonly object _gate = new();
    private readonly Dictionary<(string Database, string Schema), string> _claims = new();
    private readonly StringComparison _comparison;

    private ContextSchemaClaims(StringComparison comparison)
    {
        _comparison = comparison;
    }

    /// <summary>
    /// Records that <paramref name="contextName"/> uses <paramref name="schema"/> on
    /// <paramref name="database"/>. Throws when another context already uses that schema.
    /// </summary>
    /// <param name="services">The service collection that holds the claims.</param>
    /// <param name="store">Short name of the store, for the message.</param>
    /// <param name="database">Server and database, already normalized by the caller.</param>
    /// <param name="schema">The schema this context resolved to.</param>
    /// <param name="contextName">The bounded context name.</param>
    /// <param name="ignoreCase">True when the database compares schema names without regard to case.</param>
    internal static void Claim(
        IServiceCollection services,
        string store,
        string database,
        string schema,
        string contextName,
        bool ignoreCase)
    {
        var claims = FindOrAdd(services, ignoreCase);
        claims.Add(store, database, schema, contextName);
    }

    private static ContextSchemaClaims FindOrAdd(IServiceCollection services, bool ignoreCase)
    {
        foreach (var descriptor in services)
        {
            if (descriptor.ServiceType == typeof(ContextSchemaClaims)
                && descriptor.ImplementationInstance is ContextSchemaClaims existing
                && existing._comparison == (ignoreCase ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal))
            {
                return existing;
            }
        }

        var created = new ContextSchemaClaims(ignoreCase ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal);
        services.AddSingleton(created);
        return created;
    }

    private void Add(string store, string database, string schema, string contextName)
    {
        var key = (
            _comparison == StringComparison.OrdinalIgnoreCase ? database.ToUpperInvariant() : database,
            _comparison == StringComparison.OrdinalIgnoreCase ? schema.ToUpperInvariant() : schema);
        lock (_gate)
        {
            if (_claims.TryGetValue(key, out var other))
            {
                throw new InvalidOperationException(
                    $"Bounded contexts '{other}' and '{contextName}' both use {store} schema '{schema}' on the same database. " +
                    "Give each context its own SchemaName, or leave SchemaName unset so each context uses its own name.");
            }

            _claims[key] = contextName;
        }
    }
}
