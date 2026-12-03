namespace LawnDart.Messaging.SqlServer;

/// <summary>
/// Connection and table settings for <see cref="SqlServerInboxStore"/>.
/// </summary>
public class SqlServerInboxStoreOptions
{
    /// <summary>
    /// SQL Server connection string. Required.
    /// </summary>
    public string ConnectionString { get; set; } = string.Empty;

    private string? _schemaName;

    /// <summary>
    /// Bounded context this inbox belongs to. It names the default <see cref="SchemaName"/>
    /// for every context except <c>default</c>. Set it to the same value as the event store of the context.
    /// </summary>
    public string ContextName { get; set; } = LawnDartNames.DefaultContextName;

    /// <summary>
    /// Schema that holds the inbox table. The default is <c>lawndart</c> for the default context,
    /// and the <see cref="ContextName"/> for any other context. Earlier releases used <c>dbo</c>;
    /// set this to <c>dbo</c> to keep using an inbox table there.
    /// Created by <see cref="SqlServerInboxStore.InitializeSchemaAsync"/> when it is missing.
    /// </summary>
    public string SchemaName
    {
        get => _schemaName ?? DefaultSchemaFor(ContextName);
        set => _schemaName = value;
    }

    private static string DefaultSchemaFor(string? contextName)
        => string.IsNullOrWhiteSpace(contextName)
            || string.Equals(contextName, LawnDartNames.DefaultContextName, StringComparison.Ordinal)
                ? "lawndart"
                : contextName;

    /// <summary>
    /// Inbox table name. Defaults to <c>Inbox</c>.
    /// </summary>
    public string TableName { get; set; } = "Inbox";
}
