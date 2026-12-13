namespace LawnDart.Messaging.SqlServer;

/// <summary>
/// The inbox table exists but is not this process's schema format.
/// Nothing is changed. Recreate the inbox table.
/// </summary>
public sealed class IncompatibleInboxSchemaException : InvalidOperationException
{
    /// <summary>Schema-qualified inbox table that failed the format check.</summary>
    public string TableName { get; }

    /// <summary>
    /// Stamp read from <c>schema_info</c> for component <c>inbox</c>, or from the
    /// <c>LawnDart_InboxSchemaFormat</c> extended property that earlier releases wrote.
    /// <see langword="null"/> when the table has no stamp.
    /// </summary>
    public string? FoundFormat { get; }

    /// <summary>Format this process writes on a fresh create.</summary>
    public string RequiredFormat { get; }

    /// <summary>Creates the exception. The message says to recreate the inbox table.</summary>
    public IncompatibleInboxSchemaException(string tableName, string? foundFormat, string requiredFormat)
        : this(tableName, foundFormat, requiredFormat, layoutMismatch: false)
    {
    }

    internal IncompatibleInboxSchemaException(
        string tableName,
        string? foundFormat,
        string requiredFormat,
        bool layoutMismatch)
        : base(BuildMessage(tableName, foundFormat, requiredFormat, layoutMismatch))
    {
        TableName = tableName;
        FoundFormat = foundFormat;
        RequiredFormat = requiredFormat;
    }

    private static string BuildMessage(
        string tableName,
        string? foundFormat,
        string requiredFormat,
        bool layoutMismatch)
    {
        var found = foundFormat is null ? "no format stamp" : $"'{foundFormat}'";
        var layout = layoutMismatch
            ? " The table layout does not match format 7."
            : string.Empty;
        return
            $"Inbox table '{tableName}' is not LawnDart inbox schema format {requiredFormat} " +
            $"(found {found}).{layout} " +
            "Recreate the inbox table.";
    }
}
