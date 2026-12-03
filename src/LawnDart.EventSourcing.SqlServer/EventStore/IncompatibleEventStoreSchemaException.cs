namespace LawnDart.EventSourcing.SqlServer.EventStore;

/// <summary>
/// The events table exists but is not a schema this process can open. Its format stamp is not the
/// current format, it has no stamp, or it has the current stamp on another table layout.
/// Nothing is changed. Drop and recreate the tables.
/// </summary>
public sealed class IncompatibleEventStoreSchemaException : InvalidOperationException
{
    /// <summary>Schema-qualified events table that failed the format check.</summary>
    public string TableName { get; }

    /// <summary>
    /// Format found: the <c>schema_info</c> stamp, or the <c>LawnDart_SchemaFormat</c> extended property
    /// that earlier releases wrote. <see langword="null"/> when the table has no stamp.
    /// </summary>
    public string? FoundFormat { get; }

    /// <summary>Format this process writes on a fresh create.</summary>
    public string RequiredFormat { get; }

    /// <summary>Creates the exception. The message names drop-and-recreate.</summary>
    public IncompatibleEventStoreSchemaException(string tableName, string? foundFormat, string requiredFormat)
        : this(tableName, foundFormat, requiredFormat, reason: null)
    {
    }

    /// <summary>
    /// Creates the exception with the reason the layout is refused. Use it when the stamp is the
    /// required format but the tables are not.
    /// </summary>
    public IncompatibleEventStoreSchemaException(string tableName, string? foundFormat, string requiredFormat, string? reason)
        : base(
            $"Events table '{tableName}' is not LawnDart schema format {requiredFormat} " +
            $"(found {(foundFormat is null ? "no format stamp" : $"'{foundFormat}'")}" +
            $"{(reason is null ? string.Empty : ", " + reason)}). " +
            "Drop and recreate the table. Pre-1.0 schema changes are a wipe; there is no in-place ALTER.")
    {
        TableName = tableName;
        FoundFormat = foundFormat;
        RequiredFormat = requiredFormat;
    }
}
