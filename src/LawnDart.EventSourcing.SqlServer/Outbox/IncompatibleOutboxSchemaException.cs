namespace LawnDart.EventSourcing.SqlServer.Outbox;

/// <summary>
/// The outbox table exists but is not this process's schema format.
/// Nothing is changed. Recreate the outbox table.
/// </summary>
public sealed class IncompatibleOutboxSchemaException : InvalidOperationException
{
    /// <summary>Schema-qualified outbox table that failed the format check.</summary>
    public string TableName { get; }

    /// <summary>
    /// Stamp read from <c>schema_info</c> for component <c>outbox</c>, or from the
    /// <c>LawnDart_OutboxSchemaFormat</c> extended property that earlier releases wrote.
    /// <see langword="null"/> when the table has no stamp.
    /// </summary>
    public string? FoundFormat { get; }

    /// <summary>Format this process writes on a fresh create.</summary>
    public string RequiredFormat { get; }

    /// <summary>Creates the exception. The message says to recreate the outbox table.</summary>
    public IncompatibleOutboxSchemaException(string tableName, string? foundFormat, string requiredFormat)
        : base(
            $"Outbox table '{tableName}' is not LawnDart outbox schema format {requiredFormat} " +
            $"(found {(foundFormat is null ? "no format stamp" : $"'{foundFormat}'")}). " +
            "Recreate the outbox table.")
    {
        TableName = tableName;
        FoundFormat = foundFormat;
        RequiredFormat = requiredFormat;
    }
}
