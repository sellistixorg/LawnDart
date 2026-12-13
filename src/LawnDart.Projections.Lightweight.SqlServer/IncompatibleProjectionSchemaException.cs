namespace LawnDart.Projections.Lightweight.SqlServer;

/// <summary>
/// The projection tables exist but are not this process's schema format.
/// Nothing is changed. Recreate the projection tables. Views rebuild from the event log.
/// </summary>
public sealed class IncompatibleProjectionSchemaException : InvalidOperationException
{
    /// <summary>Schema whose projection tables failed the format check.</summary>
    public string SchemaName { get; }

    /// <summary>
    /// Stamp read from <c>schema_info</c> for component <c>projections</c>.
    /// <see langword="null"/> when that row is missing.
    /// </summary>
    public string? FoundFormat { get; }

    /// <summary>Format this process writes on a fresh create.</summary>
    public string RequiredFormat { get; }

    /// <summary>Creates the exception. The message says to recreate the projection tables.</summary>
    public IncompatibleProjectionSchemaException(string schemaName, string? foundFormat, string requiredFormat)
        : this(schemaName, foundFormat, requiredFormat, layoutMismatch: false)
    {
    }

    internal IncompatibleProjectionSchemaException(
        string schemaName,
        string? foundFormat,
        string requiredFormat,
        bool layoutMismatch)
        : base(BuildMessage(schemaName, foundFormat, requiredFormat, layoutMismatch))
    {
        SchemaName = schemaName;
        FoundFormat = foundFormat;
        RequiredFormat = requiredFormat;
    }

    private static string BuildMessage(
        string schemaName,
        string? foundFormat,
        string requiredFormat,
        bool layoutMismatch)
    {
        var found = foundFormat is null ? "no format stamp" : $"'{foundFormat}'";
        var layout = layoutMismatch
            ? " The table layout does not match format 7."
            : string.Empty;
        return
            $"Projection tables in schema '{schemaName}' are not LawnDart projection schema format {requiredFormat} " +
            $"(found {found}).{layout} " +
            "Recreate the projection tables. Views rebuild from the event log.";
    }
}
