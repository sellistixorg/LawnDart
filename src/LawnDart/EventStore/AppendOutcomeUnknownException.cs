namespace LawnDart.EventStore;

/// <summary>
/// The append was sent, and a later read could not tell whether it was saved.
/// </summary>
public sealed class AppendOutcomeUnknownException : InvalidOperationException
{
    /// <summary>
    /// Message both stores use. Read the stream, or run the same query, before sending the append again.
    /// </summary>
    public const string DefaultMessage =
        "The append was sent and the store could not tell whether it was saved. Read the stream before sending it again.";

    /// <summary>Creates the exception.</summary>
    public AppendOutcomeUnknownException(string message)
        : base(message)
    {
    }

    /// <summary>Creates the exception with the error from the failed read.</summary>
    public AppendOutcomeUnknownException(string message, Exception inner)
        : base(message, inner)
    {
    }
}
