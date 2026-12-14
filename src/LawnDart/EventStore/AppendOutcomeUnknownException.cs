namespace LawnDart.EventStore;

/// <summary>
/// The append was sent, and a later read could not tell whether it was saved.
/// </summary>
public sealed class AppendOutcomeUnknownException : InvalidOperationException
{
    private const string OutcomeMessage =
        "The append was sent and the store could not tell whether it was saved. Read the stream, or run the append condition's query, before sending it again.";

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

    /// <summary>
    /// Creates the exception with the error from the failed read.
    /// The message says to read the stream, or to run the append condition's query, before sending the append again.
    /// </summary>
    public AppendOutcomeUnknownException(Exception inner)
        : base(OutcomeMessage, inner)
    {
    }
}
