namespace LawnDart;

/// <summary>
/// Represents an event - something that has happened (past fact).
/// </summary>
public interface IEvent
{
    /// <summary>
    /// Unique identifier for the event.
    /// </summary>
    Guid Id { get; }

    /// <summary>
    /// Time carried on the event. Put the business time here.
    /// Enrich copies it to <see cref="LawnDart.Metadata.EventMetadata.Timestamp"/>.
    /// The store assigns the commit time separately when the event is committed.
    /// </summary>
    DateTime Timestamp { get; }
}


