namespace LawnDart.EventSourcing.Postgres.EventStore;

/// <summary>
/// An append wrote an event id that the outbox table already holds. Event ids are not unique in
/// the events table, but the outbox keeps one row per event id. Nothing was appended.
/// </summary>
internal sealed class OutboxEventIdInUseException : InvalidOperationException
{
    /// <summary>Creates the exception for <paramref name="eventId"/>.</summary>
    public OutboxEventIdInUseException(Guid eventId)
        : base($"Event id '{eventId}' is already queued in the outbox table. Nothing was appended.")
    {
        EventId = eventId;
    }

    /// <summary>The event id that is already queued.</summary>
    public Guid EventId { get; }
}
