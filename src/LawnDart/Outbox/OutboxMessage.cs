using LawnDart.EventStore;

namespace LawnDart.Outbox;

/// <summary>
/// Represents an event message waiting to be published to external systems.
/// Part of the transactional outbox pattern for reliable event publishing.
/// </summary>
public class OutboxMessage
{
    /// <summary>
    /// Event id copied from the stored event. This is the published message id.
    /// It is not unique: two outbox rows can carry the same event id.
    /// </summary>
    /// <remarks>
    /// <see cref="SequencePosition"/> is the row identity. The outbox writer addresses
    /// a row by that position. <c>MessageTransportOutboxPublisher</c> still sends
    /// this id as the message id. A consumer inbox that already recorded the id
    /// drops a later delivery of the same id.
    /// </remarks>
    public required Guid Id { get; init; }
    
    /// <summary>
    /// Event name stored on the appended record (not a .NET type name).
    /// </summary>
    public required string EventType { get; init; }

    /// <summary>
    /// First-class schema version copied from <c>AppendEvent</c>. The session
    /// stamps this; the column has no default.
    /// </summary>
    public int SchemaVersion { get; init; } = 1;

    /// <summary>
    /// Payload-format number (<see cref="CodecId"/>) copied from <c>AppendEvent</c>. The media type is not stored
    /// on the message. The column has no default.
    /// </summary>
    public byte CodecId { get; init; } = EventCodec.Json;
    
    /// <summary>
    /// Serialized event payload bytes, copied from the stored record.
    /// </summary>
    public required ReadOnlyMemory<byte> Payload { get; init; }
    
    /// <summary>
    /// Serialized event metadata (JSON).
    /// </summary>
    public required string Metadata { get; init; }
    
    /// <summary>
    /// Timestamp when the message was created.
    /// </summary>
    public required DateTime CreatedAt { get; init; }
    
    /// <summary>
    /// Timestamp when the message was processed (null if not yet processed).
    /// </summary>
    public DateTime? ProcessedAt { get; set; }
    
    /// <summary>
    /// Number of times processing has been attempted.
    /// </summary>
    public int Attempts { get; set; }
    
    /// <summary>
    /// Last error message (null if no error).
    /// </summary>
    public string? LastError { get; set; }
    
    /// <summary>
    /// Timestamp of the last attempt.
    /// </summary>
    public DateTime? LastAttemptAt { get; set; }

    /// <summary>
    /// Timestamp when the message was dead-lettered after exceeding max publish attempts.
    /// Null if the message has not been dead-lettered. Distinct from <see cref="ProcessedAt"/>
    /// (successful publish).
    /// </summary>
    public DateTime? DeadLetteredAt { get; set; }

    /// <summary>
    /// Publishers that already published this message, one bit per publisher.
    /// Bit <c>n</c> is the publisher at position <c>n</c> in registration order.
    /// 0 means no publisher has published it yet.
    /// </summary>
    /// <remarks>
    /// The outbox processor skips a publisher whose bit is set, so a retry after one
    /// publisher fails does not publish again through the publishers that succeeded.
    /// Keep the set of registered publishers, and their order, the same while rows are pending.
    /// </remarks>
    public long PublishedTo { get; set; }
    
    /// <summary>
    /// Stream ID the event belongs to (for correlation).
    /// </summary>
    public required string StreamId { get; init; }
    
    /// <summary>
    /// Position of this row in the event store. This is the outbox row identity.
    /// Claims and row updates address the row by this value, and a second row
    /// with the same position is rejected.
    /// </summary>
    public required long SequencePosition { get; init; }
}
