namespace LawnDart.EventStore;

/// <summary>
/// Metadata about an event stream.
/// </summary>
public class StreamMetadata
{
    /// <summary>
    /// Unique stream identifier (e.g., "tenant-123:Order:order-456" or "tenant-123:Customer:customer-789").
    /// Format: {tenantId}:{aggregateType}:{aggregateId}
    /// </summary>
    public StreamId StreamId { get; set; }

    /// <summary>
    /// Tenant ID extracted from stream ID.
    /// </summary>
    public string? TenantId { get; set; }

    /// <summary>
    /// Aggregate type name (e.g., "Order", "Customer").
    /// Extracted from stream ID or inferred from events.
    /// </summary>
    public string AggregateType { get; set; } = string.Empty;

    /// <summary>
    /// Aggregate identifier (Guid) if extractable from stream ID.
    /// </summary>
    public Guid? AggregateId { get; set; }

    /// <summary>
    /// Current version of the stream (highest version number).
    /// </summary>
    public long CurrentVersion { get; set; }

    /// <summary>
    /// Last global sequence position for events in this stream.
    /// </summary>
    public long LastSequencePosition { get; set; }

    /// <summary>
    /// Time the store wrote when it created the stream row.
    /// On the first append that is the commit time. A snapshot that creates
    /// the row first uses the time of that write.
    /// </summary>
    public DateTime CreatedAt { get; set; }

    /// <summary>
    /// Time the store wrote for this stream's latest append.
    /// SQL Server and Postgres copy that append's <c>recorded_at</c>.
    /// The in-memory store uses <see cref="DateTime.UtcNow"/>.
    /// A snapshot that creates the row before any event sets this to the time
    /// of that write. This is not <see cref="LawnDart.Metadata.EventMetadata.Timestamp"/>.
    /// </summary>
    public DateTime LastEventAt { get; set; }

    /// <summary>
    /// Total number of events in the stream.
    /// </summary>
    public long EventCount { get; set; }

    /// <summary>
    /// Common tags associated with this stream.
    /// Updated when new tags are added to events.
    /// </summary>
    public IReadOnlyList<Tag> Tags { get; set; } = Array.Empty<Tag>();

    /// <summary>
    /// Current status of the stream.
    /// </summary>
    public StreamStatus Status { get; set; } = StreamStatus.Active;
}


