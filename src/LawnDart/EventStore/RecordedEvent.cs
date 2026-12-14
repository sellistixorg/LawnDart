namespace LawnDart.EventStore;

/// <summary>
/// A stored record: the append envelope plus store-assigned identity.
/// </summary>
/// <remarks>
/// The record does not know .NET types and does not carry <c>EventMetadata</c>.
/// <see cref="SchemaVersion"/> and <see cref="CommitTimestamp"/> are first-class;
/// the store must not parse <see cref="Metadata"/> to fill them.
/// <para>
/// Payload and metadata are snapshotted in the constructor. Reads must not expose
/// a mutable backing array the store still uses for its own buffers.
/// </para>
/// </remarks>
public sealed class RecordedEvent
{
    /// <summary>
    /// Event name as stored. Stable across schema versions.
    /// </summary>
    public string EventType { get; }

    /// <summary>First-class schema version on the stored record. Not read from <see cref="Metadata"/>.</summary>
    public int SchemaVersion { get; }

    /// <summary>
    /// Payload-format number (<see cref="CodecId"/>) as stored. Default <see cref="EventCodec.Json"/>.
    /// <c>0</c> is rejected. The media type is not stored on the record.
    /// </summary>
    public byte CodecId { get; }

    /// <summary>Serialized event payload. Owned snapshot.</summary>
    public ReadOnlyMemory<byte> Payload { get; }

    /// <summary>UTF-8 JSON metadata bytes as stored. Not <c>EventMetadata</c>. Owned snapshot.</summary>
    public ReadOnlyMemory<byte> Metadata { get; }

    /// <summary>Tags as stored.</summary>
    public IReadOnlyList<Tag> Tags { get; }

    /// <summary>Stream this record belongs to.</summary>
    public StreamId StreamId { get; }

    /// <summary>
    /// Stream-local version. For an event in the dynamic consistency boundary stream
    /// (<see cref="StreamId.IsDcb"/>), versions only increase. They are not a count and they have gaps.
    /// Rely on <see cref="SequencePosition"/>.
    /// </summary>
    public long StreamVersion { get; }

    /// <summary>Store-assigned global sequence.</summary>
    public long SequencePosition { get; }

    /// <summary>
    /// Store-assigned commit time (UTC). First-class. Not required to appear in
    /// <see cref="Metadata"/>.
    /// </summary>
    /// <remarks>
    /// The store assigns this when the event is committed. The in-memory store
    /// sets it to <see cref="DateTime.UtcNow"/> when it stores the record.
    /// SQL Server and Postgres store it in <c>recorded_at</c> and copy that
    /// column here on read. Postgres cuts the instant to whole microseconds
    /// and reuses it for every retry of the same append. The typed session
    /// copies it to <c>EventMetadata.CommitTimestamp</c>. It does not copy it
    /// to <c>EventMetadata.Timestamp</c>.
    /// </remarks>
    public DateTime CommitTimestamp { get; }

    /// <param name="eventType">Event name.</param>
    /// <param name="payload">Serialized payload. Copied on construct.</param>
    /// <param name="streamId">Stream identifier assigned or chosen by the store.</param>
    /// <param name="streamVersion">Stream-local version. For a dynamic consistency boundary event, versions only increase. They are not a count and they have gaps.</param>
    /// <param name="sequencePosition">Global sequence assigned by the store.</param>
    /// <param name="commitTimestamp">Store-assigned commit time.</param>
    /// <param name="metadata">UTF-8 JSON metadata bytes. Copied on construct.</param>
    /// <param name="schemaVersion">Stored schema version. Default <c>1</c>; <c>0</c> becomes <c>1</c>.</param>
    /// <param name="codecId">Payload-format number. Default <see cref="EventCodec.Json"/>. <c>0</c> is rejected.</param>
    /// <param name="tags">Tags as stored. Copied on construct. A repeated tag is kept once (the first copy, in order). Tags compare exactly.</param>
    public RecordedEvent(
        string eventType,
        ReadOnlyMemory<byte> payload,
        StreamId streamId,
        long streamVersion,
        long sequencePosition,
        DateTime commitTimestamp,
        ReadOnlyMemory<byte> metadata = default,
        int schemaVersion = 1,
        byte codecId = EventCodec.Json,
        IEnumerable<Tag>? tags = null)
    {
        EventType = EventLogBuffers.RequireEventType(eventType);
        SchemaVersion = EventLogBuffers.NormalizeSchemaVersion(schemaVersion);
        CodecId = EventLogBuffers.RequireCodecId(codecId);
        Payload = EventLogBuffers.Snapshot(payload);
        Metadata = EventLogBuffers.Snapshot(metadata);
        Tags = EventLogBuffers.SnapshotTags(tags);
        StreamId = EventLogBuffers.RequireStreamId(streamId);
        StreamVersion = streamVersion;
        SequencePosition = sequencePosition;
        CommitTimestamp = commitTimestamp;
    }
}
