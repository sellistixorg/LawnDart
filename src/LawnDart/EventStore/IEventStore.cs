using LawnDart.Metadata;

namespace LawnDart.EventStore;

/// <summary>
/// Event store interface supporting both traditional stream-per-aggregate and DCB approaches.
/// Includes built-in stream registry for efficient stream discovery and metadata access.
/// </summary>
public interface IEventStore : IStreamRegistry
{
    /// <summary>
    /// Reads events from a stream (traditional approach).
    /// </summary>
    /// <param name="streamId">The stream identifier.</param>
    /// <param name="fromVersion">Version to start reading from (inclusive). Default is 0.</param>
    /// <param name="toVersion">Optional. Stop reading at this version (inclusive). Null means no upper limit.</param>
    /// <param name="toTimestamp">Optional. Include only events with <see cref="EventMetadata.Timestamp"/> &lt;= this value (inclusive). The stores leave that value as written. It is not the commit time. Null means no temporal limit.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>List of sequenced events in version order.</returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="streamId"/> is the dynamic consistency boundary stream (<see cref="StreamId.IsDcb"/>).
    /// Read those events with <see cref="ReadByQueryAsync"/>.
    /// </exception>
    Task<IReadOnlyList<SequencedEvent>> ReadStreamAsync(
        StreamId streamId,
        long fromVersion = 0,
        long? toVersion = null,
        DateTime? toTimestamp = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Streams events from a stream one-by-one (traditional approach).
    /// Use when processing large streams to avoid loading all events into memory.
    /// </summary>
    /// <param name="streamId">The stream identifier.</param>
    /// <param name="fromVersion">Version to start reading from (inclusive). Default is 0.</param>
    /// <param name="toVersion">Optional. Stop at this version (inclusive). Null means no upper limit.</param>
    /// <param name="toTimestamp">Optional. Include only events with <see cref="EventMetadata.Timestamp"/> &lt;= this value (inclusive). The stores leave that value as written. It is not the commit time. Null means no temporal limit.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Async sequence of sequenced events in version order.</returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="streamId"/> is the dynamic consistency boundary stream (<see cref="StreamId.IsDcb"/>).
    /// Read those events with <see cref="ReadByQueryStreamAsync"/>.
    /// </exception>
    IAsyncEnumerable<SequencedEvent> ReadStreamEnumerableAsync(
        StreamId streamId,
        long fromVersion = 0,
        long? toVersion = null,
        DateTime? toTimestamp = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads events matching a query (DCB approach).
    /// </summary>
    /// <param name="query">Query to filter events.</param>
    /// <param name="fromSequencePosition">Sequence position to start from (inclusive). Null means from beginning.</param>
    /// <param name="limit">Maximum number of events to return. Null means no limit.</param>
    /// <param name="toSequencePosition">Optional. Include only events with SequencePosition &lt;= this value. Null means no upper limit.</param>
    /// <param name="toTimestamp">Optional. Include only events with <see cref="EventMetadata.Timestamp"/> &lt;= this value. The stores leave that value as written. It is not the commit time. Null means no temporal limit.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>
    /// A <see cref="QueryResult"/> containing the matched events in sequence position order
    /// and an optional <see cref="QueryResult.ConsistencyMarker"/> that may be forwarded
    /// into a subsequent <c>AppendAsync</c> call via <see cref="AppendCondition.ConsistencyMarker"/>.
    /// </returns>
    Task<QueryResult> ReadByQueryAsync(
        Query query,
        long? fromSequencePosition = null,
        int? limit = null,
        long? toSequencePosition = null,
        DateTime? toTimestamp = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Streams events matching a query one at a time (DCB approach).
    /// Use instead of <see cref="ReadByQueryAsync"/> when the caller does not need
    /// a <see cref="QueryResult.ConsistencyMarker"/> and wants to avoid materialising
    /// all matching events into memory at once. The caller may break out of the
    /// <c>await foreach</c> loop early to short-circuit after finding the required events.
    /// </summary>
    /// <param name="query">Query to filter events.</param>
    /// <param name="fromSequencePosition">Sequence position to start from (inclusive). Null means from beginning.</param>
    /// <param name="toSequencePosition">Optional upper bound on sequence position (inclusive). Null means no upper limit.</param>
    /// <param name="toTimestamp">Optional. Include only events with <see cref="EventMetadata.Timestamp"/> &lt;= this value (inclusive). The stores leave that value as written. It is not the commit time. Null means no temporal limit.</param>
    /// <param name="cancellationToken">Cancellation token. Checked before each yielded event.</param>
    /// <returns>Async sequence of matching events in sequence position order.</returns>
    IAsyncEnumerable<SequencedEvent> ReadByQueryStreamAsync(
        Query query,
        long? fromSequencePosition = null,
        long? toSequencePosition = null,
        DateTime? toTimestamp = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Appends events to a stream (traditional approach). Each event carries only its own tags.
    /// </summary>
    /// <remarks>
    /// One call is one atomic write: every event is written, or none is. Tags are taken from
    /// each <see cref="TaggedEvent"/>; there is no tag list for the whole call. For events with no
    /// tags, <see cref="EventStoreAppendExtensions"/> takes plain events.
    /// <para>
    /// Appending to the dynamic consistency boundary stream (<see cref="StreamId.Dcb(string?)"/>)
    /// is a dynamic consistency boundary append with no condition. <paramref name="expectedVersion"/>
    /// must then be <see langword="null"/>; use an <see cref="AppendCondition"/> for concurrency.
    /// </para>
    /// </remarks>
    /// <param name="streamId">The stream identifier.</param>
    /// <param name="events">Events to append, each with its own tags.</param>
    /// <param name="expectedVersion">Expected version for optimistic concurrency. Null means no version check.</param>
    /// <param name="metadata">Metadata for all events.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>
    /// An <see cref="AppendResult"/> containing the sequence positions assigned to the appended events
    /// and an optional <see cref="AppendResult.ConsistencyMarker"/> populated by backends that support
    /// hash-based concurrency control. Null for SQL Server / in-memory backends.
    /// </returns>
    /// <exception cref="ConcurrencyException">The expected version was not met.</exception>
    /// <exception cref="AppendOutcomeUnknownException">The append was sent and the store could not tell whether it was saved. Read the stream, or run the append condition's query, before sending it again.</exception>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("ApiDesign", "RS0026:Do not add multiple public overloads with optional parameters", Justification = "The two appends take different required parameters (a stream id or an append condition), so a call always picks one.")]
    Task<AppendResult> AppendAsync(
        StreamId streamId,
        IEnumerable<TaggedEvent> events,
        long? expectedVersion = null,
        EventMetadata? metadata = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Appends events with an append condition (DCB approach). Each event carries only its own tags.
    /// </summary>
    /// <remarks>
    /// One call is one atomic write under one condition: every event is written, or none is.
    /// Tags are taken from each <see cref="TaggedEvent"/>; there is no tag list for the whole call.
    /// For events with no tags, <see cref="EventStoreAppendExtensions"/> takes plain events.
    /// </remarks>
    /// <param name="events">Events to append, each with its own tags.</param>
    /// <param name="condition">Append condition for consistency checking.</param>
    /// <param name="metadata">Metadata for all events.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>
    /// An <see cref="AppendResult"/> containing the sequence positions assigned to the appended events
    /// and an optional <see cref="AppendResult.ConsistencyMarker"/> populated by backends that support
    /// hash-based concurrency control. Null for SQL Server / in-memory backends.
    /// </returns>
    /// <exception cref="ConcurrencyException">The append condition failed.</exception>
    /// <exception cref="AppendOutcomeUnknownException">The append was sent and the store could not tell whether it was saved. Read the stream, or run the append condition's query, before sending it again.</exception>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("ApiDesign", "RS0026:Do not add multiple public overloads with optional parameters", Justification = "The two appends take different required parameters (a stream id or an append condition), so a call always picks one.")]
    Task<AppendResult> AppendAsync(
        IEnumerable<TaggedEvent> events,
        AppendCondition condition,
        EventMetadata? metadata = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Highest sequence a consumer can treat as caught up, or 0 when the log is empty.
    /// An open append stays below this value while the store is still waiting on it.
    /// A store may stop waiting and return a higher committed sequence. A checkpoint
    /// at that value can then sit above a sequence that commits later.
    /// Sequence-cache gaps may leave the value above the event count.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The caught-up sequence, or 0 if no events are visible.</returns>
    Task<long> GetCurrentSequenceAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the highest <see cref="SequencedEvent.SequencePosition"/> among events matching
    /// <paramref name="query"/> in the given window, or 0 if nothing matches.
    /// </summary>
    /// <remarks>
    /// Unlike <see cref="GetCurrentSequenceAsync"/>, this is a filtered MAX (tags / types / partition),
    /// not the store-wide head. Implementations should answer from a tag index when possible
    /// (for example the SQL <c>EventTags</c> table) and avoid materializing event payloads.
    /// </remarks>
    /// <param name="query">Query to filter events. <see cref="Query.All"/> is the store-wide max in the window.</param>
    /// <param name="fromSequencePosition">Inclusive lower bound. Null means from the beginning.</param>
    /// <param name="toSequencePosition">Inclusive upper bound. Null means no upper limit.</param>
    /// <param name="toTimestamp">Inclusive upper bound on <see cref="EventMetadata.Timestamp"/>. The stores leave that value as written. It is not the commit time. Null means no temporal limit.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The maximum matching sequence position, or 0 if no events match.</returns>
    Task<long> GetMaxSequencePositionAsync(
        Query query,
        long? fromSequencePosition = null,
        long? toSequencePosition = null,
        DateTime? toTimestamp = null,
        CancellationToken cancellationToken = default);
}

