namespace LawnDart.EventStore;

/// <summary>
/// The log keeps records and does not know .NET types. The public extension point for a third-party store.
/// </summary>
/// <remarks>
/// Append <see cref="AppendEvent"/>; read <see cref="RecordedEvent"/>. No .NET event
/// type and no <c>EventMetadata</c>. Query, concurrency, and subscriptions stay on
/// event names, tags, and sequence.
/// <para>
/// Application code keeps using <see cref="IEventStore"/> (typed session). LawnDart
/// ships that adapter; backends implement this log. Do not add <c>AppendRaw</c> /
/// <c>ReadRaw</c> on <see cref="IEventStore"/>.
/// </para>
/// <para>
/// <see cref="AppendResult.ConsistencyMarker"/> and
/// <see cref="EventLogQueryResult.ConsistencyMarker"/> are store-owned and must pass
/// through a typed adapter unchanged.
/// </para>
/// <para>
/// Optional <c>toCommitTimestamp</c> filters <see cref="RecordedEvent.CommitTimestamp"/>,
/// the time the store assigned when the event was committed. SQL Server and
/// Postgres apply that filter to <c>recorded_at</c>. The in-memory store compares
/// <see cref="RecordedEvent.CommitTimestamp"/>. Do not parse metadata JSON for it.
/// Session time-travel (<c>EventMetadata.Timestamp</c>) stays on <see cref="IEventStore"/>.
/// </para>
/// </remarks>
public interface IEventLog : IStreamRegistry
{
    /// <summary>Reads stored records from a stream in version order.</summary>
    /// <exception cref="ArgumentException">
    /// <paramref name="streamId"/> is the dynamic consistency boundary stream (<see cref="StreamId.IsDcb"/>).
    /// Read those records with <see cref="ReadByQueryAsync"/>.
    /// </exception>
    Task<IReadOnlyList<RecordedEvent>> ReadStreamAsync(
        StreamId streamId,
        long fromVersion = 0,
        long? toVersion = null,
        DateTime? toCommitTimestamp = null,
        CancellationToken cancellationToken = default);

    /// <summary>Streams stored records from a stream in version order.</summary>
    /// <exception cref="ArgumentException">
    /// <paramref name="streamId"/> is the dynamic consistency boundary stream (<see cref="StreamId.IsDcb"/>).
    /// Read those records with <see cref="ReadByQueryStreamAsync"/>.
    /// </exception>
    IAsyncEnumerable<RecordedEvent> ReadStreamEnumerableAsync(
        StreamId streamId,
        long fromVersion = 0,
        long? toVersion = null,
        DateTime? toCommitTimestamp = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads stored records matching a dynamic consistency boundary <see cref="Query"/>
    /// (event names, tags, or partition, not .NET types).
    /// </summary>
    Task<EventLogQueryResult> ReadByQueryAsync(
        Query query,
        long? fromSequencePosition = null,
        int? limit = null,
        long? toSequencePosition = null,
        DateTime? toCommitTimestamp = null,
        CancellationToken cancellationToken = default);

    /// <summary>Streams stored records matching a dynamic consistency boundary <see cref="Query"/>.</summary>
    IAsyncEnumerable<RecordedEvent> ReadByQueryStreamAsync(
        Query query,
        long? fromSequencePosition = null,
        long? toSequencePosition = null,
        DateTime? toCommitTimestamp = null,
        CancellationToken cancellationToken = default);

    /// <summary>Appends records to a stream. Store assigns sequence, version, and commit time.</summary>
    /// <remarks>
    /// Appending to the dynamic consistency boundary stream (<see cref="StreamId.Dcb(string?)"/>)
    /// is a dynamic consistency boundary append with no condition. <paramref name="expectedVersion"/>
    /// must then be <see langword="null"/>. Versions in that stream only increase.
    /// </remarks>
    /// <exception cref="ConcurrencyException">The expected version was not met.</exception>
    /// <exception cref="AppendOutcomeUnknownException">The append was sent and the store could not tell whether it was saved. Read the stream, or run the append condition's query, before sending it again.</exception>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("ApiDesign", "RS0026:Do not add multiple public overloads with optional parameters", Justification = "The two appends take different required parameters (a stream id or an append condition), so a call always picks one.")]
    Task<AppendResult> AppendAsync(
        StreamId streamId,
        IEnumerable<AppendEvent> events,
        long? expectedVersion = null,
        CancellationToken cancellationToken = default);

    /// <summary>Appends records under a dynamic consistency boundary <see cref="AppendCondition"/>.</summary>
    /// <exception cref="ConcurrencyException">The append condition failed.</exception>
    /// <exception cref="AppendOutcomeUnknownException">The append was sent and the store could not tell whether it was saved. Read the stream, or run the append condition's query, before sending it again.</exception>
    Task<AppendResult> AppendAsync(
        IEnumerable<AppendEvent> events,
        AppendCondition condition,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Highest sequence a consumer can treat as caught up, or 0 when the log is empty.
    /// An open append stays below this value while the store is still waiting on it.
    /// A store may stop waiting and return a higher committed sequence.
    /// </summary>
    Task<long> GetCurrentSequenceAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Highest <see cref="RecordedEvent.SequencePosition"/> matching
    /// <paramref name="query"/> in the window, or 0 if nothing matches.
    /// Implementations should answer from indexes and avoid materializing payloads.
    /// </summary>
    Task<long> GetMaxSequencePositionAsync(
        Query query,
        long? fromSequencePosition = null,
        long? toSequencePosition = null,
        DateTime? toCommitTimestamp = null,
        CancellationToken cancellationToken = default);
}
