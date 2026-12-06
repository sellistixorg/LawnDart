using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using LawnDart.EventSourcing.EventStore;
using LawnDart.EventSourcing.Postgres.Outbox;
using LawnDart.EventSourcing.Serialization;
using LawnDart.EventStore;
using LawnDart.Publishing;
using LawnDart.Serialization;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace LawnDart.EventSourcing.Postgres.EventStore;

/// <summary>
/// Postgres <see cref="IEventLog"/>. Typed <see cref="IEventStore"/> methods
/// forward to <see cref="EventStoreAdapter"/>.
/// </summary>
public sealed partial class PostgresEventStore : IEventStore, IEventStoreSubscriptions, IEventLog, IEventLogSubscriptions, ISignalsNewEvents
{
    /// <summary>Format written into <c>schema_info</c>. Any other number is a drop and recreate.</summary>
    public const int CurrentSchemaFormat = PostgresSchema.CurrentFormat;

    /// <summary>Stream ids are capped at 255 characters so a stream can move between backends.</summary>
    public const int StreamIdMaxLength = 255;

    private static readonly ConcurrentDictionary<string, NpgsqlDataSource> Sources = new(StringComparer.Ordinal);

    private readonly EventSession _session;
    private readonly EventStoreAdapter _adapter;
    private readonly NpgsqlDataSource _dataSource;
    private readonly NpgsqlDataSource _migration;
    private readonly PostgresEventStoreOptions _options;
    private readonly PostgresNames _names;
    private readonly ILogger<PostgresEventStore>? _logger;
    private readonly EventTypeIdCache _eventTypes = new();
    private readonly TenantKeyCache _tenants = new();
    private readonly TagIdCache _tagIds = new();
    private readonly TagTextIdCache _tagTextIds = new();
    private readonly SemaphoreSlim _typeCacheRefresh = new(1, 1);
    private readonly PostgresReadHorizon _horizon;
    private readonly NewEventsSignal _newEvents = new();
    private readonly ConcurrentDictionary<PostgresSubscriptionHandle, byte> _subscriptions = new();
    private readonly PostgresNotificationListener _listener;
    private readonly bool _prepareReadCommands;
    private long _signaledPosition = -1;

    /// <summary>Creates a store. Call <see cref="InitializeSchemaAsync"/> from a deploy or admin step before the first append.</summary>
    public PostgresEventStore(
        string connectionString,
        IEventSerializer? serializer = null,
        PostgresEventStoreOptions? options = null,
        ILogger<PostgresEventStore>? logger = null,
        EventSession? session = null,
        PublishedEventMap? publishedEvents = null)
    {
        _options = options ?? new PostgresEventStoreOptions { ConnectionString = connectionString };
        if (string.IsNullOrWhiteSpace(_options.ConnectionString))
            _options.ConnectionString = connectionString;
        _options.EnsureValid();
        _prepareReadCommands = PostgresPoolerHost.ShouldPrepareReadCommands(_options);
        _names = new PostgresNames(_options);
        _session = session ?? new EventSession(serializer ?? new JsonEventSerializer(), new WriteThroughEventTypeCatalog());
        _adapter = new EventStoreAdapter(this, _session, this, _options.SubscriptionChannelCapacity, publishedEvents);
        _dataSource = Source(_options.ConnectionString!);
        _migration = string.IsNullOrWhiteSpace(_options.MigrationConnectionString)
            ? _dataSource
            : Source(_options.MigrationConnectionString);
        _logger = logger;
        _horizon = new PostgresReadHorizon(_names, _options, logger);
        _listener = new PostgresNotificationListener(this, _options, _names.NotifyChannel, _dataSource, logger);
        ContextName = string.IsNullOrWhiteSpace(_options.ContextName) ? "default" : _options.ContextName;
    }

    /// <summary>Bounded context name.</summary>
    public string ContextName { get; }

    /// <summary>In-process wake-up. Raised after a save commits.</summary>
    public NewEventsSignal NewEvents => _newEvents;

    /// <summary>Test seam. A committed save does not raise <see cref="NewEvents"/> when this is false.</summary>
    internal bool PublishNewEventsSignal { get; set; } = true;

    /// <summary>Test seam. Subscriptions poll and the store does not open a listen connection.</summary>
    internal bool ForcePollOnly { get; set; }

    /// <summary>Wake-up listener for this store.</summary>
    internal PostgresNotificationListener Listener => _listener;

    /// <summary>Read horizon state for this store.</summary>
    internal PostgresReadHorizon Horizon => _horizon;

    /// <summary>Channel used by <c>pg_notify</c>. The payload is the newest position.</summary>
    internal string NotifyChannel => _names.NotifyChannel;

    /// <summary>Test seam. Closes idle pooled connections so the next open is a new connection.</summary>
    internal void ClearPool() => _dataSource.Clear();

    /// <summary>Test seam. Runs inside the append transaction after the rows are written and before commit.</summary>
    internal Func<CancellationToken, Task>? BeforeAppendCommit { get; set; }

    /// <summary>Test seam. Replaces commit. The store does not retry after this runs.</summary>
    internal Func<NpgsqlTransaction, CancellationToken, Task>? CommitHook { get; set; }

    /// <summary>
    /// Test seam. Runs after the append statement is sent. A throw here is a lost
    /// reply: the store reads the event ids back and does not send the statement again.
    /// </summary>
    internal Func<CancellationToken, Task>? AfterAppendStatement { get; set; }

    /// <summary>
    /// Test seam. Runs after an event name reload, once that reload has released
    /// its lock, and only when a requested name is still absent.
    /// </summary>
    internal Func<CancellationToken, Task>? AfterEventNameReload { get; set; }

    /// <summary>
    /// Test seam. The follow-up read of event ids throws, so the caller sees
    /// <see cref="AppendOutcomeUnknownException"/> and the statement is not sent again.
    /// </summary>
    internal bool FailAppendReadBack { get; set; }

    /// <summary>Quoted events table.</summary>
    internal string QualifiedEventsTable => _names.Events;

    /// <summary>Quoted stream table.</summary>
    internal string QualifiedStreamsTable => _names.Streams;

    /// <summary>Quoted event tag table.</summary>
    internal string QualifiedEventTagsTable => _names.EventTags;

    /// <summary>Quoted tag registry table.</summary>
    internal string QualifiedTagRegistryTable => _names.TagRegistry;

    /// <summary>Test seam. The tag id cache of this store.</summary>
    internal TagIdCache TagIds => _tagIds;

    /// <summary>Test seam. The cache of every tenant's ids for a tag text, used by reads across tenants.</summary>
    internal TagTextIdCache TagTextIds => _tagTextIds;

    /// <summary>Quoted stream tag table.</summary>
    internal string QualifiedStreamTagsTable => _names.StreamTags;

    /// <summary>Quoted event name table.</summary>
    internal string QualifiedTypesTable => _names.Types;

    /// <summary>Connection string the store uses for reads and appends.</summary>
    internal string ConnectionString => _options.ConnectionString!;

    /// <summary>Schema name.</summary>
    internal string SchemaName => _names.Schema;

    /// <inheritdoc />
    public Task<IReadOnlyList<SequencedEvent>> ReadStreamAsync(
        StreamId streamId, long fromVersion = 0, long? toVersion = null, DateTime? toTimestamp = null, CancellationToken cancellationToken = default)
        => _adapter.ReadStreamAsync(streamId, fromVersion, toVersion, toTimestamp, cancellationToken);

    /// <inheritdoc />
    public IAsyncEnumerable<SequencedEvent> ReadStreamEnumerableAsync(
        StreamId streamId, long fromVersion = 0, long? toVersion = null, DateTime? toTimestamp = null, CancellationToken cancellationToken = default)
        => _adapter.ReadStreamEnumerableAsync(streamId, fromVersion, toVersion, toTimestamp, cancellationToken);

    /// <inheritdoc />
    public Task<QueryResult> ReadByQueryAsync(
        Query query, long? fromSequencePosition = null, int? limit = null, long? toSequencePosition = null, DateTime? toTimestamp = null, CancellationToken cancellationToken = default)
        => _adapter.ReadByQueryAsync(query, fromSequencePosition, limit, toSequencePosition, toTimestamp, cancellationToken);

    /// <inheritdoc />
    public IAsyncEnumerable<SequencedEvent> ReadByQueryStreamAsync(
        Query query, long? fromSequencePosition = null, long? toSequencePosition = null, DateTime? toTimestamp = null, CancellationToken cancellationToken = default)
        => _adapter.ReadByQueryStreamAsync(query, fromSequencePosition, toSequencePosition, toTimestamp, cancellationToken);

    /// <inheritdoc />
    public Task<AppendResult> AppendAsync(
        StreamId streamId, IEnumerable<TaggedEvent> events, long? expectedVersion = null, LawnDart.Metadata.EventMetadata? metadata = null, CancellationToken cancellationToken = default)
        => _adapter.AppendAsync(streamId, events, expectedVersion, metadata, cancellationToken);

    /// <inheritdoc />
    public Task<AppendResult> AppendAsync(
        IEnumerable<TaggedEvent> events, AppendCondition condition, LawnDart.Metadata.EventMetadata? metadata = null, CancellationToken cancellationToken = default)
        => _adapter.AppendAsync(events, condition, metadata, cancellationToken);

    /// <inheritdoc />
    public Task<long> GetMaxSequencePositionAsync(
        Query query, long? fromSequencePosition = null, long? toSequencePosition = null, DateTime? toTimestamp = null, CancellationToken cancellationToken = default)
        => _adapter.GetMaxSequencePositionAsync(query, fromSequencePosition, toSequencePosition, toTimestamp, cancellationToken);

    /// <inheritdoc />
    public ISubscriptionHandle Subscribe(string subscriberId, long fromSequence, EventSubscriptionFilter? filter = null, CancellationToken cancellationToken = default)
        => _adapter.Subscribe(subscriberId, fromSequence, filter, cancellationToken);

    /// <summary>
    /// Creates the schema when it is missing. A second call with the same position range setting succeeds.
    /// With position ranges on, it also creates the range that holds the newest position and two empty ranges above it.
    /// </summary>
    /// <remarks>
    /// Run this from a deploy job, a migration step, or an admin tool, once per deploy.
    /// Normal app startup should not call it. An older copy that restarts and runs it
    /// can change a schema a newer version already upgraded, including <c>append_to_stream</c>.
    /// </remarks>
    public async Task InitializeSchemaAsync(CancellationToken cancellationToken = default)
    {
        var connection = await _migration.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using var transactionDisposal = transaction.ConfigureAwait(false);
        var gate = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended(@key, 0))", connection, transaction);
        await using (gate.ConfigureAwait(false))
        {
            gate.Parameters.AddWithValue("key", _names.Schema + ":init");
            await gate.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        var infoExists = await RegclassExistsAsync(connection, transaction, _names.SchemaInfo, cancellationToken).ConfigureAwait(false);
        var eventsExist = await RegclassExistsAsync(connection, transaction, _names.Events, cancellationToken).ConfigureAwait(false);
        if (infoExists)
        {
            var found = await ReadStampAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
            if (found is not { } stamp)
            {
                // The inbox or a standalone outbox writer can create schema_info
                // before any event table exists. That schema is still new.
                if (eventsExist)
                    throw new IncompatibleEventStoreSchemaException(_names.Schema, null, CurrentSchemaFormat);
            }
            else if (stamp.Format != CurrentSchemaFormat)
            {
                throw new IncompatibleEventStoreSchemaException(_names.Schema, stamp.Format, CurrentSchemaFormat);
            }
            else if (stamp.Partitioning != _options.UsesPositionPartitions
                || (stamp.Partitioning && stamp.PartitionSize != _options.PartitionSize))
            {
                throw new InvalidOperationException(
                    $"This schema was created with position ranges {(stamp.Partitioning ? "on, " + RangeSizeText(stamp.PartitionSize) : "off")}. " +
                    $"This store has position ranges {(_options.UsesPositionPartitions ? "on, " + RangeSizeText(_options.PartitionSize) : "off")}. " +
                    "Set PositionPartitioning and PartitionSize to the stamped values. " +
                    "See docs/POSITION_RANGES.md, Changing the layout of an existing store.");
            }
        }
        else if (eventsExist)
        {
            throw new IncompatibleEventStoreSchemaException(_names.Schema, null, CurrentSchemaFormat);
        }

        if (eventsExist)
            await RefuseEarlierFormat7LayoutAsync(connection, transaction, cancellationToken).ConfigureAwait(false);

        foreach (var statement in PostgresSchema.CreateStatements(_names, _options))
            await ExecuteAsync(connection, transaction, statement, cancellationToken).ConfigureAwait(false);
        await ExecuteAsync(connection, transaction, PostgresSchema.StreamIndexes(_names), cancellationToken).ConfigureAwait(false);
        await Snapshots.PostgresSnapshotSchema.EnsureAsync(
            connection, transaction, _options, cancellationToken).ConfigureAwait(false);
        await PostgresOutboxSchema.EnsureAsync(
            connection,
            transaction,
            _names.Schema,
            _options.OutboxTableName,
            cancellationToken).ConfigureAwait(false);
        await GrantAppRoleAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
        await RecordRegisteredEventNamesAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        await ReloadEventTypeCacheAsync(cancellationToken).ConfigureAwait(false);
        await ReloadTenantCacheAsync(cancellationToken).ConfigureAwait(false);
        await EnsureRangesAsync(_migration, position: null, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<AppendResult> AppendAsync(
        StreamId streamId,
        IEnumerable<AppendEvent> events,
        long? expectedVersion = null,
        CancellationToken cancellationToken = default)
    {
        EventLogBuffers.RequireStreamId(streamId);
        EnsureStreamLength(streamId.ToString(), nameof(streamId));
        var envelopes = events?.ToList() ?? throw new ArgumentNullException(nameof(events));
        if (envelopes.Count == 0)
            throw new ArgumentException("At least one event is required", nameof(events));

        if (streamId.IsDcb)
        {
            var dcbTenant = AppendTenantRules.ValidateDcbStreamAppend(
                streamId, envelopes, expectedVersion, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);
            return await AppendDcbAsync(envelopes, condition: null, dcbTenant, conditionTenant: null, cancellationToken).ConfigureAwait(false);
        }

        AppendTenantRules.ValidateStreamAppend(
            streamId, envelopes, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);
        var eventIds = EventIdResolver.ResolveBatch(envelopes.Select(e => e.Metadata).ToList());
        var eventTypes = envelopes.Select(static envelope => envelope.EventType).ToArray();
        var stamp = NewAppendStamp();
        return await AppendWithRetry(
            ct => AppendCoreAsync(streamId.ToString(), envelopes, eventIds, expectedVersion, condition: null, conditionTenant: null, isDcb: false, stamp, ct),
            streamId.ToString(),
            eventIds,
            eventTypes,
            isDcb: false,
            stamp,
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<AppendResult> AppendAsync(
        IEnumerable<AppendEvent> events,
        AppendCondition condition,
        CancellationToken cancellationToken = default)
    {
        var envelopes = events?.ToList() ?? throw new ArgumentNullException(nameof(events));
        if (envelopes.Count == 0)
            throw new ArgumentException("At least one event is required", nameof(events));
        ArgumentNullException.ThrowIfNull(condition);

        var metadataTenantId = AppendTenantRules.TryReadTenantId(envelopes);
        var (storageTenant, conditionTenant) = AppendTenantRules.ValidateDcbAppend(
            metadataTenantId, condition, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);
        return await AppendDcbAsync(envelopes, condition, storageTenant, conditionTenant, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Writes a dynamic consistency boundary append to the tenant's fixed stream
    /// (<c>dcb</c> or <c>{tenant}:dcb</c>). Each event's version is its global position.
    /// The streams table is not touched.
    /// </summary>
    private async Task<AppendResult> AppendDcbAsync(
        IReadOnlyList<AppendEvent> envelopes,
        AppendCondition? condition,
        string? storageTenant,
        string? conditionTenant,
        CancellationToken cancellationToken)
    {
        var streamId = StreamId.Dcb(storageTenant).ToString();
        EnsureStreamLength(streamId, "streamId");
        var eventIds = EventIdResolver.ResolveBatch(envelopes.Select(e => e.Metadata).ToList());
        var eventTypes = envelopes.Select(static envelope => envelope.EventType).ToArray();
        var stamp = NewAppendStamp();
        return await AppendWithRetry(
            ct => AppendCoreAsync(streamId, envelopes, eventIds, expectedVersion: null, condition, conditionTenant, isDcb: true, stamp, ct),
            streamId,
            eventIds,
            eventTypes,
            isDcb: true,
            stamp,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Writes one batch and rolls it back. Used by the stress test to prove a
    /// rolled-back append is not read.
    /// </summary>
    internal async Task AppendAndRollbackAsync(
        string streamId,
        IReadOnlyList<AppendEvent> events,
        CancellationToken cancellationToken = default)
    {
        await EnsureEventTypeIdsAsync(events, cancellationToken).ConfigureAwait(false);
        var ids = EventIdResolver.ResolveBatch(events.Select(e => e.Metadata).ToList());
        var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using var transactionDisposal = transaction.ConfigureAwait(false);
        await ExecuteAppendAsync(connection, transaction, streamId, events, ids, null, null, null, false, NewAppendStamp(), cancellationToken).ConfigureAwait(false);
        await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task<AppendResult> AppendCoreAsync(
        string streamId,
        IReadOnlyList<AppendEvent> envelopes,
        IReadOnlyList<Guid> eventIds,
        long? expectedVersion,
        AppendCondition? condition,
        string? conditionTenant,
        bool isDcb,
        AppendStamp stamp,
        CancellationToken cancellationToken)
    {
        var eventTypes = envelopes.Select(static envelope => envelope.EventType).ToArray();
        await EnsureEventTypeIdsAsync(envelopes, cancellationToken).ConfigureAwait(false);
        if (condition is not null)
            await EnsureQueryTypesResolvedAsync(condition.FailIfEventsMatch, cancellationToken).ConfigureAwait(false);

        var useTransaction = BeforeAppendCommit is not null || CommitHook is not null;
        var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        if (!useTransaction)
        {
            AppendWrite written;
            try
            {
                written = await ExecuteAppendAsync(
                    connection, transaction: null, streamId, envelopes, eventIds, expectedVersion, condition, conditionTenant, isDcb, stamp, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (AppendStatementSentException ex)
            {
                return await RecoverSentAppendAsync(streamId, eventIds, eventTypes, isDcb, stamp, ex, cancellationToken).ConfigureAwait(false);
            }

            // The reader is closed without an error, so the autocommit statement is committed.
            RememberCommittedKeys(written);
            var committed = new AppendResult(written.Positions, null, isDcb ? -1 : written.LastVersion);
            Signal(committed);
            return committed;
        }

        NpgsqlTransaction transaction;
        try
        {
            transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException
            && !PostgresConnectionClosure.HasRetryableClosureSqlState(ex)
            && (PostgresConnectionClosure.HasTransportBreak(ex) || PostgresConnectionClosure.IsConnectorBroken(connection)))
        {
            // BEGIN is prepared here and sent with the append call. A broken
            // connection has not reached COMMIT.
            throw new ClosedConnectionBeforeCommitException(ex);
        }

        await using (transaction)
        {
            AppendWrite writtenRows;
            try
            {
                writtenRows = await ExecuteAppendAsync(
                    connection, transaction, streamId, envelopes, eventIds, expectedVersion, condition, conditionTenant, isDcb, stamp, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (AppendStatementSentException ex)
            {
                await RollbackQuietlyAsync(transaction, CancellationToken.None).ConfigureAwait(false);
                return await RecoverSentAppendAsync(streamId, eventIds, eventTypes, isDcb, stamp, ex, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                await RollbackQuietlyAsync(transaction, cancellationToken).ConfigureAwait(false);
                throw;
            }

            if (BeforeAppendCommit is { } pause)
            {
                try
                {
                    await pause(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException ex)
                {
                    return await FinishSentAppendAsync(transaction, streamId, eventIds, eventTypes, isDcb, stamp, ex).ConfigureAwait(false);
                }
                catch (Exception ex) when (PostgresConnectionClosure.HasRetryableClosureSqlState(ex)
                    || PostgresConnectionClosure.HasTransportBreak(ex)
                    || PostgresConnectionClosure.IsConnectorBroken(connection))
                {
                    throw new ClosedConnectionBeforeCommitException(ex);
                }
            }

            try
            {
                if (CommitHook is { } hook)
                    await hook(transaction, cancellationToken).ConfigureAwait(false);
                else
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // Commit was attempted. Never retry, including when the connection is already closed.
                if (ex is OperationCanceledException or NpgsqlException
                    || PostgresConnectionClosure.IsClosedConnection(ex, connection))
                    return await FinishSentAppendAsync(transaction, streamId, eventIds, eventTypes, isDcb, stamp, ex).ConfigureAwait(false);

                var read = await ReadBackOrUnknownAsync(streamId, eventIds, eventTypes, stamp, cancellationToken).ConfigureAwait(false);
                if (read.Kind == AppendReadKind.None)
                {
                    await RollbackQuietlyAsync(transaction, cancellationToken).ConfigureAwait(false);
                    throw;
                }

                return ResolveReadBack(read, isDcb, ex, missingIsUnknown: true);
            }

            RememberCommittedKeys(writtenRows);
            var result = new AppendResult(writtenRows.Positions, null, isDcb ? -1 : writtenRows.LastVersion);
            Signal(result);
            return result;
        }
    }

    private async Task<AppendResult> RecoverSentAppendAsync(
        string streamId,
        IReadOnlyList<Guid> eventIds,
        IReadOnlyList<string> eventTypes,
        bool isDcb,
        AppendStamp stamp,
        AppendStatementSentException exception,
        CancellationToken cancellationToken)
    {
        var read = await ReadBackOrUnknownAsync(
            streamId, eventIds, eventTypes, stamp, ReadBackToken(cancellationToken)).ConfigureAwait(false);
        return ResolveReadBack(read, isDcb, exception.InnerException ?? exception, missingIsUnknown: true);
    }

    private async Task<AppendResult> FinishSentAppendAsync(
        NpgsqlTransaction transaction,
        string streamId,
        IReadOnlyList<Guid> eventIds,
        IReadOnlyList<string> eventTypes,
        bool isDcb,
        AppendStamp stamp,
        Exception exception)
    {
        var read = await ReadBackOrUnknownAsync(streamId, eventIds, eventTypes, stamp, CancellationToken.None).ConfigureAwait(false);
        if (read.Kind == AppendReadKind.None)
        {
            await RollbackQuietlyAsync(transaction, CancellationToken.None).ConfigureAwait(false);
            throw UnknownOutcome(exception);
        }

        return ResolveReadBack(read, isDcb, exception, missingIsUnknown: true);
    }

    private AppendResult ResolveReadBack(CommittedAppendRead read, bool isDcb, Exception original, bool missingIsUnknown)
    {
        if (read.Kind == AppendReadKind.Match && read.Result is not null)
        {
            var saved = isDcb ? read.Result with { LastStreamVersion = -1 } : read.Result;
            Signal(saved);
            return saved;
        }

        if (read.Kind == AppendReadKind.Partial)
            throw UnknownOutcome(original);

        if (read.Kind == AppendReadKind.Elsewhere)
        {
            if (original is ConcurrencyException or OutboxEventIdInUseException)
            {
                ExceptionDispatchInfo.Capture(original).Throw();
                throw original;
            }

            throw new OutboxEventIdInUseException(read.ForeignEventId);
        }

        if (missingIsUnknown)
            throw UnknownOutcome(original);

        ExceptionDispatchInfo.Capture(original).Throw();
        throw original;
    }

    private static CancellationToken ReadBackToken(CancellationToken cancellationToken)
        => cancellationToken.IsCancellationRequested ? CancellationToken.None : cancellationToken;

    private async Task<CommittedAppendRead> ReadBackOrUnknownAsync(
        string streamId,
        IReadOnlyList<Guid> eventIds,
        IReadOnlyList<string> eventTypes,
        AppendStamp stamp,
        CancellationToken cancellationToken)
    {
        try
        {
            return await ReadCommittedAppendAsync(streamId, eventIds, eventTypes, stamp, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not AppendOutcomeUnknownException)
        {
            throw UnknownOutcome(ex);
        }
    }

    private static AppendOutcomeUnknownException UnknownOutcome(Exception inner)
        => new(
            "The append was sent and the store could not tell whether it was saved. " +
            "Read the stream before sending it again.",
            inner);

    /// <summary>
    /// Refuses a format 7 schema made by an earlier build of this branch. The stamp
    /// alone cannot tell those layouts apart, so the tables are checked: text stream
    /// and tenant columns with no tenants table, or tag text on <c>event_tags</c> and
    /// <c>stream_tags</c> with no tag registry. This process cannot open either
    /// layout. Recreate the database.
    /// </summary>
    private async Task RefuseEarlierFormat7LayoutAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken)
    {
        if (await HasCurrentFormat7LayoutAsync(connection, transaction, cancellationToken).ConfigureAwait(false))
            return;

        throw new InvalidOperationException(EarlierLayoutMessage(_names.Schema));
    }

    internal static string EarlierLayoutMessage(string schema)
        => $"Postgres event store schema '{schema}' is format {CurrentSchemaFormat} with an earlier table layout. Recreate the database.";

    private async Task<bool> HasCurrentFormat7LayoutAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        var sql = """
            SELECT
                to_regclass(@tenants) IS NOT NULL
                AND to_regclass(@events) IS NOT NULL
                AND to_regclass(@streams) IS NOT NULL
                AND EXISTS (
                    SELECT 1 FROM pg_catalog.pg_attribute
                    WHERE attrelid = to_regclass(@events) AND attname = 'stream_key' AND NOT attisdropped)
                AND NOT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_attribute
                    WHERE attrelid = to_regclass(@events) AND attname = 'stream_id' AND NOT attisdropped)
                AND EXISTS (
                    SELECT 1 FROM pg_catalog.pg_attribute
                    WHERE attrelid = to_regclass(@streams) AND attname = 'stream_key' AND NOT attisdropped)
                AND NOT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_attribute
                    WHERE attrelid = to_regclass(@streams) AND attname = 'tags' AND NOT attisdropped)
                AND to_regclass(@tag_registry) IS NOT NULL
                AND to_regclass(@event_tags) IS NOT NULL
                AND to_regclass(@stream_tags) IS NOT NULL
                AND EXISTS (
                    SELECT 1 FROM pg_catalog.pg_attribute
                    WHERE attrelid = to_regclass(@event_tags) AND attname = 'tag_id' AND NOT attisdropped)
                AND NOT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_attribute
                    WHERE attrelid = to_regclass(@event_tags) AND attname IN ('tag', 'tenant_key') AND NOT attisdropped)
                AND EXISTS (
                    SELECT 1 FROM pg_catalog.pg_attribute
                    WHERE attrelid = to_regclass(@stream_tags) AND attname = 'tag_id' AND NOT attisdropped)
                AND NOT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_attribute
                    WHERE attrelid = to_regclass(@stream_tags) AND attname IN ('tag', 'tenant_key') AND NOT attisdropped)
            """;
        var command = new NpgsqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("tenants", _names.Tenants);
        command.Parameters.AddWithValue("events", _names.Events);
        command.Parameters.AddWithValue("streams", _names.Streams);
        command.Parameters.AddWithValue("tag_registry", _names.TagRegistry);
        command.Parameters.AddWithValue("event_tags", _names.EventTags);
        command.Parameters.AddWithValue("stream_tags", _names.StreamTags);
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is true;
    }

    private Task GrantAppRoleAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken)
        => PostgresRoleGrant.GrantAppRoleAsync(
            connection,
            transaction,
            _names.Schema,
            _options.ConnectionString,
            string.IsNullOrWhiteSpace(_options.MigrationConnectionString)
                ? _options.ConnectionString
                : _options.MigrationConnectionString,
            cancellationToken);
}
