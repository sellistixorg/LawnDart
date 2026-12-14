using System.Collections.Concurrent;
using System.Data;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using LawnDart.EventSourcing.EventStore;
using LawnDart.EventStore;
using LawnDart.Metadata;
using LawnDart.Outbox;
using LawnDart.Publishing;
using LawnDart.Serialization;
using LawnDart.EventSourcing.Serialization;
using LawnDart.EventSourcing.SqlServer.Snapshots;
using LawnDart.Sql;

namespace LawnDart.EventSourcing.SqlServer.EventStore;

/// <summary>
/// SQL Server <see cref="IEventLog"/>. Typed <see cref="IEventStore"/> methods
/// forward to <see cref="EventStoreAdapter"/>.
/// </summary>
public partial class SqlServerEventStore : IEventStore, IEventStoreSubscriptions, IEventLog, IEventLogSubscriptions, ISignalsNewEvents
{
    /// <summary>Columns of an event read, in the order <see cref="ReadEventRow"/> reads them.</summary>
    internal const string StreamEventColumns =
        "s.stream_id, e.version, e.global_position, e.event_type_id, e.payload, e.schema_version, e.codec_id, e.tags, e.metadata, e.recorded_at, e.tenant_key, e.stream_key";

    /// <summary>Extended property that earlier releases wrote on the events table. Read only, to name a refused format.</summary>
    internal const string LegacySchemaFormatPropertyName = "LawnDart_SchemaFormat";

    /// <summary>
    /// Format 7: lower case names, whole-number tenant and stream keys, one bigint tag id
    /// per tag text and tenant, tags kept as text on the event row, and metadata and snapshot
    /// state kept as bytes. Position ranges and row compression are part of this layout.
    /// An older stamp is not opened. A format 7 database from before position ranges,
    /// or whose tag tables still use an int tag id, is not opened.
    /// </summary>
    internal const string CurrentSchemaFormat = "7";

    /// <summary>Single-use rows that hold a rowversion for the life of an append transaction.</summary>
    internal const string AppendFenceTableName = "append_fence";

    /// <summary>Ordinal tag match. The same rule as <see cref="EventQueryMatcher"/>.</summary>
    internal const string TagCollation = "Latin1_General_100_BIN2";

    /// <summary>Stream loads seek this index. The key is stream, then version.</summary>
    internal const string StreamKeyIndexName = "ix_events_stream";

    /// <summary>Reads by event type seek this index.</summary>
    internal const string TypeIndexName = "ix_events_type";

    /// <summary>Reads by tenant seek this index. Created for shared tenancy only.</summary>
    internal const string TenantIndexName = "ix_events_tenant";

    internal const string StreamsAggregateTypeIndexName = "ix_streams_aggregate_type";

    internal const string StreamsStreamIdIndexName = "ix_streams_stream_id";

    internal const string StreamTagsByStreamIndexName = "ix_stream_tags_stream";

    /// <summary>Tag and event type reads seek this index. The key is tag, type, then position.</summary>
    internal const string EventTagsTypeIndexName = "ix_event_tags_type";

    internal string EventTypesTableName => _typesTableName;

    private readonly EventSession _session;
    private readonly EventStoreAdapter _adapter;
    private readonly string _connectionString;
    private readonly string _migrationConnectionString;
    private readonly string _tableName;
    private readonly string _registryTableName;
    private readonly string _tagsTableName;
    private readonly string _typesTableName;
    private readonly string _tenantsTableName = TenantsTableName;
    private readonly EventTypeIdCache _eventTypes = new();
    private readonly TenantKeyCache _tenantKeys = new();
    private readonly TagIdCache _tagIds = new();
    private readonly ConcurrentDictionary<string, int> _tagFirstIdCounts = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _typeCacheRefresh = new(1, 1);
    private readonly SqlServerEventStoreOptions _options;
    private readonly ILogger<SqlServerEventStore>? _logger;
    private readonly ReadHorizonGate _readHorizon;
    private readonly JsonSerializerOptions _jsonOptions;
    private readonly ConcurrentDictionary<SqlServerSubscriptionHandle, byte> _subscriptions = new();
    private readonly NewEventsSignal _newEvents = new();
    private bool _hasLoggedConnection = false;

    /// <summary>The bounded context name this store belongs to.</summary>
    public string ContextName { get; }

    /// <summary>
    /// In-process wake-up for this store. Raised after a save commits.
    /// Call <see cref="NewEventsSignal.Notify"/> on this same object when events
    /// were committed outside this store. Saves from another process are still
    /// picked up on <see cref="SqlServerEventStoreOptions.SubscriptionPollInterval"/>.
    /// </summary>
    public NewEventsSignal NewEvents => _newEvents;

    /// <summary>
    /// Test seam. A committed save does not raise <see cref="NewEvents"/> when this is false.
    /// </summary>
    internal bool PublishNewEventsSignal { get; set; } = true;

    // Schema-qualification helpers, computed once in the constructor.
    private readonly string _schemaName;
    private readonly string _qTable;
    private readonly string _qRegistry;
    private readonly string _qStreamTags;
    private readonly string _streamTagsTableName;
    private readonly string _qTags;
    private readonly string _qTagRegistry;
    private readonly string _tagRegistryTableName;
    private readonly string _qTypes;
    private readonly string _qSequence;
    private readonly string _qStreamKeySequence;
    private readonly string _qFence;
    private readonly string _qTenants;
    private readonly string _qSchemaInfo;

    /// <summary>
    /// Test seam. Invoked inside the append transaction after the events are
    /// inserted, before <c>Commit</c>. The transaction still holds the rowversion
    /// taken before the position range was reserved.
    /// </summary>
    internal Func<CancellationToken, Task>? BeforeAppendCommit { get; set; }

    /// <summary>
    /// Test seam. Replaces <c>Commit</c>. The store does not retry after this runs.
    /// </summary>
    internal Func<SqlTransaction, CancellationToken, Task>? CommitHook { get; set; }

    /// <summary>
    /// Test seam. Throws before the append transaction opens, inside the retry loop.
    /// A transient <see cref="SqlException"/> here is retried. Commit has not been attempted.
    /// </summary>
    internal Func<Exception?>? FailAppendBeforeBatch { get; set; }

    /// <summary>
    /// Test seam. The follow-up read of the reserved positions throws, so the caller sees
    /// <see cref="AppendOutcomeUnknownException"/> and the append is not sent again.
    /// </summary>
    internal bool FailAppendReadBack { get; set; }

    internal string QualifiedEventsTable => _qTable;

    internal string QualifiedRegistryTable => _qRegistry;

    internal string QualifiedStreamTagsTable => _qStreamTags;

    internal string QualifiedTagsTable => _qTags;

    internal string QualifiedTagRegistryTable => _qTagRegistry;

    internal string TagRegistryTableName => _tagRegistryTableName;

    /// <summary>Tag ids this process has read from committed rows. A miss is not stored.</summary>
    internal TagIdCache TagIds => _tagIds;

    /// <summary>Tenant keys this process has read from committed rows.</summary>
    internal TenantKeyCache TenantKeys => _tenantKeys;

    internal string QualifiedTypesTable => _qTypes;

    internal string QualifiedSequence => _qSequence;

    internal string QualifiedTenantsTable => _qTenants;

    internal string QualifiedSchemaInfoTable => _qSchemaInfo;

    public SqlServerEventStore(
        string connectionString,
        IEventSerializer? serializer = null,
        string tableName = "events",
        string registryTableName = "streams",
        SqlServerEventStoreOptions? options = null,
        IOutboxWriter? outboxWriter = null,
        ILogger<SqlServerEventStore>? logger = null,
        EventSession? session = null,
        PublishedEventMap? publishedEvents = null)
    {
        _session = session ?? new EventSession(
            serializer ?? new JsonEventSerializer(),
            new WriteThroughEventTypeCatalog());
        _options = options ?? new SqlServerEventStoreOptions();
        _options.EnsureValid();
        _adapter = new EventStoreAdapter(this, _session, this, _options.SubscriptionChannelCapacity, publishedEvents);
        _tableName = tableName ?? throw new ArgumentNullException(nameof(tableName));
        _registryTableName = registryTableName ?? throw new ArgumentNullException(nameof(registryTableName));
        var defaultEvents = string.Equals(_tableName, "events", StringComparison.Ordinal);
        // A custom events table gets its own tag, tag registry and type tables, so
        // several stores can share one schema.
        _tagsTableName =
            string.Equals(_options.EventTagsTableName, "event_tags", StringComparison.Ordinal) && !defaultEvents
                ? $"event_tags_{_tableName}"
                : _options.EventTagsTableName;
        _typesTableName = defaultEvents ? "event_types" : $"event_types_{_tableName}";
        _tagRegistryTableName = defaultEvents ? "tags" : "tags_" + _tableName;
        _logger = logger;

        _schemaName  = _options.SchemaName;
        ContextName  = string.IsNullOrWhiteSpace(_options.ContextName) ? "default" : _options.ContextName;
        _qTable      = SqlIdentifier.Qualify(_schemaName, _tableName);
        _qRegistry  = SqlIdentifier.Qualify(_schemaName, _registryTableName);
        _streamTagsTableName = string.Equals(_registryTableName, "streams", StringComparison.Ordinal)
            ? "stream_tags"
            : _registryTableName + "_tags";
        _qStreamTags = SqlIdentifier.Qualify(_schemaName, _streamTagsTableName);
        _qTags      = SqlIdentifier.Qualify(_schemaName, _tagsTableName);
        _qTagRegistry = SqlIdentifier.Qualify(_schemaName, _tagRegistryTableName);
        _qTypes     = SqlIdentifier.Qualify(_schemaName, _typesTableName);
        _qSequence  = SqlIdentifier.Qualify(_schemaName, EventSequenceName);
        _qStreamKeySequence = SqlIdentifier.Qualify(_schemaName, StreamKeySequenceName);
        _qFence     = SqlIdentifier.Qualify(_schemaName, AppendFenceTableName);
        _qTenants   = SqlIdentifier.Qualify(_schemaName, TenantsTableName);
        _qSchemaInfo = SqlIdentifier.Qualify(_schemaName, SchemaInfoTableName);
        _readHorizon = new ReadHorizonGate(_qTable, _qRegistry, _options, _logger);
        if (_options.UsesPositionPartitions && PartitionFunctionName.Length > 128)
        {
            throw new ArgumentException(
                "SchemaName and the events table name must be short enough for the partition function name (128 characters).",
                nameof(tableName));
        }

        // Pool defaults. A pool size set in the connection string is kept.
        _connectionString = BuildPooledConnectionString(connectionString ?? throw new ArgumentNullException(nameof(connectionString)));
        _migrationConnectionString = string.IsNullOrWhiteSpace(_options.MigrationConnectionString)
            ? _connectionString
            : BuildPooledConnectionString(_options.MigrationConnectionString);

        // Default property names: positional records need names that match their constructor parameters.
        _jsonOptions = new JsonSerializerOptions
        {
            PropertyNameCaseInsensitive = true,
            WriteIndented = false,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
        };
    }


    public Task<IReadOnlyList<SequencedEvent>> ReadStreamAsync(
        StreamId streamId,
        long fromVersion = 0,
        long? toVersion = null,
        DateTime? toTimestamp = null,
        CancellationToken cancellationToken = default)
        => _adapter.ReadStreamAsync(streamId, fromVersion, toVersion, toTimestamp, cancellationToken);

    public IAsyncEnumerable<SequencedEvent> ReadStreamEnumerableAsync(
        StreamId streamId,
        long fromVersion = 0,
        long? toVersion = null,
        DateTime? toTimestamp = null,
        CancellationToken cancellationToken = default)
        => _adapter.ReadStreamEnumerableAsync(streamId, fromVersion, toVersion, toTimestamp, cancellationToken);

    public Task<QueryResult> ReadByQueryAsync(
        Query query,
        long? fromSequencePosition = null,
        int? limit = null,
        long? toSequencePosition = null,
        DateTime? toTimestamp = null,
        CancellationToken cancellationToken = default)
        => _adapter.ReadByQueryAsync(query, fromSequencePosition, limit, toSequencePosition, toTimestamp, cancellationToken);

    public IAsyncEnumerable<SequencedEvent> ReadByQueryStreamAsync(
        Query query,
        long? fromSequencePosition = null,
        long? toSequencePosition = null,
        DateTime? toTimestamp = null,
        CancellationToken cancellationToken = default)
        => _adapter.ReadByQueryStreamAsync(query, fromSequencePosition, toSequencePosition, toTimestamp, cancellationToken);

    public Task<AppendResult> AppendAsync(
        StreamId streamId,
        IEnumerable<TaggedEvent> events,
        long? expectedVersion = null,
        EventMetadata? metadata = null,
        CancellationToken cancellationToken = default)
        => _adapter.AppendAsync(streamId, events, expectedVersion, metadata, cancellationToken);

    public Task<AppendResult> AppendAsync(
        IEnumerable<TaggedEvent> events,
        AppendCondition condition,
        EventMetadata? metadata = null,
        CancellationToken cancellationToken = default)
        => _adapter.AppendAsync(events, condition, metadata, cancellationToken);


    private readonly record struct EventRow(
        string? StreamId,
        long Version,
        long SequencePosition,
        int EventTypeId,
        byte[] Payload,
        int SchemaVersion,
        byte CodecId,
        string TagsJson,
        byte[]? Metadata,
        DateTime Timestamp,
        int TenantKey,
        long StreamKey);

    /// <summary>Reads the columns of <see cref="StreamEventColumns"/> by ordinal. A null stream id is a dynamic consistency boundary event.</summary>
    private static EventRow ReadEventRow(SqlDataReader reader)
        => new(
            reader.IsDBNull(0) ? null : reader.GetString(0),
            reader.GetInt64(1),
            reader.GetInt64(2),
            reader.GetInt32(3),
            (byte[])reader.GetValue(4),
            reader.GetInt32(5),
            reader.GetByte(6),
            reader.IsDBNull(7) ? "[]" : reader.GetString(7),
            reader.IsDBNull(8) ? null : (byte[])reader.GetValue(8),
            reader.GetDateTime(9),
            reader.GetInt32(10),
            reader.FieldCount > 11 ? reader.GetInt64(11) : 0);

    private async Task<IReadOnlyList<RecordedEvent>> MaterializeAsync(
        IReadOnlyList<EventRow> rows,
        CancellationToken cancellationToken)
    {
        if (rows.Count == 0)
            return [];

        await EnsureTokensCachedAsync(rows.Select(r => r.EventTypeId), cancellationToken).ConfigureAwait(false);
        foreach (var row in rows)
        {
            if (row.StreamId is null && !_tenantKeys.TryGetId(row.TenantKey, out _))
            {
                await ReloadTenantCacheAsync(cancellationToken).ConfigureAwait(false);
                break;
            }
        }

        var unresolved = rows.Where(r => r.StreamId is null && r.StreamKey != 0).Select(r => r.StreamKey).Distinct().ToList();
        var skipped = unresolved.Count == 0
            ? null
            : await ReadStreamIdsAsync(unresolved, cancellationToken).ConfigureAwait(false);

        var frames = new List<RecordedEvent>(rows.Count);
        foreach (var row in rows)
        {
            var resolved = row;
            if (skipped is not null && row.StreamId is null && skipped.TryGetValue(row.StreamKey, out var id))
                resolved = row with { StreamId = id };
            frames.Add(ToRecordedEvent(resolved));
        }

        return frames;
    }

    /// <summary>Reads stream ids for events whose stream row was locked when the events were read.</summary>
    private async Task<Dictionary<long, string>> ReadStreamIdsAsync(List<long> keys, CancellationToken cancellationToken)
    {
        var result = new Dictionary<long, string>();
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        foreach (var chunk in keys.Chunk(1000))
        {
            var command = new SqlCommand(
                $"SELECT stream_key, stream_id FROM {_qRegistry} WHERE stream_key IN ({string.Join(',', chunk)})", connection);
            await using var commandDisposal = command.ConfigureAwait(false);
            var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await using var readerDisposal = reader.ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                result[reader.GetInt64(0)] = reader.GetString(1);
        }

        return result;
    }

    private RecordedEvent ToRecordedEvent(EventRow row)
    {
        if (!_eventTypes.TryGetToken(row.EventTypeId, out var eventType))
        {
            throw new InvalidOperationException(
                $"EventTypeId {row.EventTypeId} is not in {_qTypes} after a cache refresh. " +
                "Drop and recreate the event store schema.");
        }

        var tags = JsonSerializer.Deserialize<string[]>(row.TagsJson, _jsonOptions) ?? [];
        var metadataBytes = row.Metadata is { Length: > 0 } bytes ? bytes : ReadOnlyMemory<byte>.Empty;
        var streamText = row.StreamId ?? DcbStreamId(row.TenantKey);

        return new RecordedEvent(
            eventType,
            row.Payload,
            StreamId.Parse(streamText),
            row.Version,
            row.SequencePosition,
            row.Timestamp,
            metadataBytes,
            row.SchemaVersion,
            row.CodecId,
            tags.Select(Tag.Parse).ToArray());
    }

    private static IReadOnlyList<string> UnionTags(IReadOnlyList<AppendEvent> envelopes)
        => envelopes.SelectMany(e => e.Tags).Select(static t => t.ToString()).Distinct(StringComparer.Ordinal).ToList();


    private static string? DetermineStreamIdFromTags(IReadOnlyList<string> tags)
    {
        foreach (var tag in tags)
        {
            if (tag.Contains(':'))
            {
                return tag;
            }
        }

        return null;
    }

    /// <summary>
    /// Executes a database operation with linear back-off retry for transient SQL failures
    /// (deadlocks, connection failures, and command timeouts).
    /// The retry budget is controlled by <see cref="SqlServerEventStoreOptions.MaxRetryCount"/>
    /// and <see cref="SqlServerEventStoreOptions.RetryDelay"/>.
    /// </summary>
    private static List<Guid> ResolveEventIds(IReadOnlyList<AppendEvent> envelopes)
        => EventIdResolver.ResolveBatch(envelopes.Select(e => e.Metadata).ToList());

    private async Task<AppendResult> FinishAppendAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        int tenantKey,
        IReadOnlyList<Guid> eventIds,
        AppendResult result,
        CancellationToken cancellationToken)
    {
        if (BeforeAppendCommit is { } gate)
            await gate(cancellationToken).ConfigureAwait(false);

        try
        {
            if (CommitHook is { } hook)
                await hook(transaction, cancellationToken).ConfigureAwait(false);
            else
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            SignalCommitted(result);
            return result;
        }
        catch (Exception ex)
        {
            // The commit was attempted, including when the caller cancelled during it.
            // A cancellation before this try still leaves as OperationCanceledException.
            // Roll our transaction back before the read. A locking read of rows this
            // transaction still holds would wait for a rollback that is waiting for the read.
            // A commit that already finished is left as it is. A commit still arriving on
            // the server is waited for by the read. The read ignores the caller's token:
            // that token is already cancelled when the cancel arrived during commit, and
            // a cancelled read would hide whether the append was saved.
            await RollbackQuietlyAsync(transaction, CancellationToken.None).ConfigureAwait(false);
            switch (await TryReadCommittedAppendAsync(tenantKey, eventIds, result).ConfigureAwait(false))
            {
                case AppendReadBack.Landed:
                    SignalCommitted(result);
                    return result;
                case AppendReadBack.NotLanded:
                    throw new CommitUncertainException(ex);
                default:
                    throw new AppendOutcomeUnknownException(ex);
            }
        }
    }

    private void SignalCommitted(AppendResult result)
    {
        if (result.SequencePositions.Count > 0)
            KeepRangesAhead(result.SequencePositions.Max());
        if (PublishNewEventsSignal)
            _newEvents.NotifyCommittedPositions(result.SequencePositions);
    }

    private static string BuildPooledConnectionString(string connectionString)
    {
        var builder = new SqlConnectionStringBuilder(connectionString);
        if (builder.MaxPoolSize <= 0 || builder.MaxPoolSize < 100)
            builder.MaxPoolSize = 500;
        if (builder.MinPoolSize <= 0)
            builder.MinPoolSize = 20;
        if (builder.ConnectTimeout <= 0)
            builder.ConnectTimeout = 60;
        builder.Pooling = true;
        builder.MultipleActiveResultSets = false;
        return builder.ConnectionString;
    }

    private static async Task RollbackQuietlyAsync(SqlTransaction transaction, CancellationToken cancellationToken)
    {
        if (transaction.Connection is null)
            return;
        try
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // The transaction is already finished or doomed.
        }
    }

    private enum AppendReadBack
    {
        Landed,
        NotLanded,
        Unknown
    }

    /// <summary>
    /// After a commit was attempted, reads the positions this append reserved.
    /// Landed means every position holds this append's event id and tenant.
    /// Not landed means the read completed and a position is missing or holds something else.
    /// Unknown means the read itself failed, including a lock wait that ended, or the
    /// positions and event ids could not be compared, so no read was done.
    /// The read takes shared locks (<c>READCOMMITTEDLOCK</c>) so a commit that is still
    /// arriving is visible when it finishes. It does not use the caller's cancellation
    /// token, so a cancelled caller waits for this read. The wait stops at the connection
    /// timeout, at <c>LOCK_TIMEOUT</c> 30000, or at <c>CommandTimeout</c> 60.
    /// Event ids are not unique, so the position is the key and the id and tenant
    /// are compared here.
    /// </summary>
    private async Task<AppendReadBack> TryReadCommittedAppendAsync(
        int tenantKey,
        IReadOnlyList<Guid> eventIds,
        AppendResult result)
    {
        if (eventIds.Count == 0 || result.SequencePositions.Count != eventIds.Count)
            return AppendReadBack.Unknown;

        try
        {
            if (FailAppendReadBack)
                throw new InvalidOperationException("read-back failed");

            var first = result.SequencePositions.Min();
            var last = result.SequencePositions.Max();
            var connection = new SqlConnection(_connectionString);
            await using var connectionDisposal = connection.ConfigureAwait(false);
            await connection.OpenAsync(CancellationToken.None).ConfigureAwait(false);
            var command = new SqlCommand(
                $"""
                SET LOCK_TIMEOUT 30000;
                SELECT global_position, event_id, tenant_key
                FROM {_qTable} WITH (READCOMMITTEDLOCK)
                WHERE global_position BETWEEN @First AND @Last
                """,
                connection)
            {
                CommandTimeout = 60
            };
            await using var commandDisposal = command.ConfigureAwait(false);
            command.Parameters.Add(new SqlParameter("@First", SqlDbType.BigInt) { Value = first });
            command.Parameters.Add(new SqlParameter("@Last", SqlDbType.BigInt) { Value = last });
            var found = new Dictionary<long, (Guid Id, int Tenant)>();
            var reader = await command.ExecuteReaderAsync(CancellationToken.None).ConfigureAwait(false);
            await using var readerDisposal = reader.ConfigureAwait(false);
            while (await reader.ReadAsync(CancellationToken.None).ConfigureAwait(false))
                found[reader.GetInt64(0)] = (reader.GetGuid(1), reader.GetInt32(2));

            for (var i = 0; i < eventIds.Count; i++)
            {
                if (!found.TryGetValue(result.SequencePositions[i], out var row)
                    || row.Id != eventIds[i]
                    || row.Tenant != tenantKey)
                    return AppendReadBack.NotLanded;
            }

            return AppendReadBack.Landed;
        }
        catch (Exception)
        {
            return AppendReadBack.Unknown;
        }
    }

    private sealed class CommitUncertainException : Exception
    {
        public CommitUncertainException(Exception inner)
            : base(inner.Message, inner)
        {
        }
    }

    private async Task<T> AppendWithRetryAsync<T>(
        Func<CancellationToken, Task<T>> operation,
        CancellationToken cancellationToken)
    {
        try
        {
            return await ExecuteWithRetryAsync(operation, cancellationToken).ConfigureAwait(false);
        }
        catch (CommitUncertainException ex)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex.InnerException ?? ex).Throw();
            throw;
        }
    }

    private async Task<T> ExecuteWithRetryAsync<T>(
        Func<CancellationToken, Task<T>> operation,
        CancellationToken cancellationToken)
    {
        var maxRetries = _options.MaxRetryCount;
        var baseDelay  = _options.RetryDelay;

        for (var attempt = 0; attempt <= maxRetries; attempt++)
        {
            try
            {
                return await operation(cancellationToken).ConfigureAwait(false);
            }
            catch (SqlException ex) when (attempt < maxRetries && IsTransientSqlError(ex))
            {
                var delay = TimeSpan.FromMilliseconds(baseDelay.TotalMilliseconds * (attempt + 1));
                if (_logger is not null)
                    SqlServerEventStoreLog.TransientSqlError(
                        _logger, attempt + 1, maxRetries, ex.Number, ex.Message, delay.TotalMilliseconds);
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
        }

        // Final attempt — let any exception propagate naturally
        return await operation(cancellationToken).ConfigureAwait(false);
    }

    private static bool IsTransientSqlError(SqlException ex)
    {
        // 1205 = deadlock victim, -2 = timeout, -1 = connection failure, 20 = general network,
        // AppendLockNotGrantedError = an append lock was not granted (timeout or deadlock).
        return ex.Number is 1205 or -2 or -1 or 20 or AppendLockNotGrantedError;
    }

    private async Task WarmEventTypesAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        var tokens = CatalogFamilyTokens().Distinct(StringComparer.Ordinal).ToList();
        if (tokens.Count > 0)
        {
            var transaction = ((SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false));
            await using var transactionDisposal = transaction.ConfigureAwait(false);
            try
            {
                foreach (var token in tokens.OrderBy(t => t, StringComparer.Ordinal))
                    await GetOrInsertEventTypeIdCoreAsync(connection, transaction, token, cancellationToken)
                        .ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                try { await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false); } catch { /* already rolled back */ }
                throw;
            }
        }

        await ReloadEventTypeCacheAsync(connection, cancellationToken).ConfigureAwait(false);
    }

    private IEnumerable<string> CatalogFamilyTokens()
    {
        if (_session.Catalog is EventTypeCatalog catalog)
        {
            foreach (var family in catalog.EnumerateFamilies())
                yield return family.Token;
        }
    }

    private async Task ReloadEventTypeCacheAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        var rows = new List<(int Id, string Token)>();
        var command = new SqlCommand($"SELECT id, token FROM {_qTypes}", connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        var reader = (await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false));
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            rows.Add((reader.GetInt32(0), reader.GetString(1)));
        _eventTypes.ReplaceAll(rows);
    }

    private async Task EnsureTokensCachedAsync(IEnumerable<int> typeIds, CancellationToken cancellationToken)
    {
        var missing = false;
        foreach (var id in typeIds)
        {
            if (!_eventTypes.TryGetToken(id, out _))
            {
                missing = true;
                break;
            }
        }

        if (!missing)
            return;

        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await ReloadEventTypeCacheAsync(connection, cancellationToken).ConfigureAwait(false);
    }

    private async Task EnsureEventTypeIdsAsync(
        IReadOnlyList<AppendEvent> envelopes,
        CancellationToken cancellationToken)
    {
        var tokens = envelopes
            .Select(e => e.EventType)
            .Where(t => !_eventTypes.TryGetId(t, out _))
            .Distinct(StringComparer.Ordinal)
            .OrderBy(t => t, StringComparer.Ordinal)
            .ToList();

        foreach (var token in tokens)
            await RegisterEventTypeTokenAsync(token, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Get-or-insert <paramref name="token"/> in its own short transaction, committed
    /// before the caller opens the append transaction.
    /// </summary>
    private async Task RegisterEventTypeTokenAsync(string token, CancellationToken cancellationToken)
    {
        if (_eventTypes.TryGetId(token, out _))
            return;

        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var transaction = ((SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false));
        await using var transactionDisposal = transaction.ConfigureAwait(false);
        try
        {
            var id = await GetOrInsertEventTypeIdCoreAsync(connection, transaction, token, cancellationToken)
                .ConfigureAwait(false);
            _eventTypes.Add(id, token);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number is 2627 or 2601)
        {
            try { await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false); } catch { /* already rolled back */ }
            var select = new SqlCommand(
                $"SELECT id FROM {_qTypes} WHERE token = @Token",
                connection);
            await using var selectDisposal = select.ConfigureAwait(false);
            select.Parameters.Add(new SqlParameter("@Token", token));
            var id = Convert.ToInt32(await select.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false));
            _eventTypes.Add(id, token);
        }
        catch
        {
            try { await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false); } catch { /* already rolled back */ }
            throw;
        }
    }

    private async Task<int> GetOrInsertEventTypeIdCoreAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string token,
        CancellationToken cancellationToken)
    {
        var select = new SqlCommand(
            $"""
            SELECT id
            FROM {_qTypes} WITH (UPDLOCK, HOLDLOCK, ROWLOCK)
            WHERE token = @Token
            """,
            connection,
            transaction);
        await using (select.ConfigureAwait(false))
        {
            select.Parameters.Add(new SqlParameter("@Token", token));
            var existing = await select.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (existing is not null and not DBNull)
                return Convert.ToInt32(existing);
        }

        var insert = new SqlCommand(
            $"""
            INSERT INTO {_qTypes} (token)
            OUTPUT INSERTED.id
            VALUES (@Token)
            """,
            connection,
            transaction);
        await using var insertDisposal = insert.ConfigureAwait(false);
        insert.Parameters.Add(new SqlParameter("@Token", token));
        return Convert.ToInt32(await insert.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false));
    }

    // Stream registry

    /// <summary>
    /// Columns of a stream read, in the order <see cref="ReadStreamMetadata"/> reads them.
    /// Tags are one JSON array built from <c>stream_tags</c>, in tag order.
    /// </summary>
    private string StreamSelectList(string alias)
        => $"{alias}.stream_id, {alias}.aggregate_type, {alias}.aggregate_id, {alias}.current_version, {alias}.last_global_position, " +
           $"{alias}.created_at, {alias}.last_event_at, {alias}.event_count, " +
           $"(SELECT N'[' + STRING_AGG(CONCAT(N'\"', STRING_ESCAPE(g.tag, N'json'), N'\"'), N',') WITHIN GROUP (ORDER BY g.tag) + N']' " +
           $"FROM {_qStreamTags} AS t INNER JOIN {_qTagRegistry} AS g ON g.tag_id = t.tag_id WHERE t.stream_key = {alias}.stream_key), " +
           $"{alias}.status";

    private async Task<List<StreamMetadata>> QueryStreamsAsync(
        string where,
        string orderBy,
        Action<SqlCommand> bind,
        string? top,
        CancellationToken cancellationToken)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = $"SELECT {top}{StreamSelectList("s")} FROM {_qRegistry} AS s WHERE {where} ORDER BY {orderBy}";
        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        bind(command);

        var streams = new List<StreamMetadata>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            streams.Add(ReadStreamMetadata(reader));
        return streams;
    }

    public async Task<StreamMetadata?> GetStreamAsync(
        StreamId streamId,
        CancellationToken cancellationToken = default)
    {
        EventLogBuffers.RequireStreamId(streamId);

        // The dynamic consistency boundary stream has no registry row.
        if (streamId.IsDcb)
            return null;

        var tenant = TenantKey.ForStream(streamId.ToString(), _options.Tenancy, _options.SingleTenantId);
        var tenantKey = await ResolveTenantKeyAsync(tenant, cancellationToken).ConfigureAwait(false);
        if (tenantKey is null)
            return null;

        var rows = await QueryStreamsAsync(
            "s.tenant_key = @TenantKey AND s.stream_id = @StreamId",
            "s.stream_id",
            command =>
            {
                command.Parameters.Add(new SqlParameter("@TenantKey", SqlDbType.Int) { Value = tenantKey.Value });
                command.Parameters.Add(new SqlParameter("@StreamId", SqlDbType.NVarChar, 255) { Value = streamId.ToString() });
            },
            "TOP (1) ",
            cancellationToken).ConfigureAwait(false);
        return rows.Count == 0 ? null : rows[0];
    }

    public async Task<IReadOnlyList<StreamMetadata>> GetStreamsByAggregateTypeAsync(
        string aggregateType,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(aggregateType))
            throw new ArgumentException("Aggregate type cannot be null or empty", nameof(aggregateType));

        return await QueryStreamsAsync(
            "s.status = N'Active' AND s.aggregate_type = @AggregateType",
            "s.stream_id",
            command => command.Parameters.Add(new SqlParameter("@AggregateType", SqlDbType.NVarChar, 100) { Value = aggregateType }),
            null,
            cancellationToken).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<StreamMetadata>> GetStreamsByTagAsync(
        Tag tag,
        CancellationToken cancellationToken = default)
    {
        EventLogBuffers.RequireTag(tag);

        return await QueryStreamsAsync(
            $"s.status = N'Active' AND EXISTS (SELECT 1 FROM {_qStreamTags} AS st INNER JOIN {_qTagRegistry} AS tg ON tg.tag_id = st.tag_id " +
            $"WHERE st.stream_key = s.stream_key AND tg.tenant_key = s.tenant_key AND tg.tag = @Tag COLLATE {TagCollation})",
            "s.stream_id",
            command => command.Parameters.Add(new SqlParameter("@Tag", SqlDbType.NVarChar, 256) { Value = tag.ToString() }),
            null,
            cancellationToken).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<StreamId>> EnumerateStreamIdsAsync(
        string? prefix = null,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = $"SELECT stream_id FROM {_qRegistry} WHERE status = N'Active'";
        if (!string.IsNullOrWhiteSpace(prefix))
            sql += " AND " + StreamIdPrefixSql.Predicate("stream_id");
        sql += " ORDER BY stream_id";

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        if (!string.IsNullOrWhiteSpace(prefix))
            command.Parameters.Add(new SqlParameter("@Prefix", SqlDbType.NVarChar, 512) { Value = StreamIdPrefixSql.LikeParameter(prefix) });

        var streamIds = new List<StreamId>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            streamIds.Add(StreamId.Parse(reader.GetString(0)));

        return streamIds.AsReadOnly();
    }

    /// <summary>
    /// Lists active streams whose latest event is after the given position. Reads the events
    /// table, since there is no last-position index on streams. An older position can scan more
    /// of the log.
    /// </summary>
    public async Task<IReadOnlyList<StreamMetadata>> GetStreamsUpdatedAfterAsync(
        long afterSequencePosition,
        int? limit = null,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var top = limit is > 0 ? "TOP (@Limit) " : "";
        var sql = $"""
            SELECT {top}{StreamSelectList("s")}
            FROM (
                SELECT e.stream_key, MAX(e.global_position) AS last_seen
                FROM {_qTable} e
                WHERE e.global_position > @After AND e.stream_key <> {DcbStreamKey}
                GROUP BY e.stream_key
            ) u
            INNER JOIN {_qRegistry} AS s ON s.stream_key = u.stream_key
            WHERE s.status = N'Active'
            ORDER BY u.last_seen
            """;

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new SqlParameter("@After", SqlDbType.BigInt) { Value = afterSequencePosition });
        if (limit is > 0)
            command.Parameters.Add(new SqlParameter("@Limit", SqlDbType.Int) { Value = limit.Value });

        var streams = new List<StreamMetadata>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            streams.Add(ReadStreamMetadata(reader));

        return streams.AsReadOnly();
    }

    /// <inheritdoc />
    public async Task<long> GetStreamCountAsync(string? prefix = null, CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = $"SELECT COUNT_BIG(*) FROM {_qRegistry} WHERE status = N'Active'";
        if (!string.IsNullOrWhiteSpace(prefix))
            sql += " AND " + StreamIdPrefixSql.Predicate("stream_id");

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        if (!string.IsNullOrWhiteSpace(prefix))
            command.Parameters.Add(new SqlParameter("@Prefix", SqlDbType.NVarChar, 512) { Value = StreamIdPrefixSql.LikeParameter(prefix) });

        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is long l ? l : Convert.ToInt64(result);
    }

    /// <inheritdoc />
    /// <remarks>
    /// Highest <c>global_position</c> whose rowversion is below
    /// <c>MIN_ACTIVE_ROWVERSION()</c>. An append holds a rowversion from before
    /// it reserves a sequence, so a later commit stays behind that open append.
    /// When the same unfinished write holds the horizon longer than
    /// <see cref="SqlServerEventStoreOptions.ReadHorizonGracePeriod"/>, this returns
    /// the highest committed sequence instead. Sequence cache jumps are not the tail:
    /// only written rows count.
    /// </remarks>
    public async Task<long> GetCurrentSequenceAsync(CancellationToken cancellationToken = default)
    {
        var visible = await ReadVisibleHeadAsync(cancellationToken).ConfigureAwait(false);
        return visible.Head;
    }

    private async Task<ReadHorizon> ReadVisibleHeadAsync(CancellationToken cancellationToken)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        return await _readHorizon.ResolveAsync(
            connection, LateWatch.Head, cancellationToken).ConfigureAwait(false);
    }

    private TimeSpan IdleWait(long head, bool held) =>
        SubscriptionWake.IdleWait(_options.SubscriptionPollInterval, head, _newEvents.Position, held);

    /// <inheritdoc />
    public Task<long> GetMaxSequencePositionAsync(
        Query query,
        long? fromSequencePosition = null,
        long? toSequencePosition = null,
        DateTime? toTimestamp = null,
        CancellationToken cancellationToken = default)
        => _adapter.GetMaxSequencePositionAsync(
            query, fromSequencePosition, toSequencePosition, toTimestamp, cancellationToken);

    private StreamMetadata ReadStreamMetadata(SqlDataReader reader)
    {
        var tagsJson = reader.IsDBNull(8) ? "[]" : reader.GetString(8);
        var tags = JsonSerializer.Deserialize<List<string>>(tagsJson, _jsonOptions) ?? new List<string>();
        var streamId = reader.GetString(0);

        return new StreamMetadata
        {
            StreamId = StreamId.Parse(streamId),
            AggregateType = reader.GetString(1),
            AggregateId = reader.IsDBNull(2) ? null : reader.GetGuid(2),
            CurrentVersion = reader.GetInt64(3),
            LastSequencePosition = reader.GetInt64(4),
            CreatedAt = reader.GetDateTime(5),
            LastEventAt = reader.GetDateTime(6),
            EventCount = reader.GetInt64(7),
            Tags = tags.Select(Tag.Parse).ToArray(),
            Status = Enum.Parse<StreamStatus>(reader.GetString(9)),
            // Public metadata derives tenant from the stream id, matching Postgres and in-memory.
            TenantId = ExtractTenantId(streamId)
        };
    }

    // Tenant keys

    /// <summary>Key of <paramref name="tenantId"/>, or null when no row has it. A miss reloads the table once.</summary>
    private async Task<int?> ResolveTenantKeyAsync(string tenantId, CancellationToken cancellationToken)
    {
        var key = _tenantKeys.FindKey(tenantId);
        if (key is not null)
            return key;
        await ReloadTenantCacheAsync(cancellationToken).ConfigureAwait(false);
        return _tenantKeys.FindKey(tenantId);
    }

    private async Task ReloadTenantCacheAsync(CancellationToken cancellationToken)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var command = new SqlCommand($"SELECT tenant_key, tenant_id FROM {_qTenants}", connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        var rows = new List<(int Key, string Id)>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            rows.Add((reader.GetInt32(0), reader.GetString(1)));
        _tenantKeys.ReplaceAll(rows);
    }

    /// <summary>
    /// Public stream id of a dynamic consistency boundary event: <c>dcb</c> for the reserved
    /// default tenant in single tenancy, otherwise <c>{tenant}:dcb</c>.
    /// </summary>
    private string DcbStreamId(int tenantKey)
    {
        // Materialize loads the tenant map before this runs, so a miss here means the tenant row is gone.
        _tenantKeys.TryGetId(tenantKey, out var tenantId);
        if (tenantId is null)
            return StreamId.Dcb().ToString();
        if (tenantId != TenantKey.DefaultTenant)
            return StreamId.Dcb(tenantId).ToString();

        return _options.Tenancy == Tenancy.Shared
            ? StreamId.Dcb(TenantKey.DefaultTenant).ToString()
            : StreamId.Dcb().ToString();
    }

    private static string ExtractAggregateType(string streamId)
        => StreamIdText.AggregateType(streamId);

    private static Guid? ExtractAggregateId(string streamId)
        => StreamIdText.AggregateId(streamId);
    
    private static string? ExtractTenantId(string streamId)
        => StreamIdText.TenantId(streamId);

    private void ValidateStreamTenant(string streamId, IReadOnlyList<AppendEvent> envelopes)
        => AppendTenantRules.ValidateStreamAppend(
            StreamId.Parse(streamId),
            envelopes,
            _options.Tenancy,
            _options.SingleTenantId,
            _options.ValidateNames);

    private void LogConnectionOnce()
    {
        if (_logger == null || _hasLoggedConnection)
            return;

        var builder = new SqlConnectionStringBuilder(_connectionString);
        _logger.LogInformation(
            "EventStore connecting to: {DataSource}, Database: {Database}",
            builder.DataSource,
            builder.InitialCatalog);
        _hasLoggedConnection = true;
    }


    private static bool BatchHasOutbound(IReadOnlyList<AppendEvent> envelopes)
    {
        foreach (var envelope in envelopes)
        {
            if (envelope.Outbound is not null)
                return true;
        }

        return false;
    }

    /// <inheritdoc />
    public ISubscriptionHandle Subscribe(
        string subscriberId,
        long fromSequence,
        EventSubscriptionFilter? filter = null,
        CancellationToken cancellationToken = default)
        => _adapter.Subscribe(subscriberId, fromSequence, filter, cancellationToken);

    /// <inheritdoc />
    IEventLogSubscriptionHandle IEventLogSubscriptions.Subscribe(
        string subscriberId,
        long fromSequence,
        EventSubscriptionFilter? filter,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(subscriberId))
            throw new ArgumentException("Subscriber id is required.", nameof(subscriberId));
        if (fromSequence < 0)
            throw new ArgumentOutOfRangeException(nameof(fromSequence), "fromSequence cannot be negative.");

        if (_options.SubscriptionChannelCapacity < 1)
            throw new InvalidOperationException("SubscriptionChannelCapacity must be at least 1.");
        if (_options.SubscriptionBatchSize < 1)
            throw new InvalidOperationException("SubscriptionBatchSize must be at least 1.");
        if (_options.SubscriptionPollInterval < TimeSpan.Zero)
            throw new InvalidOperationException("SubscriptionPollInterval cannot be negative.");

        filter ??= EventSubscriptionFilter.All();
        if (filter.Kind == EventSubscriptionScope.Query)
            AppendTenantRules.ValidateQuery(filter.Query!, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);

        var handle = new SqlServerSubscriptionHandle(
            subscriberId,
            filter,
            _options.SubscriptionChannelCapacity,
            fromSequence,
            cancellationToken,
            h => _subscriptions.TryRemove(h, out _));

        if (!_subscriptions.TryAdd(handle, 0))
            throw new InvalidOperationException("Failed to register subscription handle.");

        _ = Task.Run(() => RunSubscriptionAsync(handle), CancellationToken.None);
        return handle;
    }

    private async Task RunSubscriptionAsync(SqlServerSubscriptionHandle handle)
    {
        var ct = handle.CancellationToken;
        long lastDelivered = handle.FromSequence - 1;
        var batchSize = _options.SubscriptionBatchSize;
        var readQuery = ResolveSubscriptionQuery(handle.Filter);
        var matchFilter = _options.Tenancy == Tenancy.Single
            && handle.Filter.Kind == EventSubscriptionScope.Query
            && handle.Filter.Query?.TenantId is not null
            ? EventSubscriptionFilter.ForQuery(StripTenantForSingle(handle.Filter.Query))
            : handle.Filter;

        try
        {
            while (!ct.IsCancellationRequested && !handle.IsDisposed)
            {
                var ticket = _newEvents.TakeTicket();
                var delivered = 0;
                var from = lastDelivered + 1;
                var visible = await ReadVisibleHeadAsync(ct).ConfigureAwait(false);
                var head = visible.Head;
                var page = await ReadRecordedQueryCoreAsync(
                    readQuery,
                    fromSequencePosition: from,
                    limit: batchSize,
                    toSequencePosition: head,
                    toCommitTimestamp: null,
                    cancellationToken: ct).ConfigureAwait(false);

                foreach (var frame in page.Events)
                {
                    if (ct.IsCancellationRequested || handle.IsDisposed)
                        break;

                    if (frame.SequencePosition <= lastDelivered)
                        continue;

                    if (matchFilter.Matches(frame))
                    {
                        await handle.WriteAsync(frame, ct).ConfigureAwait(false);
                        delivered++;
                    }

                    lastDelivered = frame.SequencePosition;
                    if (delivered >= batchSize)
                        break;
                }

                // An absent name matches nothing. Keep the events that were
                // returned, and do not move the cursor to the head.
                if (!page.TypesResolved)
                {
                    if (page.Events.Count < batchSize)
                    {
                        try
                        {
                            await _newEvents.WaitAsync(ticket, IdleWait(head, visible.Held), ct).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (ct.IsCancellationRequested)
                        {
                            break;
                        }
                    }

                    continue;
                }

                if (page.Events.Count < batchSize && head > lastDelivered)
                    lastDelivered = head;

                if (delivered > 0 || page.Events.Count >= batchSize)
                    continue; // More pages may remain. Keep catching up without an idle delay.

                // Idle until a same-process commit signals, or until the poll interval elapses.
                // A committed position that an open transaction still hides uses a short retry.
                try
                {
                    await _newEvents.WaitAsync(ticket, IdleWait(head, visible.Held), ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Normal cancel / dispose path.
        }
        catch (ChannelClosedException)
        {
            // Handle disposed while writing.
        }
        catch (Exception ex)
        {
            if (_logger is not null)
                SqlServerEventStoreLog.SubscriptionFailed(_logger, ex, handle.SubscriberId);
            handle.Fault(new EventSubscriptionFailedException(handle.SubscriberId, ex));
        }
        finally
        {
            await handle.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static Query StripTenantForSingle(Query query)
        => query.Items.Count == 0 ? Query.All() : Query.FromItems(query.Items);

    private static Query ResolveSubscriptionQuery(EventSubscriptionFilter filter) =>
        filter.Kind switch
        {
            EventSubscriptionScope.Query => filter.Query ?? Query.ForAllTenants(),
            // Stream / All: scan by global sequence; Stream filter applied via Filter.Matches.
            _ => Query.ForAllTenants()
        };

    async Task<IReadOnlyList<RecordedEvent>> IEventLog.ReadStreamAsync(
        StreamId streamId,
        long fromVersion,
        long? toVersion,
        DateTime? toCommitTimestamp,
        CancellationToken cancellationToken)
    {
        EventLogBuffers.RequireReadableStreamId(streamId);

        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        return await ReadRecordedStreamCoreAsync(
            connection, streamId.ToString(), fromVersion, toVersion, toCommitTimestamp, cancellationToken)
            .ConfigureAwait(false);
    }

    async IAsyncEnumerable<RecordedEvent> IEventLog.ReadStreamEnumerableAsync(
        StreamId streamId,
        long fromVersion,
        long? toVersion,
        DateTime? toCommitTimestamp,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        EventLogBuffers.RequireReadableStreamId(streamId);

        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        foreach (var frame in await ReadRecordedStreamCoreAsync(
            connection, streamId.ToString(), fromVersion, toVersion, toCommitTimestamp, cancellationToken)
            .ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return frame;
        }
    }

    async Task<EventLogQueryResult> IEventLog.ReadByQueryAsync(
        Query query,
        long? fromSequencePosition,
        int? limit,
        long? toSequencePosition,
        DateTime? toCommitTimestamp,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);
        var read = await ReadRecordedQueryCoreAsync(
            query, fromSequencePosition, limit, toSequencePosition, toCommitTimestamp, cancellationToken)
            .ConfigureAwait(false);
        return new EventLogQueryResult(read.Events) { TypesResolved = read.TypesResolved };
    }

    IAsyncEnumerable<RecordedEvent> IEventLog.ReadByQueryStreamAsync(
        Query query,
        long? fromSequencePosition,
        long? toSequencePosition,
        DateTime? toCommitTimestamp,
        CancellationToken cancellationToken)
    {
        AppendTenantRules.ValidateQuery(query, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);
        return ReadRecordedQueryStreamAsync(
            query, fromSequencePosition, toSequencePosition, toCommitTimestamp, cancellationToken);
    }

    Task<long> IEventLog.GetMaxSequencePositionAsync(
        Query query,
        long? fromSequencePosition,
        long? toSequencePosition,
        DateTime? toCommitTimestamp,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);
        return GetMaxSequencePositionCoreAsync(
            query, fromSequencePosition, toSequencePosition, toCommitTimestamp, cancellationToken);
    }

    public async Task<AppendResult> AppendAsync(
        StreamId streamId,
        IEnumerable<AppendEvent> events,
        long? expectedVersion = null,
        CancellationToken cancellationToken = default)
    {
        EventLogBuffers.RequireStreamId(streamId);

        SqlServerColumnLimits.EnsureStreamId(streamId.ToString(), nameof(streamId));

        var envelopes = events?.ToList() ?? throw new ArgumentNullException(nameof(events));
        if (envelopes.Count == 0)
            throw new ArgumentException("At least one event is required", nameof(events));

        if (streamId.IsDcb)
        {
            var dcbTenant = AppendTenantRules.ValidateDcbStreamAppend(
                streamId, envelopes, expectedVersion, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);
            return await AppendDcbAsync(envelopes, condition: null, dcbTenant, conditionTenant: null, cancellationToken)
                .ConfigureAwait(false);
        }

        ValidateStreamTenant(streamId.ToString(), envelopes);
        LogConnectionOnce();
        var eventIds = ResolveEventIds(envelopes);

        return await AppendWithRetryAsync(async ct =>
        {
            await EnsureEventTypeIdsAsync(envelopes, ct).ConfigureAwait(false);
            return await AppendInTransactionAsync(
                streamId.ToString(), envelopes, eventIds, expectedVersion, condition: null, conditionTenant: null, isDcb: false, ct)
                .ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
    }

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
        return await AppendDcbAsync(envelopes, condition, storageTenant, conditionTenant, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Writes a dynamic consistency boundary append to the tenant's fixed stream
    /// (<c>dcb</c> or <c>{tenant}:dcb</c>). Its events use stream key 0 and have no
    /// <c>streams</c> row. Each event's version is its global position.
    /// </summary>
    private async Task<AppendResult> AppendDcbAsync(
        IReadOnlyList<AppendEvent> envelopes,
        AppendCondition? condition,
        string? storageTenant,
        string? conditionTenant,
        CancellationToken cancellationToken)
    {
        var streamId = StreamId.Dcb(storageTenant).ToString();
        SqlServerColumnLimits.EnsureStreamId(streamId, "streamId");

        LogConnectionOnce();
        var eventIds = ResolveEventIds(envelopes);

        return await AppendWithRetryAsync(async ct =>
        {
            await EnsureEventTypeIdsAsync(envelopes, ct).ConfigureAwait(false);
            if (condition is not null)
                await EnsureQueryTypesResolvedAsync(condition.FailIfEventsMatch, ct).ConfigureAwait(false);
            if (BeforeAppendLocks is { } beforeLocks)
                await beforeLocks(ct).ConfigureAwait(false);

            return await AppendInTransactionAsync(
                streamId, envelopes, eventIds, expectedVersion: null, condition, conditionTenant, isDcb: true, ct)
                .ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
    }

    private async Task<AppendResult> AppendInTransactionAsync(
        string streamId,
        IReadOnlyList<AppendEvent> envelopes,
        IReadOnlyList<Guid> eventIds,
        long? expectedVersion,
        AppendCondition? condition,
        string? conditionTenant,
        bool isDcb,
        CancellationToken cancellationToken)
    {
        if (FailAppendBeforeBatch?.Invoke() is { } batchFailure)
            throw batchFailure;

        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var transaction = connection.BeginTransaction();
        await using var transactionDisposal = transaction.ConfigureAwait(false);

        try
        {
            var outcome = await ExecuteAppendBatchAsync(
                connection,
                transaction,
                streamId,
                envelopes,
                eventIds,
                expectedVersion,
                condition,
                conditionTenant,
                isDcb,
                cancellationToken).ConfigureAwait(false);

            var written = 0;
            if (_options.EnableOutbox)
            {
                foreach (var envelope in envelopes)
                {
                    if (envelope.Outbound is not null)
                        written++;
                }
            }

            if (_logger is not null && written > 0)
                SqlServerEventStoreLog.OutboxEventsWritten(_logger, written, streamId);

            var result = await FinishAppendAsync(
                connection,
                transaction,
                outcome.TenantKey,
                eventIds,
                outcome.Result,
                cancellationToken).ConfigureAwait(false);
            RememberTags(outcome.TenantKey, outcome.LearnedTags);
            _tenantKeys.Add(outcome.TenantKey, outcome.TenantText);
            return result;
        }
        catch (SqlException ex) when (HasError(ex, AppendVersionConflictError))
        {
            await RollbackQuietlyAsync(transaction, cancellationToken).ConfigureAwait(false);
            throw VersionConflict(ex);
        }
        catch (SqlException ex) when (HasError(ex, AppendConditionConflictError))
        {
            await RollbackQuietlyAsync(transaction, cancellationToken).ConfigureAwait(false);
            throw new ConcurrencyException(
                "Append condition failed: matching events exist",
                condition?.After);
        }
        catch
        {
            if (transaction.Connection != null)
            {
                try { await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false); }
                catch { /* already rolled back */ }
            }

            throw;
        }
    }

    private async Task<IReadOnlyList<RecordedEvent>> ReadRecordedStreamCoreAsync(
        SqlConnection connection,
        string streamId,
        long fromVersion,
        long? toVersion,
        DateTime? toCommitTimestamp,
        CancellationToken cancellationToken)
    {
        var tenant = TenantKey.ForStream(streamId, _options.Tenancy, _options.SingleTenantId);
        var tenantKey = await ResolveTenantKeyAsync(tenant, cancellationToken).ConfigureAwait(false);
        if (tenantKey is null)
            return [];

        // One statement: the stream row gives the key, and the events seek (stream key, version).
        var sql = $@"
            SELECT s.stream_id, e.version, e.global_position, e.event_type_id, e.payload, e.schema_version, e.codec_id, e.tags, e.metadata, e.recorded_at, e.tenant_key
            FROM {_qRegistry} s
            INNER LOOP JOIN {_qTable} e WITH (INDEX({StreamKeyIndexName}))
                ON e.stream_key = s.stream_key AND e.version >= @FromVersion
            WHERE s.tenant_key = @TenantKey AND s.stream_id = @StreamId";

        if (toVersion.HasValue)
            sql += " AND e.version <= @ToVersion";
        if (toCommitTimestamp.HasValue)
            sql += " AND e.recorded_at <= @ToTimestamp";

        sql += " ORDER BY e.version";

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new SqlParameter("@StreamId", SqlDbType.NVarChar, 255) { Value = streamId });
        command.Parameters.Add(new SqlParameter("@TenantKey", SqlDbType.Int) { Value = tenantKey.Value });
        command.Parameters.Add(new SqlParameter("@FromVersion", SqlDbType.BigInt) { Value = fromVersion });
        if (toVersion.HasValue)
            command.Parameters.Add(new SqlParameter("@ToVersion", SqlDbType.BigInt) { Value = toVersion.Value });
        if (toCommitTimestamp.HasValue)
            command.Parameters.Add(new SqlParameter("@ToTimestamp", SqlDbType.DateTime2) { Value = toCommitTimestamp.Value });

        var rows = new List<EventRow>();
        var reader = (await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false));
        await using (reader.ConfigureAwait(false))
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                rows.Add(ReadEventRow(reader));
        }

        return await MaterializeAsync(rows, cancellationToken).ConfigureAwait(false);
    }

    private readonly record struct QueryRead(IReadOnlyList<RecordedEvent> Events, bool TypesResolved);

    private async Task<QueryRead> ReadRecordedQueryCoreAsync(
        Query query,
        long? fromSequencePosition,
        int? limit,
        long? toSequencePosition,
        DateTime? toCommitTimestamp,
        CancellationToken cancellationToken)
    {
        var tenantId = AppendTenantRules.ValidateQuery(query, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);
        int? tenantKey = null;
        if (tenantId is not null)
        {
            tenantKey = await ResolveTenantKeyAsync(tenantId, cancellationToken).ConfigureAwait(false);
            // A tenant with no row has no events.
            if (tenantKey is null)
                return new QueryRead([], true);
        }

        var resolution = await EnsureQueryTypesResolvedAsync(query, cancellationToken).ConfigureAwait(false);
        var to = CapUnresolvedRead(toSequencePosition, resolution);

        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var window = await ApplyReadHorizonAsync(
            connection, LateWatch.Read(fromSequencePosition), to, cancellationToken)
            .ConfigureAwait(false);

        query = await PreferShorterTwoTagDriverAsync(connection, query, tenantKey, limit, cancellationToken)
            .ConfigureAwait(false);

        var built = DcbQuerySql.Build(
            _qTable,
            _qTags,
            _qRegistry,
            _qTagRegistry,
            query,
            _eventTypes.FindId,
            tag => tenantKey is int key ? _tagIds.FindId(key, tag) : null,
            fromSequencePosition,
            window.ToSequencePosition,
            toCommitTimestamp,
            limit,
            DcbQuerySql.Mode.Events,
            window.ApplyStableHorizon,
            tenantKey);

        if (built.ShortCircuited)
            return new QueryRead([], resolution.Resolved);

        var command = new SqlCommand(built.Sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddRange(built.Parameters.ToArray());

        var rows = new List<EventRow>();
        var reader = (await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false));
        await using (reader.ConfigureAwait(false))
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                rows.Add(ReadEventRow(reader));
        }

        RememberResolvedTags(built);
        return new QueryRead(await MaterializeAsync(rows, cancellationToken).ConfigureAwait(false), resolution.Resolved);
    }

    /// <summary>
    /// Reloads the event name map when a requested name is missing.
    /// When a name is missing, the current end is taken before that reload.
    /// If the name is still absent, <see cref="TypeResolution.HeadBeforeReload"/>
    /// is that end and this read stops there.
    /// </summary>
    private async Task<TypeResolution> EnsureQueryTypesResolvedAsync(Query query, CancellationToken cancellationToken)
    {
        var tokens = QueryTypeTokens(query);
        if (tokens.Count == 0 || tokens.All(token => _eventTypes.FindId(token) is not null))
            return new TypeResolution(true, null);

        var headBeforeReload = await GetCurrentSequenceAsync(cancellationToken).ConfigureAwait(false);

        await _typeCacheRefresh.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (tokens.All(token => _eventTypes.FindId(token) is not null))
                return new TypeResolution(true, null);

            var connection = new SqlConnection(_connectionString);
            await using var connectionDisposal = connection.ConfigureAwait(false);
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            await ReloadEventTypeCacheAsync(connection, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _typeCacheRefresh.Release();
        }

        var resolved = tokens.All(token => _eventTypes.FindId(token) is not null);
        return new TypeResolution(resolved, resolved ? null : headBeforeReload);
    }

    /// <summary>
    /// Stops the read at the end recorded before the name reload when a name is still absent.
    /// An event stored after that end is left for the next read.
    /// </summary>
    private static long? CapUnresolvedRead(long? toSequencePosition, TypeResolution resolution)
    {
        if (resolution.Resolved || resolution.HeadBeforeReload is not long head)
            return toSequencePosition;
        return toSequencePosition is null ? head : Math.Min(toSequencePosition.Value, head);
    }

    private readonly record struct TypeResolution(bool Resolved, long? HeadBeforeReload);

    /// <summary>
    /// For an across-tenant two-tag page, put the shorter text first so
    /// <see cref="DcbQuerySql"/> drives from that id. The length is a capped
    /// count of the first id of the text and is cached for later pages.
    /// </summary>
    private async Task<Query> PreferShorterTwoTagDriverAsync(
        SqlConnection connection,
        Query query,
        int? tenantKey,
        int? limit,
        CancellationToken cancellationToken)
    {
        if (tenantKey is not null || limit is null || query.Items.Count != 1)
            return query;
        if (query.Items[0].Tags is not { Count: 2 } tags)
            return query;

        var first = tags[0].ToString();
        var second = tags[1].ToString();
        var firstCount = await FirstIdCountAsync(connection, first, cancellationToken).ConfigureAwait(false);
        var secondCount = await FirstIdCountAsync(connection, second, cancellationToken).ConfigureAwait(false);
        if (secondCount >= firstCount)
            return query;

        var item = query.Items[0];
        var swapped = new QueryItem
        {
            Types = item.Types,
            Tags = [tags[1], tags[0]],
            PartitionFilter = item.PartitionFilter
        };
        return query.AllTenants ? Query.ForAllTenants(swapped) : Query.FromItems(swapped);
    }

    /// <summary>
    /// Cap for the first-id length used to choose a two-tag page driver.
    /// </summary>
    private const int TagFirstIdCountCap = 20_000;

    /// <summary>
    /// Rows of the first <c>tags</c> id for <paramref name="tag"/>, capped so a long
    /// text and a shorter long text can be told apart without reading every row.
    /// </summary>
    private async Task<int> FirstIdCountAsync(SqlConnection connection, string tag, CancellationToken cancellationToken)
    {
        if (_tagFirstIdCounts.TryGetValue(tag, out var cached))
            return cached;

        var sql = $"""
            SELECT COUNT(*)
            FROM (
                SELECT TOP ({TagFirstIdCountCap}) et.global_position
                FROM {_qTagRegistry} g
                INNER LOOP JOIN {_qTags} et WITH (INDEX(1), FORCESEEK) ON et.tag_id = g.tag_id
                WHERE g.tag_id = (SELECT MIN(m.tag_id) FROM {_qTagRegistry} m WHERE m.tag = @Tag COLLATE {TagCollation})
            ) c
            """;
        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add("@Tag", SqlDbType.NVarChar, 256).Value = tag;
        var value = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        var count = value is int i ? i : Convert.ToInt32(value);
        _tagFirstIdCounts.TryAdd(tag, count);
        return _tagFirstIdCounts.TryGetValue(tag, out var stored) ? stored : count;
    }

    private void RememberTags(int tenantKey, IReadOnlyList<(string Tag, long Id)> learned)
    {
        foreach (var (tag, id) in learned)
            _tagIds.Add(tenantKey, tag, id);
    }

    /// <summary>
    /// Caches tag ids a tenant read resolved in the same command. A null id is a miss and is not stored.
    /// </summary>
    private void RememberResolvedTags(DcbQuerySql.Result built)
    {
        if (built.ResolvedTags is not { Count: > 0 } tags)
            return;

        foreach (var tag in tags)
        {
            SqlParameter? parameter = null;
            foreach (var candidate in built.Parameters)
            {
                if (candidate.ParameterName == tag.ParameterName)
                {
                    parameter = candidate;
                    break;
                }
            }

            if (parameter?.Value is long id)
                _tagIds.Add(tag.TenantKey, tag.Text, id);
            else if (parameter?.Value is not null and not DBNull)
                _tagIds.Add(tag.TenantKey, tag.Text, Convert.ToInt64(parameter.Value));
        }
    }

    private static List<string> QueryTypeTokens(Query query)
    {
        var tokens = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var item in query.Items)
        {
            if (item.Types is not { Count: > 0 })
                continue;
            foreach (var token in item.Types)
            {
                if (!string.IsNullOrEmpty(token) && seen.Add(token))
                    tokens.Add(token);
            }
        }

        return tokens;
    }

    private async IAsyncEnumerable<RecordedEvent> ReadRecordedQueryStreamAsync(
        Query query,
        long? fromSequencePosition,
        long? toSequencePosition = null,
        DateTime? toCommitTimestamp = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var read = await ReadRecordedQueryCoreAsync(
            query, fromSequencePosition, limit: null, toSequencePosition, toCommitTimestamp, cancellationToken)
            .ConfigureAwait(false);

        foreach (var frame in read.Events)
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return frame;
        }
    }

    private async Task<long> GetMaxSequencePositionCoreAsync(
        Query query,
        long? fromSequencePosition,
        long? toSequencePosition,
        DateTime? toCommitTimestamp,
        CancellationToken cancellationToken)
    {
        var tenantId = AppendTenantRules.ValidateQuery(query, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);
        int? tenantKey = null;
        if (tenantId is not null)
        {
            tenantKey = await ResolveTenantKeyAsync(tenantId, cancellationToken).ConfigureAwait(false);
            // A tenant with no row has no events.
            if (tenantKey is null)
                return 0L;
        }

        var resolution = await EnsureQueryTypesResolvedAsync(query, cancellationToken).ConfigureAwait(false);
        var to = CapUnresolvedRead(toSequencePosition, resolution);

        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var window = await ApplyReadHorizonAsync(
            connection, LateWatch.None, to, cancellationToken)
            .ConfigureAwait(false);

        var built = DcbQuerySql.Build(
            _qTable,
            _qTags,
            _qRegistry,
            _qTagRegistry,
            query,
            _eventTypes.FindId,
            tag => tenantKey is int key ? _tagIds.FindId(key, tag) : null,
            fromSequencePosition,
            window.ToSequencePosition,
            toCommitTimestamp,
            limit: null,
            DcbQuerySql.Mode.MaxSequence,
            window.ApplyStableHorizon,
            tenantKey);

        if (built.ShortCircuited)
            return 0L;

        var command = new SqlCommand(built.Sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddRange(built.Parameters.ToArray());
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        RememberResolvedTags(built);
        return result is long l ? l : result is null || result is DBNull ? 0L : Convert.ToInt64(result);
    }

    private async Task<HorizonWindow> ApplyReadHorizonAsync(
        SqlConnection connection,
        LateWatch watch,
        long? toSequencePosition,
        CancellationToken cancellationToken)
    {
        var horizon = await _readHorizon.ResolveAsync(
            connection, watch, cancellationToken).ConfigureAwait(false);
        if (!horizon.Advanced)
            return new HorizonWindow(toSequencePosition, ApplyStableHorizon: true);

        var cap = horizon.Head;
        var to = toSequencePosition is null ? cap : Math.Min(toSequencePosition.Value, cap);
        return new HorizonWindow(to, ApplyStableHorizon: false);
    }

    private readonly record struct HorizonWindow(long? ToSequencePosition, bool ApplyStableHorizon);
}

