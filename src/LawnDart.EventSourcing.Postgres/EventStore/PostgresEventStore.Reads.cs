using LawnDart.EventSourcing.EventStore;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Security.Authentication;
using System.Text;
using System.Threading.Channels;
using LawnDart.EventStore;
using Npgsql;
using NpgsqlTypes;

namespace LawnDart.EventSourcing.Postgres.EventStore;

public sealed partial class PostgresEventStore
{
    /// <inheritdoc />
    public async Task<long> GetCurrentSequenceAsync(CancellationToken cancellationToken = default)
    {
        var visible = await ReadVisibleHeadAsync(cancellationToken).ConfigureAwait(false);
        return visible.Head;
    }

    private async Task<PostgresReadHorizon.HorizonRead> ReadVisibleHeadAsync(CancellationToken cancellationToken)
    {
        var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        return await _horizon.ResolveAsync(connection, cancellationToken).ConfigureAwait(false);
    }

    async Task<IReadOnlyList<RecordedEvent>> IEventLog.ReadStreamAsync(
        StreamId streamId, long fromVersion, long? toVersion, DateTime? toCommitTimestamp, CancellationToken cancellationToken)
    {
        EventLogBuffers.RequireReadableStreamId(streamId);
        var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        return await ReadStreamCoreAsync(connection, streamId.ToString(), fromVersion, toVersion, toCommitTimestamp, cancellationToken).ConfigureAwait(false);
    }

    async IAsyncEnumerable<RecordedEvent> IEventLog.ReadStreamEnumerableAsync(
        StreamId streamId, long fromVersion, long? toVersion, DateTime? toCommitTimestamp, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var rows = await ((IEventLog)this).ReadStreamAsync(streamId, fromVersion, toVersion, toCommitTimestamp, cancellationToken).ConfigureAwait(false);
        foreach (var row in rows)
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return row;
        }
    }

    async Task<EventLogQueryResult> IEventLog.ReadByQueryAsync(
        Query query, long? fromSequencePosition, int? limit, long? toSequencePosition, DateTime? toCommitTimestamp, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);
        var read = await ReadQueryCoreAsync(query, fromSequencePosition, limit, toSequencePosition, toCommitTimestamp, cancellationToken).ConfigureAwait(false);
        return new EventLogQueryResult(read.Events) { TypesResolved = read.TypesResolved };
    }

    IAsyncEnumerable<RecordedEvent> IEventLog.ReadByQueryStreamAsync(
        Query query, long? fromSequencePosition, long? toSequencePosition, DateTime? toCommitTimestamp, CancellationToken cancellationToken)
    {
        AppendTenantRules.ValidateQuery(query, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);
        return ReadByQueryStreamCoreAsync(query, fromSequencePosition, toSequencePosition, toCommitTimestamp, cancellationToken);
    }

    private async IAsyncEnumerable<RecordedEvent> ReadByQueryStreamCoreAsync(
        Query query, long? fromSequencePosition, long? toSequencePosition, DateTime? toCommitTimestamp, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var read = await ReadQueryCoreAsync(query, fromSequencePosition, limit: null, toSequencePosition, toCommitTimestamp, cancellationToken).ConfigureAwait(false);
        foreach (var row in read.Events)
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return row;
        }
    }

    async Task<long> IEventLog.GetMaxSequencePositionAsync(
        Query query, long? fromSequencePosition, long? toSequencePosition, DateTime? toCommitTimestamp, CancellationToken cancellationToken)
    {
        var tenantId = AppendTenantRules.ValidateQuery(query, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);
        var tenantKey = await TryResolveQueryTenantKeyAsync(tenantId, cancellationToken).ConfigureAwait(false);
        if (tenantId is not null && tenantKey is null)
            return 0L;
        var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        // The limit comes first. A name stored after it is not part of this read,
        // so a later event cannot hide an earlier one whose name was not loaded yet.
        var head = (await _horizon.ResolveAsync(connection, cancellationToken).ConfigureAwait(false)).Head;
        var to = Cap(toSequencePosition, head);
        await EnsureQueryTypesResolvedAsync(query, cancellationToken).ConfigureAwait(false);
        for (var attempt = 0; ; attempt++)
        {
            var tagIds = await ResolveQueryTagIdsAsync(connection, query, tenantKey, refresh: attempt > 0, cancellationToken).ConfigureAwait(false);
            var built = PostgresQuerySql.Build(
                _names, query, _eventTypes.FindId, tagIds.Find, tenantKey, fromSequencePosition, to, toCommitTimestamp, limit: null, PostgresQuerySql.Mode.MaxSequence, tagIds.Guard);
            if (built.ShortCircuited)
                return 0L;

            var command = new NpgsqlCommand(built.Sql, connection);
            await using var commandDisposal = command.ConfigureAwait(false);
            foreach (var parameter in built.Parameters)
                command.Parameters.Add(parameter);
            long max = 0L;
            long? registryRows = null;
            var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await using (reader.ConfigureAwait(false))
            {
                if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    max = reader.IsDBNull(0) ? 0L : reader.GetInt64(0);
                    if (built.GuardOrdinal is { } ordinal)
                        registryRows = reader.GetInt64(ordinal);
                }
            }

            if (tagIds.Guard is not { } guard || registryRows == guard.Expected || attempt >= MaxTagGuardAttempts - 1)
                return max;
        }
    }

    /// <summary>
    /// Runs of a read across tenants whose cached tag ids turned out short. Each later run
    /// looks the tags up again first. After the last run the result is returned as read.
    /// </summary>
    private const int MaxTagGuardAttempts = 3;

    /// <inheritdoc />
    public async Task<StreamMetadata?> GetStreamAsync(StreamId streamId, CancellationToken cancellationToken = default)
    {
        EventLogBuffers.RequireStreamId(streamId);
        var tenant = TenantKey.ForStream(streamId.ToString(), _options.Tenancy, _options.SingleTenantId);
        var tenantKey = await ResolveTenantKeyAsync(tenant, cancellationToken).ConfigureAwait(false);
        if (tenantKey is null)
            return null;
        var rows = await QueryStreamsAsync(
            "s.stream_id = @stream AND s.tenant_key = @tenant",
            command =>
            {
                command.Parameters.Add(new NpgsqlParameter("stream", streamId.ToString()));
                command.Parameters.Add(new NpgsqlParameter("tenant", NpgsqlDbType.Integer) { Value = tenantKey.Value });
            },
            one: true,
            cancellationToken).ConfigureAwait(false);
        return rows.Count == 0 ? null : rows[0];
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<StreamMetadata>> GetStreamsByAggregateTypeAsync(string aggregateType, CancellationToken cancellationToken = default)
        => QueryStreamsAsync("s.status = 'Active' AND s.aggregate_type = @type", command => command.Parameters.Add(new NpgsqlParameter("type", aggregateType)), one: false, cancellationToken);

    /// <inheritdoc />
    public Task<IReadOnlyList<StreamMetadata>> GetStreamsByTagAsync(Tag tag, CancellationToken cancellationToken = default)
        => QueryStreamsAsync(
            "s.status = 'Active' AND EXISTS (SELECT 1 FROM " + _names.TagRegistry + " g JOIN " + _names.StreamTags
                + " t ON t.tag_id = g.tag_id WHERE g.tag = @tag AND g.tenant_key = s.tenant_key AND t.stream_key = s.stream_key)",
            command => command.Parameters.Add(new NpgsqlParameter("tag", EventLogBuffers.RequireTag(tag).ToString())),
            one: false,
            cancellationToken);

    /// <inheritdoc />
    public async Task<IReadOnlyList<StreamId>> EnumerateStreamIdsAsync(string? prefix = null, CancellationToken cancellationToken = default)
    {
        var (where, parameters) = await ActivePrefixAsync(prefix, cancellationToken).ConfigureAwait(false);
        var sql = $"SELECT s.stream_id FROM {_names.Streams} AS s {where} ORDER BY s.stream_id";
        var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var command = new NpgsqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        foreach (var parameter in parameters)
            command.Parameters.Add(parameter);
        var ids = new List<string>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            ids.Add(reader.GetString(0));
        return ids.Select(StreamId.Parse).ToList();
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<StreamMetadata>> GetStreamsUpdatedAfterAsync(long afterSequencePosition, int? limit = null, CancellationToken cancellationToken = default)
    {
        return await QueryStreamsUpdatedAfterAsync(afterSequencePosition, limit, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<long> GetStreamCountAsync(string? prefix = null, CancellationToken cancellationToken = default)
    {
        var (where, parameters) = await ActivePrefixAsync(prefix, cancellationToken).ConfigureAwait(false);
        var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var command = new NpgsqlCommand($"SELECT COUNT(*) FROM {_names.Streams} AS s {where}", connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        foreach (var parameter in parameters)
            command.Parameters.Add(parameter);
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is long number ? number : Convert.ToInt64(result);
    }

    IEventLogSubscriptionHandle IEventLogSubscriptions.Subscribe(
        string subscriberId, long fromSequence, EventSubscriptionFilter? filter, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(subscriberId))
            throw new ArgumentException("Subscriber id is required.", nameof(subscriberId));
        if (fromSequence < 0)
            throw new ArgumentOutOfRangeException(nameof(fromSequence), "fromSequence cannot be negative.");
        if (_options.SubscriptionChannelCapacity < 1)
            throw new InvalidOperationException("SubscriptionChannelCapacity must be at least 1.");
        if (_options.SubscriptionBatchSize < 1)
            throw new InvalidOperationException("SubscriptionBatchSize must be at least 1.");
        if (_options.BackupPollInterval < TimeSpan.Zero)
            throw new InvalidOperationException("BackupPollInterval cannot be negative.");
        if (_options.PollOnlyInterval < TimeSpan.Zero)
            throw new InvalidOperationException("PollOnlyInterval cannot be negative.");

        filter ??= EventSubscriptionFilter.All();
        if (filter.Kind == EventSubscriptionScope.Query)
            AppendTenantRules.ValidateQuery(filter.Query!, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);
        _listener.AddUser();
        var handle = new PostgresSubscriptionHandle(
            subscriberId,
            filter,
            _options.SubscriptionChannelCapacity,
            fromSequence,
            cancellationToken,
            candidate =>
            {
                _subscriptions.TryRemove(candidate, out _);
                _listener.RemoveUser();
            });
        if (!_subscriptions.TryAdd(handle, 0))
        {
            _listener.RemoveUser();
            throw new InvalidOperationException("Failed to register subscription handle.");
        }

        _ = Task.Run(() => RunSubscriptionAsync(handle), CancellationToken.None);
        return handle;
    }

    private async Task RunSubscriptionAsync(PostgresSubscriptionHandle handle)
    {
        var cancellation = handle.CancellationToken;
        long lastDelivered = handle.FromSequence - 1;
        var batch = _options.SubscriptionBatchSize;
        var query = handle.Filter.Kind == EventSubscriptionScope.Query
            ? handle.Filter.Query ?? Query.ForAllTenants()
            : Query.ForAllTenants();
        var matchFilter = _options.Tenancy == Tenancy.Single
            && handle.Filter.Kind == EventSubscriptionScope.Query
            && handle.Filter.Query?.TenantId is not null
            ? EventSubscriptionFilter.ForQuery(StripTenantForSingle(handle.Filter.Query))
            : handle.Filter;

        try
        {
            await _listener.Ready.WaitAsync(cancellation).ConfigureAwait(false);
            var hadSuccessfulRead = false;
            var lossAttempts = 0;

            while (!cancellation.IsCancellationRequested && !handle.IsDisposed)
            {
                try
                {
                    var ticket = _newEvents.TakeTicket();
                    var delivered = 0;
                    var visible = await ReadVisibleHeadAsync(cancellation).ConfigureAwait(false);
                    var head = visible.Head;
                    var page = await ReadQueryCoreAsync(query, lastDelivered + 1, batch, head, toCommitTimestamp: null, cancellation).ConfigureAwait(false);
                    if (lossAttempts > 0)
                    {
                        if (_logger is not null)
                            PostgresEventStoreLog.SubscriptionConnectionRestored(_logger, handle.SubscriberId);
                        lossAttempts = 0;
                    }

                    hadSuccessfulRead = true;
                    foreach (var frame in page.Events)
                    {
                        if (cancellation.IsCancellationRequested || handle.IsDisposed)
                            break;
                        if (frame.SequencePosition <= lastDelivered)
                            continue;
                        if (matchFilter.Matches(frame))
                        {
                            await handle.WriteAsync(frame, cancellation).ConfigureAwait(false);
                            delivered++;
                        }

                        lastDelivered = frame.SequencePosition;
                        if (delivered >= batch)
                            break;
                    }

                    // An absent name matches nothing. Keep the events that were
                    // returned, and do not move the cursor to the head.
                    if (!page.TypesResolved)
                    {
                        if (page.Events.Count < batch)
                            await WaitPollAsync(ticket, IdleWait(visible), cancellation).ConfigureAwait(false);
                        continue;
                    }

                    if (page.Events.Count < batch && head > lastDelivered)
                        lastDelivered = head;
                    if (delivered > 0 || page.Events.Count >= batch)
                        continue;
                    await WaitPollAsync(ticket, IdleWait(visible), cancellation).ConfigureAwait(false);
                }
                catch (Exception ex) when (IsRetryableReadFailure(ex, hadSuccessfulRead) && !cancellation.IsCancellationRequested)
                {
                    lossAttempts++;
                    if (lossAttempts == 1 && _logger is not null)
                        PostgresEventStoreLog.SubscriptionConnectionLost(_logger, ex, handle.SubscriberId);
                    if (lossAttempts > MaxConnectionLossAttempts)
                        throw;

                    var delay = PostgresNotificationListener.BackoffDelay(lossAttempts - 1);
                    try
                    {
                        await Task.Delay(delay, cancellation).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
                    {
                        break;
                    }
                }
            }
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
        {
        }
        catch (ChannelClosedException)
        {
        }
        catch (Exception ex)
        {
            if (_logger is not null)
                PostgresEventStoreLog.SubscriptionFailed(_logger, ex, handle.SubscriberId);
            handle.Fault(new EventSubscriptionFailedException(handle.SubscriberId, ex));
        }
        finally
        {
            await handle.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static Query StripTenantForSingle(Query query)
        => query.Items.Count == 0 ? Query.All() : Query.FromItems(query.Items);

    private const int MaxConnectionLossAttempts = 8;

    private TimeSpan CurrentPoll() =>
        _listener.Mode == PostgresListenMode.Listening
            ? _options.BackupPollInterval
            : _options.PollOnlyInterval;

    private TimeSpan IdleWait(PostgresReadHorizon.HorizonRead visible) =>
        SubscriptionWake.IdleWait(
            CurrentPoll(),
            visible.Head,
            Math.Max(_newEvents.Position, visible.Committed),
            visible.Held);

    internal static bool IsRetryableReadFailure(Exception exception, bool hadSuccessfulRead)
    {
        if (IsConfigurationFailure(exception))
            return false;
        if (IsConnectionLoss(exception) || IsRefusedOrTimeout(exception))
            return true;

        // HostUnreachable is also what a bad address looks like before any read has worked.
        // After a read has worked, the same code means the route dropped, so try again.
        return hadSuccessfulRead && IsHostUnreachable(exception);
    }

    private static bool IsConfigurationFailure(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is AuthenticationException)
                return true;
            if (current is PostgresException postgres
                && postgres.SqlState is "28P01" or "28000" or "3D000")
                return true;
            if (current is SocketException socket
                && socket.SocketErrorCode is SocketError.HostNotFound
                    or SocketError.NoData
                    or SocketError.AddressNotAvailable)
                return true;

            // Npgsql has no exception type or SqlState for a full connection pool.
            if (current is NpgsqlException
                && current.Message.Contains("connection pool has been exhausted", StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    private static bool IsHostUnreachable(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is SocketException socket && socket.SocketErrorCode == SocketError.HostUnreachable)
                return true;
        }

        return false;
    }

    private static bool IsConnectionLoss(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is PostgresException postgres
                && postgres.SqlState is "57P01" or "57P02" or "57P03" or "08003" or "08006")
                return true;
            if (current is SocketException socket
                && socket.SocketErrorCode is SocketError.ConnectionReset
                    or SocketError.ConnectionAborted
                    or SocketError.Shutdown
                    or SocketError.NetworkDown
                    or SocketError.NetworkReset)
                return true;
            // A dropped socket sometimes arrives as a plain IOException with no socket error code.
            // A restart can also close the socket while the connection is still opening.
            if (current is EndOfStreamException)
                return true;
            if (current is IOException && current is not SocketException
                && (current.Message.Contains("forcibly closed", StringComparison.OrdinalIgnoreCase)
                    || current.Message.Contains("broken pipe", StringComparison.OrdinalIgnoreCase)
                    || current.Message.Contains("transport connection", StringComparison.OrdinalIgnoreCase)))
                return true;
        }

        return false;
    }

    private static bool IsRefusedOrTimeout(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is TimeoutException)
                return true;
            // TryAgain is a temporary name lookup failure, so it is tried again from the first read.
            if (current is SocketException socket
                && socket.SocketErrorCode is SocketError.ConnectionRefused
                    or SocketError.TimedOut
                    or SocketError.TryAgain)
                return true;
        }

        return false;
    }

    private async Task WaitPollAsync(NewEventsTicket ticket, TimeSpan poll, CancellationToken cancellationToken)
    {
        try
        {
            await _newEvents.WaitAsync(ticket, poll, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
    }

    private async Task<IReadOnlyList<RecordedEvent>> ReadStreamCoreAsync(
        NpgsqlConnection connection,
        string streamId,
        long fromVersion,
        long? toVersion,
        DateTime? toCommitTimestamp,
        CancellationToken cancellationToken)
    {
        var tenant = TenantKey.ForStream(streamId, _options.Tenancy, _options.SingleTenantId);
        var tenantKey = _tenants.FindKey(tenant);
        if (tenantKey is null)
        {
            await ReloadTenantCacheAsync(cancellationToken).ConfigureAwait(false);
            tenantKey = _tenants.FindKey(tenant);
        }
        if (tenantKey is null)
            return [];
        // Each position range has its own stream index, so this reads one small
        // index per range. Bounding the read by the stream's positions from the
        // streams row cost more than it saved while the number of ranges is small.
        var isDcb = StreamId.Parse(streamId).IsDcb;
        var sql = $"""
            SELECT {PostgresQuerySql.EventColumns}
            FROM {PostgresQuerySql.EventsJoin(_names)}
            WHERE e.version >= @from
              AND (
                  (@is_dcb AND e.stream_key = {PostgresSchema.DcbStreamKey} AND e.tenant_key = @tenant)
                  OR (NOT @is_dcb AND s.tenant_key = @tenant AND s.stream_id = @stream)
              )
            """;
        if (toVersion.HasValue)
            sql += " AND e.version <= @to";
        if (toCommitTimestamp.HasValue)
            sql += " AND e.recorded_at <= @ts";
        sql += " ORDER BY e.version";

        var command = new NpgsqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new NpgsqlParameter("tenant", NpgsqlDbType.Integer) { Value = tenantKey.Value });
        command.Parameters.Add(new NpgsqlParameter("is_dcb", NpgsqlDbType.Boolean) { Value = isDcb });
        command.Parameters.Add(new NpgsqlParameter("stream", streamId));
        command.Parameters.Add(new NpgsqlParameter("from", fromVersion));
        if (toVersion.HasValue)
            command.Parameters.Add(new NpgsqlParameter("to", toVersion.Value));
        if (toCommitTimestamp.HasValue)
            command.Parameters.Add(new NpgsqlParameter("ts", NpgsqlDbType.TimestampTz) { Value = toCommitTimestamp.Value });
        await PrepareReadCommandAsync(command, cancellationToken).ConfigureAwait(false);
        var (rows, _) = await ReadRowsAsync(command, guardOrdinal: null, cancellationToken).ConfigureAwait(false);
        return await MaterializeAsync(rows, cancellationToken).ConfigureAwait(false);
    }

    private readonly record struct QueryRead(IReadOnlyList<RecordedEvent> Events, bool TypesResolved);

    private async Task<QueryRead> ReadQueryCoreAsync(
        Query query,
        long? fromSequencePosition,
        int? limit,
        long? toSequencePosition,
        DateTime? toCommitTimestamp,
        CancellationToken cancellationToken)
    {
        var tenantId = AppendTenantRules.ValidateQuery(query, _options.Tenancy, _options.SingleTenantId, _options.ValidateNames);
        var tenantKey = await TryResolveQueryTenantKeyAsync(tenantId, cancellationToken).ConfigureAwait(false);
        if (tenantId is not null && tenantKey is null)
            return new QueryRead([], TypesResolved: true);
        var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        // The limit comes first. A name stored after it is not part of this read,
        // so a later event cannot hide an earlier one whose name was not loaded yet.
        var head = (await _horizon.ResolveAsync(connection, cancellationToken).ConfigureAwait(false)).Head;
        var to = Cap(toSequencePosition, head);
        var typesResolved = await EnsureQueryTypesResolvedAsync(query, cancellationToken).ConfigureAwait(false);
        for (var attempt = 0; ; attempt++)
        {
            var tagIds = await ResolveQueryTagIdsAsync(connection, query, tenantKey, refresh: attempt > 0, cancellationToken).ConfigureAwait(false);
            var built = PostgresQuerySql.Build(
                _names, query, _eventTypes.FindId, tagIds.Find, tenantKey, fromSequencePosition, to, toCommitTimestamp, limit, PostgresQuerySql.Mode.Events, tagIds.Guard);
            if (built.ShortCircuited)
                return new QueryRead([], typesResolved);

            var command = new NpgsqlCommand(built.Sql, connection);
            await using var commandDisposal = command.ConfigureAwait(false);
            foreach (var parameter in built.Parameters)
                command.Parameters.Add(parameter);
            await PrepareReadCommandAsync(command, cancellationToken).ConfigureAwait(false);
            var (rows, registryRows) = await ReadRowsAsync(command, built.GuardOrdinal, cancellationToken).ConfigureAwait(false);
            if (tagIds.Guard is { } guard && attempt < MaxTagGuardAttempts - 1)
            {
                // An empty page carries no count, so count in a second statement. Texts only
                // gain registry rows, so a later count that matches also matched the read.
                registryRows ??= await CountTagRegistryRowsAsync(connection, guard.Tags, cancellationToken).ConfigureAwait(false);
                if (registryRows != guard.Expected)
                    continue;
            }

            return new QueryRead(await MaterializeAsync(rows, cancellationToken).ConfigureAwait(false), typesResolved);
        }
    }

    private async Task<long> CountTagRegistryRowsAsync(NpgsqlConnection connection, string[] tags, CancellationToken cancellationToken)
    {
        var command = new NpgsqlCommand(PostgresQuerySql.TagGuardCount(_names), connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new NpgsqlParameter("guard_tags", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = tags });
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return Convert.ToInt64(result, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Prepares a stream or tag read so later calls on a pooled connection
    /// reuse the plan. Skipped when <c>_prepareReadCommands</c> is false:
    /// the app connection looks like a transaction pooler, or
    /// <see cref="PostgresEventStoreOptions.PrepareReadCommands"/> is false.
    /// </summary>
    private async Task PrepareReadCommandAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        if (!_prepareReadCommands)
            return;
        await command.PrepareAsync(cancellationToken).ConfigureAwait(false);
    }

    private static long? Cap(long? requested, long head)
        => requested is null ? head : Math.Min(requested.Value, head);

    /// <summary>
    /// Reads event rows. When <paramref name="guardOrdinal"/> is set, also returns that
    /// column of the first row: the registry row count of a read across tenants.
    /// </summary>
    private async Task<(List<EventRow> Rows, long? RegistryRows)> ReadRowsAsync(NpgsqlCommand command, int? guardOrdinal, CancellationToken cancellationToken)
    {
        var rows = new List<EventRow>();
        long? registryRows = null;
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var tags = reader.IsDBNull(7) ? [] : reader.GetFieldValue<string[]>(7);
            var payload = reader.IsDBNull(4) ? [] : reader.GetFieldValue<byte[]>(4);
            var metadata = reader.IsDBNull(8) ? [] : reader.GetFieldValue<byte[]>(8);
            var streamId = reader.IsDBNull(0) ? "" : reader.GetString(0);
            rows.Add(new EventRow(
                streamId,
                reader.GetInt64(1),
                reader.GetInt64(2),
                reader.GetInt32(3),
                payload,
                reader.GetInt32(5),
                (byte)reader.GetInt16(6),
                tags,
                metadata,
                reader.GetFieldValue<DateTime>(9),
                reader.GetInt32(10)));
            if (guardOrdinal is { } ordinal && registryRows is null)
                registryRows = reader.GetInt64(ordinal);
        }

        return (rows, registryRows);
    }

    private async Task<IReadOnlyList<RecordedEvent>> MaterializeAsync(IReadOnlyList<EventRow> rows, CancellationToken cancellationToken)
    {
        if (rows.Count == 0)
            return [];

        var missing = rows.Select(row => row.EventTypeId).Distinct().Any(id => !_eventTypes.TryGetToken(id, out _));
        if (missing)
            await ReloadEventTypeCacheAsync(cancellationToken).ConfigureAwait(false);

        if (rows.Any(row => row.StreamId.Length == 0 && !_tenants.TryGetId(row.TenantKey, out _)))
            await ReloadTenantCacheAsync(cancellationToken).ConfigureAwait(false);

        var frames = new List<RecordedEvent>(rows.Count);
        foreach (var row in rows)
        {
            if (!_eventTypes.TryGetToken(row.EventTypeId, out var token))
            {
                throw new InvalidOperationException(
                    $"Event type id {row.EventTypeId} is not in {_names.Types}. Drop and recreate the schema.");
            }

            var timestamp = row.RecordedAt.Kind == DateTimeKind.Unspecified
                ? DateTime.SpecifyKind(row.RecordedAt, DateTimeKind.Utc)
                : row.RecordedAt.ToUniversalTime();
            var streamText = row.StreamId.Length == 0 ? DcbStreamId(row.TenantKey) : row.StreamId;
            frames.Add(new RecordedEvent(
                token,
                row.Payload,
                StreamId.Parse(streamText),
                row.Version,
                row.SequencePosition,
                timestamp,
                row.Metadata,
                row.SchemaVersion,
                row.CodecId,
                row.Tags.Select(Tag.Parse).ToArray()));
        }

        return frames;
    }

    private string StreamTagsArraySql()
        => $"(SELECT coalesce(array_agg(g.tag::text ORDER BY g.tag), ARRAY[]::text[]) FROM {_names.StreamTags} AS t JOIN {_names.TagRegistry} AS g ON g.tag_id = t.tag_id WHERE t.stream_key = s.stream_key)";

    private string StreamSelectList()
        => $"s.stream_id, s.aggregate_type, s.aggregate_id, s.current_version, s.last_global_position, s.created_at, s.last_event_at, s.event_count, {StreamTagsArraySql()}, s.status";

    /// <summary>
    /// Lists active streams whose latest event is after the given position,
    /// using the events table. There is no last-position index on streams.
    /// An older position can scan more of the log.
    /// </summary>
    private async Task<IReadOnlyList<StreamMetadata>> QueryStreamsUpdatedAfterAsync(
        long afterPosition,
        int? limit,
        CancellationToken cancellationToken)
    {
        var limitSql = limit is > 0 ? " LIMIT @lim" : "";
        var sql = $"""
            SELECT {StreamSelectList()}
            FROM (
                SELECT e.stream_key, max(e.global_position) AS last_seen
                FROM {_names.Events} e
                WHERE e.global_position > @after AND e.stream_key <> {PostgresSchema.DcbStreamKey}
                GROUP BY e.stream_key
            ) u
            JOIN {_names.Streams} AS s ON s.stream_key = u.stream_key
            WHERE s.status = 'Active'
            ORDER BY u.last_seen
            {limitSql}
            """;
        var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var command = new NpgsqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new NpgsqlParameter("after", afterPosition));
        if (limit is > 0)
            command.Parameters.Add(new NpgsqlParameter("lim", limit.Value));
        var list = new List<StreamMetadata>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            list.Add(ReadStream(reader));
        return list;
    }

    private async Task<IReadOnlyList<StreamMetadata>> QueryStreamsAsync(
        string predicate,
        Action<NpgsqlCommand> bind,
        bool one,
        CancellationToken cancellationToken,
        string? order = null)
    {
        var sql = $"""
            SELECT {StreamSelectList()}
            FROM {_names.Streams} AS s
            WHERE {predicate}
            {order ?? "ORDER BY s.stream_id"}
            """;
        if (one)
            sql += " LIMIT 1";
        var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var command = new NpgsqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        bind(command);
        var list = new List<StreamMetadata>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            list.Add(ReadStream(reader));
        return list;
    }

    private static StreamMetadata ReadStream(NpgsqlDataReader reader)
    {
        var streamId = reader.GetString(0);
        var tags = reader.IsDBNull(8) ? [] : reader.GetFieldValue<string[]>(8);
        return new StreamMetadata
        {
            StreamId = StreamId.Parse(streamId),
            TenantId = StreamIdText.TenantId(streamId),
            AggregateType = reader.GetString(1),
            AggregateId = reader.IsDBNull(2) ? null : reader.GetGuid(2),
            CurrentVersion = reader.GetInt64(3),
            LastSequencePosition = reader.GetInt64(4),
            CreatedAt = AsUtc(reader.GetFieldValue<DateTime>(5)),
            LastEventAt = AsUtc(reader.GetFieldValue<DateTime>(6)),
            EventCount = reader.GetInt64(7),
            Tags = tags.Select(Tag.Parse).ToArray(),
            Status = Enum.Parse<StreamStatus>(reader.GetString(9))
        };
    }

    private static DateTime AsUtc(DateTime value)
        => value.Kind == DateTimeKind.Utc ? value : DateTime.SpecifyKind(value, DateTimeKind.Utc);

    /// <inheritdoc />
    public async Task<StreamPage> ListStreamsAsync(
        StreamListFilter? filter = null,
        string? pageToken = null,
        int pageSize = StreamPage.DefaultPageSize,
        CancellationToken cancellationToken = default)
    {
        StreamPageToken.CheckPageSize(pageSize);
        var after = StreamPageToken.ReadAfter(pageToken, filter);
        var prefix = StreamPageToken.Normalize(filter?.Prefix);
        var tag = StreamPageToken.Normalize(filter?.Tag?.ToString());
        var aggregateType = StreamPageToken.Normalize(filter?.AggregateType);
        int? tenantKey = null;
        if (prefix is not null)
        {
            var tenant = TenantKey.ForPrefix(prefix, _options.Tenancy, _options.SingleTenantId);
            if (tenant is not null)
            {
                tenantKey = await ResolveTenantKeyAsync(tenant, cancellationToken).ConfigureAwait(false);
                if (tenantKey is null)
                    return StreamPageToken.ToPage([], pageSize, filter);
            }
        }

        var sql = new StringBuilder();
        var parameters = new List<NpgsqlParameter>
        {
            new("take", pageSize + 1)
        };
        sql.Append("SELECT ").Append(StreamSelectList());

        if (tag is not null)
        {
            // Every tenant's id for the tag text, then its streams, in stream id order.
            sql.Append(" FROM ").Append(_names.TagRegistry).Append(" AS g JOIN ").Append(_names.StreamTags)
                .Append(" AS t ON t.tag_id = g.tag_id JOIN ").Append(_names.Streams)
                .Append(" AS s ON s.stream_key = t.stream_key AND s.status = 'Active'");
            sql.Append(" WHERE g.tag = @tag");
            parameters.Add(new NpgsqlParameter("tag", tag));
            if (prefix is not null)
            {
                sql.Append(" AND s.stream_id LIKE @prefix ESCAPE '\\'");
                parameters.Add(new NpgsqlParameter("prefix", LikePrefix(prefix)));
            }

            if (aggregateType is not null)
            {
                sql.Append(" AND s.aggregate_type = @type");
                parameters.Add(new NpgsqlParameter("type", aggregateType));
            }

            if (tenantKey is not null)
            {
                sql.Append(" AND g.tenant_key = @tenant AND s.tenant_key = @tenant");
                parameters.Add(new NpgsqlParameter("tenant", NpgsqlDbType.Integer) { Value = tenantKey.Value });
            }

            if (after is not null)
            {
                sql.Append(" AND s.stream_id > @after");
                parameters.Add(new NpgsqlParameter("after", after));
            }

            sql.Append(" ORDER BY s.stream_id LIMIT @take");
        }
        else
        {
            sql.Append($" FROM {_names.Streams} AS s WHERE s.status = 'Active'");
            if (tenantKey is not null)
            {
                sql.Append(" AND s.tenant_key = @tenant");
                parameters.Add(new NpgsqlParameter("tenant", NpgsqlDbType.Integer) { Value = tenantKey.Value });
            }

            if (after is not null)
            {
                sql.Append(" AND s.stream_id > @after");
                parameters.Add(new NpgsqlParameter("after", after));
            }

            if (prefix is not null)
            {
                sql.Append(" AND s.stream_id LIKE @prefix ESCAPE '\\'");
                parameters.Add(new NpgsqlParameter("prefix", LikePrefix(prefix)));
            }

            if (aggregateType is not null)
            {
                sql.Append(" AND s.aggregate_type = @type");
                parameters.Add(new NpgsqlParameter("type", aggregateType));
            }

            sql.Append(" ORDER BY s.stream_id LIMIT @take");
        }

        var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var command = new NpgsqlCommand(sql.ToString(), connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        foreach (var parameter in parameters)
            command.Parameters.Add(parameter);

        var rows = new List<StreamMetadata>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            rows.Add(ReadStream(reader));

        return StreamPageToken.ToPage(rows, pageSize, filter);
    }

    private async Task<(string Where, List<NpgsqlParameter> Parameters)> ActivePrefixAsync(string? prefix, CancellationToken cancellationToken)
    {
        var (where, parameters) = await PrefixAsync(prefix, cancellationToken).ConfigureAwait(false);
        if (where.Length == 0)
            return ("WHERE s.status = 'Active'", parameters);
        return (where + " AND s.status = 'Active'", parameters);
    }

    /// <summary>
    /// Builds the prefix filter. A tenant this process has not seen yet is
    /// looked up in the tenants table before the filter matches nothing.
    /// </summary>
    private async Task<(string Where, List<NpgsqlParameter> Parameters)> PrefixAsync(string? prefix, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(prefix))
            return ("", []);

        var parameters = new List<NpgsqlParameter>
        {
            new("prefix", LikePrefix(prefix))
        };
        var where = "WHERE s.stream_id LIKE @prefix ESCAPE '\\'";
        var tenant = TenantKey.ForPrefix(prefix, _options.Tenancy, _options.SingleTenantId);
        if (tenant is not null)
        {
            var tenantKey = await ResolveTenantKeyAsync(tenant, cancellationToken).ConfigureAwait(false);
            if (tenantKey is null)
                where += " AND FALSE";
            else
            {
                where += " AND s.tenant_key = @tenant";
                parameters.Add(new NpgsqlParameter("tenant", NpgsqlDbType.Integer) { Value = tenantKey.Value });
            }
        }

        return (where, parameters);
    }

    private static string LikePrefix(string prefix)
    {
        var escaped = prefix
            .Replace("\\", "\\\\", StringComparison.Ordinal)
            .Replace("%", "\\%", StringComparison.Ordinal)
            .Replace("_", "\\_", StringComparison.Ordinal);
        return escaped + "%";
    }

    private readonly record struct EventRow(
        string StreamId,
        long Version,
        long SequencePosition,
        int EventTypeId,
        byte[] Payload,
        int SchemaVersion,
        byte CodecId,
        string[] Tags,
        byte[] Metadata,
        DateTime RecordedAt,
        int TenantKey);

    /// <summary>
    /// Tag ids for a read. A tenant read uses one cached id per tag and looks up only the
    /// tags it has not seen. A read across tenants uses every tenant's ids for each text,
    /// cached by text, and carries a guard: the number of registry rows those ids came
    /// from, which the read compares in the same statement. With
    /// <paramref name="refresh"/> every text of a read across tenants is looked up again.
    /// </summary>
    private async Task<QueryTagIds> ResolveQueryTagIdsAsync(
        NpgsqlConnection connection,
        Query query,
        int? tenantKey,
        bool refresh,
        CancellationToken cancellationToken)
    {
        var wanted = new HashSet<string>(StringComparer.Ordinal);
        foreach (var item in query.Items)
        {
            if (item.Tags is not { Count: > 0 } tags)
                continue;
            foreach (var tag in tags)
                wanted.Add(tag.ToString());
        }

        var found = new Dictionary<string, IReadOnlyList<PostgresTagIntersect.TagIdEntry>>(StringComparer.Ordinal);
        if (wanted.Count == 0)
            return new QueryTagIds(found, null);

        var missing = new List<string>();
        if (tenantKey is { } key)
        {
            foreach (var tag in wanted)
            {
                if (_tagIds.FindId(key, tag) is { } id)
                    found[tag] = [new(key, id)];
                else
                    missing.Add(tag);
            }

            if (missing.Count == 0)
                return new QueryTagIds(found, null);
        }
        else
        {
            foreach (var tag in wanted)
            {
                if (!refresh && _tagTextIds.Find(tag) is { } cached)
                    found[tag] = cached;
                else
                    missing.Add(tag);
            }
        }

        if (missing.Count > 0)
        {
            var sql = tenantKey is null
                ? $"SELECT g.tag, g.tag_id, g.tenant_key FROM {_names.TagRegistry} AS g WHERE g.tag = ANY(@tags)"
                : $"SELECT g.tag, g.tag_id, g.tenant_key FROM {_names.TagRegistry} AS g WHERE g.tag = ANY(@tags) AND g.tenant_key = @tenant";
            var command = new NpgsqlCommand(sql, connection);
            await using var commandDisposal = command.ConfigureAwait(false);
            command.Parameters.Add(new NpgsqlParameter("tags", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = missing.ToArray() });
            if (tenantKey is { } tenant)
                command.Parameters.Add(new NpgsqlParameter("tenant", NpgsqlDbType.Integer) { Value = tenant });
            var looked = new Dictionary<string, List<PostgresTagIntersect.TagIdEntry>>(StringComparer.Ordinal);
            var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await using (reader.ConfigureAwait(false))
            {
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    var tag = reader.GetString(0);
                    var id = reader.GetInt64(1);
                    var owner = reader.GetInt32(2);
                    _tagIds.Add(owner, tag, id);
                    if (!looked.TryGetValue(tag, out var ids))
                        looked[tag] = ids = [];
                    ids.Add(new(owner, id));
                }
            }

            foreach (var (tag, ids) in looked)
            {
                found[tag] = ids;
                if (tenantKey is null)
                    _tagTextIds.Set(tag, ids);
            }
        }

        if (tenantKey is not null)
            return new QueryTagIds(found, null);

        // Every text of the read is counted, including texts with no id yet, so a text
        // another tenant registers before the read statement is seen.
        var guardTags = wanted.ToArray();
        long expected = 0;
        foreach (var tag in guardTags)
            expected += found.TryGetValue(tag, out var ids) ? ids.Count : 0;
        return new QueryTagIds(found, new PostgresQuerySql.TagGuard(guardTags, expected));
    }

    /// <summary>
    /// Tag ids resolved for one read. A tag with no entry has no id. <see cref="Guard"/>
    /// is set on a read across tenants.
    /// </summary>
    private sealed class QueryTagIds(Dictionary<string, IReadOnlyList<PostgresTagIntersect.TagIdEntry>> ids, PostgresQuerySql.TagGuard? guard)
    {
        public PostgresQuerySql.TagGuard? Guard => guard;

        public IReadOnlyList<PostgresTagIntersect.TagIdEntry> Find(string tag)
            => ids.TryGetValue(tag, out var found) ? found : [];
    }

    private async Task<int?> TryResolveQueryTenantKeyAsync(string? tenantId, CancellationToken cancellationToken)
    {
        if (tenantId is null)
            return null;
        return await ResolveTenantKeyAsync(tenantId, cancellationToken).ConfigureAwait(false);
    }
}
