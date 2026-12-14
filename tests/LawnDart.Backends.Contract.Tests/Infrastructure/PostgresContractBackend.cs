using System.Collections.Concurrent;
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventSourcing.Postgres.Outbox;
using LawnDart.EventSourcing.Postgres.Snapshots;
using LawnDart.Messaging;
using LawnDart.Messaging.Postgres;
using LawnDart.Outbox;
using LawnDart.Projections.Lightweight.Postgres;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace LawnDart.Backends.Contract.Tests;

public sealed class PostgresContractBackend : IFullContractBackend
{
    private readonly string _connectionString;
    private readonly string? _migrationConnectionString;
    private readonly bool _pollOnly;
    private readonly ConcurrentDictionary<string, Task> _ready = new();

    public PostgresContractBackend(
        string connectionString,
        string? migrationConnectionString = null,
        bool pollOnly = false)
    {
        _connectionString = connectionString;
        _migrationConnectionString = migrationConnectionString;
        _pollOnly = pollOnly;
        Capabilities = new ContractCapabilities
        {
            CanTurnOffNewEventsSignal = true,
            StreamIdsCaseInsensitive = false,
            StreamIdPrefixCaseInsensitive = false,
            AppendWritesOutboxRows = true,
            SecondInstanceSeesCommittedEvents = true,
            ParallelAppendCanConflict = true,
            DuplicateStreamVersionIncludesDatabaseError = false,
            CanPauseBeforeCommit = true,
            AppendLocksPerTag = true,
            CanDropCommitReply = true,
            CanFailCommit = true,
            CanFailAppendReadBack = true,
            CanKillConnection = true,
            HasReadHorizon = true,
            UnknownEventNameMarksQueryUnresolved = true,
            PreservesExactJsonText = false,
            RunsLiveSubscriptionTests = true,
            CanBreakLiveReads = true,
            CommittedAppendMayEchoSignal = !pollOnly,
            HasOutboxStore = true,
            InboxMarksSurviveASecondInstance = true,
            ExposesStoredInboxKey = true,
            CanPurgeExpiredInboxRows = true,
            HasSnapshotStore = true,
            StoresDcbSnapshotLoadTags = true,
            CanCorruptDcbSnapshot = true,
            HasInboxStore = true,
            HasProjectionStores = true,
            PreservesExactViewJson = false,
            HasStreamTagTable = true
        };
    }

    public string Name => "Postgres";

    /// <summary>
    /// Events range size for every store this backend opens. <c>LAWNDART_TEST_PG_PARTITION_SIZE</c>
    /// sets a small size so the whole suite crosses ranges; the default is the store default.
    /// </summary>
    internal static long TestPartitionSize { get; } =
        long.TryParse(Environment.GetEnvironmentVariable("LAWNDART_TEST_PG_PARTITION_SIZE"), out var size) && size > 0
            ? size
            : PostgresEventStoreOptions.DefaultPartitionSize;

    public ContractCapabilities Capabilities { get; }

    public Task<ContractEventStore> OpenEventStoreAsync(
        ContractStoreOptions options,
        CancellationToken cancellationToken = default)
        => OpenEventStoreAsync(options, configure: null, cancellationToken);

    /// <summary>Opens a store with Postgres options changed by <paramref name="configure"/>.</summary>
    public async Task<ContractEventStore> OpenEventStoreAsync(
        ContractStoreOptions options,
        Action<PostgresEventStoreOptions>? configure,
        CancellationToken cancellationToken = default)
    {
        var published = options.EnableOutbox ? ContractOutboxMaps.For(options) : null;
        var logger = new ListLogger<PostgresEventStore>();
        var storeOptions = new PostgresEventStoreOptions
        {
            ConnectionString = _connectionString,
            MigrationConnectionString = _migrationConnectionString,
            SchemaName = options.SchemaName,
            ContextName = options.SchemaName,
            Tenancy = options.Tenancy,
            SingleTenantId = options.SingleTenantId,
            ValidateNames = options.ValidateNames,
            EnableOutbox = options.EnableOutbox,
            BackupPollInterval = options.SubscriptionPollInterval
                ?? (_pollOnly ? TimeSpan.FromMilliseconds(50) : TimeSpan.FromSeconds(30)),
            PollOnlyInterval = options.SubscriptionPollInterval ?? TimeSpan.FromMilliseconds(50),
            SubscriptionBatchSize = options.SubscriptionBatchSize ?? 500,
            SubscriptionChannelCapacity = options.SubscriptionChannelCapacity ?? 10_000,
            PartitionSize = TestPartitionSize,
            AllowTinyPartitionsForTests = true
        };
        if (options.ReadHorizonGracePeriod is { } grace)
            storeOptions.ReadHorizonGracePeriod = grace;
        if (options.OutboxClaimLease is { } lease)
            storeOptions.OutboxClaimLease = lease;
        configure?.Invoke(storeOptions);

        var store = new PostgresEventStore(
            _connectionString,
            serializer: null,
            storeOptions,
            logger,
            options.CreateSession(),
            published);
        store.PublishNewEventsSignal = options.PublishNewEventsSignal;
        store.ForcePollOnly = _pollOnly;
        await _ready.GetOrAdd(
            _connectionString + "|" + options.SchemaName,
            _ => store.InitializeSchemaAsync(cancellationToken)).ConfigureAwait(false);

        return new ContractEventStore
        {
            SchemaName = options.SchemaName,
            Store = store,
            Log = store,
            Subscriptions = store,
            Signals = store,
            SignalCounters = new NewEventsSignalCounters(store.NewEvents),
            Hooks = new PostgresContractHooks(store, _connectionString, _migrationConnectionString ?? _connectionString),
            ReadStoredEventIdsAsync = ct => ReadStoredEventIdsAsync(store, ct),
            Outbox = CreateOutbox(options.SchemaName, options.OutboxClaimLease, options.OutboxSentRetention),
            ReadLogEntries = () => logger.Entries,
            SetPublishNewEventsSignal = value => store.PublishNewEventsSignal = value,
            MarkStreamArchivedAsync = (streamId, ct) => MarkArchivedAsync(store, streamId, ct)
        };
    }

    private static async Task<IReadOnlyList<Guid>> ReadStoredEventIdsAsync(
        PostgresEventStore store,
        CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(store.ConnectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(
            $"SELECT event_id FROM {store.QualifiedEventsTable} ORDER BY global_position",
            connection);
        var ids = new List<Guid>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            ids.Add(reader.GetGuid(0));
        return ids;
    }

    private static async Task MarkArchivedAsync(
        PostgresEventStore store,
        string streamId,
        CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(store.ConnectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(
            $"UPDATE {store.QualifiedStreamsTable} SET status = 'Archived' WHERE stream_id = @stream",
            connection);
        command.Parameters.AddWithValue("stream", streamId.ToString());
        Assert.Equal(1, await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false));
    }

    public async Task<IOutboxWriter> OpenOutboxAsync(ContractStoreOptions options, CancellationToken cancellationToken = default)
    {
        var writer = CreateOutbox(options.SchemaName, options.OutboxClaimLease, options.OutboxSentRetention);
        await _ready.GetOrAdd(
            _connectionString + "|outbox|" + options.SchemaName,
            _ => writer.InitializeSchemaAsync(cancellationToken)).ConfigureAwait(false);
        return writer;
    }

    public async Task<ContractInbox> OpenInboxAsync(ContractStoreOptions options, CancellationToken cancellationToken = default)
    {
        var messaging = new MessagingOptions
        {
            InboxClaimLease = options.InboxClaimLease ?? TimeSpan.FromSeconds(30),
            InboxDeduplicationWindow = options.InboxDeduplicationWindow ?? TimeSpan.FromHours(24)
        };
        var store = CreateInbox(options.SchemaName, messaging);
        await store.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
        var table = store.QualifiedTableName;
        return new ContractInbox
        {
            Store = store,
            PurgeExpiredAsync = store.PurgeExpiredAsync,
            CountRowsAsync = ct => CountRowsAsync(table, ct),
            ReadSingleKeyAsync = ct => ReadSingleKeyAsync(table, ct),
            OpenSecondInstanceAsync = async ct =>
            {
                var second = CreateInbox(options.SchemaName, messaging);
                await second.InitializeSchemaAsync(ct).ConfigureAwait(false);
                return second;
            }
        };
    }

    public async Task<ContractSnapshots> OpenSnapshotsAsync(
        ContractStoreOptions options,
        CancellationToken cancellationToken = default)
    {
        var opened = await OpenEventStoreAsync(options, cancellationToken).ConfigureAwait(false);
        var snapshotOptions = new PostgresEventStoreOptions
        {
            ConnectionString = _connectionString,
            MigrationConnectionString = _migrationConnectionString ?? _connectionString,
            SchemaName = options.SchemaName,
            Tenancy = options.Tenancy,
            SingleTenantId = options.SingleTenantId,
            ValidateNames = options.ValidateNames
        };
        var snapshots = new PostgresSnapshotStore(snapshotOptions);
        await snapshots.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
        return new ContractSnapshots
        {
            Store = opened.Store,
            Snapshots = snapshots,
            DcbSnapshots = snapshots,
            CorruptDcbSnapshotAsync = (id, ct) => CorruptSnapshotAsync(snapshots.QualifiedDcbTable, id, ct),
            ReadDcbLoadTagsAsync = (id, ct) => snapshots.LoadDcbSnapshotTagsAsync(id, ct)
        };
    }

    public async Task<ContractProjectionStores> OpenProjectionStoresAsync(
        ContractStoreOptions options,
        CancellationToken cancellationToken = default)
    {
        var storeOptions = new PostgresProjectionStoreOptions
        {
            ConnectionString = _connectionString,
            MigrationConnectionString = _migrationConnectionString ?? _connectionString,
            SchemaName = options.SchemaName,
            EnableSingleRunnerLock = false
        };
        var views = new PostgresViewStore(storeOptions);
        var checkpoints = new PostgresCheckpointStore(storeOptions, views);
        await views.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
        await checkpoints.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
        return new ContractProjectionStores
        {
            Views = views,
            Checkpoints = checkpoints
        };
    }

    private PostgresOutboxWriter CreateOutbox(string schema, TimeSpan? claimLease, TimeSpan? sentRetention)
        => new(
            _connectionString,
            schemaName: schema,
            claimLease: claimLease,
            migrationConnectionString: _migrationConnectionString ?? _connectionString,
            sentRetention: sentRetention);

    private PostgresInboxStore CreateInbox(string schema, MessagingOptions messaging)
        => new(
            Options.Create(new PostgresInboxStoreOptions
            {
                ConnectionString = _connectionString,
                MigrationConnectionString = _migrationConnectionString ?? _connectionString,
                SchemaName = schema,
                TableName = "inbox"
            }),
            Options.Create(messaging));

    private async Task<int> CountRowsAsync(string qualifiedTable, CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand($"SELECT COUNT(*) FROM {qualifiedTable}", connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false));
    }

    private async Task<string?> ReadSingleKeyAsync(string qualifiedTable, CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(
            $"SELECT message_id FROM {qualifiedTable} LIMIT 1",
            connection);
        var value = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return value is null or DBNull ? null : (string)value;
    }

    private async Task<int> CorruptSnapshotAsync(string qualifiedTable, string dcbId, CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(
            $"UPDATE {qualifiedTable} SET state_data = @data WHERE dcb_id = @id",
            connection);
        command.Parameters.Add(new NpgsqlParameter("data", NpgsqlDbType.Bytea) { Value = "not-json"u8.ToArray() });
        command.Parameters.AddWithValue("id", dcbId);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}

sealed class PostgresContractHooks : IContractHooks
{
    private readonly PostgresEventStore _store;
    private readonly string _connectionString;
    private readonly string _adminConnectionString;
    private int _commits;

    public PostgresContractHooks(PostgresEventStore store, string connectionString, string adminConnectionString)
    {
        _store = store;
        _connectionString = connectionString;
        _adminConnectionString = adminConnectionString;
    }

    /// <summary>Owner connection. Schema changes such as dropping a table use this.</summary>
    internal string AdminConnectionString => _adminConnectionString;

    public bool CanPauseBeforeCommit => true;

    public bool CanDropCommitReply => true;

    public bool CanFailCommit => true;

    public bool CanFailAppendReadBack => true;

    public bool CanKillConnection => true;

    public bool CanBreakLiveReads => true;

    public int CommitAttempts => Volatile.Read(ref _commits);

    public void PauseNextAppendBeforeCommit(TaskCompletionSource entered, TaskCompletionSource release)
    {
        var gates = 0;
        _store.BeforeAppendCommit = async ct =>
        {
            if (Interlocked.Increment(ref gates) != 1)
                return;
            entered.TrySetResult();
            await release.Task.WaitAsync(ct).ConfigureAwait(false);
        };
    }

    public void DropNextCommitReply()
    {
        _store.CommitHook = async (transaction, ct) =>
        {
            Interlocked.Increment(ref _commits);
            await transaction.CommitAsync(ct).ConfigureAwait(false);
            throw new InvalidOperationException("commit reply lost");
        };
    }

    public void FailNextCommit()
    {
        _store.CommitHook = (_, _) =>
        {
            Interlocked.Increment(ref _commits);
            throw new InvalidOperationException("commit did not finish");
        };
    }

    public void FailNextReadBack() => _store.FailAppendReadBack = true;

    public async Task KillOpenConnectionAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var ids = new List<int>();
        await using (var find = new NpgsqlCommand(
            """
            SELECT pid
            FROM pg_stat_activity
            WHERE datname = current_database()
              AND pid <> pg_backend_pid()
              AND usename = current_user
              AND xact_start IS NOT NULL
            """,
            connection))
        {
            await using var reader = await find.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                ids.Add(reader.GetInt32(0));
        }

        if (ids.Count == 0)
            throw new InvalidOperationException("No open append connection to kill.");

        foreach (var id in ids)
        {
            await using var kill = new NpgsqlCommand("SELECT pg_terminate_backend(@pid)", connection);
            kill.Parameters.AddWithValue("pid", id);
            await kill.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public async Task BreakLiveReadsAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = new NpgsqlConnection(_adminConnectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var rename = new NpgsqlCommand(
            $"""
            SET lock_timeout = '3s';
            ALTER TABLE {_store.QualifiedEventsTable} RENAME COLUMN data TO data_broken;
            """,
            connection)
        {
            CommandTimeout = 15
        };
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await rename.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (PostgresException) when (attempt < 5)
            {
                await Task.Delay(200, cancellationToken).ConfigureAwait(false);
            }
        }
    }
}
