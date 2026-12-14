using System.Collections.Concurrent;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventSourcing.SqlServer.Outbox;
using LawnDart.EventSourcing.SqlServer.Snapshots;
using LawnDart.Messaging;
using LawnDart.Messaging.SqlServer;
using LawnDart.Outbox;
using LawnDart.Projections.Lightweight.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;

namespace LawnDart.Backends.Contract.Tests;

public sealed class SqlServerContractBackend : IFullContractBackend
{
    private readonly string _connectionString;
    private readonly ConcurrentDictionary<string, Task> _ready = new();

    public SqlServerContractBackend(string connectionString)
        => _connectionString = connectionString;

    public string Name => "SQL Server";

    public ContractCapabilities Capabilities { get; } = new()
    {
        CanTurnOffNewEventsSignal = true,
        StreamIdsCaseInsensitive = false,
        StreamIdPrefixCaseInsensitive = false,
        AppendWritesOutboxRows = true,
        SecondInstanceSeesCommittedEvents = true,
        InboxMarksSurviveASecondInstance = true,
        ExposesStoredInboxKey = true,
        CanPurgeExpiredInboxRows = true,
        StoresDcbSnapshotLoadTags = true,
        ParallelAppendCanConflict = false,
        DuplicateStreamVersionIncludesDatabaseError = false,
        IsDatabaseDuplicateKeyError = static ex => ex is SqlException { Number: 2627 or 2601 },
        CanPauseBeforeCommit = true,
        AppendLocksPerTag = true,
        CanDropCommitReply = true,
        CanFailCommit = true,
        CanFailAppendReadBack = true,
        CanKillConnection = true,
        CanBreakLiveReads = true,
        CanCorruptDcbSnapshot = true,
        HasReadHorizon = true,
        UnknownEventNameMarksQueryUnresolved = true,
        HasStreamTagTable = true
    };

    /// <summary>
    /// Events range size for every store this backend opens. <c>LAWNDART_TEST_SQL_PARTITION_SIZE</c>
    /// sets a smaller size. When it is unset, the store default is used.
    /// </summary>
    internal static long TestPartitionSize { get; } =
        long.TryParse(Environment.GetEnvironmentVariable("LAWNDART_TEST_SQL_PARTITION_SIZE"), out var size) && size > 0
            ? size
            : SqlServerEventStoreOptions.DefaultPartitionSize;

    public Task<ContractEventStore> OpenEventStoreAsync(
        ContractStoreOptions options,
        CancellationToken cancellationToken = default)
        => OpenEventStoreAsync(options, configure: null, cancellationToken);

    /// <summary>Opens a store with SQL Server options changed by <paramref name="configure"/>.</summary>
    public async Task<ContractEventStore> OpenEventStoreAsync(
        ContractStoreOptions options,
        Action<SqlServerEventStoreOptions>? configure,
        CancellationToken cancellationToken = default)
    {
        var published = options.EnableOutbox ? ContractOutboxMaps.For(options) : null;
        var connectionString = options.ReadCommittedSnapshot is { } snapshot
            ? await CreateDatabaseAsync(snapshot, cancellationToken).ConfigureAwait(false)
            : _connectionString;
        var schema = options.SchemaName;
        var logger = new ListLogger<SqlServerEventStore>();
        var storeOptions = new SqlServerEventStoreOptions
        {
            Tenancy = options.Tenancy,
            SingleTenantId = options.SingleTenantId,
            ValidateNames = options.ValidateNames,
            SchemaName = schema,
            ContextName = schema,
            EnableOutbox = options.EnableOutbox,
            OutboxSentRetention = options.OutboxSentRetention ?? TimeSpan.FromDays(7),
            SubscriptionPollInterval = options.SubscriptionPollInterval ?? TimeSpan.FromMilliseconds(50),
            SubscriptionBatchSize = options.SubscriptionBatchSize ?? 500,
            SubscriptionChannelCapacity = options.SubscriptionChannelCapacity ?? 10_000,
            PartitionSize = TestPartitionSize,
            AllowTinyPartitionsForTests = true
        };
        configure?.Invoke(storeOptions);
        if (options.ReadHorizonGracePeriod is { } grace)
            storeOptions.ReadHorizonGracePeriod = grace;

        var outbox = new SqlServerOutboxWriter(
            connectionString,
            "outbox",
            schemaName: schema,
            claimLease: options.OutboxClaimLease,
            sentRetention: options.OutboxSentRetention);
        if (options.EnableOutbox || options.IncludeOutboxReader)
        {
            await _ready.GetOrAdd(
                connectionString + "|outbox|" + schema,
                _ => outbox.InitializeSchemaAsync(cancellationToken)).ConfigureAwait(false);
        }

        var store = new SqlServerEventStore(
            connectionString,
            serializer: null,
            tableName: "events",
            registryTableName: "streams",
            options: storeOptions,
            outboxWriter: options.EnableOutbox ? outbox : null,
            logger: logger,
            session: options.CreateSession(),
            publishedEvents: published);
        store.PublishNewEventsSignal = options.PublishNewEventsSignal;

        await _ready.GetOrAdd(
            connectionString + "|events|" + schema,
            _ => store.InitializeSchemaAsync(cancellationToken)).ConfigureAwait(false);

        return new ContractEventStore
        {
            SchemaName = schema,
            Store = store,
            Log = store,
            Subscriptions = store,
            Signals = store,
            SignalCounters = new NewEventsSignalCounters(store.NewEvents),
            Hooks = new SqlServerContractHooks(store, connectionString, schema),
            ReadStoredEventIdsAsync = ct => ReadStoredEventIdsAsync(store, connectionString, ct),
            Outbox = outbox,
            ReadLogEntries = () => logger.Entries,
            SetPublishNewEventsSignal = value => store.PublishNewEventsSignal = value,
            MarkStreamArchivedAsync = (streamId, ct) => MarkArchivedAsync(store, connectionString, streamId, ct)
        };
    }

    private static async Task<IReadOnlyList<Guid>> ReadStoredEventIdsAsync(
        SqlServerEventStore store,
        string connectionString,
        CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new SqlCommand(
            $"SELECT [event_id] FROM {store.QualifiedEventsTable} ORDER BY [global_position]",
            connection);
        var ids = new List<Guid>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            ids.Add(reader.GetGuid(0));
        return ids;
    }

    private static async Task MarkArchivedAsync(
        SqlServerEventStore store,
        string connectionString,
        string streamId,
        CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new SqlCommand(
            $"UPDATE {store.QualifiedRegistryTable} SET status = N'Archived' WHERE stream_id = @StreamId",
            connection);
        command.Parameters.AddWithValue("@StreamId", streamId.ToString());
        Assert.Equal(1, await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false));
    }

    public async Task<IOutboxWriter> OpenOutboxAsync(
        ContractStoreOptions options,
        CancellationToken cancellationToken = default)
    {
        var writer = new SqlServerOutboxWriter(
            _connectionString,
            "outbox",
            schemaName: options.SchemaName,
            claimLease: options.OutboxClaimLease,
            sentRetention: options.OutboxSentRetention);
        await _ready.GetOrAdd(
            _connectionString + "|outbox|" + options.SchemaName,
            _ => writer.InitializeSchemaAsync(cancellationToken)).ConfigureAwait(false);
        return writer;
    }

    public async Task<ContractInbox> OpenInboxAsync(
        ContractStoreOptions options,
        CancellationToken cancellationToken = default)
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
        var snapshotOptions = new SqlServerEventStoreOptions
        {
            ConnectionString = options.ReadCommittedSnapshot is null ? _connectionString : null,
            SchemaName = options.SchemaName,
            Tenancy = options.Tenancy,
            SingleTenantId = options.SingleTenantId,
            ValidateNames = options.ValidateNames
        };
        // The event store already created the snapshot tables during schema init.
        // A dedicated database uses that connection string, which the event store holds.
        var connectionString = ConnectionStringOf(opened);
        snapshotOptions.ConnectionString = connectionString;
        var snapshots = new SqlServerSnapshotStore(snapshotOptions);
        await snapshots.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
        return new ContractSnapshots
        {
            Store = opened.Store,
            Snapshots = snapshots,
            DcbSnapshots = snapshots,
            CorruptDcbSnapshotAsync = (id, ct) => CorruptAsync(snapshots.QualifiedDcbTable, connectionString, id, ct),
            ReadDcbLoadTagsAsync = (id, ct) => snapshots.LoadDcbSnapshotTagsAsync(id, ct)
        };
    }

    public async Task<ContractProjectionStores> OpenProjectionStoresAsync(
        ContractStoreOptions options,
        CancellationToken cancellationToken = default)
    {
        var views = new SqlViewStore(_connectionString, schemaName: options.SchemaName);
        var checkpoints = new SqlCheckpointStore(_connectionString, views, schemaName: options.SchemaName);
        var store = new SqlProjectionStore(views, checkpoints);
        await store.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
        return new ContractProjectionStores
        {
            Views = store,
            Checkpoints = store
        };
    }

    private SqlServerInboxStore CreateInbox(string schema, MessagingOptions messaging)
        => new(
            Options.Create(new SqlServerInboxStoreOptions
            {
                ConnectionString = _connectionString,
                SchemaName = schema,
                TableName = "inbox"
            }),
            Options.Create(messaging));

    private async Task<string> CreateDatabaseAsync(bool readCommittedSnapshot, CancellationToken cancellationToken)
    {
        var name = "db" + Guid.NewGuid().ToString("N");
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var flag = readCommittedSnapshot ? "ON" : "OFF";
        await using var command = new SqlCommand(
            $"CREATE DATABASE [{name}]; ALTER DATABASE [{name}] SET READ_COMMITTED_SNAPSHOT {flag} WITH ROLLBACK IMMEDIATE;",
            connection);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        var builder = new SqlConnectionStringBuilder(_connectionString) { InitialCatalog = name };
        return builder.ConnectionString;
    }

    private static string ConnectionStringOf(ContractEventStore opened)
        => ((SqlServerContractHooks)opened.Hooks).ConnectionString;

    private async Task<int> CountRowsAsync(string qualifiedTable, CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new SqlCommand($"SELECT COUNT(*) FROM {qualifiedTable}", connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false));
    }

    private async Task<string?> ReadSingleKeyAsync(string qualifiedTable, CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new SqlCommand($"SELECT TOP (1) [message_id] FROM {qualifiedTable}", connection);
        var value = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return value is null or DBNull ? null : (string)value;
    }

    private static async Task<int> CorruptAsync(
        string qualifiedTable,
        string connectionString,
        string dcbId,
        CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new SqlCommand(
            $"UPDATE {qualifiedTable} SET [state_data] = CONVERT(varbinary(max), 'not-json') WHERE [dcb_id] = @Id",
            connection);
        var parameter = command.Parameters.Add("@Id", System.Data.SqlDbType.Char, 64);
        parameter.Value = dcbId;
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}

sealed class SqlServerContractHooks : IContractHooks
{
    private readonly SqlServerEventStore _store;
    private readonly string _connectionString;
    private readonly string _schema;
    private int _commits;

    public SqlServerContractHooks(SqlServerEventStore store, string connectionString, string schema)
    {
        _store = store;
        _connectionString = connectionString;
        _schema = schema;
    }

    public string ConnectionString => _connectionString;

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
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var ids = new List<short>();
        await using (var find = new SqlCommand(
            """
            SELECT session_id
            FROM sys.dm_exec_sessions
            WHERE database_id = DB_ID()
              AND session_id <> @@SPID
              AND open_transaction_count > 0
            """,
            connection))
        {
            await using var reader = await find.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                ids.Add(reader.GetInt16(0));
        }

        if (ids.Count == 0)
            throw new InvalidOperationException("No open append connection to kill.");

        foreach (var id in ids)
        {
            await using var kill = new SqlCommand($"KILL {id}", connection);
            await kill.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public async Task BreakLiveReadsAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var rename = new SqlCommand(
            $"""
            SET LOCK_TIMEOUT 3000;
            EXEC sp_rename '{_schema}.events.payload', 'payload_x', 'COLUMN';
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
            catch (SqlException) when (attempt < 5)
            {
                await Task.Delay(200, cancellationToken).ConfigureAwait(false);
            }
        }
    }
}
