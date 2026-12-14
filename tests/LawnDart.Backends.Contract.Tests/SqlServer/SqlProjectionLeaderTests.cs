using System.Text.Json.Nodes;
using LawnDart;
using LawnDart.EventSourcing.EventStore;
using LawnDart.EventStore;
using LawnDart.Metadata;
using LawnDart.Projections.Lightweight;
using LawnDart.Projections.Lightweight.Admin;
using LawnDart.Projections.Lightweight.Hosting;
using LawnDart.Projections.Lightweight.Registration;
using LawnDart.Projections.Lightweight.SqlServer;
using LawnDart.Projections.Partitioning;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;

namespace LawnDart.Backends.Contract.Tests;

[Collection("SqlServerContract")]
[Trait("Category", "Integration")]
public sealed class SqlProjectionLeaderTests
{
    private readonly SqlServerContractFixture _fixture;

    public SqlProjectionLeaderTests(SqlServerContractFixture fixture) => _fixture = fixture;

    [Fact(Timeout = 60000)]
    public async Task SameNodeNumber_OneRuns_TheOtherWaitsAndWarns()
    {
        var options = Options(Schema());
        var (views, leaderStore, _) = await OpenAsync(options);
        var waiterStore = new SqlCheckpointStore(options.ConnectionString!, views, schemaName: options.SchemaName);
        var leaderLog = new ListLogger<SqlProjectionRunnerLock>();
        var waiterLog = new ListLogger<SqlProjectionRunnerLock>();
        var leaderLock = new SqlProjectionRunnerLock(leaderStore, options, leaderLog);
        var waiterLock = new SqlProjectionRunnerLock(waiterStore, options, waiterLog);
        var leader = await leaderLock.AcquireAsync("OrderSummary:v1", 0);
        var pending = waiterLock.AcquireAsync("OrderSummary:v1", 0);
        try
        {
            await WaitUntilAsync(() => waiterLog.Entries.Any(entry =>
                entry.Level == LogLevel.Warning
                && entry.Message.Contains("share node number", StringComparison.Ordinal)));
            Assert.True(leader.IsHeld);
            Assert.False(pending.IsCompleted);
            Assert.DoesNotContain(leaderLog.Entries, entry => entry.Message.Contains("share node number", StringComparison.Ordinal));
        }
        finally
        {
            await leader.DisposeAsync();
            var taken = await pending.WaitAsync(TimeSpan.FromSeconds(15));
            await taken.DisposeAsync();
        }
    }

    [Fact(Timeout = 60000)]
    public async Task DifferentNodeNumbers_And_DifferentProjectionTypes_RunSideBySide()
    {
        var options = Options(Schema());
        var (_, checkpoints, _) = await OpenAsync(options);
        var gate = new SqlProjectionRunnerLock(checkpoints, options);
        var node0 = gate.AcquireAsync("OrderSummary:v1", 0);
        var node1 = gate.AcquireAsync("OrderSummary:v1", 1);
        var other = gate.AcquireAsync("Cart:v1", 0);
        await Task.WhenAll(node0, node1, other).WaitAsync(TimeSpan.FromSeconds(15));
        await using var lead0 = await node0;
        await using var lead1 = await node1;
        await using var leadOther = await other;
        Assert.True(lead0.IsHeld);
        Assert.True(lead1.IsHeld);
        Assert.True(leadOther.IsHeld);
    }

    [Fact(Timeout = 60000)]
    public async Task DifferentSchemas_DoNotShareALock()
    {
        var leftOptions = Options(Schema());
        var rightOptions = Options(Schema());
        var (_, left, _) = await OpenAsync(leftOptions);
        var (_, right, _) = await OpenAsync(rightOptions);
        var leftLock = new SqlProjectionRunnerLock(left, leftOptions);
        var rightLock = new SqlProjectionRunnerLock(right, rightOptions);
        await using var leftLead = await leftLock.AcquireAsync("OrderSummary:v1", 0);
        await using var rightLead = await rightLock.AcquireAsync("OrderSummary:v1", 0).WaitAsync(TimeSpan.FromSeconds(15));
        Assert.True(leftLead.IsHeld);
        Assert.True(rightLead.IsHeld);
    }

    [Fact(Timeout = 60000)]
    public async Task KillingTheLockSession_HandsOver_AndRejectsTheStaleSave()
    {
        var options = Options(Schema());
        var (views, leaderStore, _) = await OpenAsync(options);
        var waiterStore = new SqlCheckpointStore(options.ConnectionString!, views, schemaName: options.SchemaName);
        var leaderLock = new SqlProjectionRunnerLock(leaderStore, options);
        var waiterLog = new ListLogger<SqlProjectionRunnerLock>();
        var waiterLock = new SqlProjectionRunnerLock(waiterStore, options, waiterLog);
        var leader = await leaderLock.AcquireAsync("Cart:v1", 0);
        var pending = waiterLock.AcquireAsync("Cart:v1", 0);
        await WaitUntilAsync(() => waiterLog.Entries.Any(entry =>
            entry.Message.Contains("share node number", StringComparison.Ordinal)));
        var leaderSession = Assert.IsType<SqlSessionLease>(leader);

        await using (var connection = new SqlConnection(_fixture.ConnectionString))
        {
            await connection.OpenAsync();
            await using var kill = new SqlCommand($"KILL {leaderSession.Spid}", connection);
            await kill.ExecuteNonQueryAsync();
        }

        var taken = await pending.WaitAsync(TimeSpan.FromSeconds(20));
        try
        {
            Assert.True(taken.IsHeld);
            Assert.True(taken.Epoch > leader.Epoch);
            var rejected = await Assert.ThrowsAsync<ProjectionLeadershipLostException>(() =>
                leaderStore.SaveCheckpointAsync(Checkpoint("Cart:v1", 0, 3)));
            Assert.Contains("was not saved", rejected.Message, StringComparison.Ordinal);
            await waiterStore.SaveCheckpointAsync(Checkpoint("Cart:v1", 0, 3));
            Assert.Equal(3, (await waiterStore.GetCheckpointAsync("Cart:v1", 0))!.LastSequencePosition);
            await WaitUntilAsync(() => !leader.IsHeld);
            Assert.True(taken.IsHeld);
            Assert.False(leader.IsHeld);
        }
        finally
        {
            await leader.DisposeAsync();
            await taken.DisposeAsync();
        }
    }

    [Fact(Timeout = 60000)]
    public async Task StaleSave_AfterCheckpointDelete_IsRejected()
    {
        var options = Options(Schema());
        var (views, checkpoints, _) = await OpenAsync(options);
        var gate = new SqlProjectionRunnerLock(checkpoints, options);
        var leader = await gate.AcquireAsync("Cart:v1", 0);
        try
        {
            await checkpoints.SaveCheckpointAsync(Checkpoint("Cart:v1", 0, 5));
            await views.SaveViewAsync("Cart:v1", "x", "{\"n\":1}", 5);
            await checkpoints.DeleteCheckpointAsync("Cart:v1", 0);
            await Assert.ThrowsAsync<ProjectionLeadershipLostException>(() =>
                checkpoints.SaveViewsAndCheckpointAsync(
                    "Cart:v1",
                    [("x", "{\"n\":9}", 9)],
                    Checkpoint("Cart:v1", 0, 9)));
            Assert.Null(await checkpoints.GetCheckpointAsync("Cart:v1", 0));
            Assert.Equal("{\"n\":1}", await views.GetViewAsync("Cart:v1", "x"));
        }
        finally
        {
            await leader.DisposeAsync();
        }
    }

    [Fact(Timeout = 60000)]
    public async Task Rebuild_ResetsCheckpointAndViewsInOneTransaction()
    {
        var options = Options(Schema());
        var (views, checkpoints, store) = await OpenAsync(options);
        await store.SaveViewsAndCheckpointAsync(
            "Cart:v1",
            [("a", "{\"n\":1}", 4)],
            Checkpoint("Cart:v1", 0, 4));
        checkpoints.BeforeDeletingViews = (_, _, _) => throw new InvalidOperationException("stop");
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.ClearCheckpointAndViewsAsync("Cart:v1"));
        Assert.Equal(4, (await store.GetCheckpointAsync("Cart:v1", 0))!.LastSequencePosition);
        Assert.Equal("{\"n\":1}", await views.GetViewAsync("Cart:v1", "a"));

        checkpoints.BeforeDeletingViews = null;
        await store.ClearCheckpointAndViewsAsync("Cart:v1");

        Assert.Null(await store.GetCheckpointAsync("Cart:v1", 0));
        Assert.Null(await views.GetViewAsync("Cart:v1", "a"));
        Assert.Equal(-1L, await ScalarAsync(
            $"SELECT last_position FROM {checkpoints.QualifiedTableName} WHERE projection_type = N'Cart:v1' AND node_id = 0"));
    }

    [Fact(Timeout = 180000)]
    public async Task Rebuild_WaitingCopySavesBetweenResetAndViewDelete_KeepsTheEventTotal()
    {
        const int total = 60;
        var options = Options(Schema());
        var (views, checkpoints, _) = await OpenAsync(options);
        var events = NewEvents();
        var reg = Registration();
        var streamId = Stream();
        await AppendAsync(events, streamId.ToString(), total);
        var bundle = new SqlProjectionStore(views, checkpoints);
        var manager = new BoundedContextProjectionRunnerManager(
            [reg],
            r => Runner(r, events, bundle, new SqlProjectionRunnerLock(checkpoints, options)));
        var admin = new BoundedContextProjectionAdmin(
            manager, bundle, bundle, new ProjectionRegistrationCatalog([reg]), new SingleNodePartitioningService());
        await manager.StartAsync(reg.StorageKey);
        try
        {
            await WaitForCountAsync(views, reg.StorageKey, streamId.ToString(), total);
            var stored = await checkpoints.GetCheckpointAsync(reg.StorageKey, 0);
            Assert.NotNull(stored);
            var epoch = await ScalarAsync(
                $"SELECT leader_epoch FROM {checkpoints.QualifiedTableName} WHERE projection_type = @type AND node_id = 0",
                reg.StorageKey);
            var viewJson = await views.GetViewAsync(reg.StorageKey, streamId.ToString());
            Assert.Equal(total, CountOf(viewJson));
            var waiter = new SqlCheckpointStore(options.ConnectionString!, views, schemaName: options.SchemaName);
            waiter.BindLeaderEpoch(reg.StorageKey, 0, epoch);
            Task? save = null;
            checkpoints.BeforeDeletingViews = async (connection, transaction, ct) =>
            {
                await using var position = new SqlCommand(
                    $"SELECT last_position FROM {checkpoints.QualifiedTableName} WHERE projection_type = @type AND node_id = 0",
                    connection,
                    transaction);
                position.Parameters.AddWithValue("@type", reg.StorageKey);
                Assert.Equal(-1L, Convert.ToInt64(await position.ExecuteScalarAsync(ct)));

                await using var stillThere = new SqlCommand(
                    $"SELECT view_data FROM {views.QualifiedTableName} WHERE projection_type = @type AND instance_id = @id",
                    connection,
                    transaction);
                stillThere.Parameters.AddWithValue("@type", reg.StorageKey);
                stillThere.Parameters.AddWithValue("@id", streamId.ToString());
                Assert.Equal(total, CountOf((string)(await stillThere.ExecuteScalarAsync(ct))!));

                save = waiter.SaveViewsAndCheckpointAsync(
                    reg.StorageKey,
                    [(streamId.ToString(), viewJson!, stored.LastSequencePosition)],
                    Checkpoint(reg.StorageKey, 0, stored.LastSequencePosition));
                await Task.Delay(TimeSpan.FromMilliseconds(150), ct);
            };

            await admin.RebuildAsync("ContractCounter");
            Assert.NotNull(save);
            await Assert.ThrowsAsync<ProjectionLeadershipLostException>(() => save!);
            await WaitForCountAsync(views, reg.StorageKey, streamId.ToString(), total);
            Assert.Equal(total, CountOf(await views.GetViewAsync(reg.StorageKey, streamId.ToString())));
            var head = await events.GetCurrentSequenceAsync();
            Assert.Equal(head, (await checkpoints.GetCheckpointAsync(reg.StorageKey, 0))!.LastSequencePosition);
        }
        finally
        {
            checkpoints.BeforeDeletingViews = null;
            await manager.StopAllAsync(CancellationToken.None);
        }
    }

    [Fact(Timeout = 60000)]
    public async Task AtomicFlush_FailureAfterViews_LeavesBothUnchanged()
    {
        var options = Options(Schema());
        var (views, checkpoints, _) = await OpenAsync(options);
        await checkpoints.SaveViewsAndCheckpointAsync(
            "Flush:v1",
            [("a", "{\"n\":1}", 4)],
            Checkpoint("Flush:v1", 0, 4));
        checkpoints.FailNextFlushAfterViews();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            checkpoints.SaveViewsAndCheckpointAsync(
                "Flush:v1",
                [("a", "{\"n\":2}", 9)],
                Checkpoint("Flush:v1", 0, 9)));

        var view = await views.GetViewWithCheckpointAsync("Flush:v1", "a");
        Assert.NotNull(view);
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse("{\"n\":1}"), JsonNode.Parse(view.Value.ViewData)));
        Assert.Equal(4, view.Value.Checkpoint);
        Assert.Equal(4, (await checkpoints.GetCheckpointAsync("Flush:v1", 0))!.LastSequencePosition);
    }

    [Fact(Timeout = 60000)]
    public async Task StaleSave_WritesNoViews()
    {
        var options = Options(Schema());
        var (views, checkpoints, _) = await OpenAsync(options);
        var gate = new SqlProjectionRunnerLock(checkpoints, options);
        var leader = await gate.AcquireAsync("Cart:v1", 0);
        try
        {
            await checkpoints.SaveViewsAndCheckpointAsync(
                "Cart:v1",
                [("a", "{\"n\":1}", 4)],
                Checkpoint("Cart:v1", 0, 4));
            await ExecuteAsync(
                $"UPDATE {checkpoints.QualifiedTableName} SET leader_epoch = leader_epoch + 1 WHERE projection_type = N'Cart:v1' AND node_id = 0");
            await Assert.ThrowsAsync<ProjectionLeadershipLostException>(() =>
                checkpoints.SaveViewsAndCheckpointAsync(
                    "Cart:v1",
                    [("a", "{\"n\":9}", 9)],
                    Checkpoint("Cart:v1", 0, 9)));
            Assert.Equal("{\"n\":1}", await views.GetViewAsync("Cart:v1", "a"));
            Assert.Equal(4, (await checkpoints.GetCheckpointAsync("Cart:v1", 0))!.LastSequencePosition);
        }
        finally
        {
            await leader.DisposeAsync();
        }
    }

    [Fact(Timeout = 60000)]
    public async Task UnfencedSave_WithNoLock_NeverMovesThePositionBackward()
    {
        var options = Options(Schema());
        var (_, checkpoints, _) = await OpenAsync(options);
        await checkpoints.SaveCheckpointAsync(Checkpoint("OrderSummary:v1", 0, 20));
        await checkpoints.SaveCheckpointAsync(Checkpoint("OrderSummary:v1", 0, 5));
        var loaded = await checkpoints.GetCheckpointAsync("OrderSummary:v1", 0);
        Assert.Equal(20, loaded!.LastSequencePosition);
        Assert.Equal(20, loaded.TotalEventsProcessed);
    }

    [Fact(Timeout = 60000)]
    public async Task FencedSave_WithOlderPosition_KeepsTheStoredPosition()
    {
        var options = Options(Schema());
        var (_, checkpoints, _) = await OpenAsync(options);
        var gate = new SqlProjectionRunnerLock(checkpoints, options);
        var leader = await gate.AcquireAsync("OrderSummary:v1", 0);
        try
        {
            await checkpoints.SaveCheckpointAsync(Checkpoint("OrderSummary:v1", 0, 20));
            await checkpoints.SaveCheckpointAsync(Checkpoint("OrderSummary:v1", 0, 5));
            var loaded = await checkpoints.GetCheckpointAsync("OrderSummary:v1", 0);
            Assert.Equal(20, loaded!.LastSequencePosition);
            Assert.Equal(20, loaded.TotalEventsProcessed);
        }
        finally
        {
            await leader.DisposeAsync();
        }
    }

    [Fact(Timeout = 90000)]
    public async Task TwoRunners_SameNodeNumber_OneWaitsThenTakesOver()
    {
        var options = Options(Schema());
        var (views, checkpoints, store) = await OpenAsync(options);
        var waiterViews = new SqlViewStore(options.ConnectionString!, schemaName: options.SchemaName);
        var waiterCheckpoints = new SqlCheckpointStore(options.ConnectionString!, waiterViews, schemaName: options.SchemaName);
        var waiterStore = new SqlProjectionStore(waiterViews, waiterCheckpoints);
        var holderLog = new ListLogger<SqlProjectionRunnerLock>();
        var waitingLog = new ListLogger<SqlProjectionRunnerLock>();
        var events = NewEvents();
        var reg = Registration();
        var streamId = Stream().ToString();
        var first = Runner(reg, events, store, new SqlProjectionRunnerLock(checkpoints, options, holderLog));
        var second = Runner(reg, events, waiterStore, new SqlProjectionRunnerLock(waiterCheckpoints, options, waitingLog));
        await first.StartAsync(CancellationToken.None);
        await second.StartAsync(CancellationToken.None);
        try
        {
            await AppendAsync(events, streamId, 3);
            await WaitForCheckpointAsync(checkpoints, reg.StorageKey, await events.GetCurrentSequenceAsync());
            await WaitUntilAsync(() => Waiting(holderLog) ^ Waiting(waitingLog));
            var firstWaits = Waiting(holderLog);
            var holder = firstWaits ? second : first;
            var waiting = firstWaits ? first : second;
            await holder.StopAsync(CancellationToken.None);
            await AppendAsync(events, streamId, 2);
            await WaitForCountAsync(views, reg.StorageKey, streamId, 5);
            Assert.False(waiting.ExecuteTask!.IsCompleted);
        }
        finally
        {
            await StopQuietAsync(first);
            await StopQuietAsync(second);
            first.Dispose();
            second.Dispose();
        }
    }

    private SqlProjectionStoreOptions Options(string schema)
        => new()
        {
            ConnectionString = _fixture.ConnectionString,
            SchemaName = schema,
            LockProbeInterval = TimeSpan.FromMilliseconds(100)
        };

    private static async Task<(SqlViewStore Views, SqlCheckpointStore Checkpoints, SqlProjectionStore Store)> OpenAsync(
        SqlProjectionStoreOptions options)
    {
        var views = new SqlViewStore(options.ConnectionString!, schemaName: options.SchemaName);
        var checkpoints = new SqlCheckpointStore(options.ConnectionString!, views, schemaName: options.SchemaName);
        var store = new SqlProjectionStore(views, checkpoints);
        await store.InitializeSchemaAsync();
        return (views, checkpoints, store);
    }

    private static InMemoryEventStore NewEvents()
        => new(options: new InMemoryEventStoreOptions { Tenancy = Tenancy.Shared });

    private static ProjectionRegistration Registration()
        => new(
            typeof(ContractCounterProjection),
            typeof(ContractCounterView),
            "ContractCounter",
            ProjectionKind.SingleStream,
            TenantScope.TenantScoped,
            streamType: "Counter");

    private static LightweightProjectionRunnerService Runner(
        ProjectionRegistration registration,
        IEventStore events,
        SqlProjectionStore store,
        IProjectionRunnerLock runnerLock)
        => new(
            registration,
            events,
            store,
            store,
            new SingleNodePartitioningService(),
            FastOptions(),
            runnerLock: runnerLock);

    private static LightweightProjectionOptions FastOptions()
        => new()
        {
            NodeInstance = 0,
            TotalInstances = 1,
            PollInterval = TimeSpan.FromMilliseconds(20),
            CheckpointInterval = 1,
            BatchSize = 50,
            SkipTailFlushWhileCatchingUp = false,
            UseSubscribe = false,
            LeadershipRetryDelay = TimeSpan.FromMilliseconds(50),
            LeadershipRetryMaxDelay = TimeSpan.FromMilliseconds(200)
        };

    private static async Task AppendAsync(IEventStore events, string streamId, int count)
    {
        for (var i = 0; i < count; i++)
        {
            await events.AppendAsync(
                StreamId.Parse(streamId),
                [new ContractCounterIncremented(Guid.NewGuid(), DateTime.UtcNow, 1)],
                metadata: new EventMetadata { Timestamp = DateTime.UtcNow, UserId = "test" });
        }
    }

    private static LawnDart.Projections.ProjectionCheckpoint Checkpoint(string type, int node, long position)
        => new()
        {
            ProjectionType = type,
            NodeId = node,
            LastSequencePosition = position,
            LastUpdated = DateTime.UtcNow,
            TotalEventsProcessed = position
        };

    private static async Task WaitForCheckpointAsync(
        SqlCheckpointStore checkpoints, string storageKey, long position)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while (true)
        {
            var checkpoint = await checkpoints.GetCheckpointAsync(storageKey, 0, CancellationToken.None);
            if (checkpoint is not null && checkpoint.LastSequencePosition >= position)
                return;
            await Task.Delay(25, cts.Token);
        }
    }

    private static async Task WaitForCountAsync(SqlViewStore views, string storageKey, string streamId, int count)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        while (true)
        {
            var json = await views.GetViewAsync(storageKey, streamId, CancellationToken.None);
            if (json is not null && CountOf(json) == count)
                return;
            await Task.Delay(25, cts.Token);
        }
    }

    private static int CountOf(string? json)
        => JsonNode.Parse(json!)!["count"]!.GetValue<int>();

    private static async Task StopQuietAsync(LightweightProjectionRunnerService runner)
    {
        try
        {
            if (runner.ExecuteTask is not { IsCompleted: true })
                await runner.StopAsync(CancellationToken.None);
        }
        catch (Exception)
        {
            // The runner already stopped.
        }
    }

    private static bool Waiting(ListLogger<SqlProjectionRunnerLock> log)
        => log.Entries.Any(entry => entry.Message.Contains("share node number", StringComparison.Ordinal));

    private async Task<long> ScalarAsync(string sql, string? projectionType = null)
    {
        await using var connection = new SqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        if (projectionType is not null)
            command.Parameters.AddWithValue("@type", projectionType);
        return Convert.ToInt64(await command.ExecuteScalarAsync());
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var connection = new SqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static string Schema() => "s" + Guid.NewGuid().ToString("N");

    private static StreamId Stream() => StreamId.For("acct", "Counter", Guid.NewGuid().ToString("N"));

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan? timeout = null)
    {
        using var cts = new CancellationTokenSource(timeout ?? TimeSpan.FromSeconds(20));
        while (!condition())
            await Task.Delay(20, cts.Token);
    }

    private sealed class ListLogger<T> : ILogger<T>
    {
        private readonly object _sync = new();
        private readonly List<(LogLevel Level, string Message)> _entries = [];

        public IReadOnlyList<(LogLevel Level, string Message)> Entries
        {
            get { lock (_sync) return _entries.ToArray(); }
        }

        public IDisposable BeginScope<TState>(TState state) where TState : notnull => NullScope.Instance;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            lock (_sync)
                _entries.Add((logLevel, formatter(state, exception)));
        }

        private sealed class NullScope : IDisposable
        {
            public static readonly NullScope Instance = new();
            public void Dispose() { }
        }
    }
}
