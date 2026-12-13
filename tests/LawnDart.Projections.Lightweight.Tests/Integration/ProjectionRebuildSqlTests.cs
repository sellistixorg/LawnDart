using Microsoft.Data.SqlClient;
using LawnDart.EventSourcing.EventStore;
using LawnDart.Metadata;
using LawnDart.Projections.Checkpoints;
using LawnDart.Projections.Lightweight;
using LawnDart.Projections.Lightweight.Admin;
using LawnDart.Projections.Lightweight.Hosting;
using LawnDart.Projections.Lightweight.Registration;
using LawnDart.Projections.Lightweight.Tests.Helpers;
using LawnDart.Projections.Partitioning;
using LawnDart.Projections.Lightweight.SqlServer;
using LawnDart.Projections.Storage;
using Testcontainers.MsSql;
using LawnDart.EventStore;

namespace LawnDart.Projections.Lightweight.Tests.Integration;

/// <summary>
/// Rebuild round-trip against SQL stores (Testcontainers).
/// Asserts that a rebuild clears <c>projection_views</c> and resets
/// <c>projection_checkpoints</c>, then rebuilds the view from the event log.
/// </summary>
[Collection("SqlRebuild")]
[Trait("Category", "Integration")]
public sealed class ProjectionRebuildSqlTests : IAsyncLifetime
{
    private MsSqlContainer? _container;
    private string _cs = string.Empty;

    public async Task InitializeAsync()
    {
        _container = await MsSqlContainerStartup.StartAsync(() =>
            new MsSqlBuilder(MsSqlTestImage.Server2025)
                .WithPassword("RebuildTest1!")
                .Build());
        _cs = _container.GetConnectionString();
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
            await _container.DisposeAsync();
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    private static EventMetadata Meta() => new() { Timestamp = DateTime.UtcNow, UserId = "test" };

    private static LightweightProjectionOptions AggressiveOptions => new()
    {
        PollInterval       = TimeSpan.FromMilliseconds(10),
        CheckpointInterval = 1,
        BatchSize          = 50
    };

    private static ProjectionRegistration MakeCounterReg() =>
        ProjectionScanner.Scan([typeof(CounterSummaryProjection).Assembly])
            .First(r => r.StorageKey.Contains("CounterSummary"));

    private async Task<long> CountViewRowsAsync(string storageKey, CancellationToken ct)
    {
        await using var conn = new SqlConnection(_cs);
        await conn.OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT COUNT(*) FROM [lawndart].[projection_views] WHERE projection_type = @p";
        cmd.Parameters.AddWithValue("@p", storageKey);
        return (long)(int)await cmd.ExecuteScalarAsync(ct)!;
    }

    private async Task<long> CountCheckpointRowsAsync(string storageKey, CancellationToken ct)
    {
        await using var conn = new SqlConnection(_cs);
        await conn.OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT COUNT(*) FROM [lawndart].[projection_checkpoints] WHERE projection_type = @p AND last_position >= 0";
        cmd.Parameters.AddWithValue("@p", storageKey);
        return (long)(int)await cmd.ExecuteScalarAsync(ct)!;
    }

    // ── Rebuild round-trip ────────────────────────────────────────────────────

    [Fact]
    public async Task RebuildRoundTrip_SqlStores_PhysicalRowsDeletedThenRebuilt()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));

        var reg        = MakeCounterReg();
        var viewStore  = new SqlViewStore(_cs);
        var checkpoints = new SqlCheckpointStore(_cs, viewStore);
        var store = new SqlProjectionStore(viewStore, checkpoints);

        await store.InitializeSchemaAsync(cts.Token);

        var eventStore = new InMemoryEventStore(options: new InMemoryEventStoreOptions { Tenancy = Tenancy.Single });
        var streamId   = $"Counter:{Guid.NewGuid()}";

        // 1. Seed 5 events
        for (var i = 1; i <= 5; i++)
            await eventStore.AppendAsync(StreamId.Parse(streamId),
                [new CounterIncremented(Guid.NewGuid(), DateTime.UtcNow, i)],
                metadata: Meta(), cancellationToken: cts.Token);

        // 2. Run projection to steady state
        var runner1 = new LightweightProjectionRunnerService(
            reg, eventStore, store, store, new SingleNodePartitioningService(), AggressiveOptions);
        await runner1.StartAsync(CancellationToken.None);
        await ProjectionRunnerTestHarness.WaitForCheckpointAtLeastAsync(
            store, reg.StorageKey, 4, TimeSpan.FromSeconds(30));
        await runner1.StopAsync(cts.Token);
        runner1.Dispose();

        // 3. Assert rows exist in SQL
        var viewRowsBefore      = await CountViewRowsAsync(reg.StorageKey, cts.Token);
        var checkpointRowsBefore = await CountCheckpointRowsAsync(reg.StorageKey, cts.Token);
        Assert.True(viewRowsBefore > 0,       "Expected view rows after first run");
        Assert.True(checkpointRowsBefore > 0, "Expected checkpoint rows after first run");

        // 4. Physically delete using the store APIs (verifies the SQL store implementations)
        await store.DeleteAllViewsAsync(reg.StorageKey, cts.Token);
        await store.DeleteCheckpointAsync(reg.StorageKey, cancellationToken: cts.Token);

        Assert.Equal(0, await CountViewRowsAsync(reg.StorageKey, cts.Token));
        Assert.Equal(0, await CountCheckpointRowsAsync(reg.StorageKey, cts.Token));

        // 5. Rebuild via IProjectionAdmin (stop→delete→restart), using a fresh runner manager
        var manager = new BoundedContextProjectionRunnerManager(
            [reg],
            r => new LightweightProjectionRunnerService(
                r, eventStore, store, store, new SingleNodePartitioningService(), AggressiveOptions));

        var admin = new BoundedContextProjectionAdmin(
            manager, store, store,
            new ProjectionRegistrationCatalog([reg]),
            new SingleNodePartitioningService());

        await admin.RebuildAsync("CounterSummary", ct: cts.Token);

        // 6. Wait for runner (started by RebuildAsync) to reach checkpoint >= 5 (all 5 events)
        await ProjectionRunnerTestHarness.WaitForCheckpointAtLeastAsync(
            store, reg.StorageKey, 5, TimeSpan.FromSeconds(30));

        // 7. Assert rows physically re-created in SQL
        Assert.True(await CountViewRowsAsync(reg.StorageKey, cts.Token) > 0,
            "Expected view rows after rebuild");
        Assert.True(await CountCheckpointRowsAsync(reg.StorageKey, cts.Token) > 0,
            "Expected checkpoint rows after rebuild");

        // 8. Assert view state is correct (count = 1+2+3+4+5 = 15)
        var viewJson = await store.GetViewAsync(reg.StorageKey, streamId, cts.Token);
        Assert.NotNull(viewJson);
        var view = System.Text.Json.JsonSerializer.Deserialize<CounterView>(viewJson!, ProjectionViewJson.Read);
        Assert.Equal(15, view!.Count);

        await manager.StopAllAsync(cts.Token);
    }
}
