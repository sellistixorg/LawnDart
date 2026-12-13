using LawnDart.Projections.Lightweight.Hosting;
using LawnDart.Projections.Lightweight.SqlServer;
using Testcontainers.MsSql;

namespace LawnDart.Backends.Contract.Tests;

[Trait("Category", "Integration")]
public sealed class SqlProjectionRestartTests
{
    [Fact(Timeout = 300000)]
    public async Task DatabaseRestart_NeverHasTwoLeaders_AndRejectsTheStaleEpoch()
    {
        await using var container = await MsSqlContainerStartup.StartAsync(() =>
            new MsSqlBuilder(MsSqlTestImage.Server2025)
                .WithPassword("Test123!")
                .Build());
        var connectionString = container.GetConnectionString();
        var options = new SqlProjectionStoreOptions
        {
            ConnectionString = connectionString,
            SchemaName = "restarted",
            LockProbeInterval = TimeSpan.FromMilliseconds(100)
        };
        var views = new SqlViewStore(connectionString, schemaName: options.SchemaName);
        var leaderStore = new SqlCheckpointStore(connectionString, views, schemaName: options.SchemaName);
        var waiterStore = new SqlCheckpointStore(connectionString, views, schemaName: options.SchemaName);
        await views.InitializeSchemaAsync();
        var leaderLock = new SqlProjectionRunnerLock(leaderStore, options);
        var waiterLock = new SqlProjectionRunnerLock(waiterStore, options);
        var leader = await leaderLock.AcquireAsync("OrderSummary:v1", 0);
        var pending = waiterLock.AcquireAsync("OrderSummary:v1", 0);
        var both = 0;

        await container.StopAsync();
        await WaitUntilAsync(() => !leader.IsHeld, TimeSpan.FromSeconds(60));
        using var watch = new CancellationTokenSource();
        var sampler = Task.Run(async () =>
        {
            while (!watch.IsCancellationRequested)
            {
                if (leader.IsHeld && pending.IsCompletedSuccessfully && pending.Result.IsHeld)
                    Interlocked.Increment(ref both);
                await Task.Delay(15);
            }
        }, watch.Token);

        await container.StartAsync();
        var taken = await pending.WaitAsync(TimeSpan.FromSeconds(120));
        try
        {
            await WaitUntilAsync(() => taken.IsHeld && !leader.IsHeld, TimeSpan.FromSeconds(30));
            var rejected = await Assert.ThrowsAsync<ProjectionLeadershipLostException>(() =>
                leaderStore.SaveCheckpointAsync(new LawnDart.Projections.ProjectionCheckpoint
                {
                    ProjectionType = "OrderSummary:v1",
                    NodeId = 0,
                    LastSequencePosition = 8,
                    LastUpdated = DateTime.UtcNow,
                    TotalEventsProcessed = 8
                }));
            Assert.Contains("was not saved", rejected.Message, StringComparison.Ordinal);
            await waiterStore.SaveCheckpointAsync(new LawnDart.Projections.ProjectionCheckpoint
            {
                ProjectionType = "OrderSummary:v1",
                NodeId = 0,
                LastSequencePosition = 8,
                LastUpdated = DateTime.UtcNow,
                TotalEventsProcessed = 8
            });
            Assert.Equal(8, (await waiterStore.GetCheckpointAsync("OrderSummary:v1", 0))!.LastSequencePosition);
            Assert.Equal(0, Volatile.Read(ref both));
            Assert.True(taken.IsHeld);
            Assert.False(leader.IsHeld);
        }
        finally
        {
            await watch.CancelAsync();
            try
            {
                await sampler;
            }
            catch (OperationCanceledException)
            {
                // The sampler stopped.
            }

            await leader.DisposeAsync();
            await taken.DisposeAsync();
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        while (!condition())
            await Task.Delay(20, cts.Token);
    }
}
