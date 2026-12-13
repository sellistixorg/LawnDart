using System.Globalization;
using System.Net;
using System.Net.Sockets;
using LawnDart.Projections.Lightweight.Hosting;
using LawnDart.Projections.Lightweight.SqlServer;
using Microsoft.Data.SqlClient;
using Testcontainers.MsSql;

namespace LawnDart.Backends.Contract.Tests;

[Trait("Category", "Integration")]
public sealed class SqlProjectionRestartTests
{
    [Fact(Timeout = 300000)]
    public async Task DatabaseRestart_NeverHasTwoLeaders_AndRejectsTheStaleEpoch()
    {
        var hostPort = FreeTcpPort();
        await using var container = await MsSqlContainerStartup.StartAsync(() =>
            new MsSqlBuilder(MsSqlTestImage.Server2025)
                .WithPassword("Test123!")
                .WithPortBinding(hostPort, 1433)
                .Build());
        var fromContainer = new SqlConnectionStringBuilder(container.GetConnectionString());
        var connectionString = new SqlConnectionStringBuilder
        {
            DataSource = "127.0.0.1," + hostPort.ToString(CultureInfo.InvariantCulture),
            UserID = fromContainer.UserID,
            Password = fromContainer.Password,
            InitialCatalog = string.IsNullOrEmpty(fromContainer.InitialCatalog) ? "master" : fromContainer.InitialCatalog,
            TrustServerCertificate = true,
            Encrypt = fromContainer.Encrypt
        }.ConnectionString;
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
        IProjectionRunnerLease? leader = null;
        IProjectionRunnerLease? taken = null;
        using var watch = new CancellationTokenSource();
        using var acquire = new CancellationTokenSource();
        Task<IProjectionRunnerLease>? pending = null;
        Task? sampler = null;
        var both = 0;
        try
        {
            leader = await leaderLock.AcquireAsync("OrderSummary:v1", 0);
            pending = waiterLock.AcquireAsync("OrderSummary:v1", 0, acquire.Token);

            await container.StopAsync();
            await WaitUntilAsync(() => !leader.IsHeld, TimeSpan.FromSeconds(60));
            sampler = Task.Run(async () =>
            {
                while (!watch.IsCancellationRequested)
                {
                    if (leader.IsHeld && pending.IsCompletedSuccessfully && pending.Result.IsHeld)
                        Interlocked.Increment(ref both);
                    await Task.Delay(15);
                }
            }, watch.Token);

            await container.StartAsync();
            taken = await pending.WaitAsync(TimeSpan.FromSeconds(120));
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
            if (sampler is not null)
            {
                try
                {
                    await sampler;
                }
                catch (OperationCanceledException)
                {
                    // The sampler stopped.
                }
            }

            if (taken is null)
                await acquire.CancelAsync();
            await DisposeQuietAsync(leader);
            await DisposeQuietAsync(taken);
            if (taken is null && pending is not null)
            {
                try
                {
                    await pending;
                }
                catch (Exception)
                {
                    // The waiter never took the lock. The failure above is the one to report.
                }
            }
        }
    }

    private static async Task DisposeQuietAsync(IProjectionRunnerLease? lease)
    {
        if (lease is null)
            return;
        try
        {
            await lease.DisposeAsync();
        }
        catch (Exception)
        {
            // A dead session must not replace the failure that reached this cleanup.
        }
    }

    private static int FreeTcpPort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        while (!condition())
            await Task.Delay(20, cts.Token);
    }
}
