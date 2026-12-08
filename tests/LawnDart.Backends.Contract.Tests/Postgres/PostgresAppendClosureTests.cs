using System.Net.Sockets;
using System.Text;
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventStore;
using LawnDart.Publishing;
using Microsoft.Extensions.Logging;
using Npgsql;
using Testcontainers.PostgreSql;

namespace LawnDart.Backends.Contract.Tests;

[Trait("Category", "Integration")]
public sealed class PostgresAppendClosureTests
{
    [Fact]
    public async Task Restart_FirstAppendWithoutClearingThePool_RetriesOnceAndIsReadableOnce()
    {
        await using var postgres = await StartPostgresAsync();
        var logger = new ListLogger<PostgresEventStore>();
        var store = (await OpenStoreAsync(postgres.ConnectionString, logger)).Store;
        var warmed = "Order:" + Guid.NewGuid().ToString("N");
        await store.AppendAsync(StreamId.Parse(warmed), [ContractEvent.Tick()]);
        Assert.Single(await store.ReadStreamAsync(StreamId.Parse(warmed)));

        await postgres.Container.StopAsync();
        await postgres.Container.StartAsync();
        await WaitUntilAcceptsConnectionsAsync(postgres.ConnectionString);

        var stream = "Order:" + Guid.NewGuid().ToString("N");
        var appended = await store.AppendAsync(StreamId.Parse(stream), [ContractEvent.Tick()]);
        var read = await store.ReadStreamAsync(StreamId.Parse(stream));
        Assert.Single(read);
        Assert.Equal(appended.SequencePositions[0], read[0].SequencePosition);
        Assert.Single(await store.ReadStreamAsync(StreamId.Parse(warmed)));
        var warnings = logger.Entries.Where(entry =>
            entry.Level == LogLevel.Warning
            && entry.Message.Contains("tried once more", StringComparison.Ordinal)).ToArray();
        Assert.Single(warnings);
    }

    [Fact]
    public async Task KillAtCommit_ThrowsUnknown_AndDoesNotRetry()
    {
        await using var postgres = await StartPostgresAsync(maxPoolSize: 10);
        var logger = new ListLogger<PostgresEventStore>();
        var store = (await OpenStoreAsync(postgres.ConnectionString, logger)).Store;
        var attempts = 0;
        store.CommitHook = async (transaction, cancellationToken) =>
        {
            Interlocked.Increment(ref attempts);
            var connection = transaction.Connection ?? throw new InvalidOperationException("The append connection is closed.");
            var pid = connection.ProcessID;
            await TerminateAndWaitUntilGoneAsync(postgres.ConnectionString, pid, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        };

        var stream = "Order:" + Guid.NewGuid().ToString("N");
        var ex = await Assert.ThrowsAsync<AppendOutcomeUnknownException>(() => store.AppendAsync(StreamId.Parse(stream), [ContractEvent.Tick()]));
        Assert.Equal(1, attempts);
        Assert.NotNull(ex.InnerException);
        Assert.Empty(await store.ReadStreamAsync(StreamId.Parse(stream)));
        Assert.DoesNotContain(
            logger.Entries,
            entry => entry.Message.Contains("tried once more", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Restart_VersionConflict_StillThrowsConcurrencyException()
    {
        await using var postgres = await StartPostgresAsync();
        var store = (await OpenStoreAsync(postgres.ConnectionString, logger: null)).Store;
        var stream = "Order:" + Guid.NewGuid().ToString("N");
        await store.AppendAsync(StreamId.Parse(stream), [ContractEvent.Tick()]);

        await postgres.Container.StopAsync();
        await postgres.Container.StartAsync();
        await WaitUntilAcceptsConnectionsAsync(postgres.ConnectionString);

        var ex = await Assert.ThrowsAsync<ConcurrencyException>(() =>
            store.AppendAsync(StreamId.Parse(stream), [ContractEvent.Tick()], expectedVersion: 0));
        Assert.Contains("Expected version 0", ex.Message, StringComparison.Ordinal);
        Assert.Single(await store.ReadStreamAsync(StreamId.Parse(stream)));
    }

    [Fact]
    public async Task ClosureBeforeTheAppendReachesTheServer_RetriesAndSavesOnce()
    {
        await using var harness = await StartProxiedPostgresAsync(PostgresClosureProxy.Mode.BeforeAppendReachesServer);
        var logger = new ListLogger<PostgresEventStore>();
        var opened = await OpenStoreAsync(harness.ProxyConnectionString, logger);
        harness.Proxy.Arm();

        var stream = "Order:" + Guid.NewGuid().ToString("N");
        var appended = await opened.Store.AppendAsync(StreamId.Parse(stream), [ContractEvent.Tick()]);
        var read = await opened.Store.ReadStreamAsync(StreamId.Parse(stream));
        Assert.Single(read);
        Assert.Equal(appended.SequencePositions[0], read[0].SequencePosition);
        Assert.Equal(1, await CountRowsAsync(harness.DirectConnectionString, opened.SchemaName, stream));
        Assert.Contains(
            logger.Entries,
            entry => entry.Level == LogLevel.Warning && entry.Message.Contains("tried once more", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Outbox_ClosureBeforeTheAppendReachesTheServer_RetriesAndSavesOneEventAndOneOutboxRow()
    {
        await using var harness = await StartProxiedPostgresAsync(PostgresClosureProxy.Mode.BeforeAppendReachesServer);
        var logger = new ListLogger<PostgresEventStore>();
        var opened = await OpenStoreAsync(harness.ProxyConnectionString, logger, enableOutbox: true);
        harness.Proxy.Arm();

        var stream = "Order:" + Guid.NewGuid().ToString("N");
        var appended = await opened.Store.AppendAsync(StreamId.Parse(stream), [ContractEvent.Tick()]);
        var read = await opened.Store.ReadStreamAsync(StreamId.Parse(stream));
        Assert.Single(read);
        Assert.Equal(appended.SequencePositions[0], read[0].SequencePosition);
        Assert.True(harness.Proxy.DidPoison);
        await AssertEventAndOutboxCountsAsync(harness.DirectConnectionString, opened.SchemaName, stream, 1);
        Assert.Contains(
            logger.Entries,
            entry => entry.Level == LogLevel.Warning && entry.Message.Contains("tried once more", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ClosureAfterCommit_ExpectedVersion_ReturnsTheSavedAppendOnce()
    {
        await using var harness = await StartProxiedPostgresAsync(PostgresClosureProxy.Mode.AfterCommit);
        var opened = await OpenStoreAsync(harness.ProxyConnectionString, logger: null);
        var stream = "Order:" + Guid.NewGuid().ToString("N");
        harness.Proxy.Arm(appendsToForwardFirst: 1);
        await opened.Store.AppendAsync(StreamId.Parse(stream), [ContractEvent.Tick()]);

        var appended = await opened.Store.AppendAsync(StreamId.Parse(stream), [ContractEvent.Tick()], expectedVersion: 1);
        var read = await opened.Store.ReadStreamAsync(StreamId.Parse(stream));
        Assert.Equal(2, read.Count);
        Assert.Equal(appended.SequencePositions[0], read[1].SequencePosition);
        Assert.Equal(2, appended.LastStreamVersion);
        Assert.Equal(2, await CountRowsAsync(harness.DirectConnectionString, opened.SchemaName, stream));
    }

    [Fact]
    public async Task ClosureAfterCommit_WithoutExpectedVersion_ReturnsTheSavedAppendOnce()
    {
        await using var harness = await StartProxiedPostgresAsync(PostgresClosureProxy.Mode.AfterCommit);
        var opened = await OpenStoreAsync(harness.ProxyConnectionString, logger: null);
        harness.Proxy.Arm();

        var stream = "Order:" + Guid.NewGuid().ToString("N");
        var appended = await opened.Store.AppendAsync(StreamId.Parse(stream), [ContractEvent.Tick()]);
        var read = await opened.Store.ReadStreamAsync(StreamId.Parse(stream));
        Assert.Single(read);
        Assert.Equal(appended.SequencePositions[0], read[0].SequencePosition);
        Assert.Equal(1, await CountRowsAsync(harness.DirectConnectionString, opened.SchemaName, stream));
    }

    [Fact]
    public async Task Outbox_ClosureAfterCommit_ReturnsTheSavedAppendOnce()
    {
        await using var harness = await StartProxiedPostgresAsync(PostgresClosureProxy.Mode.AfterCommit);
        var opened = await OpenStoreAsync(harness.ProxyConnectionString, logger: null, enableOutbox: true);
        harness.Proxy.Arm();

        var stream = "Order:" + Guid.NewGuid().ToString("N");
        var appended = await opened.Store.AppendAsync(StreamId.Parse(stream), [ContractEvent.Tick()]);
        var read = await opened.Store.ReadStreamAsync(StreamId.Parse(stream));
        Assert.Single(read);
        Assert.Equal(appended.SequencePositions[0], read[0].SequencePosition);
        Assert.True(harness.Proxy.DidPoison);
        await AssertEventAndOutboxCountsAsync(harness.DirectConnectionString, opened.SchemaName, stream, 1);
    }

    [Fact]
    public async Task Outbox_ClosureDropReply_ReturnsTheSavedAppendOnce()
    {
        await using var harness = await StartProxiedPostgresAsync(PostgresClosureProxy.Mode.DropReply);
        var opened = await OpenStoreAsync(harness.ProxyConnectionString, logger: null, enableOutbox: true);
        harness.Proxy.Arm();

        var stream = "Order:" + Guid.NewGuid().ToString("N");
        var appended = await opened.Store.AppendAsync(StreamId.Parse(stream), [ContractEvent.Tick()]);
        var read = await opened.Store.ReadStreamAsync(StreamId.Parse(stream));
        Assert.Single(read);
        Assert.Equal(appended.SequencePositions[0], read[0].SequencePosition);
        Assert.True(harness.Proxy.DidPoison);
        await AssertEventAndOutboxCountsAsync(harness.DirectConnectionString, opened.SchemaName, stream, 1);
    }

    [Fact]
    public async Task ClosureAfterCommit_DcbConditionOnItsOwnTag_ReturnsTheSavedAppendOnce()
    {
        await using var harness = await StartProxiedPostgresAsync(PostgresClosureProxy.Mode.AfterCommit);
        var opened = await OpenStoreAsync(harness.ProxyConnectionString, logger: null);
        harness.Proxy.Arm();

        var tag = LawnDart.EventStore.Tag.Parse("own:" + Guid.NewGuid().ToString("N"));
        var appended = await opened.Store.AppendAsync(
            [new TaggedEvent(ContractEvent.Tick(), [tag])],
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(tag))));
        var read = await opened.Store.ReadByQueryAsync(Query.FromItems(QueryItem.ByTags(tag)));
        Assert.Single(read.Events);
        Assert.Equal(appended.SequencePositions[0], read.Events[0].SequencePosition);
        Assert.Equal(-1, appended.LastStreamVersion);
        Assert.Equal(1, await CountTaggedRowsAsync(harness.DirectConnectionString, opened.SchemaName, tag.ToString()));
    }

    [Theory]
    [InlineData(PostgresClosureProxy.Mode.BeforeAppendReachesServer, false)]
    [InlineData(PostgresClosureProxy.Mode.AfterCommit, false)]
    [InlineData(PostgresClosureProxy.Mode.DropReply, false)]
    [InlineData(PostgresClosureProxy.Mode.AfterCommit, true)]
    public async Task ForeignEventId_Closure_SavesOnce_AndDoesNotReturnTheOtherStream(PostgresClosureProxy.Mode mode, bool outbox)
    {
        await using var harness = await StartProxiedPostgresAsync(mode);
        var opened = await OpenStoreAsync(harness.ProxyConnectionString, logger: null, enableOutbox: outbox);
        var id = Guid.NewGuid();
        var envelope = Notice(Envelope(id), outbox);
        var held = "Order:" + Guid.NewGuid().ToString("N");
        var other = "Order:" + Guid.NewGuid().ToString("N");
        var first = await opened.Store.AppendAsync(StreamId.Parse(held), [envelope]);
        harness.Proxy.Arm();

        // Event ids are not unique on Postgres, so the same id on another stream is a new event.
        var second = await opened.Store.AppendAsync(StreamId.Parse(other), [envelope]);
        Assert.True(second.SequencePositions[0] > first.SequencePositions[0]);
        Assert.Equal(1, second.LastStreamVersion);
        Assert.Equal(1, await CountRowsAsync(harness.DirectConnectionString, opened.SchemaName, held));
        Assert.Equal(1, await CountRowsAsync(harness.DirectConnectionString, opened.SchemaName, other));
        Assert.Equal(2, await CountEventIdAsync(harness.DirectConnectionString, opened.SchemaName, id));
        if (outbox)
            await AssertEventAndOutboxCountsAsync(harness.DirectConnectionString, opened.SchemaName, other, 1);
    }

    [Theory]
    [InlineData(PostgresClosureProxy.Mode.BeforeAppendReachesServer, false)]
    [InlineData(PostgresClosureProxy.Mode.AfterCommit, false)]
    [InlineData(PostgresClosureProxy.Mode.DropReply, false)]
    [InlineData(PostgresClosureProxy.Mode.AfterCommit, true)]
    public async Task ForeignIdPlusNewId_SavesTheBatchOnce(PostgresClosureProxy.Mode mode, bool outbox)
    {
        await using var harness = await StartProxiedPostgresAsync(mode);
        var opened = await OpenStoreAsync(harness.ProxyConnectionString, logger: null, enableOutbox: outbox);
        var heldId = Guid.NewGuid();
        var freshId = Guid.NewGuid();
        var held = "Order:" + Guid.NewGuid().ToString("N");
        var other = "Order:" + Guid.NewGuid().ToString("N");
        await opened.Store.AppendAsync(StreamId.Parse(held), [Notice(Envelope(heldId), outbox)]);
        harness.Proxy.Arm();

        var saved = await opened.Store.AppendAsync(
            StreamId.Parse(other),
            [Notice(Envelope(heldId), outbox), Notice(Envelope(freshId), outbox)]);
        Assert.Equal(2, saved.SequencePositions.Count);
        Assert.Equal(2, saved.LastStreamVersion);
        Assert.Equal(1, await CountRowsAsync(harness.DirectConnectionString, opened.SchemaName, held));
        Assert.Equal(2, await CountRowsAsync(harness.DirectConnectionString, opened.SchemaName, other));
        Assert.Equal(1, await CountEventIdAsync(harness.DirectConnectionString, opened.SchemaName, freshId));
        if (outbox)
            await AssertEventAndOutboxCountsAsync(harness.DirectConnectionString, opened.SchemaName, other, 2);
    }

    [Fact]
    public async Task SharedMetadataId_InOneBatch_Closure_SavesBothRows()
    {
        await using var harness = await StartProxiedPostgresAsync(PostgresClosureProxy.Mode.AfterCommit);
        var opened = await OpenStoreAsync(harness.ProxyConnectionString, logger: null, enableOutbox: true);
        var id = Guid.NewGuid();
        var stream = "Order:" + Guid.NewGuid().ToString("N");
        harness.Proxy.Arm();

        var saved = await opened.Store.AppendAsync(StreamId.Parse(stream), [
            Notice(Envelope(id), true),
            Notice(Envelope(id), true)
        ]);

        Assert.Equal(2, saved.SequencePositions.Count);
        Assert.NotEqual(saved.SequencePositions[0], saved.SequencePositions[1]);
        await AssertEventAndOutboxCountsAsync(harness.DirectConnectionString, opened.SchemaName, stream, 2);
    }

    private static AppendEvent Notice(AppendEvent envelope, bool outbox)
        => outbox
            ? envelope.WithOutbound(new OutboundEvent(envelope.EventType, envelope.Payload, envelope.Metadata))
            : envelope;

    private static async Task<int> CountEventIdAsync(string connectionString, string schema, Guid eventId)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            $"SELECT count(*) FROM {Quote(schema)}.events WHERE event_id = @id",
            connection);
        command.Parameters.AddWithValue("id", eventId);
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private static AppendEvent Envelope(Guid id)
    {
        var metadata = Encoding.UTF8.GetBytes($$"""{"EventId":"{{id}}"}""");
        return new AppendEvent("backend-contract.test-event", "{}"u8.ToArray(), metadata);
    }

    private static async Task<OpenedStore> OpenStoreAsync(
        string connectionString,
        ListLogger<PostgresEventStore>? logger,
        bool enableOutbox = false)
    {
        var schema = "a" + Guid.NewGuid().ToString("N");
        PublishedEventMap? published = null;
        if (enableOutbox)
        {
            var catalog = EventTypeCatalog.Materialize([typeof(ContractTestEvent)]);
            published = PublishedEventMap.Create(schema, catalog, events => events.Publish<ContractTestEvent>());
        }

        var store = new PostgresEventStore(
            connectionString,
            options: new PostgresEventStoreOptions
            {
                ConnectionString = connectionString,
                SchemaName = schema,
                Tenancy = Tenancy.Single,
                EnableOutbox = enableOutbox
            },
            logger: logger,
            publishedEvents: published);
        await store.InitializeSchemaAsync();
        return new OpenedStore(store, schema);
    }

    private static async Task AssertEventAndOutboxCountsAsync(
        string connectionString,
        string schema,
        string streamId,
        int expected)
    {
        var events = await CountRowsAsync(connectionString, schema, streamId);
        var outbox = await CountOutboxRowsAsync(connectionString, schema, streamId);
        Assert.Equal(expected, events);
        Assert.Equal(events, outbox);
    }

    private static async Task<int> CountOutboxRowsAsync(string connectionString, string schema, string streamId)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            $"SELECT count(*) FROM {Quote(schema)}.outbox WHERE stream_id = @id",
            connection);
        command.Parameters.AddWithValue("id", streamId.ToString());
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private static async Task<ProxiedPostgres> StartProxiedPostgresAsync(PostgresClosureProxy.Mode mode)
    {
        var hostPort = FreeTcpPort();
        var container = new PostgreSqlBuilder(PostgresTestImage.Current)
            .WithDatabase("lawndart")
            .WithUsername("postgres")
            .WithPassword("postgres")
            .WithPortBinding(hostPort, 5432)
            .Build();
        await container.StartAsync();
        var direct = new NpgsqlConnectionStringBuilder
        {
            Host = "127.0.0.1",
            Port = hostPort,
            Username = "postgres",
            Password = "postgres",
            Database = "lawndart",
            SslMode = SslMode.Disable
        }.ConnectionString;
        var proxy = new PostgresClosureProxy("127.0.0.1", hostPort, mode);
        await proxy.StartAsync();
        var throughProxy = new NpgsqlConnectionStringBuilder(direct)
        {
            Port = proxy.Port,
            SslMode = SslMode.Disable
        }.ConnectionString;
        return new ProxiedPostgres(container, proxy, direct, throughProxy);
    }

    private static async Task<int> CountRowsAsync(string connectionString, string schema, string streamId)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            $"""
            SELECT count(*)
            FROM {Quote(schema)}.events e
            LEFT JOIN {Quote(schema)}.streams s ON s.stream_key = e.stream_key
            WHERE s.stream_id = @id
               OR (e.stream_key = 0 AND (
                    @id = 'dcb' OR @id LIKE '%:dcb'))
            """,
            connection);
        command.Parameters.AddWithValue("id", streamId.ToString());
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private static async Task<int> CountTaggedRowsAsync(string connectionString, string schema, string tag)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            $"SELECT count(*) FROM {Quote(schema)}.events WHERE @tag = ANY(tags)",
            connection);
        command.Parameters.AddWithValue("tag", tag.ToString());
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private static string Quote(string identifier) => "\"" + identifier.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";

    private static async Task<StartedPostgres> StartPostgresAsync(int maxPoolSize = 2)
    {
        var hostPort = FreeTcpPort();
        var container = new PostgreSqlBuilder(PostgresTestImage.Current)
            .WithDatabase("lawndart")
            .WithUsername("postgres")
            .WithPassword("postgres")
            .WithPortBinding(hostPort, 5432)
            .Build();
        await container.StartAsync();
        var connectionString = new NpgsqlConnectionStringBuilder
        {
            Host = "127.0.0.1",
            Port = hostPort,
            Username = "postgres",
            Password = "postgres",
            Database = "lawndart",
            Pooling = true,
            MaxPoolSize = maxPoolSize,
            Timeout = 15,
            CommandTimeout = 15,
            KeepAlive = 0
        }.ConnectionString;
        return new StartedPostgres(container, connectionString);
    }

    private static async Task WaitUntilAcceptsConnectionsAsync(string connectionString)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while (true)
        {
            timeout.Token.ThrowIfCancellationRequested();
            try
            {
                await using var connection = new NpgsqlConnection(connectionString);
                await connection.OpenAsync(timeout.Token);
                await using var command = new NpgsqlCommand("SELECT 1", connection);
                var one = (int)(await command.ExecuteScalarAsync(timeout.Token))!;
                if (one == 1)
                    return;
            }
            catch (Exception ex) when (ex is NpgsqlException or SocketException or IOException or TimeoutException)
            {
            }

            await Task.Delay(20, timeout.Token);
        }
    }

    private static async Task TerminateAndWaitUntilGoneAsync(
        string connectionString,
        int pid,
        CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using (var kill = new NpgsqlCommand("SELECT pg_terminate_backend(@pid)", connection))
        {
            kill.Parameters.AddWithValue("pid", pid);
            var terminated = await kill.ExecuteScalarAsync(cancellationToken);
            if (terminated is not true)
                throw new InvalidOperationException("pg_terminate_backend did not accept the append backend.");
        }

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(15));
        while (true)
        {
            timeout.Token.ThrowIfCancellationRequested();
            await using var check = new NpgsqlCommand(
                "SELECT pid FROM pg_stat_activity WHERE pid = @pid",
                connection);
            check.Parameters.AddWithValue("pid", pid);
            var stillThere = await check.ExecuteScalarAsync(timeout.Token);
            if (stillThere is null or DBNull)
                return;
            await Task.Delay(10, timeout.Token);
        }
    }

    private static int FreeTcpPort()
    {
        var listener = new TcpListener(System.Net.IPAddress.Loopback, 0);
        listener.Start();
        var port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private sealed class StartedPostgres : IAsyncDisposable
    {
        public StartedPostgres(PostgreSqlContainer container, string connectionString)
        {
            Container = container;
            ConnectionString = connectionString;
        }

        public PostgreSqlContainer Container { get; }

        public string ConnectionString { get; }

        public ValueTask DisposeAsync() => Container.DisposeAsync();
    }

    private sealed class ProxiedPostgres : IAsyncDisposable
    {
        public ProxiedPostgres(
            PostgreSqlContainer container,
            PostgresClosureProxy proxy,
            string directConnectionString,
            string proxyConnectionString)
        {
            Container = container;
            Proxy = proxy;
            DirectConnectionString = directConnectionString;
            ProxyConnectionString = proxyConnectionString;
        }

        public PostgreSqlContainer Container { get; }

        public PostgresClosureProxy Proxy { get; }

        public string DirectConnectionString { get; }

        public string ProxyConnectionString { get; }

        public async ValueTask DisposeAsync()
        {
            await Proxy.DisposeAsync();
            await Container.DisposeAsync();
        }
    }

    private sealed class OpenedStore
    {
        public OpenedStore(PostgresEventStore store, string schemaName)
        {
            Store = store;
            SchemaName = schemaName;
        }

        public PostgresEventStore Store { get; }

        public string SchemaName { get; }
    }
}
