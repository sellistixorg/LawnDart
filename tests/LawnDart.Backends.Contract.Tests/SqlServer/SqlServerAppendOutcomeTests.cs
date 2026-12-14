using System.Reflection;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.Metadata;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventStore;
using LawnDart.Publishing;
using Microsoft.Data.SqlClient;
using Testcontainers.MsSql;
using Xunit;

namespace LawnDart.Backends.Contract.Tests;

[CollectionDefinition(Name)]
public sealed class SqlAppendOutcomeCollection : ICollectionFixture<SqlAppendOutcomeFixture>
{
    public const string Name = "SqlAppendOutcome";
}

public sealed class SqlAppendOutcomeFixture : IAsyncLifetime
{
    public MsSqlContainer Container { get; private set; } = null!;

    public string ConnectionString => Container.GetConnectionString();

    public async Task InitializeAsync()
    {
        Container = await MsSqlContainerStartup.StartAsync(() =>
            new MsSqlBuilder(MsSqlTestImage.Current)
                .WithPassword("Test123!")
                .Build());
    }

    public async Task DisposeAsync() => await Container.DisposeAsync();
}

/// <summary>
/// What the caller sees when the connection fails around commit, and what is stored.
/// </summary>
[Collection(SqlAppendOutcomeCollection.Name)]
[Trait("Category", "Integration")]
public sealed class SqlServerAppendOutcomeTests
{
    private readonly SqlAppendOutcomeFixture _fixture;
    private string _connectionString = "";

    public SqlServerAppendOutcomeTests(SqlAppendOutcomeFixture fixture) => _fixture = fixture;

    [Fact]
    public async Task LostReply_AfterCommit_ReturnsTheLandedAppend_AndDoesNotRetry()
    {
        var store = await OpenAsync();
        var attempts = 0;
        store.CommitHook = async (transaction, token) =>
        {
            attempts++;
            await transaction.CommitAsync(token);
            throw new InvalidOperationException("commit reply lost");
        };

        var stream = Stream();
        var result = await store.AppendAsync(stream, [ContractEvent.Tick()]);

        Assert.Equal(1, attempts);
        Assert.Equal(result.SequencePositions[0], (await store.ReadStreamAsync(stream))[0].SequencePosition);
        Assert.Equal(1, await CountEventsAsync(store));
    }

    [Fact]
    public async Task LostReply_WhenCallerCancelsAfterCommit_ReturnsTheLandedAppend()
    {
        var store = await OpenAsync();
        var attempts = 0;
        using var cts = new CancellationTokenSource();
        store.CommitHook = async (transaction, token) =>
        {
            attempts++;
            await transaction.CommitAsync(token);
            cts.Cancel();
            throw new InvalidOperationException("commit reply lost");
        };

        var stream = Stream();
        var result = await store.AppendAsync(stream, [ContractEvent.Tick()], cancellationToken: cts.Token);

        Assert.Equal(1, attempts);
        Assert.Equal(result.SequencePositions[0], (await store.ReadStreamAsync(stream))[0].SequencePosition);
        Assert.Equal(1, await CountEventsAsync(store));
    }

    [Fact]
    public async Task CancelledDuringCommit_BeforeTheServerCommit_ThrowsOperationCanceled_AndALaterAppendIsStoredOnce()
    {
        var store = await OpenAsync();
        var attempts = 0;
        using var cts = new CancellationTokenSource();
        var eventId = Guid.CreateVersion7();
        var metadata = System.Text.Encoding.UTF8.GetBytes("{\"EventId\":\"" + eventId.ToString("D") + "\"}");
        var one = new AppendEvent("OrderPlaced", "{}"u8.ToArray(), metadata);
        store.CommitHook = (_, token) =>
        {
            attempts++;
            cts.Cancel();
            throw new OperationCanceledException(token);
        };

        var stream = Stream();
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            store.AppendAsync(stream, [one], cancellationToken: cts.Token));
        Assert.Equal(1, attempts);
        Assert.Equal(0, await CountEventsAsync(store));

        store.CommitHook = null;
        await store.AppendAsync(stream, [one]);
        Assert.Equal(1, await CountEventsAsync(store));
        Assert.Equal(1, attempts);
        Assert.Equal(eventId, Assert.Single(await EventIdsAsync(store)));
    }

    [Fact]
    public async Task CancelledBeforeTheCommitIsAttempted_ThrowsOperationCanceled()
    {
        var store = await OpenAsync();
        using var cts = new CancellationTokenSource();
        store.BeforeAppendCommit = token =>
        {
            cts.Cancel();
            token.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        };

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            store.AppendAsync(Stream(), [ContractEvent.Tick()], cancellationToken: cts.Token));
        Assert.Equal(0, await CountEventsAsync(store));
    }

    [Fact]
    public async Task LostReply_WithAnOutboxRow_StoresOneOutboxRow()
    {
        var store = await OpenAsync(enableOutbox: true);
        var attempts = 0;
        store.CommitHook = async (transaction, token) =>
        {
            attempts++;
            await transaction.CommitAsync(token);
            throw new InvalidOperationException("commit reply lost");
        };

        var outbound = new OutboundEvent("order-placed", "{}"u8.ToArray());
        var appended = new AppendEvent("OrderPlaced", "{}"u8.ToArray(), outbound: outbound);
        var result = await store.AppendAsync(Stream(), [appended]);

        Assert.Equal(1, attempts);
        Assert.Equal(1, await CountEventsAsync(store));
        Assert.Equal(1, await CountAsync(store, "outbox"));
        Assert.Equal(result.SequencePositions[0], await ScalarAsync<long>(store, "SELECT global_position FROM {outbox}"));
    }

    [Fact]
    public async Task CommitThrowsBeforeCommit_RethrowsOriginal_AndALaterAppendIsStoredOnce()
    {
        var store = await OpenAsync();
        var attempts = 0;
        store.CommitHook = (_, _) =>
        {
            attempts++;
            throw new InvalidOperationException("commit did not finish");
        };

        var eventId = Guid.CreateVersion7();
        var metadata = System.Text.Encoding.UTF8.GetBytes("{\"EventId\":\"" + eventId.ToString("D") + "\"}");
        var one = new AppendEvent("OrderPlaced", "{}"u8.ToArray(), metadata);
        var stream = Stream();
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => store.AppendAsync(stream, [one]));
        Assert.Equal("commit did not finish", ex.Message);
        Assert.Equal(1, attempts);
        Assert.Equal(0, await CountEventsAsync(store));

        store.CommitHook = null;
        await store.AppendAsync(stream, [one]);
        Assert.Equal(1, await CountEventsAsync(store));
        Assert.Equal(1, attempts);
        Assert.Equal(eventId, Assert.Single(await EventIdsAsync(store)));
    }

    [Fact]
    public async Task KillAtCommit_RethrowsOriginal_AndDoesNotRetry()
    {
        var store = await OpenAsync();
        var attempts = 0;
        store.CommitHook = async (transaction, token) =>
        {
            attempts++;
            var session = Convert.ToInt32(await ScalarOnAsync(transaction, "SELECT @@SPID", token));
            await KillSessionAndWaitAsync(session);
            await transaction.CommitAsync(token);
        };

        var ex = await Assert.ThrowsAnyAsync<Exception>(() => store.AppendAsync(Stream(), [ContractEvent.Tick()]));

        Assert.IsType<SqlException>(ex);
        Assert.Equal(1, attempts);
        Assert.Equal(0, await CountEventsAsync(store));
    }

    [Fact]
    public async Task LostReply_WhenReadBackFails_ThrowsUnknown_AndDoesNotRetry()
    {
        var store = await OpenAsync();
        var attempts = 0;
        store.FailAppendReadBack = true;
        store.CommitHook = async (transaction, token) =>
        {
            attempts++;
            await transaction.CommitAsync(token);
            throw new InvalidOperationException("commit reply lost");
        };

        var ex = await Assert.ThrowsAsync<AppendOutcomeUnknownException>(() => store.AppendAsync(Stream(), [ContractEvent.Tick()]));

        Assert.Contains("run the append condition's query, before sending it again", ex.Message, StringComparison.Ordinal);
        Assert.IsType<InvalidOperationException>(ex.InnerException);
        Assert.Equal(1, attempts);
        Assert.Equal(1, await CountEventsAsync(store));
    }

    [Fact]
    public async Task UnknownThenExpectedVersion_ThrowsConcurrencyException_AndStoresOne()
    {
        var store = await OpenAsync();
        ArmLostReplyWithFailedReadBack(store);
        var stream = Stream();
        await Assert.ThrowsAsync<AppendOutcomeUnknownException>(() => store.AppendAsync(stream, [ContractEvent.Tick()]));
        Disarm(store);

        var ex = await Assert.ThrowsAsync<ConcurrencyException>(() =>
            store.AppendAsync(stream, [ContractEvent.Tick()], expectedVersion: 0));

        Assert.Contains("Expected version 0", ex.Message, StringComparison.Ordinal);
        Assert.Equal(1, await CountEventsAsync(store));
    }

    [Fact]
    public async Task UnknownThenOwnTagCondition_IsRefusedByTheCondition_AndStoresOne()
    {
        var store = await OpenAsync(Tenancy.Shared);
        ArmLostReplyWithFailedReadBack(store);
        var tag = Tag.Parse("order:" + Guid.NewGuid().ToString("N"));
        var condition = AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(tag)).ForTenant("acme"));
        var metadata = new EventMetadata { TenantId = "acme" };
        await Assert.ThrowsAsync<AppendOutcomeUnknownException>(() => store.AppendAsync(
            [new TaggedEvent(ContractEvent.Tick(), [tag])],
            condition,
            metadata));
        Disarm(store);

        await Assert.ThrowsAsync<ConcurrencyException>(() => store.AppendAsync(
            [new TaggedEvent(ContractEvent.Tick(), [tag])],
            condition,
            metadata));

        Assert.Equal(1, await CountEventsAsync(store));
    }

    [Fact]
    public async Task UnknownThenNoVersionAndNoCondition_StoresTheSameEventIdAgain()
    {
        var store = await OpenAsync();
        var eventId = Guid.CreateVersion7();
        var metadata = System.Text.Encoding.UTF8.GetBytes("{\"EventId\":\"" + eventId.ToString("D") + "\"}");
        var stream = Stream();
        ArmLostReplyWithFailedReadBack(store);
        await Assert.ThrowsAsync<AppendOutcomeUnknownException>(() => store.AppendAsync(
            stream,
            [new AppendEvent("OrderPlaced", "{}"u8.ToArray(), metadata)]));
        Disarm(store);

        await store.AppendAsync(stream, [new AppendEvent("OrderPlaced", "{}"u8.ToArray(), metadata)]);

        var ids = await EventIdsAsync(store);
        Assert.Equal(2, ids.Count);
        Assert.All(ids, id => Assert.Equal(eventId, id));
    }

    [Fact]
    public async Task KilledPooledSessions_NextAppendIsStoredAtMostOnce()
    {
        // Stopping the container left the next append unable to find the server.
        // Killing the idle pooled sessions is the check. The next append either
        // throws or stores one row. The first append stays stored once.
        var store = await OpenAsync();
        var first = Stream();
        await store.AppendAsync(first, [ContractEvent.Tick()]);
        await KillSleepingSessionsAsync();

        var second = Stream();
        Exception? error = null;
        try
        {
            await store.AppendAsync(second, [ContractEvent.Tick()]);
        }
        catch (Exception ex)
        {
            error = ex;
        }

        Assert.Equal(1, await CountStreamAsync(store, first));
        if (error is null)
            Assert.Equal(1, await CountStreamAsync(store, second));
        else
        {
            Assert.IsType<SqlException>(error);
            Assert.Equal(0, await CountStreamAsync(store, second));
        }
    }

    [Fact]
    public async Task TransientErrorBeforeTheBatch_RetriesWithinMaxRetryCount_AndStoresOne()
    {
        var store = await OpenAsync(maxRetryCount: 3, retryDelay: TimeSpan.FromMilliseconds(1));
        var failures = 0;
        store.FailAppendBeforeBatch = () =>
        {
            if (failures++ == 0)
                return SqlExceptions.Deadlock();
            return null;
        };

        await store.AppendAsync(Stream(), [ContractEvent.Tick()]);

        Assert.Equal(2, failures);
        Assert.Equal(1, await CountEventsAsync(store));
    }

    [Fact]
    public async Task TransientErrorAfterCommitWasAttempted_IsNotRetried()
    {
        var store = await OpenAsync(maxRetryCount: 3, retryDelay: TimeSpan.FromMilliseconds(1));
        var attempts = 0;
        store.CommitHook = (_, _) =>
        {
            attempts++;
            throw SqlExceptions.Deadlock();
        };

        var ex = await Assert.ThrowsAsync<SqlException>(() => store.AppendAsync(Stream(), [ContractEvent.Tick()]));

        Assert.Equal(1205, ex.Number);
        Assert.Equal(1, attempts);
        Assert.Equal(0, await CountEventsAsync(store));
    }

    [Fact]
    public async Task ReadCommittedSnapshot_PlainReadMissesAnOpenAppend_LockingReadWaits()
    {
        var database = "rcsi" + Guid.NewGuid().ToString("N");
        await ExecuteMasterAsync(_fixture.ConnectionString, $"""
            CREATE DATABASE [{database}];
            ALTER DATABASE [{database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE;
            """);
        var builder = new SqlConnectionStringBuilder(_fixture.ConnectionString) { InitialCatalog = database };
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            var store = await OpenAsync(connectionString: builder.ConnectionString);
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            store.BeforeAppendCommit = async token =>
            {
                entered.TrySetResult();
                await release.Task.WaitAsync(token);
            };

            var append = store.AppendAsync(Stream(), [ContractEvent.Tick()]);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(15));
            var position = await ReservedPositionAsync(store);
            var plain = await ScalarAsync<int>(
                store,
                "SELECT COUNT(*) FROM {events} WHERE global_position = " + position.ToString(System.Globalization.CultureInfo.InvariantCulture));
            Assert.Equal(0, plain);

            var locking = LockingCountAsync(store, position);
            await WaitUntilLockingAsync(store);
            release.TrySetResult();
            Assert.Equal(1, await locking.WaitAsync(TimeSpan.FromSeconds(15)));
            await append;
            Assert.Equal(1, await CountEventsAsync(store));
        }
        finally
        {
            release.TrySetResult();
            await ExecuteMasterAsync(_fixture.ConnectionString, $"""
                ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
                DROP DATABASE [{database}];
                """);
        }
    }

    private async Task<SqlServerEventStore> OpenAsync(
        Tenancy tenancy = Tenancy.Single,
        bool enableOutbox = false,
        int maxRetryCount = 3,
        TimeSpan? retryDelay = null,
        string? connectionString = null)
    {
        var schema = "a" + Guid.NewGuid().ToString("N");
        _connectionString = connectionString ?? _fixture.ConnectionString;
        var options = new SqlServerEventStoreOptions
        {
            SchemaName = schema,
            Tenancy = tenancy,
            EnableOutbox = enableOutbox,
            MaxRetryCount = maxRetryCount,
            RetryDelay = retryDelay ?? TimeSpan.FromMilliseconds(1),
            ConnectionString = _connectionString
        };
        var store = new SqlServerEventStore(_connectionString, options: options);
        await store.InitializeSchemaAsync();
        return store;
    }

    private static void ArmLostReplyWithFailedReadBack(SqlServerEventStore store)
    {
        store.FailAppendReadBack = true;
        store.CommitHook = async (transaction, token) =>
        {
            await transaction.CommitAsync(token);
            throw new InvalidOperationException("commit reply lost");
        };
    }

    private static void Disarm(SqlServerEventStore store)
    {
        store.FailAppendReadBack = false;
        store.CommitHook = null;
    }

    private static StreamId Stream() => StreamId.For("Order", Guid.NewGuid().ToString("N"));

    private async Task<int> CountEventsAsync(SqlServerEventStore store) => await CountAsync(store, "events");

    private async Task<long> ReservedPositionAsync(SqlServerEventStore store)
    {
        var schema = SchemaName(store);
        await using var connection = await OpenConnectionAsync();
        await using var command = new SqlCommand(
            """
            SELECT CONVERT(bigint, seq.last_used_value)
            FROM sys.sequences seq
            INNER JOIN sys.schemas s ON s.schema_id = seq.schema_id
            WHERE s.name = @schema AND seq.name = N'event_position'
            """,
            connection);
        command.Parameters.AddWithValue("@schema", schema);
        return Convert.ToInt64(await command.ExecuteScalarAsync());
    }

    private async Task<int> CountStreamAsync(SqlServerEventStore store, StreamId stream, string? connectionString = null)
    {
        var sql = "SELECT COUNT(*) FROM " + Qualified(store, "events") + " e INNER JOIN " + Qualified(store, "streams")
            + " s ON s.stream_key = e.stream_key WHERE s.stream_id = @id";
        await using var connection = await OpenConnectionAsync(connectionString);
        await using var command = new SqlCommand(sql, connection);
        command.Parameters.AddWithValue("@id", stream.ToString());
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private async Task<int> CountAsync(SqlServerEventStore store, string table)
        => await ScalarAsync<int>(store, "SELECT COUNT(*) FROM {table}".Replace("{table}", Qualified(store, table)));

    private async Task<T> ScalarAsync<T>(SqlServerEventStore store, string sql)
    {
        sql = sql.Replace("{events}", Qualified(store, "events")).Replace("{outbox}", Qualified(store, "outbox"));
        await using var connection = await OpenConnectionAsync();
        await using var command = new SqlCommand(sql, connection);
        var value = await command.ExecuteScalarAsync();
        return (T)Convert.ChangeType(value, typeof(T))!;
    }

    private static async Task<object> ScalarOnAsync(SqlTransaction transaction, string sql, CancellationToken token)
    {
        await using var command = new SqlCommand(sql, transaction.Connection, transaction);
        return (await command.ExecuteScalarAsync(token))!;
    }

    private async Task<List<Guid>> EventIdsAsync(SqlServerEventStore store)
    {
        await using var connection = await OpenConnectionAsync();
        await using var command = new SqlCommand(
            "SELECT event_id FROM " + Qualified(store, "events") + " ORDER BY global_position",
            connection);
        var reader = await command.ExecuteReaderAsync();
        var ids = new List<Guid>();
        while (await reader.ReadAsync())
            ids.Add(reader.GetGuid(0));
        return ids;
    }

    private async Task KillSleepingSessionsAsync()
    {
        await using var connection = await OpenConnectionAsync();
        var ids = new List<int>();
        await using (var list = new SqlCommand(
            """
            SELECT session_id
            FROM sys.dm_exec_sessions
            WHERE session_id <> @@SPID AND status = N'sleeping' AND is_user_process = 1
            """,
            connection))
        {
            var reader = await list.ExecuteReaderAsync();
            await using (reader)
            {
                while (await reader.ReadAsync())
                    ids.Add(Convert.ToInt32(reader.GetValue(0)));
            }
        }

        foreach (var id in ids)
        {
            try
            {
                await using var kill = new SqlCommand("KILL " + id.ToString(System.Globalization.CultureInfo.InvariantCulture), connection);
                await kill.ExecuteNonQueryAsync();
            }
            catch (SqlException)
            {
                // The session ended between the list and the kill.
            }
        }
    }

    private async Task KillSessionAndWaitAsync(int sessionId)
    {
        await using var connection = await OpenConnectionAsync();
        await using (var kill = new SqlCommand("KILL " + sessionId.ToString(System.Globalization.CultureInfo.InvariantCulture), connection))
            await kill.ExecuteNonQueryAsync();

        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (DateTime.UtcNow < deadline)
        {
            await using var check = new SqlCommand(
                "SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE session_id = @id",
                connection);
            check.Parameters.AddWithValue("@id", sessionId);
            if (Convert.ToInt32(await check.ExecuteScalarAsync()) == 0)
                return;
            await Task.Delay(50);
        }

        throw new TimeoutException("The killed session was still present.");
    }

    private async Task<int> LockingCountAsync(SqlServerEventStore store, long position)
    {
        await using var connection = await OpenConnectionAsync();
        var sql = "SELECT COUNT(*) FROM " + Qualified(store, "events")
            + " WITH (READCOMMITTEDLOCK) WHERE global_position = @position";
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 60 };
        command.Parameters.AddWithValue("@position", position);
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private async Task WaitUntilLockingAsync(SqlServerEventStore store)
    {
        _ = store;
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (DateTime.UtcNow < deadline)
        {
            await using var connection = await OpenConnectionAsync();
            await using var command = new SqlCommand(
                """
                SELECT COUNT(*)
                FROM sys.dm_exec_requests
                WHERE wait_type LIKE 'LCK%' AND session_id <> @@SPID
                """,
                connection);
            if (Convert.ToInt32(await command.ExecuteScalarAsync()) > 0)
                return;
            await Task.Delay(50);
        }

        throw new TimeoutException("The locking read did not wait.");
    }

    private static async Task ExecuteMasterAsync(string connectionString, string sql)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private async Task<SqlConnection> OpenConnectionAsync(string? connectionString = null)
    {
        var connection = new SqlConnection(connectionString ?? _connectionString);
        await connection.OpenAsync();
        return connection;
    }

    private static string SchemaName(SqlServerEventStore store)
    {
        var qualified = store.QualifiedEventsTable.Trim('[', ']');
        var dot = qualified.IndexOf("].[", StringComparison.Ordinal);
        return dot < 0 ? qualified : qualified[..dot];
    }

    private static string Qualified(SqlServerEventStore store, string table)
    {
        var schema = store.QualifiedEventsTable;
        var dot = schema.LastIndexOf('.');
        return schema[..dot] + ".[" + table + "]";
    }
}

file static class SqlExceptions
{
    internal static SqlException Deadlock() => Create(1205, "deadlock");

    private static SqlException Create(int number, string message)
    {
        var error = CreateError(number, message);
        var collection = Activator.CreateInstance(typeof(SqlErrorCollection), nonPublic: true)
            ?? throw new InvalidOperationException("SqlErrorCollection has no private constructor.");
        var add = typeof(SqlErrorCollection).GetMethod("Add", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("SqlErrorCollection.Add is missing.");
        add.Invoke(collection, [error]);
        var create = typeof(SqlException).GetMethods(BindingFlags.Static | BindingFlags.NonPublic)
            .First(method => method.Name == "CreateException" && method.GetParameters().Length == 2);
        return (SqlException)create.Invoke(null, [collection, "10.0.0"])!;
    }

    private static object CreateError(int number, string message)
    {
        var flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var constructor = typeof(SqlError).GetConstructor(
            flags,
            binder: null,
            [typeof(int), typeof(byte), typeof(byte), typeof(string), typeof(string), typeof(string), typeof(int), typeof(Exception)],
            modifiers: null) ?? throw new InvalidOperationException("SqlError constructor was not found.");
        return constructor.Invoke([number, (byte)1, (byte)16, "server", message, "", 1, null]);
    }
}
