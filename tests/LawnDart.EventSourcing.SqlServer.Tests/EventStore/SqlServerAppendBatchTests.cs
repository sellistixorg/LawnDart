using System.Diagnostics;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventStore;
using LawnDart.Publishing;
using LawnDart.TestUtilities;
using Microsoft.Data.SqlClient;
using Testcontainers.MsSql;

namespace LawnDart.EventSourcing.SqlServer.Tests.EventStore;

/// <summary>
/// A SQL Server append is one command. Commit is separate.
/// </summary>
[Trait("Category", "Integration")]
public sealed class SqlServerAppendBatchTests : IAsyncLifetime
{
    private MsSqlContainer? _container;
    private string _connectionString = "";

    public async Task InitializeAsync()
    {
        _container = await MsSqlContainerStartup.StartAsync(() =>
            new MsSqlBuilder(MsSqlTestImage.Server2025)
                .WithPassword("Test123!")
                .Build());
        _connectionString = _container.GetConnectionString();
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
            await _container.DisposeAsync();
    }

    [Fact]
    public async Task StreamAppend_IsOneBatch_AndKeepsEachEventsTags()
    {
        var store = await OpenAsync("batchstream");
        var streamId = "s:" + Guid.NewGuid().ToString("N");
        await store.AppendAsync(StreamId.Parse(streamId), [Event("warmup")]);

        var commands = new List<string>();
        using (Capture(commands))
        {
            await store.AppendAsync(StreamId.Parse(streamId), [Event("warmup", "only:a"), Event("warmup", "only:b")], expectedVersion: 1);
        }

        var batch = Assert.Single(commands);
        AssertOneAppendBatch(batch);
        Assert.True(
            batch.IndexOf("sp_getapplock", StringComparison.OrdinalIgnoreCase)
            < batch.IndexOf("THROW " + SqlServerEventStore.AppendVersionConflictError, StringComparison.Ordinal));
        Assert.True(
            batch.IndexOf("THROW " + SqlServerEventStore.AppendVersionConflictError, StringComparison.Ordinal)
            < batch.IndexOf("sp_sequence_get_range", StringComparison.OrdinalIgnoreCase));

        var stored = await ((IEventLog)store).ReadStreamAsync(StreamId.Parse(streamId));
        Assert.Equal(3, stored.Count);
        Assert.Equal(["only:a"], stored[1].Tags.Select(static t => t.ToString()).ToArray());
        Assert.Equal(["only:b"], stored[2].Tags.Select(static t => t.ToString()).ToArray());
        Assert.Equal(stored[1].SequencePosition + 1, stored[2].SequencePosition);
        Assert.Equal(2, stored[1].StreamVersion);
        Assert.Equal(3, stored[2].StreamVersion);
    }

    [Fact]
    public async Task DcbAppend_IsOneBatch_WithLocksBeforeTheCondition()
    {
        var store = await OpenAsync("batchdcb");
        await store.AppendAsync(StreamId.For("warm", Guid.NewGuid().ToString("N")), [Event("warmup")]);
        // A dynamic consistency boundary append has no stream row, so every append is one batch.
        await store.AppendAsync(
            [Event("warmup", "warm:" + Guid.NewGuid().ToString("N"))],
            AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(LawnDart.EventStore.Tag.Parse("warm:absent")))));
        var tag = "course:" + Guid.NewGuid().ToString("N");

        var commands = new List<string>();
        using (Capture(commands))
        {
            await store.AppendAsync(
                [Event("warmup", tag)],
                AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(LawnDart.EventStore.Tag.Parse(tag + "-absent")))));
        }

        var batch = Assert.Single(commands);
        AssertOneAppendBatch(batch);
        Assert.Contains("sp_getapplock", batch, StringComparison.OrdinalIgnoreCase);
        Assert.True(
            batch.IndexOf("sp_getapplock", StringComparison.OrdinalIgnoreCase)
            < batch.IndexOf("THROW " + SqlServerEventStore.AppendConditionConflictError, StringComparison.Ordinal));
        Assert.True(
            batch.IndexOf("THROW " + SqlServerEventStore.AppendConditionConflictError, StringComparison.Ordinal)
            < batch.IndexOf("sp_sequence_get_range", StringComparison.OrdinalIgnoreCase));
        // The dynamic consistency boundary stream is not in the registry, so its tags are not copied there.
        Assert.DoesNotContain("INSERT INTO [batchdcb].[stream_tags]", batch, StringComparison.Ordinal);
        Assert.DoesNotContain("UPDATE [batchdcb].[streams]", batch, StringComparison.Ordinal);
        Assert.DoesNotContain("INSERT INTO [batchdcb].[streams]", batch, StringComparison.Ordinal);

        await using (var connection = new SqlConnection(_connectionString))
        {
            await connection.OpenAsync();
            await using var command = new SqlCommand(
                """
                SELECT COUNT(*)
                FROM [batchdcb].[stream_tags] AS t
                INNER JOIN [batchdcb].[tags] AS r ON r.tag_id = t.tag_id
                WHERE r.tag = @Tag
                """,
                connection);
            command.Parameters.AddWithValue("@Tag", tag.ToString());
            Assert.Equal(0, Convert.ToInt32(await command.ExecuteScalarAsync()));
        }

        var conflictCommands = new List<string>();
        using (Capture(conflictCommands))
        {
            var conflict = await Assert.ThrowsAsync<ConcurrencyException>(() => store.AppendAsync(
                [Event("warmup", tag)],
                AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(Tag.Parse(tag))))));
            Assert.Null(conflict.ActualPosition);
        }

        Assert.Single(conflictCommands);
    }

    [Fact]
    public async Task SingleTenant_ManyTagCondition_LooksUpIdsForTheAppendTenant()
    {
        // Tenancy.Single still stores one tag id per tenant. A condition with no
        // TenantId must look those ids up for the append tenant, not join tags
        // across tenants. The across-tenant join does not stop when a tag is
        // missing and does not finish a many-tag condition in time.
        var store = await OpenAsync("batchmanycond");
        await store.AppendAsync(StreamId.For("warm", Guid.NewGuid().ToString("N")), [Event("warmup")]);
        var tags = Enumerable.Range(0, 70)
            .Select(static i => Tag.Parse("absent:" + i.ToString("D3")))
            .ToArray();

        var commands = new List<string>();
        using (Capture(commands))
        {
            await store.AppendAsync(
                [Event("warmup", "held:1")],
                AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(tags))));
        }

        var batch = Assert.Single(commands);
        AssertOneAppendBatch(batch);
        Assert.Contains(
            "tenant_key = @condTenantKey AND tag = @CTag0 COLLATE Latin1_General_100_BIN2",
            batch,
            StringComparison.Ordinal);
        Assert.Contains("et0.tag_id = @CId0", batch, StringComparison.Ordinal);
        Assert.Contains("@CId0 IS NOT NULL", batch, StringComparison.Ordinal);
        Assert.DoesNotContain("et0.tag_id = cg0.tag_id", batch, StringComparison.Ordinal);
        Assert.DoesNotContain("cg0.tag = @CTag0", batch, StringComparison.Ordinal);
    }

    [Fact]
    public async Task DcbAppend_UsesStreamKeyZero_AndWritesNoStreamRow()
    {
        var store = await OpenAsync("batchdcbrow");
        var condition = AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(Tag.Parse("row:absent"))));
        await store.AppendAsync([Event("warmup", "row:a")], condition);
        await store.AppendAsync([Event("warmup", "row:b")], condition);

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var streams = new SqlCommand("SELECT COUNT(*) FROM [batchdcbrow].[streams]", connection);
        Assert.Equal(0, Convert.ToInt32(await streams.ExecuteScalarAsync()));
        await using var events = new SqlCommand(
            "SELECT COUNT(*) FROM [batchdcbrow].[events] WHERE [stream_key] = 0", connection);
        Assert.Equal(2, Convert.ToInt32(await events.ExecuteScalarAsync()));

        var stored = (await ((IEventLog)store).ReadByQueryAsync(Query.ForAllTenants())).Events;
        Assert.Equal(2, stored.Count);
        Assert.All(stored, e => Assert.True(e.StreamId.IsDcb));
    }

    [Fact]
    public async Task EmptyAfter_TagCondition_PlanDoesNotReferenceEvents()
    {
        var store = await OpenAsync("batchplan");
        var tag = "course:" + Guid.NewGuid().ToString("N");
        var other = "student:" + Guid.NewGuid().ToString("N");
        await store.AppendAsync(
            StreamId.For("s", Guid.NewGuid().ToString("N")),
            [Event("warmup", tag), Event("warmup", tag, other)]);

        var (text, parameters) = store.PreviewAppendCondition(
            AppendCondition.FailIfMatches(Query.FromItems(
                QueryItem.ByTags(Tag.Parse(tag)),
                QueryItem.ByTypeAndTags(["warmup"], [Tag.Parse(tag), Tag.Parse(other)]))));

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using (var command = new SqlCommand(text, connection))
        {
            foreach (var parameter in parameters)
                command.Parameters.Add(parameter);
            var thrown = await Assert.ThrowsAsync<SqlException>(() => command.ExecuteNonQueryAsync());
            Assert.Contains(
                thrown.Errors.Cast<SqlError>(),
                error => error.Number == SqlServerEventStore.AppendConditionConflictError);
        }

        await using var planCommand = new SqlCommand(
            """
            SELECT TOP 1 CAST(qp.query_plan AS nvarchar(max))
            FROM sys.dm_exec_query_stats AS qs
            CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) AS st
            CROSS APPLY sys.dm_exec_query_plan(qs.plan_handle) AS qp
            WHERE st.text LIKE N'%event_tags%'
              AND st.text LIKE N'%Append condition failed%'
            ORDER BY qs.last_execution_time DESC
            """,
            connection);
        var plan = Convert.ToString(await planCommand.ExecuteScalarAsync()) ?? "";
        Directory.CreateDirectory("/tmp/lawndart-tag-plans");
        await File.WriteAllTextAsync("/tmp/lawndart-tag-plans/empty-after-condition.xml", plan);
        Assert.Contains("event_tags", plan, StringComparison.Ordinal);
        Assert.DoesNotContain("Table=\"[events]\"", plan, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TagMatch_CaseAndAccent_StayDistinct()
    {
        var store = await OpenAsync("tagmatch");
        var streamId = "s:" + Guid.NewGuid().ToString("N");
        await store.AppendAsync(StreamId.Parse(streamId), [
            Event("warmup", "Student:1"),
            Event("warmup", "student:1"),
            Event("warmup", "name:café"),
            Event("warmup", "name:cafe")
        ]);

        var log = (IEventLog)store;
        Assert.Equal(1, await CountAsync(log, "Student:1"));
        Assert.Equal(1, await CountAsync(log, "student:1"));
        Assert.Equal(1, await CountAsync(log, "name:café"));
        Assert.Equal(1, await CountAsync(log, "name:cafe"));
    }

    private static async Task<int> CountAsync(IEventLog log, string tag)
    {
        var page = await log.ReadByQueryAsync(Query.FromItems(QueryItem.ByTags(Tag.Parse(tag))), limit: 10);
        return page.Events.Count;
    }

    [Fact]
    public async Task WrongExpectedVersion_ConflictsWithoutASecondVersionRead()
    {
        var store = await OpenAsync("batchver");
        var streamId = "s:" + Guid.NewGuid().ToString("N");
        await store.AppendAsync(StreamId.Parse(streamId), [Event("first")]);

        var conflict = await Assert.ThrowsAsync<ConcurrencyException>(() =>
            store.AppendAsync(StreamId.Parse(streamId), [Event("second")], expectedVersion: 0));
        Assert.Equal(0, conflict.ExpectedPosition);
        Assert.Equal(1, conflict.ActualPosition);
        Assert.Null(conflict.InnerException);

        var stored = await ((IEventLog)store).ReadStreamAsync(StreamId.Parse(streamId));
        Assert.Single(stored);
    }

    [Fact]
    public async Task OutboxRows_GoInTheSameBatch()
    {
        var schema = "batchout";
        var store = await OpenAsync(schema, enableOutbox: true);
        var writer = new LawnDart.EventSourcing.SqlServer.Outbox.SqlServerOutboxWriter(
            _connectionString, schemaName: schema);
        await writer.InitializeSchemaAsync();
        await store.AppendAsync(StreamId.For("warm", Guid.NewGuid().ToString("N")), [Event("warmup")]);

        var commands = new List<string>();
        using (Capture(commands))
        {
            await store.AppendAsync(StreamId.For("out", Guid.NewGuid().ToString("N")), [
                Event("warmup").WithOutbound(new OutboundEvent("notice", "{}"u8.ToArray())),
                Event("warmup")
            ]);
        }

        var batch = Assert.Single(commands);
        AssertOneAppendBatch(batch);
        Assert.Contains("Outbox", batch, StringComparison.Ordinal);

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(
            $"SELECT COUNT(*) FROM [{schema}].[Outbox]", connection);
        Assert.Equal(1, Convert.ToInt32(await command.ExecuteScalarAsync()));
    }

    private async Task<SqlServerEventStore> OpenAsync(string schema, bool enableOutbox = false)
    {
        var store = new SqlServerEventStore(
            _connectionString,
            options: new SqlServerEventStoreOptions
            {
                SchemaName = schema,
                Tenancy = Tenancy.Single,
                EnableOutbox = enableOutbox
            });
        await store.InitializeSchemaAsync();
        return store;
    }

    private static AppendEvent Event(string type, params string[] tags)
        => new(type, "{}"u8.ToArray(), tags: tags.Select(Tag.Parse).ToArray());

    private static IDisposable Capture(List<string> commands)
        => new CommandCapture(commands);

    private static void AssertOneAppendBatch(string batch)
    {
        Assert.Contains("sp_getapplock", batch, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(1, CountOf(batch, "sp_sequence_get_range"));
        Assert.DoesNotContain("SELECT NEXT VALUE FOR", batch, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("TABLE (", batch, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("CREATE TABLE #", batch, StringComparison.OrdinalIgnoreCase);
        Assert.True(
            batch.IndexOf("sp_getapplock", StringComparison.OrdinalIgnoreCase)
            < batch.IndexOf("sp_sequence_get_range", StringComparison.OrdinalIgnoreCase));
    }

    private static int CountOf(string text, string value)
    {
        var count = 0;
        var index = 0;
        while ((index = text.IndexOf(value, index, StringComparison.OrdinalIgnoreCase)) >= 0)
        {
            count++;
            index += value.Length;
        }

        return count;
    }

    private sealed class CommandCapture : IObserver<DiagnosticListener>, IDisposable
    {
        private readonly List<string> _commands;
        private readonly List<IDisposable> _subscriptions = [];
        private readonly IDisposable _all;

        public CommandCapture(List<string> commands)
        {
            _commands = commands;
            _all = DiagnosticListener.AllListeners.Subscribe(this);
        }

        public void OnNext(DiagnosticListener value)
            => _subscriptions.Add(value.Subscribe(new CommandObserver(_commands)));

        public void OnError(Exception error)
        {
        }

        public void OnCompleted()
        {
        }

        public void Dispose()
        {
            _all.Dispose();
            foreach (var subscription in _subscriptions)
                subscription.Dispose();
        }
    }

    private sealed class CommandObserver : IObserver<KeyValuePair<string, object?>>
    {
        private readonly List<string> _commands;

        public CommandObserver(List<string> commands) => _commands = commands;

        public void OnNext(KeyValuePair<string, object?> value)
        {
            if (!string.Equals(value.Key, "Microsoft.Data.SqlClient.WriteCommandBefore", StringComparison.Ordinal))
                return;

            var command = value.Value?.GetType().GetProperty("Command")?.GetValue(value.Value) as SqlCommand;
            _commands.Add(command?.CommandText ?? "");
        }

        public void OnError(Exception error)
        {
        }

        public void OnCompleted()
        {
        }
    }
}
