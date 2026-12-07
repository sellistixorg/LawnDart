using System.Collections.Concurrent;
using System.Text;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventSourcing.Postgres.Outbox;
using LawnDart.EventStore;
using LawnDart.Outbox;
using LawnDart.Publishing;
using Npgsql;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>
/// Outbox and inbox behavior that the shared contract suite does not cover.
/// </summary>
[Collection("PostgresContract")]
[Trait("Category", "Integration")]
public sealed class PostgresOutboxInboxTests
{
    /// <summary>
    /// Arguments of the current <c>append_to_stream</c>. Setup must leave exactly one
    /// function of this name, with this many arguments.
    /// </summary>
    private const int CurrentAppendArgumentCount = 40;

    private readonly PostgresContractFixture _fixture;

    public PostgresOutboxInboxTests(PostgresContractFixture fixture) => _fixture = fixture;

    [Fact]
    public async Task TwoProcessors_ClaimDisjointRows()
    {
        var writer = await _fixture.Backend.OpenOutboxAsync(ContractStores.Isolated());
        for (var i = 1; i <= 20; i++)
            await writer.WriteAsync(Message(i));

        var claimed = new ConcurrentBag<Guid>();
        var tasks = Enumerable.Range(0, 8).Select(async _ =>
        {
            foreach (var row in await writer.GetUnprocessedAsync(5))
                claimed.Add(row.Id);
        });
        await Task.WhenAll(tasks);

        var ids = claimed.ToArray();
        Assert.Equal(20, ids.Length);
        Assert.Equal(20, ids.Distinct().Count());
    }

    [Fact]
    public async Task ExpiredClaim_IsClaimedAgain()
    {
        var options = ContractStores.Isolated(outboxClaimLease: TimeSpan.FromHours(1));
        var writer = (PostgresOutboxWriter)await _fixture.Backend.OpenOutboxAsync(options);
        var message = Message(1);
        await writer.WriteAsync(message);
        Assert.Equal(message.Id, Assert.Single(await writer.GetUnprocessedAsync(10)).Id);
        Assert.Empty(await writer.GetUnprocessedAsync(10));

        await using var connection = new NpgsqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        await using var expire = new NpgsqlCommand(
            $"UPDATE {writer.QualifiedTableName} SET claimed_until = clock_timestamp() - interval '1 second' WHERE global_position = @position",
            connection);
        expire.Parameters.AddWithValue("position", message.SequencePosition);
        Assert.Equal(1, await expire.ExecuteNonQueryAsync());

        Assert.Equal(message.Id, Assert.Single(await writer.GetUnprocessedAsync(10)).Id);
    }

    [Fact]
    public async Task RolledBackAppend_LeavesNoOutboxRow()
    {
        var opened = await _fixture.Backend.OpenEventStoreAsync(Publishing());
        var store = (PostgresEventStore)opened.Store;
        var streamId = "acme:Order:" + Guid.NewGuid().ToString("N");
        var payload = """{"n":1}"""u8.ToArray();
        var notice = new OutboundEvent("contract.outbox.rollback", payload, metadata: "{}"u8.ToArray());
        await store.AppendAndRollbackAsync(streamId, [
            new AppendEvent("contract.outbox.rollback", payload, metadata: "{}"u8.ToArray(), outbound: notice)
        ]);

        Assert.Empty(await store.ReadStreamAsync(StreamId.Parse(streamId)));
        Assert.Empty(await opened.RequireOutbox().GetUnprocessedAsync(10));
    }

    [Fact]
    public async Task ParallelMarks_OfOneId_LeaveOneRow()
    {
        var inbox = await _fixture.Backend.OpenInboxAsync(ContractStores.Isolated());
        var processedAt = DateTimeOffset.UtcNow;
        var tasks = Enumerable.Range(0, 20).Select(_ => inbox.Store.MarkProcessedAsync("same-id", processedAt));
        await Task.WhenAll(tasks);
        Assert.True(await inbox.Store.IsProcessedAsync("same-id"));
        Assert.Equal(1, await inbox.CountRowsAsync!(CancellationToken.None));
    }

    [Fact]
    public async Task InitializeSchemaAsync_AddsOutboxOnAnAlpha1Schema_AndTheOldAppendFunctionStillWorks()
    {
        var opened = await _fixture.Backend.OpenEventStoreAsync(ContractStores.Isolated(tenancy: Tenancy.Shared));
        var store = (PostgresEventStore)opened.Store;
        var schema = store.SchemaName;
        var quoted = Quote(schema);

        await using (var connection = new NpgsqlConnection(_fixture.AdminConnectionString))
        {
            await connection.OpenAsync();
            var escaped = schema.Replace("'", "''", StringComparison.Ordinal);
            await using var drop = new NpgsqlCommand(
                $"""
                DROP TABLE IF EXISTS {quoted}."outbox";
                DELETE FROM {quoted}.schema_info WHERE component = 'outbox';
                DO $drop$
                DECLARE sig regprocedure;
                BEGIN
                    FOR sig IN
                        SELECT p.oid::regprocedure
                        FROM pg_proc p
                        JOIN pg_namespace n ON n.oid = p.pronamespace
                        WHERE n.nspname = '{escaped}'
                          AND p.proname = 'append_to_stream'
                          AND p.pronargs = 38
                    LOOP
                        EXECUTE 'DROP FUNCTION ' || sig::text;
                    END LOOP;
                END
                $drop$;
                """,
                connection);
            await drop.ExecuteNonQueryAsync();
        }

        var first = "acme:Order:" + Guid.NewGuid().ToString("N");
        await store.AppendAsync(StreamId.Parse(first), [ContractEvent.Tick()]);
        Assert.Single(await store.ReadStreamAsync(StreamId.Parse(first)));

        await store.InitializeSchemaAsync();

        await using (var connection = new NpgsqlConnection(_fixture.AdminConnectionString))
        {
            await connection.OpenAsync();
            await using var format = new NpgsqlCommand(
                $"SELECT format FROM {quoted}.schema_info WHERE component = 'events'",
                connection);
            Assert.Equal(PostgresEventStore.CurrentSchemaFormat, Convert.ToInt32(await format.ExecuteScalarAsync()));

            await using var args = new NpgsqlCommand(
                """
                SELECT p.pronargs
                FROM pg_proc p
                JOIN pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = @schema AND p.proname = 'append_to_stream'
                ORDER BY p.pronargs
                """,
                connection);
            args.Parameters.AddWithValue("schema", schema);
            var counts = new List<int>();
            await using (var reader = await args.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                    counts.Add(reader.GetInt32(0));
            }

            Assert.Equal(new[] { CurrentAppendArgumentCount }, counts);

            await using var options = new NpgsqlCommand(
                """
                SELECT reloptions
                FROM pg_class
                WHERE oid = to_regclass(@table)
                """,
                connection);
            options.Parameters.AddWithValue("table", quoted + ".\"outbox\"");
            var reloptions = (string[])(await options.ExecuteScalarAsync())!;
            Assert.Contains("autovacuum_vacuum_scale_factor=0.01", reloptions);
            Assert.Contains("autovacuum_vacuum_threshold=1000", reloptions);
        }

        var second = "acme:Order:" + Guid.NewGuid().ToString("N");
        await store.AppendAsync(StreamId.Parse(second), [ContractEvent.Tick()]);
        Assert.Empty(await opened.RequireOutbox().GetUnprocessedAsync(10));

        var enabled = await _fixture.Backend.OpenEventStoreAsync(Publishing(schema, claimLease: TimeSpan.Zero));
        var third = "acme:Order:" + Guid.NewGuid().ToString("N");
        await enabled.Store.AppendAsync(StreamId.Parse(third), [ContractEvent.Tick()]);
        Assert.Equal(third, Assert.Single(await enabled.RequireOutbox().GetUnprocessedAsync(10)).StreamId);
    }

    [Fact]
    public async Task OutboxAppend_SucceedsAfterAlpha1InitRecreatesOnlyTheShortFunction()
    {
        var opened = await _fixture.Backend.OpenEventStoreAsync(Publishing());
        var store = (PostgresEventStore)opened.Store;
        var schema = store.SchemaName;
        var quoted = Quote(schema);

        await using var connection = new NpgsqlConnection(_fixture.AdminConnectionString);
        await connection.OpenAsync();

        string definition;
        await using (var read = new NpgsqlCommand(
            """
            SELECT pg_get_functiondef(p.oid)
            FROM pg_proc p
            JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = @schema AND p.proname = 'append_to_stream' AND p.pronargs = @arity
            """,
            connection))
        {
            read.Parameters.AddWithValue("schema", schema);
            read.Parameters.AddWithValue("arity", CurrentAppendArgumentCount);
            definition = Assert.IsType<string>(await read.ExecuteScalarAsync());
        }

        var escaped = schema.Replace("'", "''", StringComparison.Ordinal);
        await using (var plant = new NpgsqlCommand(
            $"""
            CREATE FUNCTION {quoted}.append_to_stream(integer)
            RETURNS integer LANGUAGE sql AS 'SELECT $1'
            """,
            connection))
        {
            await plant.ExecuteNonQueryAsync();
        }

        await using (var rebuild = new NpgsqlCommand(
            $"""
            DO $drop$
            DECLARE sig regprocedure;
            BEGIN
                FOR sig IN
                    SELECT p.oid::regprocedure
                    FROM pg_proc p
                    JOIN pg_namespace n ON n.oid = p.pronamespace
                    WHERE n.nspname = '{escaped}' AND p.proname = 'append_to_stream'
                LOOP
                    EXECUTE 'DROP FUNCTION ' || sig::text;
                END LOOP;
            END
            $drop$;
            {definition}
            """,
            connection))
        {
            await rebuild.ExecuteNonQueryAsync();
        }

        Assert.Equal(new[] { CurrentAppendArgumentCount }, await AppendFunctionArgumentCountsAsync(connection, schema));

        var streamId = "acme:Order:" + Guid.NewGuid().ToString("N");
        await store.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()]);
        Assert.Single(await store.ReadStreamAsync(StreamId.Parse(streamId)));
        Assert.Equal(streamId, Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10)).StreamId);
    }

    [Fact]
    public async Task InitializeSchemaAsync_RemovesALongerAppendFunction()
    {
        var opened = await _fixture.Backend.OpenEventStoreAsync(Publishing());
        var store = (PostgresEventStore)opened.Store;
        var quoted = Quote(store.SchemaName);

        await using (var connection = new NpgsqlConnection(_fixture.AdminConnectionString))
        {
            await connection.OpenAsync();
            await using var plant = new NpgsqlCommand(
                $"""
                CREATE FUNCTION {quoted}.append_to_stream(integer)
                RETURNS integer LANGUAGE sql AS 'SELECT $1'
                """,
                connection);
            await plant.ExecuteNonQueryAsync();
        }

        await store.InitializeSchemaAsync();

        await using var check = new NpgsqlConnection(_fixture.AdminConnectionString);
        await check.OpenAsync();
        Assert.Equal(new[] { CurrentAppendArgumentCount }, await AppendFunctionArgumentCountsAsync(check, store.SchemaName));

        var streamId = "acme:Order:" + Guid.NewGuid().ToString("N");
        await store.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()]);
        Assert.Equal(streamId, Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10)).StreamId);
    }

    [Fact]
    public async Task EventStore_InitializesAfterInboxInTheSameSchema()
    {
        // A schema of its own: the shared default schema may already be stamped
        // with another range size by a store opened outside this backend.
        var schema = "c" + Guid.NewGuid().ToString("N");
        await _fixture.Backend.OpenInboxAsync(new ContractStoreOptions { SchemaName = schema, Tenancy = Tenancy.Shared });
        var opened = await _fixture.Backend.OpenEventStoreAsync(Publishing(schema));
        var streamId = "acme:Order:" + Guid.NewGuid().ToString("N");
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()]);
        Assert.Single(await opened.Store.ReadStreamAsync(StreamId.Parse(streamId)));
        Assert.Equal(streamId, Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10)).StreamId);
    }

    [Fact]
    public async Task EventStore_InitializesAfterOutboxWriterInTheSameSchema()
    {
        var schema = "c" + Guid.NewGuid().ToString("N");
        await _fixture.Backend.OpenOutboxAsync(new ContractStoreOptions { SchemaName = schema, Tenancy = Tenancy.Shared });
        var opened = await _fixture.Backend.OpenEventStoreAsync(Publishing(schema));
        var streamId = "acme:Order:" + Guid.NewGuid().ToString("N");
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()]);
        Assert.Equal(streamId, Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10)).StreamId);
    }

    [Fact]
    public async Task InboxAndOutboxWriter_InitializeAfterTheEventStore()
    {
        var schema = "c" + Guid.NewGuid().ToString("N");
        var options = Publishing(schema);
        var opened = await _fixture.Backend.OpenEventStoreAsync(options);
        var inbox = await _fixture.Backend.OpenInboxAsync(options);
        var writer = await _fixture.Backend.OpenOutboxAsync(options);

        await inbox.Store.MarkProcessedAsync("after-events", DateTimeOffset.UtcNow);
        Assert.True(await inbox.Store.IsProcessedAsync("after-events"));
        await writer.WriteAsync(Message(1_000_000_000));
        var streamId = "acme:Order:" + Guid.NewGuid().ToString("N");
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()]);
        var rows = await opened.RequireOutbox().GetUnprocessedAsync(10);
        Assert.Contains(rows, row => row.StreamId == streamId);
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(2, false)]
    public async Task OutboxWriter_OlderFormat_IsRefused_AndKeepsRows(int format, bool dropPublishedTo)
    {
        var schema = "c" + Guid.NewGuid().ToString("N");
        var writer = (PostgresOutboxWriter)await _fixture.Backend.OpenOutboxAsync(new ContractStoreOptions
        {
            SchemaName = schema,
            Tenancy = Tenancy.Shared,
            OutboxClaimLease = TimeSpan.Zero
        });
        await writer.WriteAsync(Message(1));

        await using (var admin = new NpgsqlConnection(_fixture.AdminConnectionString))
        {
            await admin.OpenAsync();
            var drop = dropPublishedTo
                ? $"ALTER TABLE {writer.QualifiedTableName} DROP COLUMN published_to;"
                : "";
            await using var downgrade = new NpgsqlCommand($"""
                {drop}
                UPDATE "{schema}".schema_info SET format = {format} WHERE component = 'outbox';
                """, admin);
            await downgrade.ExecuteNonQueryAsync();
        }

        var ex = await Assert.ThrowsAsync<IncompatibleOutboxSchemaException>(() => writer.InitializeSchemaAsync());
        Assert.Equal(format, ex.FoundFormat);
        Assert.Equal(PostgresOutboxSchema.CurrentFormat, ex.RequiredFormat);
        Assert.Contains("Recreate the outbox table", ex.Message, StringComparison.Ordinal);
        Assert.Equal(1, await writer.CountRowsAsync());
    }

    [Fact]
    public async Task Outbox_table_is_position_keyed_with_partial_indexes_and_fillfactor()
    {
        var schema = "c" + Guid.NewGuid().ToString("N");
        var writer = (PostgresOutboxWriter)await _fixture.Backend.OpenOutboxAsync(new ContractStoreOptions
        {
            SchemaName = schema,
            Tenancy = Tenancy.Shared
        });
        var check = await writer.VerifySchemaAsync();
        Assert.True(check.Matches);
        Assert.Equal("7", check.FoundFormat);

        await using var admin = new NpgsqlConnection(_fixture.AdminConnectionString);
        await admin.OpenAsync();
        await using var command = new NpgsqlCommand(
            """
            SELECT
                (SELECT pg_get_constraintdef(c.oid)
                 FROM pg_constraint c
                 WHERE c.conrelid = to_regclass(@table) AND c.contype = 'p'),
                EXISTS (
                    SELECT 1 FROM pg_index i
                    JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
                    WHERE i.indrelid = to_regclass(@table) AND i.indisunique AND NOT i.indisprimary AND a.attname = 'event_id'),
                (SELECT reloptions::text FROM pg_class WHERE oid = to_regclass(@table)),
                (SELECT pg_get_expr(i.indpred, i.indrelid)
                 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
                 WHERE i.indrelid = to_regclass(@table) AND c.relname = 'ix_outbox_pending'),
                (SELECT pg_get_expr(i.indpred, i.indrelid)
                 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
                 WHERE i.indrelid = to_regclass(@table) AND c.relname = 'ix_outbox_sent')
            """,
            admin);
        command.Parameters.AddWithValue("table", writer.QualifiedTableName);
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        Assert.Contains("global_position", reader.GetString(0), StringComparison.Ordinal);
        Assert.False(reader.GetBoolean(1));
        var options = reader.GetString(2);
        Assert.Contains("fillfactor=70", options, StringComparison.Ordinal);
        Assert.Contains("autovacuum_vacuum_scale_factor=0.01", options, StringComparison.Ordinal);
        Assert.Contains("autovacuum_vacuum_threshold=1000", options, StringComparison.Ordinal);
        Assert.Contains("autovacuum_analyze_scale_factor=0.02", options, StringComparison.Ordinal);
        Assert.Contains("autovacuum_analyze_threshold=1000", options, StringComparison.Ordinal);
        Assert.Contains("processed_at IS NULL", reader.GetString(3), StringComparison.OrdinalIgnoreCase);
        Assert.Contains("dead_lettered_at IS NULL", reader.GetString(3), StringComparison.OrdinalIgnoreCase);
        Assert.Contains("processed_at IS NOT NULL", reader.GetString(4), StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task OutboxWriter_UnknownFormat_Throws()
    {
        var schema = "c" + Guid.NewGuid().ToString("N");
        var writer = (PostgresOutboxWriter)await _fixture.Backend.OpenOutboxAsync(new ContractStoreOptions
        {
            SchemaName = schema,
            Tenancy = Tenancy.Shared
        });

        await using (var admin = new NpgsqlConnection(_fixture.AdminConnectionString))
        {
            await admin.OpenAsync();
            await using var stamp = new NpgsqlCommand(
                $"""UPDATE "{schema}".schema_info SET format = 99 WHERE component = 'outbox'""", admin);
            await stamp.ExecuteNonQueryAsync();
        }

        await Assert.ThrowsAsync<IncompatibleOutboxSchemaException>(() => writer.InitializeSchemaAsync());
    }

    [Fact]
    public async Task SameEventId_OnTwoTenants_WithOutbox_AppendsBothRows()
    {
        var opened = await _fixture.Backend.OpenEventStoreAsync(Publishing());
        var id = Guid.NewGuid();
        var metadata = Encoding.UTF8.GetBytes($"{{\"EventId\":\"{id:D}\"}}");
        var payload = """{"n":1}"""u8.ToArray();
        var first = "alpha:Order:" + Guid.NewGuid().ToString("N");
        var second = "beta:Order:" + Guid.NewGuid().ToString("N");
        var notice = new OutboundEvent("contract.outbox.same-id", payload, metadata);
        await opened.Log.AppendAsync(StreamId.Parse(first), [new AppendEvent("contract.outbox.same-id", payload, metadata, outbound: notice)]);
        await opened.Log.AppendAsync(StreamId.Parse(second), [new AppendEvent("contract.outbox.same-id", payload, metadata, outbound: notice)]);

        Assert.Single(await opened.Log.ReadStreamAsync(StreamId.Parse(first)));
        Assert.Single(await opened.Log.ReadStreamAsync(StreamId.Parse(second)));
        var rows = await opened.RequireOutbox().GetUnprocessedAsync(10);
        Assert.Equal(2, rows.Count);
        Assert.All(rows, row => Assert.Equal(id, row.Id));
        Assert.Equal(2, rows.Select(row => row.SequencePosition).Distinct().Count());
    }

    private static async Task<List<int>> AppendFunctionArgumentCountsAsync(NpgsqlConnection connection, string schema)
    {
        await using var command = new NpgsqlCommand(
            """
            SELECT p.pronargs
            FROM pg_proc p
            JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = @schema AND p.proname = 'append_to_stream'
            ORDER BY p.pronargs
            """,
            connection);
        command.Parameters.AddWithValue("schema", schema);
        var counts = new List<int>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            counts.Add(reader.GetInt32(0));
        return counts;
    }

    private static OutboxMessage Message(long sequence)
        => new()
        {
            Id = Guid.NewGuid(),
            EventType = "contract.outbox",
            SchemaVersion = 1,
            CodecId = 1,
            Payload = "{}"u8.ToArray(),
            Metadata = "{}",
            CreatedAt = DateTime.UtcNow,
            Attempts = 0,
            StreamId = "acme:Order:outbox",
            SequencePosition = sequence
        };

    private static ContractStoreOptions Publishing(string? schema = null, TimeSpan? claimLease = null)
    {
        if (schema is null)
        {
            return ContractStores.Isolated(
                tenancy: Tenancy.Shared,
                enableOutbox: true,
                outboxClaimLease: claimLease,
                eventTypes: [typeof(ContractTestEvent)],
                publishedEvents: static events => events.Publish<ContractTestEvent>());
        }

        return new ContractStoreOptions
        {
            SchemaName = schema,
            Tenancy = Tenancy.Shared,
            EnableOutbox = true,
            OutboxClaimLease = claimLease,
            EventTypes = [typeof(ContractTestEvent)],
            PublishedEvents = static events => events.Publish<ContractTestEvent>()
        };
    }

    private static string Quote(string name) => "\"" + name.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
}
