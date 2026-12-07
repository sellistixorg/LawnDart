using System.Diagnostics;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventStore;
using LawnDart.Metadata;
using Microsoft.Data.SqlClient;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>
/// Events and event_tags split into position ranges: ranges made ahead of time,
/// appends across range edges, ranges off, row compression, and the schema_info stamp.
/// </summary>
[Collection("SqlServerContract")]
[Trait("Category", "Integration")]
public sealed class SqlServerPositionRangeTests
{
    private const long Small = 10;

    private readonly SqlServerContractFixture _fixture;

    public SqlServerPositionRangeTests(SqlServerContractFixture fixture) => _fixture = fixture;

    [Theory]
    [InlineData(Tenancy.Shared)]
    [InlineData(Tenancy.Single)]
    public async Task Init_MakesTwoEmptyRangesAhead_AndStampsTheSize(Tenancy tenancy)
    {
        var opened = await OpenAsync(tenancy, Small);
        var store = Store(opened);
        await store.InitializeSchemaAsync();
        await using var connection = await ConnectAsync();

        Assert.Equal(new long[] { 1L, Small + 1, (2 * Small) + 1 }, await BoundariesAsync(connection, store.PartitionFunctionName));
        Assert.Equal("R", await BoundarySideAsync(connection, store.PartitionFunctionName));
        Assert.True(await AllPrimaryAsync(connection, store.PartitionSchemeName));
        Assert.True(await AlignedAsync(connection, opened.SchemaName, "events", store.PartitionSchemeName));
        Assert.True(await AlignedAsync(connection, opened.SchemaName, "event_tags", store.PartitionSchemeName));
        Assert.Equal(new[] { 1, 1, 1 }, await CompressionAsync(connection, opened.SchemaName));
        Assert.True(await MarkerAsync(connection, opened.SchemaName));

        var stamp = await StampAsync(connection, opened.SchemaName);
        Assert.Equal("7", stamp.Format);
        Assert.True(stamp.Partitioning);
        Assert.Equal(0, stamp.Count);
        Assert.Equal(Small, stamp.Size);

        var check = await store.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
    }

    [Fact]
    public async Task Default_StampsTheDefaultSize()
    {
        var opened = await OpenAsync(Tenancy.Shared, rangeSize: null);
        await using var connection = await ConnectAsync();
        var stamp = await StampAsync(connection, opened.SchemaName);
        Assert.True(stamp.Partitioning);
        Assert.Equal(SqlServerContractBackend.TestPartitionSize, stamp.Size);
        Assert.Equal(3, (await BoundariesAsync(connection, Store(opened).PartitionFunctionName)).Count);
    }

    [Fact]
    public async Task Appends_CrossRangeEdges_AndEveryReadSeesThem()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        var tag = Tag.Parse("cross:" + Guid.NewGuid().ToString("N"));
        var stream = StreamId.For("acme", "Order", Guid.NewGuid().ToString("N"));
        var positions = new List<long>();
        for (var i = 0; i < 32; i++)
        {
            positions.AddRange((await opened.Store.AppendAsync(stream, [new TaggedEvent(ContractEvent.Tick(), [tag])])).SequencePositions);
            await store.WaitForRangesAheadAsync();
        }

        Assert.True(positions[^1] > 2 * Small);
        var byStream = await opened.Store.ReadStreamAsync(stream);
        Assert.Equal(positions, byStream.Select(e => e.SequencePosition));
        var byTag = await opened.Store.ReadByQueryAsync(Query.FromItems(QueryItem.ByTags(tag)).ForTenant("acme"));
        Assert.Equal(positions, byTag.Events.Select(e => e.SequencePosition));

        await using var connection = await ConnectAsync();
        var head = (positions[^1] - 1) / Small;
        var boundaries = await BoundariesAsync(connection, store.PartitionFunctionName);
        Assert.Contains(((head + 2) * Small) + 1, boundaries);
        Assert.True(store.KnownPartitionLimit >= ((head + 3) * Small) + 1);
        var check = await store.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
    }

    [Fact]
    public async Task EnsurePartitions_FromTheAppRole_AddsNothingTwice()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        var role = "pr7c_" + Guid.NewGuid().ToString("N")[..8];
        await using (var admin = await ConnectAsync())
        {
            await ExecAsync(admin, $"""
                CREATE LOGIN {role} WITH PASSWORD = N'{role}_Pw1', CHECK_POLICY = OFF;
                CREATE USER {role} FOR LOGIN {role};
                """);
        }

        var app = new SqlConnectionStringBuilder(_fixture.ConnectionString)
        {
            UserID = role,
            Password = role + "_Pw1",
            IntegratedSecurity = false
        }.ConnectionString;
        var caller = new SqlServerEventStore(
            app,
            options: new SqlServerEventStoreOptions
            {
                SchemaName = opened.SchemaName,
                ContextName = opened.SchemaName,
                Tenancy = Tenancy.Shared,
                PartitionSize = Small,
                AllowTinyPartitionsForTests = true
            });
        await caller.EnsurePartitionsAsync();
        await caller.EnsurePartitionsAsync();
        await using var connection = await ConnectAsync();
        Assert.Equal(3, (await BoundariesAsync(connection, store.PartitionFunctionName)).Count);

        // RESTART WITH n makes n the next value, so the newest handed-out position is n - 1.
        await ExecAsync(connection, $"ALTER SEQUENCE {Quote(opened.SchemaName)}.event_position RESTART WITH {(5 * Small) + 1}");
        await caller.EnsurePartitionsAsync();
        var boundaries = await BoundariesAsync(connection, store.PartitionFunctionName);
        Assert.Contains((6 * Small) + 1, boundaries);
    }

    [Fact]
    public async Task RestartedSequence_MakesRangesBeforeRows()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        await using var connection = await ConnectAsync();
        await ExecAsync(connection, $"ALTER SEQUENCE {Quote(opened.SchemaName)}.event_position RESTART WITH {(10 * Small) + 1}");
        await store.EnsurePartitionsAsync();
        var boundaries = await BoundariesAsync(connection, store.PartitionFunctionName);
        Assert.Contains((11 * Small) + 1, boundaries);
    }

    [Fact]
    public async Task Split_LockTimeout_BacksOff_ThenSucceeds()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        var events = Quote(opened.SchemaName) + ".events";
        await using var blocker = await ConnectAsync();
        await using var transaction = (SqlTransaction)await blocker.BeginTransactionAsync();
        await using (var hold = new SqlCommand($"SELECT TOP (1) 1 FROM {events} WITH (TABLOCK, HOLDLOCK)", blocker, transaction))
            await hold.ExecuteScalarAsync();

        await using (var admin = await ConnectAsync())
            await ExecAsync(admin, $"ALTER SEQUENCE {Quote(opened.SchemaName)}.event_position RESTART WITH {(5 * Small) + 1}");

        var started = Stopwatch.StartNew();
        var error = await Assert.ThrowsAsync<SqlException>(() => store.EnsurePartitionsAsync());
        started.Stop();
        Assert.Contains("1222", error.Message, StringComparison.Ordinal);
        Assert.True(started.ElapsedMilliseconds > 500, "elapsed " + started.ElapsedMilliseconds.ToString(System.Globalization.CultureInfo.InvariantCulture));
        Assert.True(started.ElapsedMilliseconds < 15000, "elapsed " + started.ElapsedMilliseconds.ToString(System.Globalization.CultureInfo.InvariantCulture));

        await transaction.RollbackAsync();
        await store.EnsurePartitionsAsync();
        await using var connection = await ConnectAsync();
        Assert.Contains((6 * Small) + 1, await BoundariesAsync(connection, store.PartitionFunctionName));
    }

    [Fact]
    public async Task BackgroundSplit_Failure_WarnsOnce()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        var stream = StreamId.For("acme", "Order", Guid.NewGuid().ToString("N"));
        await opened.Store.AppendAsync(stream, [ContractEvent.Tick()]);
        await store.WaitForRangesAheadAsync();

        var events = Quote(opened.SchemaName) + ".events";
        await using var blocker = await ConnectAsync();
        await using var transaction = (SqlTransaction)await blocker.BeginTransactionAsync();
        await using (var hold = new SqlCommand(
            $"SELECT [global_position] FROM {events} WITH (HOLDLOCK) WHERE [global_position] = 1",
            blocker,
            transaction))
            await hold.ExecuteScalarAsync();

        for (var i = 0; i < 20; i++)
        {
            await opened.Store.AppendAsync(stream, [ContractEvent.Tick()]);
            await store.WaitForRangesAheadAsync();
        }

        Assert.True(store.RangesAheadPaused);
        Assert.Single(opened.ReadLogEntries(), e => e.Message.Contains("position ranges ahead", StringComparison.Ordinal));
        Assert.Equal(21, (await opened.Store.ReadStreamAsync(stream)).Count);
        await transaction.RollbackAsync();
    }

    [Fact]
    public async Task LastRange_WarnsOnceWhenItStartsFilling()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        store.HoldRangesAheadForTests();
        var stream = StreamId.For("acme", "Order", Guid.NewGuid().ToString("N"));
        for (var i = 0; i < 25; i++)
            await opened.Store.AppendAsync(stream, [ContractEvent.Tick()]);

        Assert.Single(opened.ReadLogEntries(), e => e.Message.Contains("last position range", StringComparison.Ordinal));
        Assert.Equal(25, (await opened.Store.ReadStreamAsync(stream)).Count);
    }

    [Fact]
    public async Task OtherPartitionSettings_AreRefused()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var resized = NewStore(opened.SchemaName, options =>
        {
            options.PartitionSize = Small + 1;
            options.AllowTinyPartitionsForTests = true;
        });
        var size = await Assert.ThrowsAsync<InvalidOperationException>(() => resized.InitializeSchemaAsync());
        Assert.Contains("position ranges", size.Message, StringComparison.Ordinal);
        Assert.Contains("POSITION_RANGES.md", size.Message, StringComparison.Ordinal);

        var off = NewStore(opened.SchemaName, options =>
        {
            options.PartitionSize = Small;
            options.AllowTinyPartitionsForTests = true;
            options.PositionPartitioning = false;
        });
        var turnedOff = await Assert.ThrowsAsync<InvalidOperationException>(() => off.InitializeSchemaAsync());
        Assert.Contains("position ranges", turnedOff.Message, StringComparison.Ordinal);
        Assert.Contains("POSITION_RANGES.md", turnedOff.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task EarlierFormat7_IsRefused_WhateverTheRangeSetting()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small, options =>
        {
            options.PositionPartitioning = false;
            options.RowCompressionOnEvents = false;
            options.RowCompressionOnEventTags = false;
            options.RowCompressionOnStreamTags = false;
        });
        await using (var admin = await ConnectAsync())
            await ExecAsync(admin, $"DROP PROCEDURE {Quote(opened.SchemaName)}.{SqlServerEventStore.EnsurePartitionsProcedureName}");

        var same = NewStore(opened.SchemaName, options =>
        {
            options.PositionPartitioning = false;
            options.RowCompressionOnEvents = false;
            options.RowCompressionOnEventTags = false;
            options.RowCompressionOnStreamTags = false;
        });
        var off = await Assert.ThrowsAsync<IncompatibleEventStoreSchemaException>(() => same.InitializeSchemaAsync());
        Assert.Contains("earlier table layout", off.Message, StringComparison.Ordinal);
        Assert.Contains("recreate", off.Message, StringComparison.Ordinal);

        var on = NewStore(opened.SchemaName, options =>
        {
            options.PartitionSize = Small;
            options.AllowTinyPartitionsForTests = true;
        });
        var ranges = await Assert.ThrowsAsync<IncompatibleEventStoreSchemaException>(() => on.InitializeSchemaAsync());
        Assert.Contains("earlier table layout", ranges.Message, StringComparison.Ordinal);
        Assert.Contains("recreate", ranges.Message, StringComparison.Ordinal);

        var check = await same.VerifySchemaAsync();
        Assert.False(check.Matches);
        Assert.Contains(check.Missing, item => item.Contains("recreate the database", StringComparison.Ordinal));
    }

    [Fact]
    public async Task RangesOff_OnShared_IsAPlainTable_WithRowCompression()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small, options => options.PositionPartitioning = false);
        var store = Store(opened);
        await using var connection = await ConnectAsync();
        Assert.False(await IsPartitionedAsync(connection, opened.SchemaName, "events"));
        Assert.False(await IsPartitionedAsync(connection, opened.SchemaName, "event_tags"));
        Assert.Equal(new[] { 1, 1, 1 }, await CompressionAsync(connection, opened.SchemaName));
        var stamp = await StampAsync(connection, opened.SchemaName);
        Assert.False(stamp.Partitioning);
        Assert.Null(stamp.Size);
        Assert.Equal(0, store.KnownPartitionLimit);

        var stream = StreamId.For("acme", "Order", Guid.NewGuid().ToString("N"));
        await opened.Store.AppendAsync(stream, Enumerable.Range(0, 25).Select(_ => new TaggedEvent(ContractEvent.Tick(), [])).ToArray());
        Assert.Equal(25, (await opened.Store.ReadStreamAsync(stream)).Count);
        Assert.False(await IsPartitionedAsync(connection, opened.SchemaName, "events"));
        var check = await store.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        await store.InitializeSchemaAsync();
    }

    [Fact]
    public async Task RowCompression_CanBeTurnedOffPerTable()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small, options => options.RowCompressionOnStreamTags = false);
        await using var connection = await ConnectAsync();
        Assert.Equal(new[] { 1, 1, 0 }, await CompressionAsync(connection, opened.SchemaName));
        var check = await Store(opened).VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));

        var again = NewStore(opened.SchemaName, options =>
        {
            options.PartitionSize = Small;
            options.AllowTinyPartitionsForTests = true;
            options.RowCompressionOnStreamTags = true;
        });
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => again.InitializeSchemaAsync());
        Assert.Contains("row compression", error.Message, StringComparison.Ordinal);
        Assert.Contains("POSITION_RANGES.md", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Burst_PastTheEmptyRanges_VerifyFailsWhileTheHoleExists()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        store.HoldRangesAheadForTests();
        var stream = StreamId.For("acme", "Order", Guid.NewGuid().ToString("N"));
        var batch = Enumerable.Range(0, 55).Select(_ => new TaggedEvent(ContractEvent.Tick(), [])).ToArray();
        await opened.Store.AppendAsync(stream, batch);

        var check = await store.VerifySchemaAsync();
        Assert.False(check.Matches);
        Assert.Contains(check.Missing, item => item.Contains("is missing", StringComparison.Ordinal));
        Assert.Equal(55, (await opened.Store.ReadStreamAsync(stream)).Count);
    }

    [Fact]
    public async Task EnsurePartitionsAsync_RepairsAFilledRange_AndVerifyPasses()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        store.HoldRangesAheadForTests();
        var stream = StreamId.For("acme", "Order", Guid.NewGuid().ToString("N"));
        var batch = Enumerable.Range(0, 55).Select(_ => new TaggedEvent(ContractEvent.Tick(), [])).ToArray();
        await opened.Store.AppendAsync(stream, batch);
        Assert.False((await store.VerifySchemaAsync()).Matches);

        await store.EnsurePartitionsAsync();
        var check = await store.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        await using var connection = await ConnectAsync();
        var boundaries = await BoundariesAsync(connection, store.PartitionFunctionName);
        var head = (55 - 1) / Small;
        for (var range = 0; range <= head; range++)
            Assert.Contains((range * Small) + 1, boundaries);
        Assert.Equal(55, (await opened.Store.ReadStreamAsync(stream)).Count);
    }

    [Fact]
    public async Task Burst_BackgroundStops_VerifyFails_EnsurePartitionsRepairs()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        var stream = StreamId.For("acme", "Order", Guid.NewGuid().ToString("N"));
        var batch = Enumerable.Range(0, 55).Select(_ => new TaggedEvent(ContractEvent.Tick(), [])).ToArray();
        await opened.Store.AppendAsync(stream, batch);
        await store.WaitForRangesAheadAsync();

        var before = await store.VerifySchemaAsync();
        Assert.False(before.Matches);
        Assert.Contains(before.Missing, item => item.Contains("is missing", StringComparison.Ordinal));

        await store.EnsurePartitionsAsync();
        var check = await store.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        await using var connection = await ConnectAsync();
        var boundaries = await BoundariesAsync(connection, store.PartitionFunctionName);
        var head = (55 - 1) / Small;
        for (var range = 0; range <= head; range++)
            Assert.Contains((range * Small) + 1, boundaries);
        Assert.Equal(55, (await opened.Store.ReadStreamAsync(stream)).Count);
    }

    [Fact]
    public async Task EnsurePartitionsAsync_RepairsAMergedMiddleBoundary()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        var stream = StreamId.For("acme", "Order", Guid.NewGuid().ToString("N"));
        for (var i = 0; i < 25; i++)
            await opened.Store.AppendAsync(stream, [ContractEvent.Tick()]);
        await store.WaitForRangesAheadAsync();

        var middle = (2 * Small) + 1;
        await using (var admin = await ConnectAsync())
            await ExecAsync(admin, $"ALTER PARTITION FUNCTION {Quote(store.PartitionFunctionName)}() MERGE RANGE ({middle})");

        var holed = await store.VerifySchemaAsync();
        Assert.False(holed.Matches);
        Assert.Contains(holed.Missing, item => item.Contains("position range 2 is missing", StringComparison.Ordinal));

        await store.EnsurePartitionsAsync();
        var check = await store.VerifySchemaAsync();
        Assert.True(check.Matches, string.Join("; ", check.Missing));
        await using var connection = await ConnectAsync();
        Assert.Contains(middle, await BoundariesAsync(connection, store.PartitionFunctionName));
        Assert.Equal(25, (await opened.Store.ReadStreamAsync(stream)).Count);
    }

    [Fact]
    public async Task Verify_AppLoginChecksThePartitionCatalog()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        var role = "pr7c_cat_" + Guid.NewGuid().ToString("N")[..8];
        var schema = Quote(opened.SchemaName);
        await using (var admin = await ConnectAsync())
        {
            await ExecAsync(admin, $"""
                CREATE LOGIN {role} WITH PASSWORD = N'{role}_Pw1', CHECK_POLICY = OFF;
                CREATE USER {role} FOR LOGIN {role};
                GRANT VIEW DEFINITION ON SCHEMA::{schema} TO {role};
                GRANT SELECT ON {schema}.schema_info TO {role};
                GRANT SELECT ON {schema}.events TO {role};
                """);
        }

        var app = new SqlConnectionStringBuilder(_fixture.ConnectionString)
        {
            UserID = role,
            Password = role + "_Pw1",
            IntegratedSecurity = false
        }.ConnectionString;
        var options = new SqlServerEventStoreOptions
        {
            SchemaName = opened.SchemaName,
            ContextName = opened.SchemaName,
            Tenancy = Tenancy.Shared,
            PartitionSize = Small,
            AllowTinyPartitionsForTests = true
        };
        var caller = new SqlServerEventStore(app, options: options);
        var healthy = await caller.VerifySchemaAsync();
        Assert.True(healthy.Matches, string.Join("; ", healthy.Missing));

        await using (var admin = await ConnectAsync())
            await ExecAsync(admin, $"ALTER PARTITION FUNCTION {Quote(store.PartitionFunctionName)}() MERGE RANGE (1)");

        var holed = await caller.VerifySchemaAsync();
        Assert.False(holed.Matches);
        Assert.Contains(holed.Missing, item => item.Contains("is missing", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Verify_ReportsAMissingHeadRange()
    {
        var opened = await OpenAsync(Tenancy.Shared, Small);
        var store = Store(opened);
        await using (var admin = await ConnectAsync())
            await ExecAsync(admin, $"ALTER PARTITION FUNCTION {Quote(store.PartitionFunctionName)}() MERGE RANGE (1)");

        var check = await store.VerifySchemaAsync();
        Assert.False(check.Matches);
        Assert.Contains(check.Missing, item => item.Contains("position range", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ManyWriters_AcrossTinyRanges_AllSave()
    {
        const long tiny = 4;
        var shared = ContractStores.Isolated(tenancy: Tenancy.Shared);
        var backend = (SqlServerContractBackend)_fixture.Backend;
        var first = await backend.OpenEventStoreAsync(shared, options => options.PartitionSize = tiny);
        var second = await backend.OpenEventStoreAsync(shared, options => options.PartitionSize = tiny);
        var nodes = new[] { first, second };
        var tasks = Enumerable.Range(0, 8).Select(async writer =>
        {
            var node = nodes[writer % 2];
            var stream = StreamId.For("acme", "Order", Guid.NewGuid().ToString("N"));
            var saved = new List<long>();
            for (var i = 0; i < 8; i++)
            {
                var result = await node.Store.AppendAsync(stream, [ContractEvent.Tick()]);
                saved.AddRange(result.SequencePositions);
                await Store(node).WaitForRangesAheadAsync();
            }

            return saved;
        }).ToArray();
        var all = (await Task.WhenAll(tasks)).SelectMany(p => p).ToList();
        await Task.WhenAll(nodes.Select(n => Store(n).WaitForRangesAheadAsync()));

        Assert.Equal(all.Count, all.Distinct().Count());
        var read = await first.Store.ReadByQueryAsync(Query.All().ForTenant("acme"));
        Assert.Equal(all.Order(), read.Events.Select(e => e.SequencePosition));
        await using var connection = await ConnectAsync();
        var head = (all.Max() - 1) / tiny;
        var boundaries = await BoundariesAsync(connection, Store(first).PartitionFunctionName);
        Assert.Contains(((head + 2) * tiny) + 1, boundaries);
        Assert.True((await Store(first).VerifySchemaAsync()).Matches);
    }

    private Task<ContractEventStore> OpenAsync(Tenancy tenancy, long? rangeSize, Action<SqlServerEventStoreOptions>? configure = null)
        => ((SqlServerContractBackend)_fixture.Backend).OpenEventStoreAsync(
            ContractStores.Isolated(tenancy: tenancy),
            options =>
            {
                if (rangeSize is { } size)
                    options.PartitionSize = size;
                configure?.Invoke(options);
            });

    private SqlServerEventStore NewStore(string schema, Action<SqlServerEventStoreOptions> configure)
    {
        var options = new SqlServerEventStoreOptions
        {
            SchemaName = schema,
            ContextName = schema,
            Tenancy = Tenancy.Shared
        };
        configure(options);
        return new SqlServerEventStore(_fixture.ConnectionString, options: options);
    }

    private static SqlServerEventStore Store(ContractEventStore opened) => (SqlServerEventStore)opened.Log;

    private async Task<SqlConnection> ConnectAsync()
    {
        var connection = new SqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        return connection;
    }

    private static async Task<List<long>> BoundariesAsync(SqlConnection connection, string function)
    {
        await using var command = new SqlCommand(
            """
            SELECT CONVERT(bigint, rv.value)
            FROM sys.partition_range_values rv
            INNER JOIN sys.partition_functions pf ON pf.function_id = rv.function_id
            WHERE pf.name = @name
            ORDER BY rv.boundary_id
            """,
            connection);
        command.Parameters.AddWithValue("@name", function);
        var values = new List<long>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            values.Add(reader.GetInt64(0));
        return values;
    }

    private static async Task<string> BoundarySideAsync(SqlConnection connection, string function)
    {
        await using var command = new SqlCommand(
            "SELECT CASE WHEN boundary_value_on_right = 1 THEN N'R' ELSE N'L' END FROM sys.partition_functions WHERE name = @name",
            connection);
        command.Parameters.AddWithValue("@name", function);
        return (string)(await command.ExecuteScalarAsync())!;
    }

    private static async Task<bool> AllPrimaryAsync(SqlConnection connection, string scheme)
    {
        await using var command = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.partition_schemes ps
            INNER JOIN sys.destination_data_spaces dds ON dds.partition_scheme_id = ps.data_space_id
            INNER JOIN sys.filegroups fg ON fg.data_space_id = dds.data_space_id
            WHERE ps.name = @name AND fg.name <> N'PRIMARY'
            """,
            connection);
        command.Parameters.AddWithValue("@name", scheme);
        return Convert.ToInt32(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture) == 0;
    }

    private static async Task<bool> AlignedAsync(SqlConnection connection, string schema, string table, string scheme)
    {
        await using var command = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.indexes i
            INNER JOIN sys.data_spaces ds ON ds.data_space_id = i.data_space_id
            INNER JOIN sys.objects o ON o.object_id = i.object_id
            INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE s.name = @schema AND o.name = @table AND i.index_id > 0
              AND NOT (ds.type = N'PS' AND ds.name = @scheme)
            """,
            connection);
        command.Parameters.AddWithValue("@schema", schema);
        command.Parameters.AddWithValue("@table", table);
        command.Parameters.AddWithValue("@scheme", scheme);
        return Convert.ToInt32(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture) == 0;
    }

    private static async Task<bool> IsPartitionedAsync(SqlConnection connection, string schema, string table)
    {
        await using var command = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.indexes i
            INNER JOIN sys.data_spaces ds ON ds.data_space_id = i.data_space_id
            INNER JOIN sys.objects o ON o.object_id = i.object_id
            INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE s.name = @schema AND o.name = @table AND i.index_id > 0 AND ds.type = N'PS'
            """,
            connection);
        command.Parameters.AddWithValue("@schema", schema);
        command.Parameters.AddWithValue("@table", table);
        return Convert.ToInt32(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture) > 0;
    }

    /// <summary>Row compression of events, event_tags, and stream_tags. 1 is row, 0 is none.</summary>
    private static async Task<int[]> CompressionAsync(SqlConnection connection, string schema)
    {
        var values = new int[3];
        var tables = new[] { "events", "event_tags", "stream_tags" };
        for (var i = 0; i < tables.Length; i++)
        {
            await using var command = new SqlCommand(
                """
                SELECT MIN(p.data_compression)
                FROM sys.partitions p
                INNER JOIN sys.indexes i ON i.object_id = p.object_id AND i.index_id = p.index_id
                INNER JOIN sys.objects o ON o.object_id = i.object_id
                INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
                WHERE s.name = @schema AND o.name = @table AND i.index_id > 0
                """,
                connection);
            command.Parameters.AddWithValue("@schema", schema);
            command.Parameters.AddWithValue("@table", tables[i]);
            values[i] = Convert.ToInt32(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
        }

        return values;
    }

    private static async Task<bool> MarkerAsync(SqlConnection connection, string schema)
    {
        await using var command = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.extended_properties ep
            INNER JOIN sys.objects o ON o.object_id = ep.major_id
            INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
            WHERE s.name = @schema AND o.name = @procedure AND ep.name = @marker
            """,
            connection);
        command.Parameters.AddWithValue("@schema", schema);
        command.Parameters.AddWithValue("@procedure", SqlServerEventStore.EnsurePartitionsProcedureName);
        command.Parameters.AddWithValue("@marker", SqlServerEventStore.EnsurePartitionsMarkerName);
        return Convert.ToInt32(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture) == 1;
    }

    private static async Task<(string Format, bool Partitioning, int Count, long? Size)> StampAsync(SqlConnection connection, string schema)
    {
        await using var command = new SqlCommand(
            $"SELECT [format], [partitioning], [partition_count], [partition_size] FROM {Quote(schema)}.schema_info WHERE [component] = N'events'",
            connection);
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        return (
            Convert.ToString(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture)!,
            reader.GetBoolean(1),
            reader.GetInt32(2),
            reader.IsDBNull(3) ? null : reader.GetInt64(3));
    }

    private static async Task ExecAsync(SqlConnection connection, string sql)
    {
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static string Quote(string name) => "[" + name.Replace("]", "]]", StringComparison.Ordinal) + "]";
}
