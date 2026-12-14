using LawnDart;
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventStore;
using Npgsql;

namespace LawnDart.Backends.Contract.Tests;

[Collection("PostgresContract")]
[Trait("Category", "Integration")]
public sealed class PostgresKeyTests
{
    private readonly PostgresContractFixture _fixture;

    public PostgresKeyTests(PostgresContractFixture fixture) => _fixture = fixture;

    [Fact]
    public async Task DefaultTenant_UsesKeyZero_AndFirstNamedTenantUsesKeyOne()
    {
        var single = await OpenAsync(Tenancy.Single);
        var bare = "Order:" + Guid.NewGuid().ToString("N");
        await single.Store.AppendAsync(StreamId.Parse(bare), [ContractEvent.Tick()]);
        var (bareKey, bareId) = await StreamKeyAsync(single.SchemaName, bare);
        Assert.Equal(bare, bareId);
        Assert.True(bareKey >= 1);
        Assert.Equal(0, await TenantKeyOfStreamAsync(single.SchemaName, bare));
        Assert.Equal(0, await TenantKeyOfAsync(single.SchemaName, "default"));

        var shared = await OpenAsync(Tenancy.Shared);
        var named = "acme:Order:" + Guid.NewGuid().ToString("N");
        await shared.Store.AppendAsync(StreamId.Parse(named), [ContractEvent.Tick()]);
        Assert.Equal(1, await TenantKeyOfAsync(shared.SchemaName, "acme"));
        var (streamKey, _) = await StreamKeyAsync(shared.SchemaName, named);
        Assert.True(streamKey >= 1);
    }

    [Fact]
    public async Task TenantAndStreamKeys_SurviveARestart_AndASecondStoreAgrees()
    {
        var opened = await OpenAsync(Tenancy.Shared);
        var streamId = "beta:Order:" + Guid.NewGuid().ToString("N");
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()]);
        var first = await StreamKeyAsync(opened.SchemaName, streamId);
        var tenantKey = await TenantKeyOfAsync(opened.SchemaName, "beta");

        var options = new PostgresEventStoreOptions
        {
            ConnectionString = _fixture.ConnectionString,
            MigrationConnectionString = _fixture.AdminConnectionString,
            SchemaName = opened.SchemaName,
            Tenancy = Tenancy.Shared,
            PartitionSize = PostgresContractBackend.TestPartitionSize,
            AllowTinyPartitionsForTests = true
        };
        var restarted = new PostgresEventStore(_fixture.ConnectionString, options: options);
        await restarted.InitializeSchemaAsync();
        var again = await restarted.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()], expectedVersion: 1);
        Assert.Equal(2, again.LastStreamVersion);
        Assert.Equal(first, await StreamKeyAsync(opened.SchemaName, streamId));
        Assert.Equal(tenantKey, await TenantKeyOfAsync(opened.SchemaName, "beta"));

        var other = new PostgresEventStore(_fixture.ConnectionString, options: options);
        await other.InitializeSchemaAsync();
        var secondStream = "beta:Order:" + Guid.NewGuid().ToString("N");
        await other.AppendAsync(StreamId.Parse(secondStream), [ContractEvent.Tick()]);
        Assert.Equal(tenantKey, await TenantKeyOfAsync(opened.SchemaName, "beta"));
        var (otherKey, _) = await StreamKeyAsync(opened.SchemaName, secondStream);
        Assert.NotEqual(first.Key, otherKey);
    }

    [Fact]
    public async Task RepeatedAppend_DoesNotConsumeAStreamKey()
    {
        var opened = await OpenAsync(Tenancy.Shared);
        var streamId = "gamma:Order:" + Guid.NewGuid().ToString("N");
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()]);
        var before = await IdentityValueAsync(opened.SchemaName);
        var (key, _) = await StreamKeyAsync(opened.SchemaName, streamId);
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()], expectedVersion: 1);
        Assert.Equal(before, await IdentityValueAsync(opened.SchemaName));
        Assert.Equal(key, (await StreamKeyAsync(opened.SchemaName, streamId)).Key);
    }

    [Fact]
    public async Task DcbEvents_UseStreamKeyZero_AndWriteNoStreamsRow()
    {
        var opened = await OpenAsync(Tenancy.Shared);
        var dcb = StreamId.Dcb("acme");
        await opened.Store.AppendAsync(dcb, [ContractEvent.Tick()]);
        await using var connection = await ConnectAsync();
        await using var events = new NpgsqlCommand(
            $"""
            SELECT e.stream_key, e.tenant_key
            FROM {Quote(opened.SchemaName)}.events e
            JOIN {Quote(opened.SchemaName)}.tenants t ON t.tenant_key = e.tenant_key
            WHERE t.tenant_id = 'acme' AND e.stream_key = {PostgresSchema.DcbStreamKey}
            """,
            connection);
        await using var reader = await events.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        Assert.Equal(0L, reader.GetInt64(0));
        await reader.CloseAsync();

        await using var streams = new NpgsqlCommand(
            $"SELECT count(*) FROM {Quote(opened.SchemaName)}.streams",
            connection);
        Assert.Equal(0, Convert.ToInt32(await streams.ExecuteScalarAsync()));
        Assert.Null(await opened.Store.GetStreamAsync(dcb));
    }

    [Fact]
    public async Task AbortedFirstAppendForANewTenant_LeavesNoOrphanKey_AndALaterAppendUsesTheRealKey()
    {
        var opened = await OpenAsync(Tenancy.Shared);
        var store = (PostgresEventStore)opened.Store;
        var tenant = "rb" + Guid.NewGuid().ToString("N")[..8];
        await store.AppendAndRollbackAsync(
            tenant + ":Order:a",
            [new AppendEvent("tenant.rollback", "{}"u8.ToArray())]);
        var later = tenant + ":Order:b";
        await store.AppendAsync(StreamId.Parse(later), [ContractEvent.Tick()]);

        var realKey = await TenantKeyOfAsync(opened.SchemaName, tenant);
        Assert.Equal(realKey, await TenantKeyOfStreamAsync(opened.SchemaName, later));
        Assert.Equal(0, await OrphanEventCountAsync(opened.SchemaName));

        var other = new PostgresEventStore(_fixture.ConnectionString, options: OptionsFor(opened.SchemaName));
        Assert.Single(await ((IEventLog)other).ReadStreamAsync(StreamId.Parse(later)));
        var third = tenant + ":Order:c";
        await other.AppendAsync(StreamId.Parse(third), [ContractEvent.Tick()]);
        Assert.Equal(realKey, await TenantKeyOfStreamAsync(opened.SchemaName, third));
    }

    [Fact]
    public async Task AStaleCachedTenantKey_IsCheckedByTheAppendFunction()
    {
        var opened = await OpenAsync(Tenancy.Shared);
        var store = (PostgresEventStore)opened.Store;
        var known = "known" + Guid.NewGuid().ToString("N")[..6];
        await store.AppendAsync(StreamId.Parse(known + ":Order:k"), [ContractEvent.Tick()]);
        var knownKey = await TenantKeyOfAsync(opened.SchemaName, known);

        // Cache a key with no tenants row, and a key that belongs to another tenant.
        var missing = "miss" + Guid.NewGuid().ToString("N")[..6];
        var borrowed = "borrow" + Guid.NewGuid().ToString("N")[..6];
        var cache = TenantCacheOf(store);
        cache.Add(1_000_000, missing);
        cache.Add(knownKey, borrowed);

        await store.AppendAsync(StreamId.Parse(missing + ":Order:m"), [ContractEvent.Tick()]);
        await store.AppendAsync(StreamId.Parse(borrowed + ":Order:b"), [ContractEvent.Tick()]);

        Assert.Equal(await TenantKeyOfAsync(opened.SchemaName, missing), await TenantKeyOfStreamAsync(opened.SchemaName, missing + ":Order:m"));
        var borrowedKey = await TenantKeyOfAsync(opened.SchemaName, borrowed);
        Assert.NotEqual(knownKey, borrowedKey);
        Assert.Equal(borrowedKey, await TenantKeyOfStreamAsync(opened.SchemaName, borrowed + ":Order:b"));
        Assert.Equal(0, await OrphanEventCountAsync(opened.SchemaName));
    }

    [Fact]
    public async Task PrefixListings_FindATenantThisProcessHasNotSeen()
    {
        var opened = await OpenAsync(Tenancy.Shared);
        var tenant = "seen" + Guid.NewGuid().ToString("N")[..6];
        var streamId = tenant + ":Order:" + Guid.NewGuid().ToString("N");
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()]);

        // A new app process does not run setup, so its tenant cache starts empty.
        var prefix = tenant + ":Order:";
        var fresh = new PostgresEventStore(_fixture.ConnectionString, options: OptionsFor(opened.SchemaName));
        Assert.Equal(1, await fresh.GetStreamCountAsync(prefix));

        fresh = new PostgresEventStore(_fixture.ConnectionString, options: OptionsFor(opened.SchemaName));
        Assert.Equal([StreamId.Parse(streamId)], await fresh.EnumerateStreamIdsAsync(prefix));

        fresh = new PostgresEventStore(_fixture.ConnectionString, options: OptionsFor(opened.SchemaName));
        var page = await fresh.ListStreamsAsync(new StreamListFilter { Prefix = prefix });
        Assert.Equal(streamId, Assert.Single(page.Streams).StreamId.ToString());

        Assert.Equal(0, await fresh.GetStreamCountAsync("nobody" + Guid.NewGuid().ToString("N")[..6] + ":Order:"));
    }

    private async Task<ContractEventStore> OpenAsync(Tenancy tenancy)
        => await _fixture.Backend.OpenEventStoreAsync(ContractStores.Isolated(tenancy: tenancy));

    private async Task<NpgsqlConnection> ConnectAsync()
    {
        var connection = new NpgsqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        return connection;
    }

    private async Task<(long Key, string StreamId)> StreamKeyAsync(string schema, string streamId)
    {
        await using var connection = await ConnectAsync();
        await using var command = new NpgsqlCommand(
            $"SELECT stream_key, stream_id FROM {Quote(schema)}.streams WHERE stream_id = @id",
            connection);
        command.Parameters.AddWithValue("id", streamId);
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        return (reader.GetInt64(0), reader.GetString(1));
    }

    private async Task<int> TenantKeyOfAsync(string schema, string tenantId)
    {
        await using var connection = await ConnectAsync();
        await using var command = new NpgsqlCommand(
            $"SELECT tenant_key FROM {Quote(schema)}.tenants WHERE tenant_id = @id",
            connection);
        command.Parameters.AddWithValue("id", tenantId);
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private async Task<long> IdentityValueAsync(string schema)
    {
        await using var connection = await ConnectAsync();
        await using var command = new NpgsqlCommand(
            """
            SELECT pg_catalog.pg_sequence_last_value(
                pg_get_serial_sequence(format('%I.streams', @schema), 'stream_key')::regclass)
            """,
            connection);
        command.Parameters.AddWithValue("schema", schema);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private async Task<int> TenantKeyOfStreamAsync(string schema, string streamId)
    {
        await using var connection = await ConnectAsync();
        await using var command = new NpgsqlCommand(
            $"SELECT tenant_key FROM {Quote(schema)}.streams WHERE stream_id = @id",
            connection);
        command.Parameters.AddWithValue("id", streamId);
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private PostgresEventStoreOptions OptionsFor(string schema) => new()
    {
        ConnectionString = _fixture.ConnectionString,
        MigrationConnectionString = _fixture.AdminConnectionString,
        SchemaName = schema,
        Tenancy = Tenancy.Shared,
        PartitionSize = PostgresContractBackend.TestPartitionSize,
        AllowTinyPartitionsForTests = true
    };

    private static TenantKeyCache TenantCacheOf(PostgresEventStore store)
        => (TenantKeyCache)typeof(PostgresEventStore)
            .GetField("_tenants", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
            .GetValue(store)!;

    private async Task<int> OrphanEventCountAsync(string schema)
    {
        await using var connection = await ConnectAsync();
        await using var command = new NpgsqlCommand(
            $"""
            SELECT count(*)
            FROM {Quote(schema)}.events e
            LEFT JOIN {Quote(schema)}.tenants t ON t.tenant_key = e.tenant_key
            WHERE t.tenant_key IS NULL
            """,
            connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync());
    }

    private static string Quote(string identifier)
        => "\"" + identifier.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
}
