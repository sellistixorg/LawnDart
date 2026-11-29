using LawnDart;
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.Snapshots;
using LawnDart.EventStore;
using LawnDart.Snapshots;
using Npgsql;

namespace LawnDart.Backends.Contract.Tests;

[Collection("PostgresContract")]
[Trait("Category", "Integration")]
public sealed class PostgresSnapshotKeyTests
{
    private readonly PostgresContractFixture _fixture;

    public PostgresSnapshotKeyTests(PostgresContractFixture fixture) => _fixture = fixture;

    [Fact]
    public async Task SaveLoadDelete_UseTheStreamKey_AfterAStreamRowExists()
    {
        var opened = await _fixture.Backend.OpenEventStoreAsync(ContractStores.Isolated(tenancy: Tenancy.Shared));
        var streamId = "acme:Order:" + Guid.NewGuid().ToString("N");
        var appended = await opened.Store.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()]);
        var snapshots = CreateSnapshots(opened.SchemaName);
        var state = new KeyedState { Value = 9 };
        await snapshots.SaveSnapshotAsync(streamId, appended.LastStreamVersion, appended.SequencePositions[0], state);

        var (loaded, info) = await snapshots.LoadSnapshotAsync<KeyedState>(streamId);
        Assert.NotNull(info);
        Assert.Equal(appended.LastStreamVersion, info!.Version);
        Assert.Equal(9, loaded!.Value);

        await snapshots.DeleteSnapshotAsync(streamId);
        var (missing, afterDelete) = await snapshots.LoadSnapshotAsync<KeyedState>(streamId);
        Assert.Null(missing);
        Assert.Null(afterDelete);
    }

    [Fact]
    public async Task SaveWithoutAStreamRow_CreatesTheStreamsRow_SameAsSqlServer()
    {
        var opened = await _fixture.Backend.OpenEventStoreAsync(ContractStores.Isolated(tenancy: Tenancy.Shared));
        var streamId = "acme:Order:" + Guid.NewGuid().ToString("N");
        var snapshots = CreateSnapshots(opened.SchemaName);
        await snapshots.SaveSnapshotAsync(streamId, version: 3, globalSequence: 9, new KeyedState { Value = 4 });
        var (loaded, info) = await snapshots.LoadSnapshotAsync<KeyedState>(streamId);
        Assert.Equal(3, info!.Version);
        Assert.Equal(4, loaded!.Value);
        var meta = await opened.Store.GetStreamAsync(StreamId.Parse(streamId));
        Assert.NotNull(meta);
        Assert.Equal(-1, meta!.CurrentVersion);
        Assert.Equal(0, meta.EventCount);
    }

    [Fact]
    public async Task RepeatedSaves_DrawNoTenantOrStreamIdentityValue()
    {
        var opened = await _fixture.Backend.OpenEventStoreAsync(ContractStores.Isolated(tenancy: Tenancy.Shared));
        var tenant = "snap" + Guid.NewGuid().ToString("N")[..6];
        var streamId = tenant + ":Order:" + Guid.NewGuid().ToString("N");
        var snapshots = CreateSnapshots(opened.SchemaName);
        await snapshots.SaveSnapshotAsync(streamId, version: 1, globalSequence: 1, new KeyedState { Value = 1 });
        var tenantBefore = await IdentityValueAsync(opened.SchemaName, "tenants", "tenant_key");
        var streamBefore = await IdentityValueAsync(opened.SchemaName, "streams", "stream_key");

        for (var i = 2; i <= 6; i++)
            await snapshots.SaveSnapshotAsync(streamId, version: i, globalSequence: i, new KeyedState { Value = i });

        Assert.Equal(tenantBefore, await IdentityValueAsync(opened.SchemaName, "tenants", "tenant_key"));
        Assert.Equal(streamBefore, await IdentityValueAsync(opened.SchemaName, "streams", "stream_key"));
        var (loaded, _) = await snapshots.LoadSnapshotAsync<KeyedState>(streamId);
        Assert.Equal(6, loaded!.Value);
    }

    [Fact]
    public async Task AppendExpectingANewStream_AfterASnapshotCreatedTheRow_Succeeds()
    {
        var opened = await _fixture.Backend.OpenEventStoreAsync(ContractStores.Isolated(tenancy: Tenancy.Shared));
        var plain = "acme:Order:" + Guid.NewGuid().ToString("N");
        var first = await opened.Store.AppendAsync(StreamId.Parse(plain), [ContractEvent.Tick()], expectedVersion: -1);

        var streamId = "acme:Order:" + Guid.NewGuid().ToString("N");
        var snapshots = CreateSnapshots(opened.SchemaName);
        await snapshots.SaveSnapshotAsync(streamId, version: 0, globalSequence: 0, new KeyedState { Value = 1 });
        var appended = await opened.Store.AppendAsync(StreamId.Parse(streamId), [ContractEvent.Tick()], expectedVersion: -1);

        Assert.Equal(first.LastStreamVersion, appended.LastStreamVersion);
        var meta = await opened.Store.GetStreamAsync(StreamId.Parse(streamId));
        Assert.Equal(first.LastStreamVersion, meta!.CurrentVersion);
        Assert.Equal(1, meta.EventCount);
    }

    private async Task<long?> IdentityValueAsync(string schema, string table, string column)
    {
        await using var connection = new NpgsqlConnection(_fixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            "SELECT pg_catalog.pg_sequence_last_value(pg_get_serial_sequence(format('%I.%I', @schema, @table), @column)::regclass)",
            connection);
        command.Parameters.AddWithValue("schema", schema);
        command.Parameters.AddWithValue("table", table);
        command.Parameters.AddWithValue("column", column);
        var value = await command.ExecuteScalarAsync();
        return value is long number ? number : null;
    }

    private PostgresSnapshotStore CreateSnapshots(string schema)
        => new(new PostgresEventStoreOptions
        {
            ConnectionString = _fixture.ConnectionString,
            MigrationConnectionString = _fixture.AdminConnectionString,
            SchemaName = schema,
            Tenancy = Tenancy.Shared
        });

    private sealed class KeyedState
    {
        public int Value { get; set; }
    }
}
