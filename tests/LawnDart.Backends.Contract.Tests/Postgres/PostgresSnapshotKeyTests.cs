using LawnDart;
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.Snapshots;
using LawnDart.EventStore;
using LawnDart.Snapshots;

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
        Assert.Equal(0, meta!.CurrentVersion);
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
