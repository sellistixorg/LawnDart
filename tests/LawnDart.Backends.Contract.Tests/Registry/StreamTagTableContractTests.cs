using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventStore;
using LawnDart.Metadata;
using Microsoft.Data.SqlClient;
using Npgsql;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>
/// Stream tag table checks for the SQL Server and Postgres stores. These read and
/// change the table directly, so they stay with LawnDart's own backends and are not
/// in the package.
/// </summary>
public abstract class StreamTagTableContractTests : BackendContractSuite
{
    protected StreamTagTableContractTests(IFullContractBackend backend)
        : base(backend)
    {
    }

    [ContractFact]
    public async Task StreamTagTable_StaysCorrectWhenTagsChange()
    {
        SkipUnless(Cap.HasStreamTagTable, "This store has no stream tag table.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated(tenancy: Tenancy.Shared));
        var streamId = "acme:Order:" + Guid.NewGuid().ToString("N");
        await AppendAsync(opened.Store, streamId, "tag:alpha");
        Assert.Equal(["tag:alpha"], TagsFor(await ReadStreamTagsAsync(opened), streamId));

        await AppendAsync(opened.Store, streamId, "tag:beta");
        Assert.Equal(["tag:alpha", "tag:beta"], TagsFor(await ReadStreamTagsAsync(opened), streamId));
    }

    [ContractFact]
    public async Task StreamTagTable_HoldsEachTagOncePerStream()
    {
        SkipUnless(Cap.HasStreamTagTable, "This store has no stream tag table.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated(tenancy: Tenancy.Shared));
        var streamId = "acme:Order:" + Guid.NewGuid().ToString("N");
        await AppendAsync(opened.Store, streamId, "tag:alpha", "tag:beta");
        await AppendAsync(opened.Store, streamId, "tag:alpha");
        await AppendAsync(opened.Store, streamId, "tag:alpha", "tag:beta", "tag:gamma");

        Assert.Equal(["tag:alpha", "tag:beta", "tag:gamma"], TagsFor(await ReadStreamTagsAsync(opened), streamId));
        Assert.Equal(streamId, Assert.Single((await opened.Store.ListStreamsAsync(new StreamListFilter { Tag = Tag.Parse("tag:gamma") })).Streams).StreamId.ToString());
    }

    private static async Task AppendAsync(IEventStore store, string streamId, params string[] tags)
    {
        var id = StreamId.Parse(streamId);
        var tenant = id.TenantId;
        await store.AppendAsync(
            id,
            [new TaggedEvent(ContractEvent.Tick(), tags.Select(Tag.Parse).ToArray())],
            metadata: tenant is null ? null : new EventMetadata { TenantId = tenant });
    }

    private static async Task<List<(string Tag, string StreamId)>> ReadStreamTagsAsync(ContractEventStore opened)
    {
        if (opened.Store is SqlServerEventStore sql)
        {
            var hooks = (SqlServerContractHooks)opened.Hooks;
            await using var connection = new SqlConnection(hooks.ConnectionString);
            await connection.OpenAsync();
            await using var command = new SqlCommand(
                $"""
                SELECT r.tag, s.stream_id
                FROM {sql.QualifiedStreamTagsTable} AS t
                INNER JOIN {sql.QualifiedTagRegistryTable} AS r ON r.tag_id = t.tag_id
                INNER JOIN {sql.QualifiedRegistryTable} AS s ON s.stream_key = t.stream_key
                """,
                connection);
            var rows = new List<(string, string)>();
            await using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                rows.Add((reader.GetString(0), reader.GetString(1)));
            return rows;
        }

        var postgres = (PostgresEventStore)opened.Store;
        await using var pg = new NpgsqlConnection(postgres.ConnectionString);
        await pg.OpenAsync();
        await using var query = new NpgsqlCommand(
            $"""
                SELECT g.tag, s.stream_id
                FROM {postgres.QualifiedStreamTagsTable} AS t
                JOIN {postgres.QualifiedTagRegistryTable} AS g ON g.tag_id = t.tag_id
                JOIN {postgres.QualifiedStreamsTable} AS s ON s.stream_key = t.stream_key
                """,
            pg);
        var found = new List<(string, string)>();
        await using var pgReader = await query.ExecuteReaderAsync();
        while (await pgReader.ReadAsync())
            found.Add((pgReader.GetString(0), pgReader.GetString(1)));
        return found;
    }

    private static List<string> TagsFor(IEnumerable<(string Tag, string StreamId)> rows, string streamId)
        => rows.Where(row => row.StreamId == streamId).Select(row => row.Tag).OrderBy(tag => tag, StringComparer.Ordinal).ToList();
}
