using LawnDart;
using LawnDart.EventStore;
using LawnDart.Metadata;

namespace LawnDart.Backends.Contract.Tests;

[Collection("PostgresContract")]
[Trait("Category", "Integration")]
public sealed class PostgresStreamTagTests
{
    private readonly PostgresContractFixture _fixture;

    public PostgresStreamTagTests(PostgresContractFixture fixture) => _fixture = fixture;

    [Fact]
    public async Task LaterAppend_AddsTagsToListings_AndMetadataOrderIsStable()
    {
        var opened = await OpenAsync();
        var first = "acme:Order:" + Guid.NewGuid().ToString("N");
        var second = "acme:Order:" + Guid.NewGuid().ToString("N");
        if (string.CompareOrdinal(second, first) < 0)
            (first, second) = (second, first);

        await AppendAsync(opened.Store, first, "tag:alpha");
        await AppendAsync(opened.Store, second, "tag:alpha", "tag:beta");
        await AppendAsync(opened.Store, first, "tag:zeta", "tag:beta");

        var byBeta = await opened.Store.GetStreamsByTagAsync(Tag.Parse("tag:beta"));
        Assert.Equal([first, second], byBeta.Select(s => s.StreamId.ToString()).OrderBy(id => id, StringComparer.Ordinal));

        var page = await opened.Store.ListStreamsAsync(new StreamListFilter { Tag = Tag.Parse("tag:beta") });
        Assert.Equal([first, second], page.Streams.Select(s => s.StreamId.ToString()));

        var meta = await opened.Store.GetStreamAsync(StreamId.Parse(first));
        Assert.Equal(["tag:alpha", "tag:beta", "tag:zeta"], meta!.Tags.Select(t => t.ToString()).ToArray());

        var all = await opened.Store.ListStreamsAsync();
        var ids = all.Streams.Select(s => s.StreamId.ToString()).ToList();
        Assert.Equal(ids.Order(StringComparer.Ordinal), ids);
    }

    private async Task<ContractEventStore> OpenAsync()
        => await _fixture.Backend.OpenEventStoreAsync(ContractStores.Isolated(tenancy: Tenancy.Shared));

    private static async Task AppendAsync(IEventStore store, string streamId, params string[] tags)
    {
        var id = StreamId.Parse(streamId);
        await store.AppendAsync(id, [new TaggedEvent(ContractEvent.Tick(), tags.Select(Tag.Parse).ToArray())]);
    }
}
