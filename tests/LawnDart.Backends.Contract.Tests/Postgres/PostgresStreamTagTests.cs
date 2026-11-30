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

    [Fact]
    public async Task SameTagInTwoTenants_ListsByTenantPrefix_AndPagesInStreamIdOrder()
    {
        var opened = await OpenAsync();
        var tag = "tag:shared" + Guid.NewGuid().ToString("N");
        var acme = Enumerable.Range(0, 3).Select(_ => "acme:Order:" + Guid.NewGuid().ToString("N")).ToList();
        var globex = "globex:Order:" + Guid.NewGuid().ToString("N");
        foreach (var id in acme)
            await AppendAsync(opened.Store, id, tag);
        await AppendAsync(opened.Store, globex, tag, "tag:other");
        await AppendAsync(opened.Store, "acme:Order:" + Guid.NewGuid().ToString("N"), "tag:other");

        var expectedAll = acme.Append(globex).Order(StringComparer.Ordinal).ToArray();
        var byTag = await opened.Store.GetStreamsByTagAsync(Tag.Parse(tag));
        Assert.Equal(expectedAll, byTag.Select(s => s.StreamId.ToString()).Order(StringComparer.Ordinal).ToArray());

        var acmePage = await opened.Store.ListStreamsAsync(new StreamListFilter { Tag = Tag.Parse(tag), Prefix = "acme:Order:" });
        Assert.Equal(acme.Order(StringComparer.Ordinal).ToArray(), acmePage.Streams.Select(s => s.StreamId.ToString()).ToArray());

        var globexPage = await opened.Store.ListStreamsAsync(new StreamListFilter { Tag = Tag.Parse(tag), Prefix = "globex:Order:" });
        Assert.Equal([globex], globexPage.Streams.Select(s => s.StreamId.ToString()).ToArray());

        var walked = new List<string>();
        string? token = null;
        var pages = 0;
        do
        {
            var page = await opened.Store.ListStreamsAsync(new StreamListFilter { Tag = Tag.Parse(tag) }, token, pageSize: 1);
            walked.AddRange(page.Streams.Select(s => s.StreamId.ToString()));
            token = page.NextPageToken;
            pages++;
        }
        while (token is not null && pages < 10);
        Assert.Equal(expectedAll, walked.ToArray());

        var meta = await opened.Store.GetStreamAsync(StreamId.Parse(globex));
        Assert.Equal(new[] { "tag:other", tag }.Order(StringComparer.Ordinal).ToArray(), meta!.Tags.Select(t => t.ToString()).ToArray());
    }

    private async Task<ContractEventStore> OpenAsync()
        => await _fixture.Backend.OpenEventStoreAsync(ContractStores.Isolated(tenancy: Tenancy.Shared));

    private static async Task AppendAsync(IEventStore store, string streamId, params string[] tags)
    {
        var id = StreamId.Parse(streamId);
        await store.AppendAsync(id, [new TaggedEvent(ContractEvent.Tick(), tags.Select(Tag.Parse).ToArray())]);
    }
}
