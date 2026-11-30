using LawnDart.EventSourcing.Postgres.EventStore;
using Entry = LawnDart.EventSourcing.Postgres.EventStore.PostgresTagIntersect.TagIdEntry;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>
/// The cache of every tenant's ids for a tag text, used by reads across tenants. It never
/// records a text with no id, keeps the longer list, and keeps at most its capacity.
/// </summary>
public sealed class TagTextIdCacheTests
{
    [Fact]
    public void ATextWithNoId_IsNotRecorded()
    {
        var cache = new TagTextIdCache();
        cache.Set("sku:1", []);

        Assert.Null(cache.Find("sku:1"));
        Assert.Equal(0, cache.Count);
    }

    [Fact]
    public void TheLongerList_IsKept()
    {
        var cache = new TagTextIdCache();
        cache.Set("sku:1", [new Entry(1, 10), new Entry(2, 20)]);
        cache.Set("sku:1", [new Entry(1, 10)]);
        Assert.Equal(2, cache.Find("sku:1")!.Count);

        cache.Set("sku:1", [new Entry(1, 10), new Entry(2, 20), new Entry(3, 3_000_000_000)]);
        Assert.Equal([new Entry(1, 10), new Entry(2, 20), new Entry(3, 3_000_000_000)], cache.Find("sku:1"));
        Assert.Equal(1, cache.Count);
    }

    [Fact]
    public void TextsCompareExactly()
    {
        var cache = new TagTextIdCache();
        cache.Set("Sku:1", [new Entry(1, 10)]);

        Assert.Null(cache.Find("sku:1"));
        Assert.NotNull(cache.Find("Sku:1"));
    }

    [Fact]
    public void Full_DropsTheOldestText()
    {
        var cache = new TagTextIdCache(capacity: 2);
        cache.Set("a", [new Entry(1, 1)]);
        cache.Set("b", [new Entry(1, 2)]);
        cache.Set("c", [new Entry(1, 3)]);

        Assert.Equal(2, cache.Count);
        Assert.Null(cache.Find("a"));
        Assert.NotNull(cache.Find("b"));
        Assert.NotNull(cache.Find("c"));
    }

    [Fact]
    public async Task ConcurrentSets_KeepTheBound()
    {
        var cache = new TagTextIdCache(capacity: 100);
        await Task.WhenAll(Enumerable.Range(0, 8).Select(worker => Task.Run(() =>
        {
            for (var i = 0; i < 5_000; i++)
                cache.Set("t" + worker + ":" + i, [new Entry(worker, i)]);
        })));

        Assert.Equal(100, cache.Count);
    }
}
