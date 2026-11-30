using LawnDart.EventSourcing.Postgres.EventStore;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>The Postgres tag id cache keeps at most its capacity and drops the oldest entry first.</summary>
public sealed class TagIdCacheTests
{
    [Fact]
    public void DefaultCapacity_IsOneHundredThousand()
        => Assert.Equal(100_000, new TagIdCache().Capacity);

    [Fact]
    public void Full_DropsTheOldestEntry()
    {
        var cache = new TagIdCache(capacity: 3);
        cache.Add(1, "a", 10);
        cache.Add(1, "b", 11);
        cache.Add(2, "a", 12);
        cache.Add(1, "a", 99);
        cache.Add(1, "c", 13);

        Assert.Equal(3, cache.Count);
        Assert.Null(cache.FindId(1, "a"));
        Assert.Equal(11, cache.FindId(1, "b"));
        Assert.Equal(12, cache.FindId(2, "a"));
        Assert.Equal(13, cache.FindId(1, "c"));
    }

    [Fact]
    public void FillingPastTheDefaultBound_KeepsTheNewestEntries()
    {
        var cache = new TagIdCache();
        for (var i = 0; i < TagIdCache.DefaultCapacity + 5; i++)
            cache.Add(0, "tag:" + i, i);

        Assert.Equal(TagIdCache.DefaultCapacity, cache.Count);
        for (var i = 0; i < 5; i++)
            Assert.Null(cache.FindId(0, "tag:" + i));
        Assert.Equal(5, cache.FindId(0, "tag:5"));
        Assert.Equal(TagIdCache.DefaultCapacity + 4, cache.FindId(0, "tag:" + (TagIdCache.DefaultCapacity + 4)));
    }

    [Fact]
    public void AMiss_IsNotRecorded()
    {
        var cache = new TagIdCache(capacity: 2);
        Assert.Null(cache.FindId(0, "nothing"));
        Assert.Equal(0, cache.Count);
        cache.Add(0, "nothing", 5);
        Assert.Equal(5, cache.FindId(0, "nothing"));
    }

    [Fact]
    public void TagsCompareExactly_AndTenantsAreSeparate()
    {
        var cache = new TagIdCache();
        cache.Add(1, "Sku:1", 1);
        Assert.Null(cache.FindId(1, "sku:1"));
        Assert.Null(cache.FindId(2, "Sku:1"));
    }

    [Fact]
    public async Task ConcurrentAdds_KeepTheBound_AndLookupsSeeEveryKeptEntry()
    {
        var cache = new TagIdCache(capacity: 1_000);
        cache.Add(0, "pinned", 1);
        var writers = Enumerable.Range(0, 8).Select(w => Task.Run(() =>
        {
            for (var i = 0; i < 5_000; i++)
                cache.Add(w + 1, "tag:" + i, i);
        }));
        await Task.WhenAll(writers);

        Assert.Equal(1_000, cache.Count);
        Assert.Null(cache.FindId(0, "pinned"));
        var kept = 0;
        for (var w = 1; w <= 8; w++)
        {
            for (var i = 0; i < 5_000; i++)
            {
                if (cache.FindId(w, "tag:" + i) is { } id)
                {
                    Assert.Equal(i, id);
                    kept++;
                }
            }
        }

        Assert.Equal(1_000, kept);
    }

    [Fact]
    public async Task ConcurrentReAdds_OfDroppedPairs_KeepTheCountEqualToTheEntries()
    {
        var cache = new TagIdCache(capacity: 500);
        var writers = Enumerable.Range(0, 8).Select(w => Task.Run(() =>
        {
            for (var i = 0; i < 20_000; i++)
            {
                var n = (i * 7 + w * 131) % 3_000;
                cache.Add(1, "tag:" + n, n);
            }
        }));
        await Task.WhenAll(writers);

        var kept = 0;
        for (var n = 0; n < 3_000; n++)
        {
            if (cache.FindId(1, "tag:" + n) is { } id)
            {
                Assert.Equal(n, id);
                kept++;
            }
        }

        Assert.Equal(kept, cache.Count);
        Assert.InRange(cache.Count, 1, 500);
    }
}
