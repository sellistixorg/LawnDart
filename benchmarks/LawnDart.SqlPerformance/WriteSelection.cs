using System.Collections.Generic;

namespace LawnDart.SqlPerformance;

/// <summary>
/// Stream ids that the all-cases run may write. Entity-read samples use this
/// same selection so those reads stay off streams the write cases append to.
/// </summary>
internal static class WriteSelection
{
    /// <summary>
    /// Writer counts for the stream-append cases. This is the same list
    /// <see cref="Workloads"/> uses, so the catalog filter and the timed
    /// append cases cannot drift apart.
    /// </summary>
    public static readonly int[] StreamWriterCounts = [1, 8, 16, 32, 128];

    /// <summary>
    /// Stream ids written by the hot-stream case, the untimed append warm-up,
    /// and every stream-writer case. The walk matches
    /// <c>AppendStreamsAsync</c>: catalog streams except the hot stream, in
    /// catalog order, with the same cursor and wrap to the start.
    /// Dynamic consistency boundary appends and the subscription poll write
    /// new condition events, not these aggregate streams.
    /// </summary>
    public static HashSet<string> StreamIds(DatasetCatalog catalog)
    {
        var ids = new HashSet<string>(StringComparer.Ordinal);
        if (!string.IsNullOrEmpty(catalog.HotStreamId))
            ids.Add(catalog.HotStreamId);

        var streams = new List<StreamSample>();
        foreach (var stream in catalog.Streams)
        {
            if (stream.Id != catalog.HotStreamId)
                streams.Add(stream);
        }

        if (streams.Count == 0)
            return ids;

        ids.Add(streams[0].Id);

        var cursor = 0;
        foreach (var writers in StreamWriterCounts)
        {
            if (streams.Count < writers)
                break;

            var start = cursor;
            if (start + writers > streams.Count)
                start = 0;
            for (var writer = 0; writer < writers; writer++)
                ids.Add(streams[start + writer].Id);
            cursor = start + writers;
        }

        return ids;
    }
}
