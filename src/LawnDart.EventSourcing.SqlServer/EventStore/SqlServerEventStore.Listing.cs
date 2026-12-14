using System.Data;
using System.Text;
using Microsoft.Data.SqlClient;
using LawnDart.EventStore;

namespace LawnDart.EventSourcing.SqlServer.EventStore;

public partial class SqlServerEventStore
{
    /// <inheritdoc />
    /// <remarks>
    /// Pages are ordered by stream id, compared ordinally. The page token holds the last stream id.
    /// A tag page joins <c>tags</c> on the text, then <c>stream_tags</c>, then active streams.
    /// </remarks>
    public async Task<StreamPage> ListStreamsAsync(
        StreamListFilter? filter = null,
        string? pageToken = null,
        int pageSize = StreamPage.DefaultPageSize,
        CancellationToken cancellationToken = default)
    {
        StreamPageToken.CheckPageSize(pageSize);
        var after = StreamPageToken.ReadAfter(pageToken, filter);
        var prefix = StreamPageToken.Normalize(filter?.Prefix);
        var tag = StreamPageToken.Normalize(filter?.Tag?.ToString());
        var aggregateType = StreamPageToken.Normalize(filter?.AggregateType);

        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = new StringBuilder();
        sql.Append("SELECT TOP (@Take) ").Append(StreamSelectList("s")).Append(' ');
        if (tag is not null)
        {
            sql.Append("FROM ").Append(_qTagRegistry).Append(" AS g INNER JOIN ").Append(_qStreamTags)
                .Append(" AS t ON t.tag_id = g.tag_id INNER JOIN ").Append(_qRegistry)
                .Append(" AS s ON s.stream_key = t.stream_key AND s.status = N'Active'")
                .Append(" WHERE g.tag = @Tag COLLATE ").Append(TagCollation);
        }
        else
        {
            sql.Append("FROM ").Append(_qRegistry).Append(" AS s WHERE s.status = N'Active'");
        }

        if (after is not null)
            sql.Append(" AND s.stream_id > @After");
        if (prefix is not null)
            sql.Append(" AND ").Append(StreamIdPrefixSql.Predicate("s.stream_id"));
        if (aggregateType is not null)
            sql.Append(" AND s.aggregate_type = @AggregateType");

        sql.Append(" ORDER BY s.stream_id");

        var command = new SqlCommand(sql.ToString(), connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add("@Take", SqlDbType.Int).Value = pageSize + 1;
        if (after is not null)
            command.Parameters.Add("@After", SqlDbType.NVarChar, 255).Value = after;
        if (prefix is not null)
            command.Parameters.Add("@Prefix", SqlDbType.NVarChar, 512).Value = StreamIdPrefixSql.LikeParameter(prefix);
        if (tag is not null)
            command.Parameters.Add("@Tag", SqlDbType.NVarChar, 256).Value = tag;
        if (aggregateType is not null)
            command.Parameters.Add("@AggregateType", SqlDbType.NVarChar, 100).Value = aggregateType;

        var streams = new List<StreamMetadata>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            streams.Add(ReadStreamMetadata(reader));

        return StreamPageToken.ToPage(streams, pageSize, filter);
    }
}
