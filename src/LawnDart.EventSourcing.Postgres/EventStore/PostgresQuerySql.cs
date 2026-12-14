using System.Globalization;
using System.Text;
using LawnDart.EventStore;
using Npgsql;
using NpgsqlTypes;

namespace LawnDart.EventSourcing.Postgres.EventStore;

/// <summary>
/// Builds a read over events and event_tags. Tag items seek the tag index by tag id and
/// filter the event name stored on each tag row. Type items use the cached event-name ids
/// and the name and position index. The tags array on the event row is not filtered.
/// </summary>
internal static class PostgresQuerySql
{
    internal const string EventColumns = """
        CASE WHEN e.stream_key = 0 THEN NULL ELSE s.stream_id END AS stream_id,
        e.version,
        e.global_position,
        e.event_type_id,
        CASE WHEN e.data IS NOT NULL THEN convert_to(e.data::text, 'UTF8') ELSE e.bdata END AS payload,
        e.schema_version,
        e.codec_id,
        e.tags::text[],
        CASE WHEN e.metadata IS NULL THEN NULL ELSE convert_to(e.metadata::text, 'UTF8') END AS metadata_bytes,
        e.recorded_at,
        e.tenant_key
        """;

    internal static string EventsJoin(PostgresNames names)
        => $"{names.Events} e LEFT JOIN {names.Streams} s ON s.stream_key = e.stream_key";

    internal enum Mode
    {
        Events,
        MaxSequence
    }

    /// <summary>
    /// <see cref="GuardOrdinal"/> is the column that holds the registry row count of a read
    /// across tenants, or null when the read has no guard.
    /// </summary>
    internal readonly record struct Result(string Sql, List<NpgsqlParameter> Parameters, bool ShortCircuited = false, int? GuardOrdinal = null)
    {
        public static Result Empty { get; } = new("", [], ShortCircuited: true);
    }

    /// <summary>
    /// Check for a read across tenants: the tag texts it read ids for, and how many
    /// registry rows those ids came from.
    /// </summary>
    internal sealed record TagGuard(string[] Tags, long Expected);

    /// <summary>Number of registry rows, in every tenant, for the texts in <c>@guard_tags</c>.</summary>
    internal static string TagGuardCount(PostgresNames names)
        => $"SELECT count(*) FROM {names.TagRegistry} AS g WHERE g.tag = ANY(@guard_tags)";

    /// <summary>
    /// Builds the read. <paramref name="resolveTagIds"/> returns the ids of a tag text:
    /// one id for a tenant read, every tenant's id for a read across tenants, and none
    /// when the tag has never been written. An item with a tag that has no id matches
    /// nothing, and when no item can match the result is <see cref="Result.Empty"/>.
    /// With <paramref name="guard"/>, every row also returns the registry row count for
    /// the guard texts, read in the same statement.
    /// </summary>
    internal static Result Build(
        PostgresNames names,
        Query query,
        Func<string, int?> resolveTypeId,
        Func<string, IReadOnlyList<PostgresTagIntersect.TagIdEntry>> resolveTagIds,
        int? tenantKey,
        long? fromSequencePosition,
        long? toSequencePosition,
        DateTime? toTimestamp,
        int? limit,
        Mode mode,
        TagGuard? guard = null)
    {
        var parameters = new List<NpgsqlParameter>();
        if (tenantKey is not null)
            parameters.Add(new NpgsqlParameter("tenant_key", NpgsqlDbType.Integer) { Value = tenantKey.Value });
        AddWindow(parameters, fromSequencePosition, toSequencePosition, toTimestamp);

        if (query.Items.Count == 0)
        {
            return new Result(
                Scan(names, tenantKey is not null, fromSequencePosition, toSequencePosition, toTimestamp, limit, mode, parameters),
                parameters);
        }

        var parts = new List<string>();
        for (var i = 0; i < query.Items.Count; i++)
        {
            var part = Item(names, query.Items[i], i, resolveTypeId, resolveTagIds, tenantKey is not null, fromSequencePosition, toSequencePosition, toTimestamp, parameters);
            if (part is not null)
                parts.Add(part);
        }

        if (parts.Count == 0)
            return Result.Empty;

        var outerTenantWhere = tenantKey is not null ? "\nWHERE e.tenant_key = @tenant_key" : "";
        var guardColumn = "";
        if (guard is not null)
        {
            parameters.Add(new NpgsqlParameter("guard_tags", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = guard.Tags });
            guardColumn = ",\n(" + TagGuardCount(names) + ") AS tag_guard";
        }

        string sql;
        if (mode == Mode.MaxSequence)
        {
            sql = $"""
                SELECT COALESCE(MAX(e.global_position), 0){guardColumn}
                FROM (
                {string.Join("\nUNION\n", parts)}
                ) m
                INNER JOIN {names.Events} e ON e.global_position = m.global_position{outerTenantWhere}
                """;
        }
        else
        {
            sql = $"""
                SELECT {EventColumns}{guardColumn}
                FROM (
                {string.Join("\nUNION\n", parts)}
                ) m
                INNER JOIN {names.Events} e ON e.global_position = m.global_position
                LEFT JOIN {names.Streams} s ON s.stream_key = e.stream_key{outerTenantWhere}
                ORDER BY e.global_position
                """;
            sql = Limit(sql, limit, parameters);
        }

        int? guardOrdinal = guard is null ? null : mode == Mode.MaxSequence ? 1 : EventColumnCount;
        return new Result(sql, parameters, GuardOrdinal: guardOrdinal);
    }

    /// <summary>Number of columns in <see cref="EventColumns"/>.</summary>
    internal const int EventColumnCount = 11;

    private static void AddWindow(List<NpgsqlParameter> parameters, long? from, long? to, DateTime? timestamp)
    {
        if (from.HasValue)
            parameters.Add(new NpgsqlParameter("from_seq", NpgsqlDbType.Bigint) { Value = from.Value });
        if (to.HasValue)
            parameters.Add(new NpgsqlParameter("to_seq", NpgsqlDbType.Bigint) { Value = to.Value });
        if (timestamp.HasValue)
            parameters.Add(new NpgsqlParameter("to_ts", NpgsqlDbType.TimestampTz) { Value = timestamp.Value });
    }

    private static string Scan(
        PostgresNames names,
        bool filterTenant,
        long? from,
        long? to,
        DateTime? timestamp,
        int? limit,
        Mode mode,
        List<NpgsqlParameter> parameters)
    {
        var where = Window("e.global_position", filterTenant, from, to, timestamp, "e.recorded_at");
        if (mode == Mode.MaxSequence)
            return $"SELECT COALESCE(MAX(e.global_position), 0) FROM {names.Events} e {where}";

        return Limit($"SELECT {EventColumns} FROM {EventsJoin(names)} {where} ORDER BY e.global_position", limit, parameters);
    }

    private static string? Item(
        PostgresNames names,
        QueryItem item,
        int index,
        Func<string, int?> resolveTypeId,
        Func<string, IReadOnlyList<PostgresTagIntersect.TagIdEntry>> resolveTagIds,
        bool filterTenant,
        long? from,
        long? to,
        DateTime? timestamp,
        List<NpgsqlParameter> parameters)
    {
        int[]? typeIds = null;
        if (item.Types is { Count: > 0 })
        {
            var ids = new List<int>();
            foreach (var token in item.Types)
            {
                var id = resolveTypeId(token);
                if (id.HasValue)
                    ids.Add(id.Value);
            }

            if (ids.Count == 0)
                return null;
            typeIds = ids.ToArray();
        }

        var builder = new StringBuilder();
        if (item.Tags is { Count: > 0 } tags)
        {
            var slots = TagSlots(tags, resolveTagIds);
            if (slots is null)
                return null;

            var filters = new StringBuilder();
            AppendSeq(filters, "t0.global_position", from, to);
            if (typeIds is { Length: > 0 })
            {
                // The tag row carries the event name, so a tag and name read stays in the tag index.
                var name = "types_" + index;
                parameters.Add(new NpgsqlParameter(name, NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = typeIds });
                filters.Append(" AND t0.event_type_id = ANY(@").Append(name).Append(')');
            }

            if (item.PartitionFilter is not null || timestamp.HasValue)
            {
                filters.Append(" AND EXISTS (SELECT 1 FROM ").Append(names.Events).Append(" e WHERE e.global_position = t0.global_position");
                AppendTypePartitionTime(filters, typeIds: null, item, index, timestamp, parameters);
                filters.Append(')');
            }

            var prefix = "tag_" + index.ToString(CultureInfo.InvariantCulture);
            PostgresTagIntersect.AppendItem(builder, names.EventTags, slots, acrossTenants: !filterTenant, prefix, filters.ToString(), parameters);
        }
        else
        {
            builder.Append("SELECT e.global_position FROM ").Append(names.Events).Append(" e WHERE 1=1");
            if (filterTenant)
                builder.Append(" AND e.tenant_key = @tenant_key");
            AppendSeq(builder, "e.global_position", from, to);
            if (timestamp.HasValue)
                builder.Append(" AND e.recorded_at <= @to_ts");
            AppendTypePartitionTime(builder, typeIds, item, index, timestamp: null, parameters);
        }

        return builder.ToString();
    }

    /// <summary>
    /// The ids of each distinct tag of an item, in the item's order, or null when a tag
    /// has no id, so the item matches no event.
    /// </summary>
    internal static List<IReadOnlyList<PostgresTagIntersect.TagIdEntry>>? TagSlots(
        IReadOnlyList<Tag> tags,
        Func<string, IReadOnlyList<PostgresTagIntersect.TagIdEntry>> resolveTagIds)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var slots = new List<IReadOnlyList<PostgresTagIntersect.TagIdEntry>>(tags.Count);
        foreach (var tag in tags)
        {
            var text = tag.ToString();
            if (!seen.Add(text))
                continue;
            var ids = resolveTagIds(text);
            if (ids.Count == 0)
                return null;
            slots.Add(ids);
        }

        return slots;
    }

    private static void AppendTypePartitionTime(
        StringBuilder builder,
        int[]? typeIds,
        QueryItem item,
        int index,
        DateTime? timestamp,
        List<NpgsqlParameter> parameters)
    {
        if (timestamp.HasValue)
            builder.Append(" AND e.recorded_at <= @to_ts");

        if (typeIds is { Length: > 0 })
        {
            var name = "types_" + index;
            parameters.Add(new NpgsqlParameter(name, NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = typeIds });
            builder.Append(" AND e.event_type_id = ANY(@").Append(name).Append(')');
        }

        if (item.PartitionFilter is { } filter)
        {
            var total = "total_" + index;
            var node = "node_" + index;
            parameters.Add(new NpgsqlParameter(total, NpgsqlDbType.Integer) { Value = filter.TotalInstances });
            parameters.Add(new NpgsqlParameter(node, NpgsqlDbType.Integer) { Value = filter.NodeInstance });
            builder.Append(" AND (e.partition_hash % @").Append(total).Append(") = @").Append(node);
        }
    }

    private static void AppendSeq(StringBuilder builder, string column, long? from, long? to)
    {
        if (from.HasValue)
            builder.Append(" AND ").Append(column).Append(" >= @from_seq");
        if (to.HasValue)
            builder.Append(" AND ").Append(column).Append(" <= @to_seq");
    }

    private static string Window(string column, bool filterTenant, long? from, long? to, DateTime? timestamp, string timeColumn)
    {
        var builder = new StringBuilder("WHERE 1=1");
        if (filterTenant)
            builder.Append(" AND e.tenant_key = @tenant_key");
        AppendSeq(builder, column, from, to);
        if (timestamp.HasValue)
            builder.Append(" AND ").Append(timeColumn).Append(" <= @to_ts");
        return builder.ToString();
    }

    private static string Limit(string sql, int? limit, List<NpgsqlParameter> parameters)
    {
        if (!limit.HasValue)
            return sql;
        parameters.Add(new NpgsqlParameter("lim", NpgsqlDbType.Integer) { Value = limit.Value });
        return sql + " LIMIT @lim";
    }
}
