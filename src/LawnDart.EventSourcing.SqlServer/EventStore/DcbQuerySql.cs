using System.Data;
using System.Globalization;
using System.Text;
using Microsoft.Data.SqlClient;
using LawnDart.EventStore;

namespace LawnDart.EventSourcing.SqlServer.EventStore;

/// <summary>
/// Builds DCB <see cref="Query"/> SQL. Tag items are driven from the
/// <c>event_tags</c> clustered index (seek + intersection join) by tag id.
/// A tag item filters <c>event_type_id</c> on that row. The events table is
/// joined to return the matching rows, and for a timestamp or partition filter.
/// A tenant read seeks one cached id, or resolves that id in the same command.
/// An across-tenant read seeks each id of the text: it joins <c>tags</c> on the
/// text and the tenant, then seeks <c>event_tags</c> on (<c>tag_id</c>, <c>global_position</c>).
/// <c>events.tags</c> is a read projection and is never filtered. The stream registry is
/// joined with an outer join, because a dynamic consistency boundary event has no stream row.
/// The tenant filter on the event page is a tenant key, resolved by the caller.
/// </summary>
internal static class DcbQuerySql
{
    internal const string EventColumns =
        "s.stream_id, e.version, e.global_position, e.event_type_id, e.payload, e.schema_version, e.codec_id, e.tags, e.metadata, e.recorded_at, e.tenant_key, e.stream_key";

    /// <summary>
    /// One seek per event. A hash of the stream registry would read every stream
    /// before a short page stopped.
    /// </summary>
    /// <remarks>
    /// After the read horizon gave up on an open write, the events read skips the rows that write
    /// holds. The join skips locked stream rows too. A committed event whose stream row is locked by
    /// another writer then comes back with no stream id, and <c>MaterializeAsync</c> reads that id
    /// with a plain query.
    /// </remarks>
    private static string StreamJoin(string qRegistry, bool skipLocked) =>
        $"LEFT LOOP JOIN {qRegistry} s{(skipLocked ? " WITH (READPAST)" : "")} ON s.stream_key = e.stream_key";

    /// <summary>
    /// Rows whose rowversion is still owned by an open transaction, or that
    /// were written after the oldest open rowversion, stay out of the result.
    /// Callers omit this predicate after <c>ReadHorizonGracePeriod</c> elapses.
    /// </summary>
    internal const string StableHorizon = "e.[row_version] < MIN_ACTIVE_ROWVERSION()";

    /// <summary>
    /// Lookup of one event by global position. The seek uses the clustered position key.
    /// </summary>
    /// <remarks>
    /// The lookup names the primary key on position. Without that name, a tenant-scoped
    /// read can look each event up twice: once by tenant, then again by position.
    /// </remarks>
    private static string EventsLookupHint(bool applyStableHorizon)
        => applyStableHorizon ? " WITH (INDEX(1), FORCESEEK)" : " WITH (READPAST, INDEX(1), FORCESEEK)";

    /// <summary>
    /// Seek of one known tag id. A later tag in the same item is a point seek on
    /// (tag id, global position), so a short page stops after the first matches.
    /// A tag and event type read names <see cref="SqlServerEventStore.EventTagsTypeIndexName"/>.
    /// </summary>
    private static string TagSeekHint(bool applyStableHorizon, bool typeIndex)
    {
        var index = typeIndex ? "INDEX(" + SqlServerEventStore.EventTagsTypeIndexName + "), " : "";
        return applyStableHorizon
            ? " WITH (" + index + "FORCESEEK)"
            : " WITH (READPAST, " + index + "FORCESEEK)";
    }

    /// <summary>
    /// Across-tenant seek of the clustered tag key. Naming the key keeps the
    /// ordered scan on (<c>tag_id</c>, <c>global_position</c>).
    /// </summary>
    private static string ClusteredTagHint(bool applyStableHorizon)
        => applyStableHorizon
            ? " WITH (INDEX(1), FORCESEEK)"
            : " WITH (READPAST, INDEX(1), FORCESEEK)";

    internal enum Mode
    {
        Events,
        MaxSequence
    }

    /// <summary>A tag id a tenant read resolved inside the command. The parameter is null when the text has no row.</summary>
    internal readonly record struct ResolvedTag(int TenantKey, string Text, string ParameterName);

    internal readonly record struct Result(
        string Sql,
        List<SqlParameter> Parameters,
        bool ShortCircuited = false,
        List<ResolvedTag>? ResolvedTags = null)
    {
        public static Result Empty { get; } = new("", [], ShortCircuited: true);
    }

    public static Result Build(
        string qTable,
        string qTags,
        string qRegistry,
        string qTagRegistry,
        Query query,
        Func<string, int?> resolveTypeId,
        Func<string, long?> resolveTagId,
        long? fromSequencePosition,
        long? toSequencePosition,
        DateTime? toTimestamp,
        int? limit,
        Mode mode,
        bool applyStableHorizon = true,
        int? tenantKey = null)
    {
        ArgumentNullException.ThrowIfNull(resolveTypeId);
        ArgumentNullException.ThrowIfNull(resolveTagId);

        var parameters = new List<SqlParameter>();
        var resolved = new List<ResolvedTag>();
        var preamble = new StringBuilder();
        if (tenantKey is not null)
            parameters.Add(new SqlParameter("@TenantKey", SqlDbType.Int) { Value = tenantKey.Value });
        AddWindowParameters(parameters, fromSequencePosition, toSequencePosition, toTimestamp);

        var items = query.Items;
        if (items.Count == 0)
        {
            var allSql = BuildEventsScan(qTable, qRegistry, tenantKey is not null, fromSequencePosition, toSequencePosition, toTimestamp, limit, mode, parameters, applyStableHorizon);
            return new Result(allSql, parameters);
        }

        var sources = new List<ItemSource>(items.Count);
        for (var i = 0; i < items.Count; i++)
        {
            var source = BuildItemSource(
                qTable, qTags, qTagRegistry, items[i], i, resolveTypeId, resolveTagId,
                tenantKey, fromSequencePosition, toSequencePosition, toTimestamp, parameters, resolved, preamble,
                applyStableHorizon, limit, mode);
            if (source is { } built)
                sources.Add(built);
        }

        if (sources.Count == 0)
            return Result.Empty;

        string sql;
        if (sources.Count == 1)
        {
            sql = ComposeSingle(sources[0], qTable, qRegistry, tenantKey is not null, limit, mode, parameters, applyStableHorizon);
        }
        else
        {
            sql = ComposeUnion(sources, qTable, qRegistry, tenantKey is not null, limit, mode, parameters, applyStableHorizon);
        }

        if (preamble.Length > 0)
            sql = preamble + sql;

        return new Result(sql, parameters, ResolvedTags: resolved.Count == 0 ? null : resolved);
    }

    private static void AddWindowParameters(
        List<SqlParameter> parameters,
        long? fromSequencePosition,
        long? toSequencePosition,
        DateTime? toTimestamp)
    {
        if (fromSequencePosition.HasValue)
            parameters.Add(new SqlParameter("@FromSequencePosition", fromSequencePosition.Value));
        if (toSequencePosition.HasValue)
            parameters.Add(new SqlParameter("@ToSequencePosition", toSequencePosition.Value));
        if (toTimestamp.HasValue)
            parameters.Add(new SqlParameter("@ToTimestamp", toTimestamp.Value));
    }

    private static string BuildEventsScan(
        string qTable,
        string qRegistry,
        bool filterTenant,
        long? fromSequencePosition,
        long? toSequencePosition,
        DateTime? toTimestamp,
        int? limit,
        Mode mode,
        List<SqlParameter> parameters,
        bool applyStableHorizon)
    {
        var where = BuildEventsWindowWhere("e", filterTenant, fromSequencePosition, toSequencePosition, toTimestamp, applyStableHorizon);
        var readPast = applyStableHorizon ? "" : " WITH (READPAST)";
        if (mode == Mode.MaxSequence)
        {
            return $"""
                SELECT ISNULL(MAX(e.global_position), 0)
                FROM {qTable} e{readPast}
                {where}
                """;
        }

        var sql = $"""
            SELECT {EventColumns}
            FROM {qTable} e{readPast}
            {StreamJoin(qRegistry, !applyStableHorizon)}
            {where}
            ORDER BY e.global_position
            """;
        return AppendFetch(sql, limit, parameters);
    }

    private readonly record struct ItemSource(
        string FromClause,
        string WhereClause,
        string SequenceColumn,
        bool IncludesEvents);

    private static ItemSource? BuildItemSource(
        string qTable,
        string qTags,
        string qTagRegistry,
        QueryItem item,
        int itemIndex,
        Func<string, int?> resolveTypeId,
        Func<string, long?> resolveTagId,
        int? tenantKey,
        long? fromSequencePosition,
        long? toSequencePosition,
        DateTime? toTimestamp,
        List<SqlParameter> parameters,
        List<ResolvedTag> resolved,
        StringBuilder preamble,
        bool applyStableHorizon,
        int? limit,
        Mode mode)
    {
        IReadOnlyList<int>? typeIds = null;
        if (item.Types is { Count: > 0 })
        {
            var ids = new List<int>(item.Types.Count);
            foreach (var token in item.Types)
            {
                var id = resolveTypeId(token);
                if (id.HasValue)
                    ids.Add(id.Value);
            }

            if (ids.Count == 0)
                return null;

            typeIds = ids;
        }

        var filterTenant = tenantKey is not null;
        var hasTags = item.Tags is { Count: > 0 };
        // Event type lives on the tag row. The events table is needed for a
        // timestamp, a partition filter, or an item that has no tags.
        // A tenant key is not a reason to join events: the tag id already names the tenant.
        var needsEvents = item.PartitionFilter != null
            || toTimestamp.HasValue
            || !hasTags;

        var from = new StringBuilder();
        var where = new StringBuilder("WHERE 1=1");
        var readPast = applyStableHorizon ? "" : " WITH (READPAST)";
        var tagHint = TagSeekHint(applyStableHorizon, typeIds is { Count: > 0 });
        string seqColumn;

        if (hasTags && tenantKey is null)
        {
            return BuildAcrossTenantTagSource(
                qTable, qTags, qTagRegistry, item, itemIndex, typeIds,
                fromSequencePosition, toSequencePosition, toTimestamp,
                parameters, preamble, applyStableHorizon, limit, mode);
        }

        if (hasTags)
        {
            var predicates = new string[item.Tags!.Count];
            for (var j = 0; j < item.Tags.Count; j++)
            {
                predicates[j] = TagPredicate(
                    qTagRegistry,
                    $"Tag{itemIndex}_{j}",
                    item.Tags[j].ToString(),
                    resolveTagId,
                    tenantKey,
                    preamble,
                    resolved,
                    parameters);
            }

            from.Append(qTags).Append(" et").Append(itemIndex).Append("_0").Append(tagHint);
            for (var j = 1; j < predicates.Length; j++)
            {
                var alias = $"et{itemIndex}_{j}";
                // Point seek on (tag id, position). A hash of every row for the tag
                // would read the whole tag before the page limit stops it.
                from.Append(" INNER LOOP JOIN ").Append(qTags).Append(' ').Append(alias).Append(tagHint)
                    .Append(" ON ").Append(alias).Append(".tag_id ").Append(predicates[j])
                    .Append(" AND ").Append(alias).Append(".global_position = et").Append(itemIndex)
                    .Append("_0.global_position");
            }

            where.Append(" AND et").Append(itemIndex).Append("_0.tag_id ").Append(predicates[0]);
            AppendSequenceWindow(where, $"et{itemIndex}_0.global_position", fromSequencePosition, toSequencePosition);
            AppendTypeIn(where, $"et{itemIndex}_0.event_type_id", typeIds, itemIndex, parameters);
            seqColumn = $"et{itemIndex}_0.global_position";

            if (needsEvents)
            {
                from.Append(" INNER LOOP JOIN ").Append(qTable).Append(" e").Append(EventsLookupHint(applyStableHorizon))
                    .Append(" ON e.global_position = et")
                    .Append(itemIndex).Append("_0.global_position");
                if (filterTenant)
                    where.Append(" AND e.tenant_key = @TenantKey");
                if (toTimestamp.HasValue)
                    where.Append(" AND e.recorded_at <= @ToTimestamp");
                AppendPartition(where, item, itemIndex, parameters);
                seqColumn = "e.global_position";
            }
        }
        else
        {
            from.Append(qTable).Append(" e").Append(readPast);
            if (filterTenant)
                where.Append(" AND e.tenant_key = @TenantKey");
            AppendSequenceWindow(where, "e.global_position", fromSequencePosition, toSequencePosition);
            if (toTimestamp.HasValue)
                where.Append(" AND e.recorded_at <= @ToTimestamp");

            AppendTypeIn(where, "e.event_type_id", typeIds, itemIndex, parameters);
            AppendPartition(where, item, itemIndex, parameters);
            seqColumn = "e.global_position";
        }

        if (applyStableHorizon && needsEvents)
            where.Append(" AND ").Append(StableHorizon);

        return new ItemSource(from.ToString(), where.ToString(), seqColumn, needsEvents);
    }

    /// <summary>
    /// Rows of one tag id before this count are a short ordered scan. A longer
    /// first id is left to the first tag in the item.
    /// </summary>
    private const int AcrossTenantDriverProbeRows = 512;

    /// <summary>
    /// Across-tenant tag read. Each extra tag is an equality seek on
    /// (<c>tag_id</c>, <c>global_position</c>) for the driving row's tenant.
    /// A page of several tags starts the ordered scan on a short tag when one
    /// of the texts is short, so the page does not read every row of a long tag.
    /// A two-tag page drives from the first text and looks the other id up once
    /// per tenant before the apply. The store puts the shorter text first.
    /// </summary>
    private static ItemSource BuildAcrossTenantTagSource(
        string qTable,
        string qTags,
        string qTagRegistry,
        QueryItem item,
        int itemIndex,
        IReadOnlyList<int>? typeIds,
        long? fromSequencePosition,
        long? toSequencePosition,
        DateTime? toTimestamp,
        List<SqlParameter> parameters,
        StringBuilder preamble,
        bool applyStableHorizon,
        int? limit,
        Mode mode)
    {
        var tags = item.Tags!;
        var textParameters = new string[tags.Count];
        for (var j = 0; j < tags.Count; j++)
        {
            var name = "@Tag" + itemIndex.ToString(CultureInfo.InvariantCulture) + "_" + j.ToString(CultureInfo.InvariantCulture) + "Text";
            textParameters[j] = name;
            parameters.Add(new SqlParameter(name, SqlDbType.NVarChar, 256) { Value = tags[j].ToString() });
        }

        var drivingHint = typeIds is { Count: > 0 }
            ? TagSeekHint(applyStableHorizon, typeIndex: true)
            : ClusteredTagHint(applyStableHorizon);
        var seekHint = ClusteredTagHint(applyStableHorizon);
        var filterEvents = toTimestamp.HasValue || item.PartitionFilter != null;
        var page = limit.HasValue && mode == Mode.Events;
        var alias = "et" + itemIndex.ToString(CultureInfo.InvariantCulture) + "_0";
        var collation = SqlServerEventStore.TagCollation;
        var from = new StringBuilder();
        from.Append('(');

        if (page && tags.Count >= 3)
        {
            var drive = "@TagDrive" + itemIndex.ToString(CultureInfo.InvariantCulture);
            preamble.Append("DECLARE ").Append(drive).AppendLine(" nvarchar(256);");
            preamble.Append("SELECT TOP (1) ").Append(drive).AppendLine(" = v.tag");
            preamble.Append("FROM (VALUES ");
            for (var j = 0; j < textParameters.Length; j++)
            {
                if (j > 0)
                    preamble.Append(", ");
                preamble.Append('(').Append(j.ToString(CultureInfo.InvariantCulture)).Append(", ").Append(textParameters[j]).Append(')');
            }

            preamble.AppendLine(") v(ord, tag)");
            preamble.AppendLine("WHERE NOT EXISTS (");
            preamble.AppendLine("    SELECT 1");
            preamble.AppendLine("    FROM (");
            preamble.AppendLine("        SELECT et.global_position");
            preamble.Append("        FROM ").Append(qTagRegistry).AppendLine(" g");
            preamble.Append("        INNER LOOP JOIN ").Append(qTags).Append(" et").Append(ClusteredTagHint(applyStableHorizon));
            preamble.AppendLine(" ON et.tag_id = g.tag_id");
            preamble.Append("        WHERE g.tag_id = (SELECT MIN(m.tag_id) FROM ").Append(qTagRegistry).AppendLine(" m WHERE m.tag = v.tag)");
            preamble.Append("        ORDER BY et.global_position");
            preamble.Append("        OFFSET ").Append(AcrossTenantDriverProbeRows.ToString(CultureInfo.InvariantCulture));
            preamble.AppendLine(" ROWS FETCH NEXT 1 ROW ONLY");
            preamble.AppendLine("    ) probe");
            preamble.AppendLine(")");
            preamble.AppendLine("ORDER BY v.ord DESC;");
            preamble.Append("IF ").Append(drive).Append(" IS NULL SET ").Append(drive).Append(" = ").Append(textParameters[0]).AppendLine(";");

            from.Append("SELECT TOP (@Limit) d.global_position");
            from.Append(" FROM (SELECT TOP (9223372036854775807) etd.global_position, gd.tenant_key");
            AppendDrivingScan(from, qTable, qTags, qTagRegistry, drivingHint, applyStableHorizon, filterEvents);
            from.Append(" WHERE gd.tag = ").Append(drive).Append(" COLLATE ").Append(collation);
            AppendSequenceWindow(from, "etd.global_position", fromSequencePosition, toSequencePosition);
            AppendTypeIn(from, "etd.event_type_id", typeIds, itemIndex, parameters);
            if (toTimestamp.HasValue)
                from.Append(" AND ed.recorded_at <= @ToTimestamp");
            if (item.PartitionFilter != null)
                AppendPartition(from, item, itemIndex, parameters, "ed");
            from.Append(" ORDER BY etd.global_position) d");
            for (var j = 0; j < textParameters.Length; j++)
            {
                AppendTagEqualityJoin(
                    from, qTags, qTagRegistry,
                    "g" + itemIndex.ToString(CultureInfo.InvariantCulture) + "_" + j.ToString(CultureInfo.InvariantCulture),
                    "x" + itemIndex.ToString(CultureInfo.InvariantCulture) + "_" + j.ToString(CultureInfo.InvariantCulture),
                    textParameters[j], "d.tenant_key", "d.global_position", seekHint);
            }

            from.Append(" ORDER BY d.global_position");
        }
        else if (page && tags.Count == 2)
        {
            var otherAlias = "go" + itemIndex.ToString(CultureInfo.InvariantCulture);
            var extraAlias = "x" + itemIndex.ToString(CultureInfo.InvariantCulture);
            from.Append("SELECT TOP (@Limit) d.global_position");
            from.Append(" FROM ").Append(qTagRegistry).Append(" gd");
            from.Append(" INNER LOOP JOIN ").Append(qTagRegistry).Append(' ').Append(otherAlias);
            from.Append(" ON ").Append(otherAlias).Append(".tag = ").Append(textParameters[1]);
            from.Append(" COLLATE ").Append(collation);
            from.Append(" AND ").Append(otherAlias).Append(".tenant_key = gd.tenant_key");
            from.Append(" CROSS APPLY (SELECT TOP (@Limit) etd.global_position");
            from.Append(" FROM ").Append(qTags).Append(" etd").Append(drivingHint);
            if (filterEvents)
            {
                from.Append(" INNER LOOP JOIN ").Append(qTable).Append(" ed").Append(EventsLookupHint(applyStableHorizon));
                from.Append(" ON ed.global_position = etd.global_position");
            }

            from.Append(" INNER LOOP JOIN ").Append(qTags).Append(' ').Append(extraAlias).Append(seekHint);
            from.Append(" ON ").Append(extraAlias).Append(".tag_id = ").Append(otherAlias).Append(".tag_id");
            from.Append(" AND ").Append(extraAlias).Append(".global_position = etd.global_position");
            from.Append(" WHERE etd.tag_id = gd.tag_id");
            AppendSequenceWindow(from, "etd.global_position", fromSequencePosition, toSequencePosition);
            AppendTypeIn(from, "etd.event_type_id", typeIds, itemIndex, parameters);
            if (toTimestamp.HasValue)
                from.Append(" AND ed.recorded_at <= @ToTimestamp");
            if (item.PartitionFilter != null)
                AppendPartition(from, item, itemIndex, parameters, "ed");
            from.Append(" ORDER BY etd.global_position) d");
            from.Append(" WHERE gd.tag = ").Append(textParameters[0]).Append(" COLLATE ").Append(collation);
            from.Append(" ORDER BY d.global_position");
        }
        else if (page)
        {
            from.Append("SELECT TOP (@Limit) d.global_position");
            from.Append(" FROM ").Append(qTagRegistry).Append(" gd");
            from.Append(" CROSS APPLY (SELECT TOP (@Limit) etd.global_position");
            from.Append(" FROM ").Append(qTags).Append(" etd").Append(drivingHint);
            if (filterEvents)
            {
                from.Append(" INNER LOOP JOIN ").Append(qTable).Append(" ed").Append(EventsLookupHint(applyStableHorizon));
                from.Append(" ON ed.global_position = etd.global_position");
            }
            for (var j = 1; j < textParameters.Length; j++)
            {
                AppendTagEqualityJoin(
                    from, qTags, qTagRegistry,
                    "g" + itemIndex.ToString(CultureInfo.InvariantCulture) + "_" + j.ToString(CultureInfo.InvariantCulture),
                    "x" + itemIndex.ToString(CultureInfo.InvariantCulture) + "_" + j.ToString(CultureInfo.InvariantCulture),
                    textParameters[j], "gd.tenant_key", "etd.global_position", seekHint);
            }

            from.Append(" WHERE etd.tag_id = gd.tag_id");
            AppendSequenceWindow(from, "etd.global_position", fromSequencePosition, toSequencePosition);
            AppendTypeIn(from, "etd.event_type_id", typeIds, itemIndex, parameters);
            if (toTimestamp.HasValue)
                from.Append(" AND ed.recorded_at <= @ToTimestamp");
            if (item.PartitionFilter != null)
                AppendPartition(from, item, itemIndex, parameters, "ed");
            from.Append(" ORDER BY etd.global_position) d");
            from.Append(" WHERE gd.tag = ").Append(textParameters[0]).Append(" COLLATE ").Append(collation);
            from.Append(" ORDER BY d.global_position");
        }
        else
        {
            from.Append("SELECT etd.global_position");
            AppendDrivingScan(from, qTable, qTags, qTagRegistry, drivingHint, applyStableHorizon, filterEvents);
            for (var j = 1; j < textParameters.Length; j++)
            {
                AppendTagEqualityJoin(
                    from, qTags, qTagRegistry,
                    "g" + itemIndex.ToString(CultureInfo.InvariantCulture) + "_" + j.ToString(CultureInfo.InvariantCulture),
                    "x" + itemIndex.ToString(CultureInfo.InvariantCulture) + "_" + j.ToString(CultureInfo.InvariantCulture),
                    textParameters[j], "gd.tenant_key", "etd.global_position", seekHint);
            }

            from.Append(" WHERE gd.tag = ").Append(textParameters[0]).Append(" COLLATE ").Append(collation);
            AppendSequenceWindow(from, "etd.global_position", fromSequencePosition, toSequencePosition);
            AppendTypeIn(from, "etd.event_type_id", typeIds, itemIndex, parameters);
            if (toTimestamp.HasValue)
                from.Append(" AND ed.recorded_at <= @ToTimestamp");
            if (item.PartitionFilter != null)
                AppendPartition(from, item, itemIndex, parameters, "ed");
        }

        from.Append(") ").Append(alias);
        return new ItemSource(from.ToString(), "WHERE 1=1", alias + ".global_position", false);
    }


    private static void AppendDrivingScan(
        StringBuilder sql,
        string qTable,
        string qTags,
        string qTagRegistry,
        string drivingHint,
        bool applyStableHorizon,
        bool filterEvents)
    {
        sql.Append(" FROM ").Append(qTagRegistry).Append(" gd");
        sql.Append(" INNER LOOP JOIN ").Append(qTags).Append(" etd").Append(drivingHint);
        sql.Append(" ON etd.tag_id = gd.tag_id");
        if (!filterEvents)
            return;

        sql.Append(" INNER LOOP JOIN ").Append(qTable).Append(" ed").Append(EventsLookupHint(applyStableHorizon));
        sql.Append(" ON ed.global_position = etd.global_position");
    }

    private static void AppendTagEqualityJoin(
        StringBuilder sql,
        string qTags,
        string qTagRegistry,
        string tagAlias,
        string eventAlias,
        string textParameter,
        string tenantColumn,
        string positionColumn,
        string hint)
    {
        sql.Append(" INNER LOOP JOIN ").Append(qTagRegistry).Append(' ').Append(tagAlias);
        sql.Append(" ON ").Append(tagAlias).Append(".tag = ").Append(textParameter);
        sql.Append(" COLLATE ").Append(SqlServerEventStore.TagCollation);
        sql.Append(" AND ").Append(tagAlias).Append(".tenant_key = ").Append(tenantColumn);
        sql.Append(" INNER LOOP JOIN ").Append(qTags).Append(' ').Append(eventAlias).Append(hint);
        sql.Append(" ON ").Append(eventAlias).Append(".tag_id = ").Append(tagAlias).Append(".tag_id");
        sql.Append(" AND ").Append(eventAlias).Append(".global_position = ").Append(positionColumn);
    }

    /// <summary>
    /// Right-hand side of a tag id predicate. A tenant hit is <c>= @id</c>.
    /// A tenant miss assigns that parameter from <c>tags</c> in this command.
    /// </summary>
    private static string TagPredicate(
        string qTagRegistry,
        string paramBase,
        string tagText,
        Func<string, long?> resolveTagId,
        int? tenantKey,
        StringBuilder preamble,
        List<ResolvedTag> resolved,
        List<SqlParameter> parameters)
    {
        var textName = "@" + paramBase + "Text";
        var idName = "@" + paramBase;
        if (resolveTagId(tagText) is long id)
        {
            parameters.Add(new SqlParameter(idName, SqlDbType.BigInt) { Value = id });
            return "= " + idName;
        }

        parameters.Add(new SqlParameter(textName, SqlDbType.NVarChar, 256) { Value = tagText });
        parameters.Add(new SqlParameter(idName, SqlDbType.BigInt) { Direction = ParameterDirection.Output });
        preamble.Append("SET ").Append(idName).Append(" = (SELECT tag_id FROM ").Append(qTagRegistry)
            .Append(" WHERE tenant_key = @TenantKey AND tag = ").Append(textName)
            .Append(" COLLATE ").Append(SqlServerEventStore.TagCollation).AppendLine(");");
        resolved.Add(new ResolvedTag(tenantKey ?? throw new InvalidOperationException("A tenant tag read has no tenant key."), tagText, idName));
        return "= " + idName;
    }

    private static string ComposeSingle(
        ItemSource source,
        string qTable,
        string qRegistry,
        bool filterTenant,
        int? limit,
        Mode mode,
        List<SqlParameter> parameters,
        bool applyStableHorizon)
    {
        var horizonAnd = applyStableHorizon ? "AND " + StableHorizon : "";
        var tenantAnd = filterTenant && !source.IncludesEvents ? "AND e.tenant_key = @TenantKey" : "";
        var lookup = EventsLookupHint(applyStableHorizon);
        if (mode == Mode.MaxSequence)
        {
            if (!source.IncludesEvents)
            {
                return $"""
                    SELECT ISNULL(MAX({source.SequenceColumn}), 0)
                    FROM {source.FromClause}
                    {source.WhereClause}
                      AND EXISTS (
                        SELECT 1
                        FROM {qTable} e{lookup}
                        WHERE e.global_position = {source.SequenceColumn}
                          {horizonAnd}
                          {tenantAnd}
                      )
                    """;
            }

            return $"""
                SELECT ISNULL(MAX({source.SequenceColumn}), 0)
                FROM {source.FromClause}
                {source.WhereClause}
                """;
        }

        string sql;
        if (source.IncludesEvents)
        {
            sql = $"""
                SELECT {EventColumns}
                FROM {source.FromClause}
                {StreamJoin(qRegistry, !applyStableHorizon)}
                {source.WhereClause}
                ORDER BY {source.SequenceColumn}
                """;
        }
        else
        {
            sql = $"""
                SELECT {EventColumns}
                FROM {source.FromClause}
                INNER LOOP JOIN {qTable} e{lookup} ON e.global_position = {source.SequenceColumn}
                {StreamJoin(qRegistry, !applyStableHorizon)}
                {source.WhereClause}
                  {horizonAnd}
                  {tenantAnd}
                ORDER BY {source.SequenceColumn}
                """;
        }

        return AppendFetch(sql, limit, parameters);
    }

    private static string ComposeUnion(
        List<ItemSource> sources,
        string qTable,
        string qRegistry,
        bool filterTenant,
        int? limit,
        Mode mode,
        List<SqlParameter> parameters,
        bool applyStableHorizon)
    {
        var horizonAnd = applyStableHorizon ? "AND " + StableHorizon : "";
        var tenantAnd = filterTenant ? "AND e.tenant_key = @TenantKey" : "";
        var lookup = EventsLookupHint(applyStableHorizon);
        var union = new StringBuilder();
        for (var i = 0; i < sources.Count; i++)
        {
            if (i > 0)
                union.AppendLine().AppendLine("UNION");
            union.Append("SELECT ").Append(sources[i].SequenceColumn).Append(" AS SequencePosition")
                .AppendLine()
                .Append("FROM ").Append(sources[i].FromClause).AppendLine()
                .Append(sources[i].WhereClause);
        }

        if (mode == Mode.MaxSequence)
        {
            return $"""
                SELECT ISNULL(MAX(e.global_position), 0)
                FROM (
                {union}
                ) m
                INNER LOOP JOIN {qTable} e{lookup} ON e.global_position = m.SequencePosition
                WHERE 1 = 1
                  {horizonAnd}
                  {tenantAnd}
                """;
        }

        var sql = $"""
            SELECT {EventColumns}
            FROM (
            {union}
            ) m
            INNER LOOP JOIN {qTable} e{lookup} ON e.global_position = m.SequencePosition
            {StreamJoin(qRegistry, !applyStableHorizon)}
            WHERE 1 = 1
              {horizonAnd}
              {tenantAnd}
            ORDER BY e.global_position
            """;
        return AppendFetch(sql, limit, parameters);
    }

    private static void AppendSequenceWindow(
        StringBuilder where,
        string column,
        long? fromSequencePosition,
        long? toSequencePosition)
    {
        if (fromSequencePosition.HasValue)
            where.Append(" AND ").Append(column).Append(" >= @FromSequencePosition");
        if (toSequencePosition.HasValue)
            where.Append(" AND ").Append(column).Append(" <= @ToSequencePosition");
    }

    private static string BuildEventsWindowWhere(
        string alias,
        bool filterTenant,
        long? fromSequencePosition,
        long? toSequencePosition,
        DateTime? toTimestamp,
        bool applyStableHorizon)
    {
        var where = new StringBuilder("WHERE 1=1");
        if (filterTenant)
            where.Append(" AND ").Append(alias).Append(".tenant_key = @TenantKey");
        AppendSequenceWindow(where, $"{alias}.global_position", fromSequencePosition, toSequencePosition);
        if (toTimestamp.HasValue)
            where.Append(" AND ").Append(alias).Append(".recorded_at <= @ToTimestamp");
        if (applyStableHorizon)
            where.Append(" AND ").Append(alias).Append(".[row_version] < MIN_ACTIVE_ROWVERSION()");
        return where.ToString();
    }

    private static void AppendTypeIn(
        StringBuilder where,
        string column,
        IReadOnlyList<int>? typeIds,
        int itemIndex,
        List<SqlParameter> parameters)
    {
        if (typeIds is not { Count: > 0 })
            return;

        var names = new string[typeIds.Count];
        for (var j = 0; j < typeIds.Count; j++)
        {
            var paramName = $"@Type{itemIndex}_{j}";
            names[j] = paramName;
            parameters.Add(new SqlParameter(paramName, typeIds[j]));
        }

        where.Append(" AND ").Append(column).Append(" IN (").Append(string.Join(", ", names)).Append(')');
    }

    private static void AppendPartition(
        StringBuilder where,
        QueryItem item,
        int itemIndex,
        List<SqlParameter> parameters,
        string eventAlias = "e")
    {
        if (item.PartitionFilter is not { } pf)
            return;

        where.Append(" AND (").Append(eventAlias).Append(".partition_hash % @TotalInstances").Append(itemIndex)
            .Append(") = @NodeInstance").Append(itemIndex);
        parameters.Add(new SqlParameter($"@TotalInstances{itemIndex}", pf.TotalInstances));
        parameters.Add(new SqlParameter($"@NodeInstance{itemIndex}", pf.NodeInstance));
    }

    private static string AppendFetch(string sql, int? limit, List<SqlParameter> parameters)
    {
        if (!limit.HasValue)
            return sql;

        if (!parameters.Exists(p => p.ParameterName == "@Limit"))
            parameters.Add(new SqlParameter("@Limit", limit.Value));
        return sql + " OFFSET 0 ROWS FETCH NEXT @Limit ROWS ONLY";
    }
}
