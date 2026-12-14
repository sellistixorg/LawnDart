using System.Globalization;
using System.Text;
using Npgsql;
using NpgsqlTypes;

namespace LawnDart.EventSourcing.Postgres.EventStore;

/// <summary>
/// SQL that finds the positions of events carrying every tag of one query item.
/// Tag reads and the append condition in <c>append_to_stream</c> build the same shape.
/// </summary>
/// <remarks>
/// <para>
/// A tag id belongs to one tenant, and so does an event. A tenant read matches each
/// tag on that tenant's one id. A read across tenants matches each tag on
/// <c>tag_id = ANY(...)</c> of every tenant's id for that text. One position is one
/// event in one tenant, and its tag rows hold that tenant's ids, so a position matches
/// only when that event carries every tag of the item. The statement text
/// does not depend on how many tenants have the tag.
/// </para>
/// <para>
/// One tag reads the tag index directly. Two or more tags below
/// <see cref="CountShapeMinTags"/> join one copy of <c>event_tags</c> per tag on
/// position, so Postgres can merge the ordered index scans. From
/// <see cref="CountShapeMinTags"/> tags up, one pass reads every tag's ids and keeps
/// the positions found once per distinct tag text.
/// </para>
/// </remarks>
internal static class PostgresTagIntersect
{
    /// <summary>
    /// Items with at least this many distinct tags count matches per position instead
    /// of joining one copy of the tag table per tag.
    /// </summary>
    internal const int CountShapeMinTags = 5;

    /// <summary>One tenant's id for a tag text.</summary>
    internal readonly record struct TagIdEntry(int TenantKey, long Id);

    /// <summary>Whether an item with <paramref name="tags"/> distinct tags uses the counting shape.</summary>
    internal static bool UsesCountShape(int tags) => tags >= CountShapeMinTags;

    /// <summary>
    /// Appends the read of one item: <c>SELECT t0.global_position FROM ... WHERE ...</c>,
    /// then <paramref name="filters"/> (conditions on <c>t0</c> starting with <c> AND</c>),
    /// then the GROUP BY of the counting shape.
    /// </summary>
    /// <param name="builder">SQL being built.</param>
    /// <param name="eventTags">Quoted event tag table.</param>
    /// <param name="slots">The ids of each distinct tag text of the item, in the item's order.</param>
    /// <param name="acrossTenants">
    /// Whether the read is across tenants. When false each slot holds the one id of the
    /// read's tenant and the tag is matched on that id. When true the tag is matched on
    /// <c>ANY</c> of the slot's ids.
    /// </param>
    /// <param name="prefix">Parameter name prefix for this item.</param>
    /// <param name="filters">Window, event name, and other filters on <c>t0</c>.</param>
    /// <param name="parameters">Parameters of the statement.</param>
    internal static void AppendItem(
        StringBuilder builder,
        string eventTags,
        IReadOnlyList<IReadOnlyList<TagIdEntry>> slots,
        bool acrossTenants,
        string prefix,
        string filters,
        List<NpgsqlParameter> parameters)
    {
        builder.Append("SELECT t0.global_position FROM ").Append(eventTags).Append(" t0");
        var counting = UsesCountShape(slots.Count);
        if (counting)
        {
            var ids = new List<long>();
            foreach (var slot in slots)
            {
                foreach (var entry in slot)
                    ids.Add(entry.Id);
            }

            var name = prefix + "_ids";
            parameters.Add(new NpgsqlParameter(name, NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = ids.ToArray() });
            builder.Append(" WHERE t0.tag_id = ANY(@").Append(name).Append(')');
        }
        else
        {
            for (var k = 1; k < slots.Count; k++)
            {
                var alias = "t" + k.ToString(CultureInfo.InvariantCulture);
                var name = prefix + "_" + k.ToString(CultureInfo.InvariantCulture);
                builder.Append(" JOIN ").Append(eventTags).Append(' ').Append(alias)
                    .Append(" ON ").Append(alias).Append(".global_position = t0.global_position AND ")
                    .Append(alias).Append(".tag_id");
                AppendMatch(builder, slots[k], acrossTenants, name, parameters);
            }

            builder.Append(" WHERE t0.tag_id");
            AppendMatch(builder, slots[0], acrossTenants, prefix + "_0", parameters);
        }

        builder.Append(filters);
        if (counting)
            builder.Append(" GROUP BY t0.global_position HAVING count(*) = ").Append(slots.Count.ToString(CultureInfo.InvariantCulture));
    }

    private static void AppendMatch(
        StringBuilder builder,
        IReadOnlyList<TagIdEntry> slot,
        bool acrossTenants,
        string name,
        List<NpgsqlParameter> parameters)
    {
        if (acrossTenants)
        {
            var ids = new long[slot.Count];
            for (var i = 0; i < slot.Count; i++)
                ids[i] = slot[i].Id;
            parameters.Add(new NpgsqlParameter(name, NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = ids });
            builder.Append(" = ANY(@").Append(name).Append(')');
        }
        else
        {
            parameters.Add(new NpgsqlParameter(name, NpgsqlDbType.Bigint) { Value = slot[0].Id });
            builder.Append(" = @").Append(name);
        }
    }
}
