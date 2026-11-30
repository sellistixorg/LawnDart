namespace LawnDart.EventSourcing.Postgres.EventStore;

/// <summary>
/// One function call appends a batch. The version check runs before any
/// sequence value is taken, so a losing writer does not burn positions.
/// </summary>
internal static class PostgresAppendSql
{
    /// <summary>Prefix of the version marker written into <c>append_to_stream</c>.</summary>
    internal const string BodyMarkerPrefix = "LawnDart:append_to_stream:";

    /// <summary>Marker version written into <c>append_to_stream</c>. A later number is a different body.</summary>
    internal const int BodyMarkerVersion = 7;

    /// <summary>Text written into <c>append_to_stream</c> so a later read can tell this body from an older one.</summary>
    internal const string BodyMarker = BodyMarkerPrefix + "7";

    internal static string ExpectedProsrc(PostgresNames names, PostgresEventStoreOptions options)
        => PostgresSchemaProbe.DollarBody(CreateFunction(names, options), "$fn$");

    /// <summary>
    /// <c>CREATE FUNCTION</c> text for <c>append_to_stream</c>: 40 arguments, one result
    /// row per event with <c>global_position</c>, <c>version</c>,
    /// <c>assigned_tenant_key</c>, and <c>assigned_tag_ids</c>. The tag ids are set on the
    /// first row only, one per entry of <c>p_tag_values</c>, in the same order.
    /// </summary>
    internal static string CreateFunction(PostgresNames names, PostgresEventStoreOptions options)
    {
        _ = options;
        var eventTagsText = names.EventTags.Replace("'", "''", StringComparison.Ordinal);
        var countShapeMinTags = PostgresTagIntersect.CountShapeMinTags.ToString(System.Globalization.CultureInfo.InvariantCulture);
        return $"""
            CREATE OR REPLACE FUNCTION {names.Append}(
                p_stream_id text,
                p_tenant_id text,
                p_tenant_key int,
                p_expected bigint,
                p_is_dcb boolean,
                p_aggregate_type text,
                p_aggregate_id uuid,
                p_event_ids uuid[],
                p_type_ids int[],
                p_schema_versions int[],
                p_codec_ids smallint[],
                p_data jsonb[],
                p_bdata bytea[],
                p_metadata jsonb[],
                p_tag_ords int[],
                p_tag_values text[],
                p_tag_ids bigint[],
                p_stream_tags text[],
                p_stream_tag_ids bigint[],
                p_partition_hash int,
                p_recorded_at timestamptz,
                p_notify boolean,
                p_notify_channel text,
                p_lock_tags text[],
                p_lock_modes text[],
                p_lock_store text,
                p_store_lock_key text,
                p_check_condition boolean,
                p_condition_all boolean,
                p_condition_tenant text,
                p_condition_after bigint,
                p_item_count int,
                p_type_items int[],
                p_type_ids_cond int[],
                p_tag_items int[],
                p_tag_values_cond text[],
                p_tag_ids_cond bigint[],
                p_items_with_types int[],
                p_items_with_tags int[],
                p_partition_limit bigint
            ) RETURNS TABLE (global_position bigint, version bigint, assigned_tenant_key int, assigned_tag_ids bigint[])
            LANGUAGE plpgsql
            SET search_path = pg_catalog
            AS $fn$
            DECLARE
                v_current bigint;
                v_count bigint;
                v_actual bigint;
                v_start bigint;
                v_n int;
                v_positions bigint[];
                v_i int;
                v_baseline bigint;
                v_types int[];
                v_tags text[];
                v_given bigint[];
                v_slot bigint[];
                v_one bigint;
                v_ids bigint[];
                v_k int;
                v_skip boolean;
                v_hit boolean;
                v_joins text;
                v_first text;
                v_stream_tag_ids bigint[];
                v_missing text[];
                v_tag text;
                v_tid bigint;
                v_ti int;
                v_tj int;
                v_tag_ids bigint[];
                v_tenant_key int;
                v_stream_key bigint;
                v_condition_key int;
            BEGIN
                -- {BodyMarker}
                -- Assign a transaction id before any position is taken.
                -- A reader that sees a later position can then prove which
                -- writers might still fill a hole: they already had an id.
                PERFORM pg_current_xact_id();

                -- Store key first, then tags in the order the caller sorted.
                -- Every append uses that same order, so opposite tag lists cannot deadlock.
                -- A dynamic consistency boundary append holds exclusive locks on its
                -- condition tags and shared locks on the tags it writes, plus the store key.
                IF p_lock_store = 'exclusive' THEN
                    PERFORM pg_advisory_xact_lock(hashtextextended(p_store_lock_key, 0));
                ELSE
                    PERFORM pg_advisory_xact_lock_shared(hashtextextended(p_store_lock_key, 0));
                END IF;

                IF p_lock_tags IS NOT NULL THEN
                    FOR v_i IN 1 .. coalesce(array_length(p_lock_tags, 1), 0) LOOP
                        IF p_lock_modes[v_i] = 'exclusive' THEN
                            PERFORM pg_advisory_xact_lock(hashtextextended(p_store_lock_key || chr(31) || p_lock_tags[v_i], 0));
                        ELSE
                            PERFORM pg_advisory_xact_lock_shared(hashtextextended(p_store_lock_key || chr(31) || p_lock_tags[v_i], 0));
                        END IF;
                    END LOOP;
                END IF;

                -- Resolve the tenant key after the locks, so a tenant another
                -- writer just committed is visible. The reserved key 0 is
                -- inserted at schema setup and is never drawn from the identity.
                -- A key passed by the caller is used only when its row exists
                -- and holds the same tenant text. Otherwise the tenant is looked
                -- up, and inserted when missing.
                IF p_tenant_key IS NOT NULL THEN
                    SELECT t.tenant_key INTO v_tenant_key
                    FROM {names.Tenants} AS t
                    WHERE t.tenant_key = p_tenant_key AND t.tenant_id = p_tenant_id;
                END IF;
                IF v_tenant_key IS NULL THEN
                    SELECT t.tenant_key INTO v_tenant_key
                    FROM {names.Tenants} AS t
                    WHERE t.tenant_id = p_tenant_id;
                    IF NOT FOUND THEN
                        INSERT INTO {names.Tenants} (tenant_id)
                        VALUES (p_tenant_id)
                        ON CONFLICT (tenant_id) DO NOTHING;
                        SELECT t.tenant_key INTO v_tenant_key
                        FROM {names.Tenants} AS t
                        WHERE t.tenant_id = p_tenant_id;
                    END IF;
                END IF;

                IF p_condition_tenant IS NOT NULL THEN
                    IF p_condition_tenant = p_tenant_id THEN
                        v_condition_key := v_tenant_key;
                    ELSE
                        SELECT t.tenant_key INTO v_condition_key
                        FROM {names.Tenants} AS t
                        WHERE t.tenant_id = p_condition_tenant;
                    END IF;
                END IF;

                -- The condition runs in its own statement, so it sees every
                -- writer that committed before these locks were acquired.
                -- A tag item starts from the tag index and reads the event name
                -- stored beside each tag, so it never scans events. A name-only
                -- item uses the name and position index. Positions start at 1,
                -- so a missing After is the same as After 0.
                -- A condition tenant that has no key yet has no events, so the
                -- check passes.
                IF p_check_condition THEN
                    IF p_condition_all THEN
                        IF p_condition_tenant IS NOT NULL THEN
                            IF v_condition_key IS NOT NULL AND EXISTS (
                                SELECT 1 FROM {names.Events} e
                                WHERE e.tenant_key = v_condition_key
                                  AND e.global_position > coalesce(p_condition_after, 0)
                            ) THEN
                                RAISE EXCEPTION 'condition' USING ERRCODE = 'P0001', HINT = 'concurrency', DETAIL = coalesce(p_condition_after::text, '');
                            END IF;
                        ELSE
                            IF EXISTS (
                                SELECT 1 FROM {names.Events} e
                                WHERE e.global_position > coalesce(p_condition_after, 0)
                            ) THEN
                                RAISE EXCEPTION 'condition' USING ERRCODE = 'P0001', HINT = 'concurrency', DETAIL = coalesce(p_condition_after::text, '');
                            END IF;
                        END IF;
                    ELSIF coalesce(p_item_count, 0) > 0 THEN
                        FOR v_i IN 1 .. p_item_count LOOP
                            IF v_i = ANY(coalesce(p_items_with_types, ARRAY[]::int[])) THEN
                                v_types := ARRAY(
                                    SELECT t.id FROM unnest(p_type_items, p_type_ids_cond) AS t(item, id) WHERE t.item = v_i);
                            ELSE
                                v_types := NULL;
                            END IF;

                            IF v_i = ANY(coalesce(p_items_with_tags, ARRAY[]::int[])) THEN
                                v_tags := ARRAY(
                                    SELECT tg.tag FROM unnest(p_tag_items, p_tag_values_cond) WITH ORDINALITY AS tg(item, tag, n)
                                    WHERE tg.item = v_i ORDER BY tg.n);
                                v_given := ARRAY(
                                    SELECT tg.id FROM unnest(p_tag_items, p_tag_ids_cond) WITH ORDINALITY AS tg(item, id, n)
                                    WHERE tg.item = v_i ORDER BY tg.n);
                                -- Each distinct tag is one slot. A tenant condition has one id
                                -- per slot; a condition across tenants has every id the tag
                                -- text has. Ids are read after the locks, so a tag that another
                                -- writer committed before them is found even when the caller
                                -- did not know its id. A passed id counts only when its row
                                -- holds the same text and tenant. A tag with no id has no
                                -- events, so the item cannot match.
                                v_skip := false;
                                v_ids := ARRAY[]::bigint[];
                                v_joins := '';
                                v_first := '';
                                FOR v_k IN 1 .. coalesce(array_length(v_tags, 1), 0) LOOP
                                    IF v_condition_key IS NOT NULL THEN
                                        v_one := coalesce(
                                            (SELECT g.tag_id FROM {names.TagRegistry} AS g
                                             WHERE g.tag_id = v_given[v_k] AND g.tenant_key = v_condition_key AND g.tag = v_tags[v_k]),
                                            (SELECT g.tag_id FROM {names.TagRegistry} AS g
                                             WHERE g.tenant_key = v_condition_key AND g.tag = v_tags[v_k]));
                                        v_slot := CASE WHEN v_one IS NULL THEN ARRAY[]::bigint[] ELSE ARRAY[v_one] END;
                                    ELSIF p_condition_tenant IS NULL THEN
                                        v_slot := ARRAY(
                                            SELECT g.tag_id FROM {names.TagRegistry} AS g
                                            WHERE g.tag = v_tags[v_k] ORDER BY g.tag_id);
                                    ELSE
                                        v_slot := ARRAY[]::bigint[];
                                    END IF;
                                    IF cardinality(v_slot) = 0 THEN
                                        v_skip := true;
                                        EXIT;
                                    END IF;
                                    v_ids := v_ids || v_slot;
                                    IF v_k = 1 THEN
                                        v_first := CASE WHEN cardinality(v_slot) = 1 THEN ' = ' || v_slot[1] ELSE ' = ANY(''' || v_slot::text || '''::bigint[])' END;
                                    ELSE
                                        v_joins := v_joins || ' JOIN {eventTagsText} t' || (v_k - 1) || ' ON t' || (v_k - 1)
                                            || '.global_position = t0.global_position AND t' || (v_k - 1) || '.tag_id'
                                            || CASE WHEN cardinality(v_slot) = 1 THEN ' = ' || v_slot[1] ELSE ' = ANY(''' || v_slot::text || '''::bigint[])' END;
                                    END IF;
                                END LOOP;

                                IF NOT v_skip AND cardinality(v_ids) > 0 THEN
                                    -- The same shapes as a tag read (PostgresTagIntersect). One
                                    -- slot reads the tag index. A few slots join one copy of the
                                    -- tag table per slot on position. Many slots count matches.
                                    -- Each check stops at the first match.
                                    v_k := array_length(v_tags, 1);
                                    IF v_k = 1 THEN
                                        v_hit := EXISTS (
                                            SELECT 1 FROM {names.EventTags} t0
                                            WHERE t0.tag_id = ANY(v_ids)
                                              AND t0.global_position > coalesce(p_condition_after, 0)
                                              AND (v_types IS NULL OR t0.event_type_id = ANY(v_types)));
                                    ELSIF v_k >= {countShapeMinTags} THEN
                                        v_hit := EXISTS (
                                            SELECT 1 FROM {names.EventTags} t0
                                            WHERE t0.tag_id = ANY(v_ids)
                                              AND t0.global_position > coalesce(p_condition_after, 0)
                                              AND (v_types IS NULL OR t0.event_type_id = ANY(v_types))
                                            GROUP BY t0.global_position HAVING count(*) = v_k);
                                    ELSE
                                        EXECUTE 'SELECT EXISTS (SELECT 1 FROM {eventTagsText} t0' || v_joins
                                            || ' WHERE t0.tag_id' || v_first || ' AND t0.global_position > $1'
                                            || CASE WHEN v_types IS NULL THEN '' ELSE ' AND t0.event_type_id = ANY($2)' END || ')'
                                            INTO v_hit
                                            USING coalesce(p_condition_after, 0), v_types;
                                    END IF;
                                    IF v_hit THEN
                                        RAISE EXCEPTION 'condition' USING ERRCODE = 'P0001', HINT = 'concurrency', DETAIL = coalesce(p_condition_after::text, '');
                                    END IF;
                                END IF;
                            ELSIF v_types IS NOT NULL THEN
                                IF EXISTS (
                                    SELECT 1 FROM {names.Events} e
                                    WHERE e.event_type_id = ANY(v_types)
                                      AND e.global_position > coalesce(p_condition_after, 0)
                                      AND (v_condition_key IS NULL AND p_condition_tenant IS NULL OR e.tenant_key = v_condition_key)
                                ) THEN
                                    RAISE EXCEPTION 'condition' USING ERRCODE = 'P0001', HINT = 'concurrency', DETAIL = coalesce(p_condition_after::text, '');
                                END IF;
                            ELSIF p_condition_tenant IS NOT NULL THEN
                                IF v_condition_key IS NOT NULL AND EXISTS (
                                    SELECT 1 FROM {names.Events} e
                                    WHERE e.tenant_key = v_condition_key
                                      AND e.global_position > coalesce(p_condition_after, 0)
                                ) THEN
                                    RAISE EXCEPTION 'condition' USING ERRCODE = 'P0001', HINT = 'concurrency', DETAIL = coalesce(p_condition_after::text, '');
                                END IF;
                            ELSE
                                IF EXISTS (
                                    SELECT 1 FROM {names.Events} e
                                    WHERE e.global_position > coalesce(p_condition_after, 0)
                                ) THEN
                                    RAISE EXCEPTION 'condition' USING ERRCODE = 'P0001', HINT = 'concurrency', DETAIL = coalesce(p_condition_after::text, '');
                                END IF;
                            END IF;
                        END LOOP;
                    END IF;
                END IF;

                -- A dynamic consistency boundary append writes stream key 0 and
                -- never touches the streams table, so concurrent appends do
                -- not queue on one row. Each event's version is its global position.
                IF NOT p_is_dcb THEN
                    -- Baseline is the caller's expected version, or the version
                    -- visible before this write. An existing row is locked with
                    -- FOR UPDATE. A second writer that saw the same baseline
                    -- waits on the row, then fails here, before any sequence
                    -- number is taken. The insert runs only when the stream is
                    -- new, so an identity value is drawn once. The streams row
                    -- is written once, at the end of the append.
                    IF p_expected IS NULL THEN
                        SELECT s.stream_key, s.current_version, s.event_count
                        INTO v_stream_key, v_baseline, v_count
                        FROM {names.Streams} AS s
                        WHERE s.tenant_key = v_tenant_key AND s.stream_id = p_stream_id;
                        IF NOT FOUND THEN
                            v_baseline := -1;
                            v_stream_key := NULL;
                            v_count := 0;
                        END IF;
                    ELSE
                        v_baseline := p_expected;
                        SELECT s.stream_key, s.event_count
                        INTO v_stream_key, v_count
                        FROM {names.Streams} AS s
                        WHERE s.tenant_key = v_tenant_key AND s.stream_id = p_stream_id;
                        IF NOT FOUND THEN
                            v_stream_key := NULL;
                            v_count := 0;
                        END IF;
                    END IF;

                    IF v_stream_key IS NOT NULL THEN
                        SELECT s.stream_key, s.current_version, s.event_count
                        INTO v_stream_key, v_current, v_count
                        FROM {names.Streams} AS s
                        WHERE s.stream_key = v_stream_key
                        FOR UPDATE;
                        IF NOT FOUND OR v_current <> v_baseline THEN
                            v_actual := CASE WHEN NOT FOUND THEN -1 ELSE v_current END;
                            RAISE EXCEPTION 'concurrency'
                                USING ERRCODE = 'P0001', HINT = 'concurrency',
                                      DETAIL = v_baseline::text || ':' || v_actual::text;
                        END IF;
                    ELSE
                        INSERT INTO {names.Streams} AS s (
                            tenant_key, stream_id, aggregate_type, aggregate_id,
                            current_version, last_global_position, created_at, last_event_at,
                            event_count, status)
                        VALUES (
                            v_tenant_key, p_stream_id, p_aggregate_type, p_aggregate_id,
                            -1, 0, p_recorded_at, p_recorded_at,
                            0, 'Active')
                        ON CONFLICT (tenant_key, stream_id) DO NOTHING
                        RETURNING s.stream_key, s.current_version, s.event_count
                        INTO v_stream_key, v_current, v_count;
                        IF NOT FOUND THEN
                            SELECT s.stream_key, s.current_version, s.event_count
                            INTO v_stream_key, v_current, v_count
                            FROM {names.Streams} AS s
                            WHERE s.tenant_key = v_tenant_key AND s.stream_id = p_stream_id
                            FOR UPDATE;
                            IF NOT FOUND OR v_current <> v_baseline THEN
                                v_actual := CASE WHEN NOT FOUND THEN -1 ELSE v_current END;
                                RAISE EXCEPTION 'concurrency'
                                    USING ERRCODE = 'P0001', HINT = 'concurrency',
                                          DETAIL = v_baseline::text || ':' || v_actual::text;
                            END IF;
                        END IF;
                    END IF;

                    IF v_count = 0 AND p_expected IS NOT NULL AND p_expected <> -1 THEN
                        RAISE EXCEPTION 'concurrency'
                            USING ERRCODE = 'P0001', HINT = 'concurrency',
                                  DETAIL = p_expected::text || ':-1';
                    END IF;
                ELSE
                    v_stream_key := {PostgresSchema.DcbStreamKey.ToString(System.Globalization.CultureInfo.InvariantCulture)};
                END IF;

                v_n := coalesce(array_length(p_event_ids, 1), 0);
                IF v_n < 1 THEN
                    RAISE EXCEPTION 'empty append' USING ERRCODE = 'P0001', HINT = 'empty';
                END IF;

                IF p_is_dcb THEN
                    v_start := 0;
                ELSIF v_current < 0 THEN
                    v_start := 1;
                ELSE
                    v_start := v_current + 1;
                END IF;

                -- nextval in a loop so position order matches event order.
                -- A set-based SELECT nextval() does not promise that order.
                v_positions := ARRAY[]::bigint[];
                FOR v_i IN 1 .. v_n LOOP
                    v_positions := v_positions || nextval('{names.Sequence}'::regclass);
                END LOOP;

                -- Every position needs a range table. The store passes the first
                -- position it has not seen a range for. Past it, this append makes
                -- sure its ranges exist before it writes. That is rare: the store
                -- creates ranges ahead of time outside appends.
                IF p_partition_limit IS NOT NULL AND v_positions[v_n] >= p_partition_limit THEN
                    PERFORM {names.EnsurePartitions}(v_positions[v_n], 0);
                END IF;

                -- No event id is unique, so these inserts cannot fail on a key.
                -- The streams row above is the version check for a stream.
                INSERT INTO {names.Events} (
                    global_position, stream_key, version, recorded_at, event_type_id, schema_version,
                    partition_hash, codec_id, event_id, tenant_key,
                    data, bdata, metadata, tags)
                SELECT
                    v_positions[u.ord],
                    v_stream_key,
                    CASE WHEN p_is_dcb THEN v_positions[u.ord] ELSE v_start + u.ord - 1 END,
                    p_recorded_at,
                    u.type_id,
                    u.schema_version,
                    p_partition_hash,
                    u.codec_id,
                    u.event_id,
                    v_tenant_key,
                    u.data,
                    u.bdata,
                    u.metadata,
                    (
                        SELECT CASE WHEN count(*) = 0 THEN NULL ELSE array_agg(tv.tag) END
                        FROM unnest(p_tag_ords, p_tag_values) AS tv(ord, tag)
                        WHERE tv.ord = u.ord
                    )
                FROM unnest(
                    p_event_ids, p_type_ids, p_schema_versions, p_codec_ids, p_data, p_bdata, p_metadata
                ) WITH ORDINALITY AS u(event_id, type_id, schema_version, codec_id, data, bdata, metadata, ord);

                -- Tag ids for every tag this append writes, in this tenant, one per entry of
                -- p_tag_values and of p_stream_tags. Each tag is one index lookup. A passed id
                -- counts only when its row holds the same text and tenant; any other tag is
                -- looked up by text. A tag repeated in the arrays reuses the first lookup.
                -- Tags still missing are inserted in text order, so two writers adding the
                -- same new tags cannot deadlock, then read again, so a tag another writer
                -- added meanwhile keeps that writer's id. A known tag draws no identity value.
                v_tag_ids := ARRAY[]::bigint[];
                v_stream_tag_ids := ARRAY[]::bigint[];
                v_missing := ARRAY[]::text[];
                FOR v_ti IN 1 .. coalesce(array_length(p_tag_values, 1), 0) LOOP
                    v_tag := p_tag_values[v_ti];
                    v_tid := NULL;
                    IF length(v_tag) > 0 THEN
                        v_tj := array_position(p_tag_values, v_tag);
                        IF v_tj < v_ti THEN
                            v_tid := v_tag_ids[v_tj];
                        ELSE
                            IF p_tag_ids[v_ti] IS NOT NULL THEN
                                SELECT g.tag_id INTO v_tid FROM {names.TagRegistry} AS g
                                WHERE g.tag_id = p_tag_ids[v_ti] AND g.tenant_key = v_tenant_key AND g.tag = v_tag;
                            END IF;
                            IF v_tid IS NULL THEN
                                SELECT g.tag_id INTO v_tid FROM {names.TagRegistry} AS g
                                WHERE g.tenant_key = v_tenant_key AND g.tag = v_tag;
                            END IF;
                            IF v_tid IS NULL THEN
                                v_missing := v_missing || v_tag;
                            END IF;
                        END IF;
                    END IF;
                    v_tag_ids[v_ti] := v_tid;
                END LOOP;
                FOR v_ti IN 1 .. coalesce(array_length(p_stream_tags, 1), 0) LOOP
                    v_tag := p_stream_tags[v_ti];
                    v_tid := NULL;
                    IF length(v_tag) > 0 THEN
                        v_tj := array_position(p_tag_values, v_tag);
                        IF v_tj IS NOT NULL THEN
                            v_tid := v_tag_ids[v_tj];
                        ELSE
                            v_tj := array_position(p_stream_tags, v_tag);
                            IF v_tj < v_ti THEN
                                v_tid := v_stream_tag_ids[v_tj];
                            ELSE
                                IF p_stream_tag_ids[v_ti] IS NOT NULL THEN
                                    SELECT g.tag_id INTO v_tid FROM {names.TagRegistry} AS g
                                    WHERE g.tag_id = p_stream_tag_ids[v_ti] AND g.tenant_key = v_tenant_key AND g.tag = v_tag;
                                END IF;
                                IF v_tid IS NULL THEN
                                    SELECT g.tag_id INTO v_tid FROM {names.TagRegistry} AS g
                                    WHERE g.tenant_key = v_tenant_key AND g.tag = v_tag;
                                END IF;
                                IF v_tid IS NULL THEN
                                    v_missing := v_missing || v_tag;
                                END IF;
                            END IF;
                        END IF;
                    END IF;
                    v_stream_tag_ids[v_ti] := v_tid;
                END LOOP;
                IF cardinality(v_missing) > 0 THEN
                    INSERT INTO {names.TagRegistry} (tenant_key, tag)
                    SELECT DISTINCT v_tenant_key, m.tag
                    FROM unnest(v_missing) AS m(tag)
                    ORDER BY m.tag
                    ON CONFLICT (tag, tenant_key) DO NOTHING;
                    FOR v_ti IN 1 .. coalesce(array_length(p_tag_values, 1), 0) LOOP
                        IF v_tag_ids[v_ti] IS NULL AND length(p_tag_values[v_ti]) > 0 THEN
                            SELECT g.tag_id INTO v_tid FROM {names.TagRegistry} AS g
                            WHERE g.tenant_key = v_tenant_key AND g.tag = p_tag_values[v_ti];
                            v_tag_ids[v_ti] := v_tid;
                        END IF;
                    END LOOP;
                    FOR v_ti IN 1 .. coalesce(array_length(p_stream_tags, 1), 0) LOOP
                        IF v_stream_tag_ids[v_ti] IS NULL AND length(p_stream_tags[v_ti]) > 0 THEN
                            SELECT g.tag_id INTO v_tid FROM {names.TagRegistry} AS g
                            WHERE g.tenant_key = v_tenant_key AND g.tag = p_stream_tags[v_ti];
                            v_stream_tag_ids[v_ti] := v_tid;
                        END IF;
                    END LOOP;
                END IF;

                -- An append without tags skips the tag insert, so it does not set up
                -- an insert into the range tables for no rows.
                IF coalesce(array_length(p_tag_values, 1), 0) > 0 THEN
                    INSERT INTO {names.EventTags} (tag_id, global_position, event_type_id)
                    SELECT tv.id, v_positions[tv.ord], p_type_ids[tv.ord]
                    FROM unnest(p_tag_ords, v_tag_ids) AS tv(ord, id)
                    WHERE tv.id IS NOT NULL;
                END IF;

                IF NOT p_is_dcb THEN
                    IF coalesce(array_length(p_stream_tags, 1), 0) > 0 THEN
                        INSERT INTO {names.StreamTags} (tag_id, stream_key)
                        SELECT u.id, v_stream_key
                        FROM unnest(v_stream_tag_ids) AS u(id)
                        WHERE u.id IS NOT NULL
                        ON CONFLICT DO NOTHING;
                    END IF;

                    UPDATE {names.Streams} AS s
                    SET current_version = v_start + v_n - 1,
                        last_global_position = v_positions[v_n],
                        last_event_at = p_recorded_at,
                        event_count = s.event_count + v_n
                    WHERE s.stream_key = v_stream_key;
                END IF;

                IF p_notify THEN
                    PERFORM pg_notify(p_notify_channel, v_positions[v_n]::text);
                END IF;

                RETURN QUERY
                SELECT v_positions[g], CASE WHEN p_is_dcb THEN v_positions[g] ELSE (v_start + g - 1)::bigint END, v_tenant_key,
                    CASE WHEN g = 1 THEN v_tag_ids END
                FROM generate_series(1, v_n) AS g;
            END;
            $fn$;
            """;
    }
}
