using System.Data;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;
using LawnDart.EventSourcing.EventStore;
using LawnDart.EventStore;
using LawnDart.Sql;

namespace LawnDart.EventSourcing.SqlServer.EventStore;

public partial class SqlServerEventStore
{
    private static readonly Regex VersionConflictMessage = new(
        @"Expected version (-?\d+) but current version is (-?\d+)",
        RegexOptions.CultureInvariant | RegexOptions.Compiled);

    private readonly record struct AppendBatchOutcome(
        AppendResult Result,
        int TenantKey,
        string TenantText,
        IReadOnlyList<(string Tag, long Id)> LearnedTags);

    private readonly record struct WrittenTag(string Text, string Expression);

    /// <summary>Raised when a tag id cannot be stored. The append wrote nothing.</summary>
    internal const int AppendTagRegistrationError = 51209;

    /// <summary>
    /// One round trip. Locks, the tenant key, the condition or version check, one position range,
    /// and the inserts all run in this command. Commit is a later call.
    /// A rejected check does not reserve positions.
    /// </summary>
    private async Task<AppendBatchOutcome> ExecuteAppendBatchAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string streamId,
        IReadOnlyList<AppendEvent> envelopes,
        IReadOnlyList<Guid> eventIds,
        long? expectedVersion,
        AppendCondition? condition,
        string? conditionTenant,
        bool isDcb,
        CancellationToken cancellationToken)
    {
        var tenantText = TenantKey.ForStream(streamId, _options.Tenancy, _options.SingleTenantId);
        var parameters = new List<SqlParameter>();
        var sql = new StringBuilder();
        sql.AppendLine("SET NOCOUNT ON;");
        AppendLockStatements(sql, parameters, AppendLockPlan(envelopes, condition));
        AppendTenantKeyLookup(sql, parameters, tenantText);
        if (condition is not null)
        {
            // Tenancy.Single still stores tag ids per tenant. The append tenant is
            // that one tenant (SingleTenantId, or default). A null condition tenant
            // would use the across-tenant text join, which does not short-circuit
            // when a tag is missing and does not finish a many-tag condition in time.
            var checkTenant = conditionTenant;
            if (checkTenant is null && _options.Tenancy == Tenancy.Single)
                checkTenant = tenantText;
            AppendConditionCheck(sql, parameters, condition, checkTenant);
        }

        var writtenTags = AppendWrittenTagRegistration(sql, parameters, envelopes, tenantText);

        if (isDcb)
            AppendDcbStreamKey(sql);
        else
            AppendStreamRowLock(sql);

        sql.AppendLine(
            $"""
            IF @HasExpected = 1 AND @current <> @Expected
            BEGIN
                DECLARE @versionMessage nvarchar(200) =
                    CONCAT(N'Expected version ', @Expected, N' but current version is ', @current);
                THROW {AppendVersionConflictError}, @versionMessage, 1;
            END

            -- Stream appends only. A dynamic consistency boundary append uses positions as versions.
            DECLARE @start bigint = CASE
                WHEN @current < 0 THEN 1
                ELSE @current + 1
            END;

            -- Rowversion before any position is reserved, so a later commit stays behind this append.
            INSERT INTO {_qFence} DEFAULT VALUES;
            DECLARE @fenceId bigint = CONVERT(bigint, SCOPE_IDENTITY());

            DECLARE @rangeFirst sql_variant;
            DECLARE @rangeIncrement sql_variant;
            EXEC sys.sp_sequence_get_range
                @sequence_name = @SequenceName,
                @range_size = @EventCount,
                @range_first_value = @rangeFirst OUTPUT,
                @sequence_increment = @rangeIncrement OUTPUT;
            DECLARE @first bigint = CONVERT(bigint, @rangeFirst);
            DECLARE @increment bigint = CONVERT(bigint, @rangeIncrement);
            """);

        AppendStoredEvents(sql, parameters, envelopes, eventIds, writtenTags, isDcb);

        if (_options.EnableOutbox && BatchHasOutbound(envelopes))
            AppendOutboxRows(sql, parameters, envelopes, eventIds);

        // Stream appends store the last event version. A dynamic consistency boundary
        // append has no stream row.
        if (!isDcb)
            AppendStreamRowUpdate(sql, writtenTags);

        sql.AppendLine(
            $"""
            DELETE FROM {_qFence} WHERE id = @fenceId;

            SELECT
                @first AS FirstPosition,
                @increment AS Increment,
                @start AS StartVersion,
                @tenantKey AS TenantKey;
            """);

        if (writtenTags.Count > 0)
        {
            sql.AppendLine("SELECT Ord, TagId FROM (VALUES");
            for (var i = 0; i < writtenTags.Count; i++)
            {
                if (i > 0)
                    sql.AppendLine(",");
                sql.Append('(').Append(i.ToString(CultureInfo.InvariantCulture))
                    .Append(", CONVERT(bigint, ").Append(writtenTags[i].Expression).Append("))");
            }

            sql.AppendLine(") AS v(Ord, TagId) ORDER BY Ord;");
        }

        parameters.Add(new SqlParameter("@StreamId", SqlDbType.NVarChar, 255) { Value = streamId });
        parameters.Add(new SqlParameter("@AggregateType", SqlDbType.NVarChar, 100) { Value = ExtractAggregateType(streamId) });
        parameters.Add(new SqlParameter("@AggregateId", SqlDbType.UniqueIdentifier)
        {
            Value = ExtractAggregateId(streamId) is { } aggregateId ? aggregateId : DBNull.Value
        });
        parameters.Add(new SqlParameter("@Now", SqlDbType.DateTime2) { Value = DateTime.UtcNow });
        parameters.Add(new SqlParameter("@HasExpected", SqlDbType.Bit) { Value = expectedVersion.HasValue });
        parameters.Add(new SqlParameter("@Expected", SqlDbType.BigInt) { Value = expectedVersion ?? 0L });
        parameters.Add(new SqlParameter("@EventCount", SqlDbType.BigInt) { Value = envelopes.Count });
        parameters.Add(new SqlParameter("@SequenceName", SqlDbType.NVarChar, 776) { Value = _qSequence });
        parameters.Add(new SqlParameter("@PartitionHash", SqlDbType.Int)
        {
            Value = PartitionHashUtility.GetDeterministicHashCode(streamId)
        });

        var command = new SqlCommand(sql.ToString(), connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddRange(parameters.ToArray());
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            throw new InvalidOperationException("The append batch returned no result.");

        var first = reader.GetInt64(reader.GetOrdinal("FirstPosition"));
        var increment = reader.GetInt64(reader.GetOrdinal("Increment"));
        var start = reader.GetInt64(reader.GetOrdinal("StartVersion"));
        var tenantKey = reader.GetInt32(reader.GetOrdinal("TenantKey"));
        if (increment < 1)
            throw new InvalidOperationException("The event sequence increment must be a positive whole number.");

        var positions = new long[envelopes.Count];
        for (var i = 0; i < positions.Length; i++)
            positions[i] = first + (i * increment);

        var learned = new List<(string Tag, long Id)>(writtenTags.Count);
        if (writtenTags.Count > 0)
        {
            if (!await reader.NextResultAsync(cancellationToken).ConfigureAwait(false))
                throw new InvalidOperationException("The append batch did not return tag ids.");

            var index = 0;
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                if (index >= writtenTags.Count)
                    break;
                learned.Add((writtenTags[index].Text, Convert.ToInt64(reader.GetValue(reader.GetOrdinal("TagId")), CultureInfo.InvariantCulture)));
                index++;
            }

            if (index != writtenTags.Count)
                throw new InvalidOperationException("The append batch returned the wrong number of tag ids.");
        }

        var result = isDcb
            ? new AppendResult(positions)
            : new AppendResult(positions, null, start + envelopes.Count - 1);
        return new AppendBatchOutcome(result, tenantKey, tenantText, learned);
    }

    /// <summary>
    /// Reads the tenant key of the tenant text, and adds the tenants row when it is missing.
    /// The insert runs under an exclusive lock held to the end of the transaction, so two
    /// appends for a new tenant do not collide.
    /// </summary>
    private void AppendTenantKeyLookup(StringBuilder sql, List<SqlParameter> parameters, string tenantText)
    {
        var gate = "LawnDart.tenant:" + _schemaName + ":" + tenantText;
        if (gate.Length > 255)
            gate = gate[..255];
        parameters.Add(new SqlParameter("@TenantText", SqlDbType.NVarChar, 100) { Value = tenantText });
        parameters.Add(new SqlParameter("@TenantGate", SqlDbType.NVarChar, 255) { Value = gate });
        sql.AppendLine(
            $"""
            DECLARE @tenantKey int = (SELECT tenant_key FROM {_qTenants} WHERE tenant_id = @TenantText);
            IF @tenantKey IS NULL
            BEGIN
                EXEC @lockCode = sp_getapplock @Resource = @TenantGate, @LockMode = N'Exclusive', @LockOwner = N'Transaction';
                IF @lockCode < 0 BEGIN SET @lockMessage = CONCAT(N'Append lock not granted, code ', @lockCode); THROW {AppendLockNotGrantedError}, @lockMessage, 1; END
                SET @tenantKey = (SELECT tenant_key FROM {_qTenants} WHERE tenant_id = @TenantText);
                IF @tenantKey IS NULL
                BEGIN
                    INSERT INTO {_qTenants} (tenant_id) VALUES (@TenantText);
                    SET @tenantKey = CONVERT(int, SCOPE_IDENTITY());
                END
            END
            """);
    }

    /// <summary>
    /// Updates the stream row after a stream append: last version, last position and count.
    /// Then writes the stream tag rows this stream does not have yet.
    /// </summary>
    private void AppendStreamRowUpdate(StringBuilder sql, IReadOnlyList<WrittenTag> writtenTags)
        => sql.AppendLine(
            $"""
            UPDATE {_qRegistry}
            SET current_version = @start + @EventCount - 1,
                last_global_position = @first + (CONVERT(bigint, @EventCount) - 1) * @increment,
                last_event_at = @Now,
                event_count = event_count + @EventCount
            WHERE stream_key = @streamKey;

            {BuildStreamTagInsert(writtenTags)}
            """);

    /// <summary>
    /// Reads and locks the stream row for a stream append, creating it when missing.
    /// The version check and the insert both use <c>@current</c>.
    /// </summary>
    private void AppendStreamRowLock(StringBuilder sql)
        => sql.AppendLine(
            $"""
            DECLARE @streamKey bigint;
            DECLARE @current bigint;

            -- One read of the stream version. The check and the insert both use @current.
            SELECT @streamKey = stream_key, @current = current_version
            FROM {_qRegistry} WITH (UPDLOCK, ROWLOCK)
            WHERE tenant_key = @tenantKey AND stream_id = @StreamId;

            IF @streamKey IS NULL
            BEGIN
                BEGIN TRY
                    SET @streamKey = NEXT VALUE FOR {_qStreamKeySequence};
                    INSERT INTO {_qRegistry}
                        (stream_key, tenant_key, stream_id, aggregate_type, aggregate_id, current_version, last_global_position,
                         created_at, last_event_at, event_count, status)
                    VALUES
                        (@streamKey, @tenantKey, @StreamId, @AggregateType, @AggregateId, -1, 0,
                         @Now, @Now, 0, N'Active');
                    SET @current = -1;
                END TRY
                BEGIN CATCH
                    IF ERROR_NUMBER() IN (2601, 2627)
                    BEGIN
                        SELECT @streamKey = stream_key, @current = current_version
                        FROM {_qRegistry} WITH (UPDLOCK, ROWLOCK)
                        WHERE tenant_key = @tenantKey AND stream_id = @StreamId;
                    END
                    ELSE
                        THROW;
                END CATCH
            END

            IF @streamKey IS NULL
                THROW 51208, N'The stream row could not be locked.', 1;
            """);

    /// <summary>
    /// A dynamic consistency boundary event uses stream key <see cref="DcbStreamKey"/>. No
    /// <c>streams</c> row exists for it, so there is nothing to read or lock.
    /// </summary>
    private static void AppendDcbStreamKey(StringBuilder sql)
        => sql.AppendLine(
            $"""
            DECLARE @streamKey bigint = {DcbStreamKey};
            DECLARE @current bigint = -1;
            """);

    private static void AppendLockStatements(
        StringBuilder sql,
        List<SqlParameter> parameters,
        IReadOnlyList<AppendLock> plan)
    {
        sql.AppendLine("DECLARE @lockCode int;");
        sql.AppendLine("DECLARE @lockMessage nvarchar(200);");
        for (var i = 0; i < plan.Count; i++)
        {
            var name = "@L" + i.ToString(CultureInfo.InvariantCulture);
            var mode = plan[i].Exclusive ? "Exclusive" : "Shared";
            sql.Append("EXEC @lockCode = sp_getapplock @Resource = ").Append(name)
                .Append(", @LockMode = N'").Append(mode).AppendLine("', @LockOwner = N'Transaction';");
            sql.Append("IF @lockCode < 0 BEGIN SET @lockMessage = CONCAT(N'Append lock not granted, code ', @lockCode); THROW ")
                .Append(AppendLockNotGrantedError).AppendLine(", @lockMessage, 1; END");
            parameters.Add(new SqlParameter(name, SqlDbType.NVarChar, 255) { Value = plan[i].Resource });
        }
    }

    /// <summary>
    /// Plain multi-row inserts. Parsing JSON inside the insert allocates tempdb
    /// objects, and those pages latch under many writers.
    /// </summary>
    private void AppendStoredEvents(
        StringBuilder sql,
        List<SqlParameter> parameters,
        IReadOnlyList<AppendEvent> envelopes,
        IReadOnlyList<Guid> eventIds,
        IReadOnlyList<WrittenTag> writtenTags,
        bool isDcb)
    {
        const int eventsPerInsert = 200;
        // An event in the dynamic consistency boundary stream takes its global position as its version.
        var versionBase = isDcb ? "@first + " : "@start + ";
        var versionStep = isDcb ? " * @increment" : string.Empty;
        for (var start = 0; start < envelopes.Count; start += eventsPerInsert)
        {
            var count = Math.Min(eventsPerInsert, envelopes.Count - start);
            sql.Append("INSERT INTO ").Append(_qTable).AppendLine(
                " (stream_key, tenant_key, version, global_position, event_type_id, payload, schema_version, codec_id, tags, metadata, recorded_at, partition_hash, event_id) VALUES");
            for (var n = 0; n < count; n++)
            {
                var i = start + n;
                var envelope = envelopes[i];
                if (!_eventTypes.TryGetId(envelope.EventType, out var eventTypeId))
                {
                    throw new InvalidOperationException(
                        $"Event type token '{envelope.EventType}' is not in {_qTypes}. " +
                        "Foreign tokens must be registered before the append transaction opens.");
                }

                var index = i.ToString(CultureInfo.InvariantCulture);
                if (n > 0)
                    sql.AppendLine(",");
                sql.Append("(@streamKey, @tenantKey, ").Append(versionBase).Append(index).Append(versionStep)
                    .Append(", @first + ").Append(index).Append(" * @increment, @EvType").Append(index)
                    .Append(", @EvPayload").Append(index)
                    .Append(", @EvSchema").Append(index)
                    .Append(", @EvCodec").Append(index)
                    .Append(", @EvTags").Append(index)
                    .Append(", @EvMeta").Append(index)
                    .Append(", @Now, @PartitionHash, @EvId").Append(index).Append(')');
                parameters.Add(new SqlParameter("@EvType" + index, SqlDbType.Int) { Value = eventTypeId });
                parameters.Add(BinaryParameter("@EvPayload" + index, envelope.Payload));
                parameters.Add(new SqlParameter("@EvSchema" + index, SqlDbType.Int) { Value = envelope.SchemaVersion });
                parameters.Add(new SqlParameter("@EvCodec" + index, SqlDbType.TinyInt) { Value = envelope.CodecId });
                parameters.Add(new SqlParameter("@EvTags" + index, SqlDbType.NVarChar, -1)
                {
                    Value = JsonSerializer.Serialize(envelope.Tags, _jsonOptions)
                });
                parameters.Add(new SqlParameter("@EvMeta" + index, SqlDbType.VarBinary, -1)
                {
                    Value = envelope.Metadata.IsEmpty
                        ? DBNull.Value
                        : envelope.Metadata.ToArray()
                });
                parameters.Add(new SqlParameter("@EvId" + index, SqlDbType.UniqueIdentifier) { Value = eventIds[i] });
            }

            sql.AppendLine(";");
        }

        var byTag = new Dictionary<string, string>(writtenTags.Count, StringComparer.Ordinal);
        foreach (var written in writtenTags)
            byTag[written.Text] = written.Expression;

        var tagStart = 0;
        var pending = new List<(int EventIndex, string Expression)>();
        for (var i = 0; i < envelopes.Count; i++)
        {
            foreach (var tag in envelopes[i].Tags)
            {
                if (tag.IsDefault)
                    continue;
                if (!byTag.TryGetValue(tag.ToString(), out var expression))
                    throw new InvalidOperationException("A written tag was not registered.");
                pending.Add((i, expression));
            }
        }

        while (tagStart < pending.Count)
        {
            var count = Math.Min(400, pending.Count - tagStart);
            sql.Append("INSERT INTO ").Append(_qTags).AppendLine(" (tag_id, global_position, event_type_id) VALUES");
            for (var n = 0; n < count; n++)
            {
                var row = pending[tagStart + n];
                var eventIndex = row.EventIndex.ToString(CultureInfo.InvariantCulture);
                if (n > 0)
                    sql.AppendLine(",");
                sql.Append('(').Append(row.Expression)
                    .Append(", @first + ").Append(eventIndex)
                    .Append(" * @increment, @EvType").Append(eventIndex).Append(')');
            }

            sql.AppendLine(";");
            tagStart += count;
        }
    }

    /// <summary>
    /// Resolves each written tag in this append's tenant before the stream row is locked.
    /// A passed id is used only when that row has the same tenant and the same text.
    /// A missing tag is inserted under an exclusive lock, in tag text order.
    /// The ids are returned to the caller and cached only after the append commits.
    /// </summary>
    private List<WrittenTag> AppendWrittenTagRegistration(
        StringBuilder sql,
        List<SqlParameter> parameters,
        IReadOnlyList<AppendEvent> envelopes,
        string tenantText)
    {
        var texts = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var envelope in envelopes)
        {
            foreach (var tag in envelope.Tags)
            {
                if (tag.IsDefault || !seen.Add(tag.ToString()))
                    continue;
                texts.Add(tag.ToString());
            }
        }

        texts.Sort(StringComparer.Ordinal);
        var tenantKey = _tenantKeys.FindKey(tenantText);
        var written = new List<WrittenTag>(texts.Count);
        var scope = SqlIdentifier.Literal(_schemaName) + ":" + SqlIdentifier.Literal(_tableName);
        for (var i = 0; i < texts.Count; i++)
        {
            var text = texts[i];
            var ordinal = i.ToString(CultureInfo.InvariantCulture);
            var variable = "@WTag" + ordinal;
            var param = "@WText" + ordinal;
            var gate = "@WGate" + ordinal;
            parameters.Add(new SqlParameter(param, SqlDbType.NVarChar, 256) { Value = text });
            sql.Append("DECLARE ").Append(variable).AppendLine(" bigint;");
            if (tenantKey is int key && _tagIds.FindId(key, text) is long cached)
            {
                var passed = "@WPassed" + ordinal;
                parameters.Add(new SqlParameter(passed, SqlDbType.BigInt) { Value = cached });
                sql.Append("SET ").Append(variable).Append(" = (SELECT tag_id FROM ").Append(_qTagRegistry)
                    .Append(" WHERE tag_id = ").Append(passed)
                    .Append(" AND tenant_key = @tenantKey AND tag = ").Append(param)
                    .Append(" COLLATE ").Append(TagCollation).AppendLine(");");
                sql.Append("IF ").Append(variable).AppendLine(" IS NULL");
                sql.Append("    SET ").Append(variable).Append(" = (SELECT tag_id FROM ").Append(_qTagRegistry)
                    .Append(" WHERE tenant_key = @tenantKey AND tag = ").Append(param)
                    .Append(" COLLATE ").Append(TagCollation).AppendLine(");");
            }
            else
            {
                sql.Append("SET ").Append(variable).Append(" = (SELECT tag_id FROM ").Append(_qTagRegistry)
                    .Append(" WHERE tenant_key = @tenantKey AND tag = ").Append(param)
                    .Append(" COLLATE ").Append(TagCollation).AppendLine(");");
            }

            // The insert runs only for a tag this tenant has not stored. The exclusive lock
            // names the tenant and the text, so two inserts of that pair do not collide.
            sql.Append("IF ").Append(variable).AppendLine(" IS NULL");
            sql.AppendLine("BEGIN");
            sql.Append("    DECLARE ").Append(gate).Append(" nvarchar(255) = LEFT(CONCAT(N'LawnDart.tagid:', N'")
                .Append(scope).Append("', N':', CONVERT(nvarchar(11), @tenantKey), N':', ").Append(param).AppendLine("), 255);");
            sql.Append("    EXEC @lockCode = sp_getapplock @Resource = ").Append(gate)
                .AppendLine(", @LockMode = N'Exclusive', @LockOwner = N'Transaction';");
            sql.AppendLine("    IF @lockCode < 0 BEGIN SET @lockMessage = CONCAT(N'Append lock not granted, code ', @lockCode); THROW ")
                .Append(AppendLockNotGrantedError).AppendLine(", @lockMessage, 1; END");
            sql.Append("    SET ").Append(variable).Append(" = (SELECT tag_id FROM ").Append(_qTagRegistry)
                .Append(" WHERE tenant_key = @tenantKey AND tag = ").Append(param)
                .Append(" COLLATE ").Append(TagCollation).AppendLine(");");
            sql.Append("    IF ").Append(variable).AppendLine(" IS NULL");
            sql.AppendLine("    BEGIN");
            sql.Append("        INSERT INTO ").Append(_qTagRegistry).Append(" (tenant_key, tag) VALUES (@tenantKey, ").Append(param).AppendLine(");");
            sql.Append("        SET ").Append(variable).AppendLine(" = CONVERT(bigint, SCOPE_IDENTITY());");
            sql.AppendLine("    END");
            sql.AppendLine("END");
            sql.Append("IF ").Append(variable).Append(" IS NULL THROW ").Append(AppendTagRegistrationError)
                .AppendLine(", N'A tag id could not be registered.', 1;");
            written.Add(new WrittenTag(text, variable));
        }

        return written;
    }

    /// <summary>
    /// The condition statement for tests. It is the same text the append batch sends.
    /// </summary>
    internal (string Sql, List<SqlParameter> Parameters) PreviewAppendCondition(AppendCondition condition, string? conditionTenant = null)
    {
        var sql = new StringBuilder();
        var parameters = new List<SqlParameter>();
        AppendConditionCheck(sql, parameters, condition, conditionTenant);
        return (sql.ToString(), parameters);
    }

    private void AppendOutboxRows(
        StringBuilder sql,
        List<SqlParameter> parameters,
        IReadOnlyList<AppendEvent> envelopes,
        IReadOnlyList<Guid> eventIds)
    {
        var rows = new List<int>();
        for (var i = 0; i < envelopes.Count; i++)
        {
            if (envelopes[i].Outbound is not null)
                rows.Add(i);
        }

        if (rows.Count == 0)
            return;

        var outbox = SqlIdentifier.Qualify(_schemaName, _options.OutboxTableName);
        sql.Append("INSERT INTO ").Append(outbox).AppendLine(
            " (global_position, event_id, event_type, schema_version, codec_id, payload, metadata, created_at, attempts, stream_id) VALUES");
        for (var n = 0; n < rows.Count; n++)
        {
            var i = rows[n];
            var outbound = envelopes[i].Outbound!;
            var index = i.ToString(CultureInfo.InvariantCulture);
            if (n > 0)
                sql.AppendLine(",");
            sql.Append("(@first + ").Append(index).Append(" * @increment")
                .Append(", @EvId").Append(index)
                .Append(", @ObType").Append(index)
                .Append(", @ObSchema").Append(index)
                .Append(", @ObCodec").Append(index)
                .Append(", @ObPayload").Append(index)
                .Append(", @ObMeta").Append(index)
                .Append(", @Now, 0, @StreamId)");
            parameters.Add(new SqlParameter("@ObType" + index, SqlDbType.NVarChar, 500) { Value = outbound.EventType });
            parameters.Add(new SqlParameter("@ObSchema" + index, SqlDbType.Int) { Value = outbound.SchemaVersion });
            parameters.Add(new SqlParameter("@ObCodec" + index, SqlDbType.TinyInt) { Value = outbound.CodecId });
            parameters.Add(BinaryParameter("@ObPayload" + index, outbound.Payload));
            parameters.Add(new SqlParameter("@ObMeta" + index, SqlDbType.NVarChar, -1)
            {
                Value = outbound.Metadata.IsEmpty ? "{}" : Encoding.UTF8.GetString(outbound.Metadata.Span)
            });
        }

        sql.AppendLine(";");
    }

    private static SqlParameter BinaryParameter(string name, ReadOnlyMemory<byte> payload)
    {
        var bytes = payload.IsEmpty ? Array.Empty<byte>() : payload.ToArray();
        return new SqlParameter(name, SqlDbType.VarBinary, -1) { Value = bytes };
    }

    /// <summary>
    /// Inserts the stream tag rows this stream does not have yet, from the tag ids the batch already holds.
    /// </summary>
    private string BuildStreamTagInsert(IReadOnlyList<WrittenTag> writtenTags)
    {
        if (writtenTags.Count == 0)
            return string.Empty;

        var sql = new StringBuilder();
        sql.Append("INSERT INTO ").Append(_qStreamTags).AppendLine(" (tag_id, stream_key)");
        sql.AppendLine("SELECT v.tag_id, @streamKey FROM (VALUES");
        for (var i = 0; i < writtenTags.Count; i++)
        {
            if (i > 0)
                sql.AppendLine(",");
            sql.Append('(').Append(writtenTags[i].Expression).Append(')');
        }

        sql.AppendLine(") AS v(tag_id)");
        sql.Append("WHERE v.tag_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM ").Append(_qStreamTags)
            .AppendLine(" AS t WHERE t.tag_id = v.tag_id AND t.stream_key = @streamKey);");
        return sql.ToString();
    }

    private readonly record struct ConditionTag(string? Variable, string Rhs);

    private void AppendConditionCheck(StringBuilder sql, List<SqlParameter> parameters, AppendCondition condition, string? conditionTenant)
    {
        int? conditionKey = null;
        if (conditionTenant is not null)
        {
            parameters.Add(new SqlParameter("@CondTenant", SqlDbType.NVarChar, 100) { Value = conditionTenant });
            // A tenant that has no row matches nothing. Key -1 is never stored.
            sql.Append("DECLARE @condTenantKey int = ISNULL((SELECT tenant_key FROM ").Append(_qTenants)
                .AppendLine(" WHERE tenant_id = @CondTenant), -1);");
            conditionKey = _tenantKeys.FindKey(conditionTenant);
        }
        var items = condition.FailIfEventsMatch.Items;
        var tagVars = new Dictionary<string, ConditionTag>(StringComparer.Ordinal);
        var nextTag = 0;
        foreach (var item in items)
        {
            if (item.Tags is not { Count: > 0 })
                continue;
            foreach (var tag in item.Tags)
            {
                var text = tag.ToString();
                if (tagVars.ContainsKey(text))
                    continue;
                var ordinal = nextTag.ToString(CultureInfo.InvariantCulture);
                nextTag++;
                var param = "@CTag" + ordinal;
                parameters.Add(new SqlParameter(param, SqlDbType.NVarChar, 256) { Value = text });
                if (conditionTenant is null)
                {
                    tagVars[text] = new ConditionTag(null, param);
                    continue;
                }

                var variable = "@CId" + ordinal;
                sql.Append("DECLARE ").Append(variable).AppendLine(" bigint;");
                if (conditionKey is int key && _tagIds.FindId(key, text) is long cached)
                {
                    var passed = "@CPassed" + ordinal;
                    parameters.Add(new SqlParameter(passed, SqlDbType.BigInt) { Value = cached });
                    sql.Append("SET ").Append(variable).Append(" = (SELECT tag_id FROM ").Append(_qTagRegistry)
                        .Append(" WHERE tag_id = ").Append(passed)
                        .Append(" AND tenant_key = @condTenantKey AND tag = ").Append(param)
                        .Append(" COLLATE ").Append(TagCollation).AppendLine(");");
                    sql.Append("IF ").Append(variable).AppendLine(" IS NULL");
                    sql.Append("    SET ").Append(variable).Append(" = (SELECT tag_id FROM ").Append(_qTagRegistry)
                        .Append(" WHERE tenant_key = @condTenantKey AND tag = ").Append(param)
                        .Append(" COLLATE ").Append(TagCollation).AppendLine(");");
                }
                else
                {
                    sql.Append("SET ").Append(variable).Append(" = (SELECT tag_id FROM ").Append(_qTagRegistry)
                        .Append(" WHERE tenant_key = @condTenantKey AND tag = ").Append(param)
                        .Append(" COLLATE ").Append(TagCollation).AppendLine(");");
                }

                tagVars[text] = new ConditionTag(variable, "= " + variable);
            }
        }

        if (condition.After is { } after)
            parameters.Add(new SqlParameter("@After", SqlDbType.BigInt) { Value = after });

        var branches = new List<string>();
        for (var i = 0; i < items.Count; i++)
        {
            var branch = BuildConditionBranch(items[i], i, tagVars, parameters, condition.After.HasValue, conditionTenant is not null);
            if (branch is not null)
                branches.Add(branch);
        }

        if (branches.Count == 0)
        {
            sql.Append("IF EXISTS (SELECT TOP 1 1 FROM ").Append(_qTable).Append(" AS e WHERE 1 = 1");
            if (conditionTenant is not null)
                sql.Append(" AND e.tenant_key = @condTenantKey");
            if (condition.After.HasValue)
                sql.Append(" AND e.global_position > @After");
            sql.AppendLine(")");
        }
        else
        {
            sql.Append("IF ").Append(string.Join(" OR ", branches)).AppendLine();
        }

        sql.Append("BEGIN DECLARE @conditionMessage nvarchar(200) = N'Append condition failed: matching events exist'; THROW ")
            .Append(AppendConditionConflictError)
            .AppendLine(", @conditionMessage, 1; END");
    }

    private string? BuildConditionBranch(
        QueryItem item,
        int itemIndex,
        Dictionary<string, ConditionTag> tagVars,
        List<SqlParameter> parameters,
        bool hasAfter,
        bool filterTenant)
    {
        var hasTags = item.Tags is { Count: > 0 };
        var hasTypes = item.Types is { Count: > 0 };
        if (!hasTags && !hasTypes)
            return null;

        if (hasTags)
        {
            var sql = new StringBuilder();
            var tag0 = tagVars[item.Tags![0].ToString()];
            // A tenant id is an equality. An across-tenant tag joins tags on the text
            // and the tenant, then seeks event_tags on (tag_id, global_position).
            var seekHint = hasTypes
                ? "WITH (INDEX(" + EventTagsTypeIndexName + "), FORCESEEK)"
                : "WITH (INDEX(1), FORCESEEK)";
            var pointHint = "WITH (INDEX(1), FORCESEEK)";
            // A missing tenant id matches nothing. The seek runs only when that id is known.
            // The id already names the tenant, so the seek does not join events for tenant_key.
            sql.Append('(');
            if (tag0.Variable is not null)
            {
                sql.Append(tag0.Variable).Append(" IS NOT NULL AND ");
                sql.Append("EXISTS (SELECT 1 FROM ").Append(_qTags).Append(" AS et0 ").Append(seekHint);
                for (var j = 1; j < item.Tags!.Count; j++)
                {
                    var alias = "et" + j.ToString(CultureInfo.InvariantCulture);
                    var tagVar = tagVars[item.Tags[j].ToString()];
                    sql.Append(" INNER LOOP JOIN ").Append(_qTags).Append(" AS ").Append(alias).Append(' ').Append(pointHint)
                        .Append(" ON ").Append(alias).Append(".tag_id ").Append(tagVar.Rhs)
                        .Append(" AND ").Append(alias).Append(".global_position = et0.global_position");
                }

                sql.Append(" WHERE et0.tag_id ").Append(tag0.Rhs);
            }
            else
            {
                sql.Append("EXISTS (SELECT 1 FROM ").Append(_qTagRegistry).Append(" AS cg0");
                sql.Append(" INNER LOOP JOIN ").Append(_qTags).Append(" AS et0 ").Append(seekHint);
                sql.Append(" ON et0.tag_id = cg0.tag_id");
                for (var j = 1; j < item.Tags!.Count; j++)
                {
                    var n = j.ToString(CultureInfo.InvariantCulture);
                    var tagVar = tagVars[item.Tags[j].ToString()];
                    sql.Append(" INNER LOOP JOIN ").Append(_qTagRegistry).Append(" AS cg").Append(n);
                    sql.Append(" ON cg").Append(n).Append(".tag = ").Append(tagVar.Rhs);
                    sql.Append(" COLLATE ").Append(TagCollation);
                    sql.Append(" AND cg").Append(n).Append(".tenant_key = cg0.tenant_key");
                    sql.Append(" INNER LOOP JOIN ").Append(_qTags).Append(" AS et").Append(n).Append(' ').Append(pointHint);
                    sql.Append(" ON et").Append(n).Append(".tag_id = cg").Append(n).Append(".tag_id");
                    sql.Append(" AND et").Append(n).Append(".global_position = et0.global_position");
                }

                sql.Append(" WHERE cg0.tag = ").Append(tag0.Rhs).Append(" COLLATE ").Append(TagCollation);
            }
            if (hasAfter)
                sql.Append(" AND et0.global_position > @After");
            if (hasTypes)
                AppendConditionTypeIn(sql, "et0.event_type_id", item, itemIndex, parameters);
            sql.Append("))");
            return sql.ToString();
        }

        var events = new StringBuilder();
        events.Append("(EXISTS (SELECT 1 FROM ").Append(_qTable).Append(" AS e WHERE 1 = 1");
        if (filterTenant)
            events.Append(" AND e.tenant_key = @condTenantKey");
        if (hasAfter)
            events.Append(" AND e.global_position > @After");
        AppendConditionTypeIn(events, "e.event_type_id", item, itemIndex, parameters);
        events.Append("))");
        return events.ToString();
    }

    private void AppendConditionTypeIn(
        StringBuilder sql,
        string column,
        QueryItem item,
        int itemIndex,
        List<SqlParameter> parameters)
    {
        var names = new List<string>();
        for (var j = 0; j < item.Types!.Count; j++)
        {
            var token = item.Types[j];
            if (string.IsNullOrEmpty(token))
                continue;
            var name = "@CType" + itemIndex.ToString(CultureInfo.InvariantCulture) + "_" + j.ToString(CultureInfo.InvariantCulture);
            names.Add(name);
            parameters.Add(new SqlParameter(name, SqlDbType.NVarChar, 500) { Value = token });
        }

        if (names.Count == 0)
            sql.Append(" AND 1 = 0");
        else
            sql.Append(" AND ").Append(column).Append(" IN (SELECT id FROM ").Append(_qTypes)
                .Append(" WHERE token IN (").Append(string.Join(", ", names)).Append("))");
    }


    private static bool HasError(SqlException exception, int number)
    {
        if (exception.Number == number)
            return true;
        foreach (SqlError error in exception.Errors)
        {
            if (error.Number == number)
                return true;
        }

        return false;
    }

    private static ConcurrencyException VersionConflict(SqlException exception)
    {
        foreach (SqlError error in exception.Errors)
        {
            var parsed = ParseVersionConflict(error.Message);
            if (parsed is not null)
                return parsed;
        }

        var fromMessage = ParseVersionConflict(exception.Message);
        if (fromMessage is not null)
            return fromMessage;
        return new ConcurrencyException(exception.Message, exception);
    }

    private static ConcurrencyException? ParseVersionConflict(string message)
    {
        var match = VersionConflictMessage.Match(message);
        if (!match.Success)
            return null;

        var expected = long.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture);
        var actual = long.Parse(match.Groups[2].Value, CultureInfo.InvariantCulture);
        return new ConcurrencyException(
            "Expected version " + expected.ToString(CultureInfo.InvariantCulture)
            + " but current version is " + actual.ToString(CultureInfo.InvariantCulture),
            expected,
            actual);
    }
}
