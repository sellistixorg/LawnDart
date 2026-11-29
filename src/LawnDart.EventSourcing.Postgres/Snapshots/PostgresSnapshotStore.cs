using System.Globalization;
using System.Runtime.CompilerServices;
using LawnDart;
using LawnDart.EventStore;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using LawnDart.Dcb;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.Snapshots;

namespace LawnDart.EventSourcing.Postgres.Snapshots;

/// <summary>
/// Postgres implementation of <see cref="ISnapshotStore"/>, <see cref="IDcbSnapshotStore"/>,
/// and <see cref="ISnapshotAdmin"/>. Dynamic consistency boundary rows are keyed by the
/// 64-character SHA-256 hex from <see cref="DcbSnapshotId.FromQuery"/>. A plaintext
/// description of the query is stored beside the hash.
/// </summary>
/// <remarks>
/// One row per key. A write replaces that row. State is stored as bytes so the checksum
/// matches those bytes. A missing snapshot, a bad checksum, or a snapshot that cannot be
/// read returns <c>(default, null)</c> and the repository replays the events.
/// Register via <c>UsePostgres(...).WithSnapshots(...)</c>.
/// </remarks>
public sealed class PostgresSnapshotStore : ISnapshotStore, IDcbSnapshotStore, ISnapshotAdmin
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        WriteIndented = false,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    private readonly PostgresEventStoreOptions _options;
    private readonly string _events;
    private readonly string _dcb;
    private readonly string _streams;
    private readonly string _tenants;
    private readonly ILogger<PostgresSnapshotStore>? _logger;

    /// <summary>Creates a snapshot store from <paramref name="options"/>.</summary>
    public PostgresSnapshotStore(PostgresEventStoreOptions options, ILogger<PostgresSnapshotStore>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        TenancyValidation.EnsureValid(options.Tenancy, options.SingleTenantId, options.ValidateNames);
        if (string.IsNullOrWhiteSpace(options.ConnectionString))
            throw new ArgumentException("ConnectionString must be set.", nameof(options));
        PgIdentifier.RequireSchema(options.SchemaName);
        _options = options;
        var schema = options.SchemaName;
        _events = PgIdentifier.Qualify(schema, PostgresSnapshotSchema.EventTable(options));
        _dcb = PgIdentifier.Qualify(schema, PostgresSnapshotSchema.DcbTable(options));
        _streams = PgIdentifier.Qualify(schema, options.StreamsTableName);
        _tenants = PgIdentifier.Qualify(schema, PostgresNames.TenantsTableName);
        _logger = logger;
    }

    /// <summary>Schema-qualified stream snapshot table.</summary>
    public string QualifiedEventTable => _events;

    /// <summary>Schema-qualified dynamic consistency boundary snapshot table.</summary>
    public string QualifiedDcbTable => _dcb;

    /// <summary>
    /// Creates <c>event_snapshots</c> and <c>dcb_snapshots</c> when they are missing.
    /// <c>InitializeSchemaAsync</c> on the event store also creates these tables.
    /// </summary>
    /// <remarks>
    /// Run this from a deploy step. Normal app startup should not call it.
    /// </remarks>
    public async Task InitializeSchemaAsync(CancellationToken cancellationToken = default)
    {
        var migration = string.IsNullOrWhiteSpace(_options.MigrationConnectionString)
            ? _options.ConnectionString!
            : _options.MigrationConnectionString;
        var connection = await PostgresEventStore.Source(migration).OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await PostgresSnapshotSchema.EnsureAsync(connection, transaction: null, _options, cancellationToken).ConfigureAwait(false);
        await GrantAsync(connection, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads whether <c>event_snapshots</c> and <c>dcb_snapshots</c> are present.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A match when both tables exist. This store has no format stamp.</returns>
    /// <remarks>
    /// This method does not create or change objects. It uses
    /// <see cref="PostgresEventStoreOptions.ConnectionString"/>, not
    /// <see cref="PostgresEventStoreOptions.MigrationConnectionString"/>.
    /// Call it at startup. <see cref="SchemaCheckResult.ThrowIfMismatch"/> throws when the result does not match.
    /// </remarks>
    public async Task<SchemaCheckResult> VerifySchemaAsync(CancellationToken cancellationToken = default)
    {
        var schema = PgIdentifier.RequireSchema(_options.SchemaName);
        var connection = await PostgresEventStore.Source(_options.ConnectionString!).OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        return await PostgresSchemaProbe.CheckAsync(
            connection,
            expectedFormat: null,
            schema,
            stampTable: null,
            stampComponent: null,
            [
                new(PostgresSnapshotSchema.EventTable(_options), _events),
                new(PostgresSnapshotSchema.DcbTable(_options), _dcb)
            ],
            [],
            [],
            [],
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Loads the plaintext load-query tags stored beside the hashed id, or null when no snapshot exists.
    /// </summary>
    public async Task<IReadOnlyList<string>?> LoadDcbSnapshotTagsAsync(string dcbId, CancellationToken ct = default)
    {
        var connection = await OpenAsync(ct).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var command = new NpgsqlCommand($"SELECT tags FROM {_dcb} WHERE dcb_id = @id", connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("id", dcbId);
        var result = await command.ExecuteScalarAsync(ct).ConfigureAwait(false);
        if (result is null or DBNull)
            return null;
        return (string[])result;
    }

    /// <inheritdoc/>
    public async Task<(TState? State, SnapshotInfo? Info)> LoadDcbSnapshotAsync<TState>(
        string dcbId, CancellationToken ct = default)
    {
        try
        {
            var connection = await OpenAsync(ct).ConfigureAwait(false);
            await using var connectionDisposal = connection.ConfigureAwait(false);
            var command = new NpgsqlCommand(
                $"""
                SELECT global_position, taken_at, state_data, checksum
                FROM {_dcb} WHERE dcb_id = @id
                """,
                connection);
            await using var commandDisposal = command.ConfigureAwait(false);
            command.Parameters.AddWithValue("id", dcbId);
            var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
            await using var readerDisposal = reader.ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                return (default, null);

            var seq = reader.GetInt64(0);
            var taken = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
            var data = (byte[])reader.GetValue(2);
            var checksum = reader.GetString(3).Trim();
            if (!ChecksumMatches(data, checksum))
            {
                if (_logger is not null)
                    PostgresSnapshotStoreLog.DcbChecksumMismatch(_logger, dcbId);
                return (default, null);
            }

            var state = JsonSerializer.Deserialize<TState>(data, JsonOptions);
            if (state is null)
                return (default, null);
            return (state, new SnapshotInfo(Version: 0, GlobalSequence: seq, TakenAtUtc: taken));
        }
        catch (JsonException ex)
        {
            if (_logger is not null)
                PostgresSnapshotStoreLog.DcbDeserializeFailed(_logger, ex, dcbId);
            return (default, null);
        }
        catch (NpgsqlException ex)
        {
            if (_logger is not null)
                PostgresSnapshotStoreLog.DcbLoadFailed(_logger, ex, dcbId);
            return (default, null);
        }
    }

    /// <inheritdoc/>
    public async Task SaveDcbSnapshotAsync<TState>(
        string dcbId,
        long globalSequence,
        TState state,
        byte[]? consistencyMarker = null,
        IReadOnlyList<string>? loadTags = null,
        CancellationToken ct = default)
    {
        var data = JsonSerializer.SerializeToUtf8Bytes(state, JsonOptions);
        var checksum = ComputeChecksum(data);
        var stateType = typeof(TState).FullName ?? typeof(TState).Name;
        var connection = await OpenAsync(ct).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var command = new NpgsqlCommand(
            $"""
            INSERT INTO {_dcb} AS s
                (dcb_id, global_position, taken_at, state_type, state_data, tags, consistency_marker, checksum)
            VALUES (@id, @seq, now(), @state_type, @data, @tags, @marker, @checksum)
            ON CONFLICT (dcb_id) DO UPDATE
            SET global_position = EXCLUDED.global_position,
                taken_at = EXCLUDED.taken_at,
                state_type = EXCLUDED.state_type,
                state_data = EXCLUDED.state_data,
                tags = EXCLUDED.tags,
                consistency_marker = EXCLUDED.consistency_marker,
                checksum = EXCLUDED.checksum
            """,
            connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("id", dcbId);
        command.Parameters.AddWithValue("seq", globalSequence);
        command.Parameters.AddWithValue("state_type", stateType);
        command.Parameters.Add(new NpgsqlParameter("data", NpgsqlDbType.Bytea) { Value = data });
        command.Parameters.Add(new NpgsqlParameter("tags", NpgsqlDbType.Array | NpgsqlDbType.Text)
        {
            Value = loadTags is null ? DBNull.Value : loadTags.ToArray()
        });
        command.Parameters.Add(new NpgsqlParameter("marker", NpgsqlDbType.Bytea)
        {
            Value = consistencyMarker is null ? DBNull.Value : consistencyMarker
        });
        command.Parameters.AddWithValue("checksum", checksum);
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        if (_logger is not null)
            PostgresSnapshotStoreLog.DcbSaved(_logger, dcbId, globalSequence);
    }

    /// <inheritdoc/>
    public async Task<(TState? State, SnapshotInfo? Info)> LoadSnapshotAsync<TState>(
        string streamId, CancellationToken ct = default)
    {
        try
        {
            var tenant = TenantKey.ForStream(streamId, _options.Tenancy, _options.SingleTenantId);
            var connection = await OpenAsync(ct).ConfigureAwait(false);
            await using var connectionDisposal = connection.ConfigureAwait(false);
            var command = new NpgsqlCommand(
                $"""
                SELECT e.version, e.global_position, e.taken_at, e.state_data, e.checksum
                FROM {_events} e
                JOIN {_streams} s ON s.stream_key = e.stream_key
                JOIN {_tenants} t ON t.tenant_key = s.tenant_key
                WHERE t.tenant_id = @tenant AND s.stream_id = @stream
                """,
                connection);
            await using var commandDisposal = command.ConfigureAwait(false);
            command.Parameters.AddWithValue("tenant", tenant);
            command.Parameters.AddWithValue("stream", streamId);
            var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
            await using var readerDisposal = reader.ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                return (default, null);

            var version = reader.GetInt64(0);
            var seq = reader.GetInt64(1);
            var taken = DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc);
            var data = (byte[])reader.GetValue(3);
            var checksum = reader.GetString(4).Trim();
            if (!ChecksumMatches(data, checksum))
            {
                if (_logger is not null)
                    PostgresSnapshotStoreLog.StreamChecksumMismatch(_logger, streamId);
                return (default, null);
            }

            var state = JsonSerializer.Deserialize<TState>(data, JsonOptions);
            if (state is null)
                return (default, null);
            return (state, new SnapshotInfo(version, seq, taken));
        }
        catch (JsonException ex)
        {
            if (_logger is not null)
                PostgresSnapshotStoreLog.StreamDeserializeFailed(_logger, ex, streamId);
            return (default, null);
        }
        catch (NpgsqlException ex)
        {
            if (_logger is not null)
                PostgresSnapshotStoreLog.StreamLoadFailed(_logger, ex, streamId);
            return (default, null);
        }
    }

    /// <inheritdoc/>
    public async Task SaveSnapshotAsync<TState>(
        string streamId,
        long version,
        long globalSequence,
        TState state,
        CancellationToken ct = default)
    {
        if (streamId.Length > PostgresEventStore.StreamIdMaxLength)
        {
            throw new ArgumentException(
                $"Stream id is {streamId.Length} characters. The store keeps stream ids to {PostgresEventStore.StreamIdMaxLength} characters so a stream can move between backends. Shorten the id.",
                nameof(streamId));
        }

        var data = JsonSerializer.SerializeToUtf8Bytes(state, JsonOptions);
        var checksum = ComputeChecksum(data);
        var stateType = typeof(TState).FullName ?? typeof(TState).Name;
        var connection = await OpenAsync(ct).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var streamKey = await EnsureStreamKeyAsync(connection, streamId, ct).ConfigureAwait(false);
        var command = new NpgsqlCommand(
            $"""
            INSERT INTO {_events}
                (stream_key, version, global_position, taken_at, state_type, state_data, checksum)
            VALUES (@stream_key, @version, @seq, now(), @state_type, @data, @checksum)
            ON CONFLICT (stream_key) DO UPDATE
            SET version = EXCLUDED.version,
                global_position = EXCLUDED.global_position,
                taken_at = EXCLUDED.taken_at,
                state_type = EXCLUDED.state_type,
                state_data = EXCLUDED.state_data,
                checksum = EXCLUDED.checksum
            """,
            connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("stream_key", streamKey);
        command.Parameters.AddWithValue("version", version);
        command.Parameters.AddWithValue("seq", globalSequence);
        command.Parameters.AddWithValue("state_type", stateType);
        command.Parameters.Add(new NpgsqlParameter("data", NpgsqlDbType.Bytea) { Value = data });
        command.Parameters.AddWithValue("checksum", checksum);
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        if (_logger is not null)
            PostgresSnapshotStoreLog.StreamSaved(_logger, streamId, version, globalSequence);
    }

    /// <inheritdoc/>
    public async Task DeleteSnapshotAsync(string streamId, CancellationToken ct = default)
    {
        var tenant = TenantKey.ForStream(streamId, _options.Tenancy, _options.SingleTenantId);
        var connection = await OpenAsync(ct).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var command = new NpgsqlCommand(
            $"""
            DELETE FROM {_events} e
            USING {_streams} s, {_tenants} t
            WHERE e.stream_key = s.stream_key AND t.tenant_key = s.tenant_key
              AND t.tenant_id = @tenant AND s.stream_id = @id;
            DELETE FROM {_dcb} WHERE dcb_id = @id;
            """,
            connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("tenant", tenant);
        command.Parameters.AddWithValue("id", streamId);
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async Task DeleteAllSnapshotsAsync(CancellationToken ct = default)
    {
        var connection = await OpenAsync(ct).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var command = new NpgsqlCommand($"DELETE FROM {_events}; DELETE FROM {_dcb};", connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async Task<SnapshotInfo?> GetSnapshotInfoAsync(string streamId, CancellationToken ct = default)
    {
        var tenant = TenantKey.ForStream(streamId, _options.Tenancy, _options.SingleTenantId);
        var connection = await OpenAsync(ct).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var command = new NpgsqlCommand(
            $"""
            SELECT e.version, e.global_position, e.taken_at FROM {_events} e
            JOIN {_streams} s ON s.stream_key = e.stream_key
            JOIN {_tenants} t ON t.tenant_key = s.tenant_key
            WHERE t.tenant_id = @tenant AND s.stream_id = @id
            UNION ALL
            SELECT 0::bigint, global_position, taken_at FROM {_dcb} WHERE dcb_id = @id
            """,
            connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("tenant", tenant);
        command.Parameters.AddWithValue("id", streamId);
        var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            return null;
        return new SnapshotInfo(
            reader.GetInt64(0),
            reader.GetInt64(1),
            DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc));
    }

    /// <inheritdoc/>
    public async IAsyncEnumerable<string> EnumerateSnapshotStreamsAsync(
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        var connection = await OpenAsync(ct).ConfigureAwait(false);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        var command = new NpgsqlCommand(
            $"""
            SELECT s.stream_id FROM {_events} e
            JOIN {_streams} s ON s.stream_key = e.stream_key
            UNION ALL
            SELECT dcb_id FROM {_dcb}
            """,
            connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
            yield return reader.GetString(0).Trim();
    }

    /// <summary>
    /// Returns the stream key. The tenant and the stream are read first, and a
    /// row is inserted only when it is missing, so a save for an existing stream
    /// draws no identity value. A new streams row has <c>current_version</c> -1
    /// and no events, the same as the SQL Server snapshot store, so a later append
    /// that expects a new stream still succeeds.
    /// </summary>
    private async Task<long> EnsureStreamKeyAsync(
        NpgsqlConnection connection,
        string streamId,
        CancellationToken cancellationToken)
    {
        var tenant = TenantKey.ForStream(streamId, _options.Tenancy, _options.SingleTenantId);

        var existing = await ScalarAsync(
            connection,
            $"""
            SELECT s.stream_key
            FROM {_streams} AS s
            JOIN {_tenants} AS t ON t.tenant_key = s.tenant_key
            WHERE t.tenant_id = @tenant AND s.stream_id = @stream
            """,
            command =>
            {
                command.Parameters.AddWithValue("tenant", tenant);
                command.Parameters.AddWithValue("stream", streamId);
            },
            cancellationToken).ConfigureAwait(false);
        if (existing is not null)
            return Convert.ToInt64(existing, CultureInfo.InvariantCulture);

        var tenantKey = await EnsureTenantKeyAsync(connection, tenant, cancellationToken).ConfigureAwait(false);
        var parsed = StreamId.Parse(streamId);
        Guid? aggregateId = Guid.TryParse(parsed.Id, out var guid) ? guid : null;
        var created = await ScalarAsync(
            connection,
            $"""
            INSERT INTO {_streams} (
                tenant_key, stream_id, aggregate_type, aggregate_id,
                current_version, last_global_position, created_at, last_event_at, event_count, status)
            VALUES (
                @tenant_key, @stream, @aggregate_type, @aggregate_id,
                -1, 0, now(), now(), 0, 'Active')
            ON CONFLICT (tenant_key, stream_id) DO NOTHING
            RETURNING stream_key
            """,
            command =>
            {
                command.Parameters.AddWithValue("tenant_key", tenantKey);
                command.Parameters.AddWithValue("stream", streamId);
                command.Parameters.AddWithValue("aggregate_type", parsed.Type);
                command.Parameters.Add(new NpgsqlParameter("aggregate_id", NpgsqlDbType.Uuid) { Value = (object?)aggregateId ?? DBNull.Value });
            },
            cancellationToken).ConfigureAwait(false);
        if (created is not null)
            return Convert.ToInt64(created, CultureInfo.InvariantCulture);

        // Another writer created the stream between the read and the insert.
        var raced = await ScalarAsync(
            connection,
            $"SELECT stream_key FROM {_streams} WHERE tenant_key = @tenant_key AND stream_id = @stream",
            command =>
            {
                command.Parameters.AddWithValue("tenant_key", tenantKey);
                command.Parameters.AddWithValue("stream", streamId);
            },
            cancellationToken).ConfigureAwait(false);
        return Convert.ToInt64(raced, CultureInfo.InvariantCulture);
    }

    private async Task<int> EnsureTenantKeyAsync(NpgsqlConnection connection, string tenant, CancellationToken cancellationToken)
    {
        var selectSql = $"SELECT tenant_key FROM {_tenants} WHERE tenant_id = @tenant";
        void Bind(NpgsqlCommand command) => command.Parameters.AddWithValue("tenant", tenant);

        var key = await ScalarAsync(connection, selectSql, Bind, cancellationToken).ConfigureAwait(false);
        if (key is not null)
            return Convert.ToInt32(key, CultureInfo.InvariantCulture);

        key = await ScalarAsync(
            connection,
            $"INSERT INTO {_tenants} (tenant_id) VALUES (@tenant) ON CONFLICT (tenant_id) DO NOTHING RETURNING tenant_key",
            Bind,
            cancellationToken).ConfigureAwait(false);
        key ??= await ScalarAsync(connection, selectSql, Bind, cancellationToken).ConfigureAwait(false);
        return Convert.ToInt32(key, CultureInfo.InvariantCulture);
    }

    private static async Task<object?> ScalarAsync(
        NpgsqlConnection connection,
        string sql,
        Action<NpgsqlCommand> bind,
        CancellationToken cancellationToken)
    {
        var command = new NpgsqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        bind(command);
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is DBNull ? null : result;
    }

    private async Task GrantAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var app = new NpgsqlConnectionStringBuilder(_options.ConnectionString).Username;
        var ownerSource = string.IsNullOrWhiteSpace(_options.MigrationConnectionString)
            ? _options.ConnectionString!
            : _options.MigrationConnectionString;
        var owner = new NpgsqlConnectionStringBuilder(ownerSource).Username;
        if (string.IsNullOrWhiteSpace(app) || string.Equals(app, owner, StringComparison.Ordinal))
            return;

        var schema = PgIdentifier.Quote(PgIdentifier.RequireSchema(_options.SchemaName));
        var role = PgIdentifier.Quote(app);
        var command = new NpgsqlCommand(
            $"""
            GRANT USAGE ON SCHEMA {schema} TO {role};
            GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO {role};
            """,
            connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private ValueTask<NpgsqlConnection> OpenAsync(CancellationToken cancellationToken)
        => PostgresEventStore.Source(_options.ConnectionString!).OpenConnectionAsync(cancellationToken);

    private static string ComputeChecksum(byte[] data)
        => Convert.ToHexString(SHA256.HashData(data)).ToLowerInvariant();

    private static bool ChecksumMatches(byte[] data, string stored)
        => string.Equals(ComputeChecksum(data), stored, StringComparison.Ordinal);
}
