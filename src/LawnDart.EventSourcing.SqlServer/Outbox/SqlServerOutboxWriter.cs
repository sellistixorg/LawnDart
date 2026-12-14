using System.Data;
using System.Globalization;
using LawnDart;
using LawnDart.EventSourcing.Outbox;
using LawnDart.Outbox;
using LawnDart.Sql;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;

namespace LawnDart.EventSourcing.SqlServer.Outbox;

/// <summary>
/// SQL Server outbox writer.
/// Appends that enable the outbox write rows in the append batch.
/// This type claims, finishes, and deletes those rows.
/// </summary>
public class SqlServerOutboxWriter : IOutboxWriter
{
    /// <summary>Outbox format this writer creates. Stamped in <c>schema_info</c>.</summary>
    internal const string CurrentSchemaFormat = "7";

    private readonly TimeSpan _claimLease;
    private readonly TimeSpan _sentRetention;
    private readonly string _connectionString;
    private readonly string? _migrationConnectionString;
    private readonly string _tableName;
    private readonly string _schemaName;
    private readonly ILogger<SqlServerOutboxWriter>? _logger;
    private readonly string _qualifiedTableName;

    internal string QualifiedTableName => _qualifiedTableName;

    private int ClaimLeaseSeconds =>
        _claimLease <= TimeSpan.Zero
            ? 0
            : (int)Math.Min(int.MaxValue, Math.Ceiling(_claimLease.TotalSeconds));

    private string MigrationConnectionString =>
        string.IsNullOrWhiteSpace(_migrationConnectionString)
            ? _connectionString
            : _migrationConnectionString;

    /// <summary>
    /// Creates a writer. <paramref name="claimLease"/> defaults to 30 seconds.
    /// <see cref="TimeSpan.Zero"/> lets the next poll claim the row again.
    /// SQL Server stores whole seconds, rounded up.
    /// <paramref name="sentRetention"/> defaults to 7 days.
    /// <see cref="TimeSpan.Zero"/> deletes a row when it is marked sent.
    /// <see cref="Timeout.InfiniteTimeSpan"/> keeps sent rows.
    /// </summary>
    /// <param name="connectionString">Connection for claims and updates.</param>
    /// <param name="tableName">Outbox table. Default <c>outbox</c>.</param>
    /// <param name="logger">Optional logger.</param>
    /// <param name="schemaName">Schema. Default <c>dbo</c>.</param>
    /// <param name="claimLease">How long a claim hides the row. Null uses 30 seconds.</param>
    /// <param name="migrationConnectionString">
    /// Optional setup connection for <see cref="InitializeSchemaAsync"/>.
    /// When null, <paramref name="connectionString"/> creates the table.
    /// </param>
    /// <param name="sentRetention">How long a sent row is kept. Null uses 7 days.</param>
    public SqlServerOutboxWriter(
        string connectionString,
        string tableName = "outbox",
        ILogger<SqlServerOutboxWriter>? logger = null,
        string schemaName = "dbo",
        TimeSpan? claimLease = null,
        string? migrationConnectionString = null,
        TimeSpan? sentRetention = null)
    {
        _claimLease = claimLease ?? TimeSpan.FromSeconds(30);
        _sentRetention = OutboxRetention.Normalize(sentRetention);
        _connectionString = connectionString ?? throw new ArgumentNullException(nameof(connectionString));
        _migrationConnectionString = migrationConnectionString;
        _tableName = tableName;
        _schemaName = string.IsNullOrWhiteSpace(schemaName) ? "dbo" : schemaName;
        _logger = logger;
        _qualifiedTableName = SqlIdentifier.Qualify(_schemaName, _tableName);
    }

    /// <inheritdoc/>
    public async Task WriteAsync(OutboxMessage message, CancellationToken cancellationToken = default)
    {
        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await WriteAsync(connection, null, message, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async Task WriteBatchAsync(IEnumerable<OutboxMessage> messages, CancellationToken cancellationToken = default)
    {
        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        using var transaction = connection.BeginTransaction();
        try
        {
            foreach (var message in messages)
                await WriteAsync(connection, transaction, message, cancellationToken).ConfigureAwait(false);

            transaction.Commit();
        }
        catch
        {
            transaction.Rollback();
            throw;
        }
    }

    /// <summary>
    /// Writes a message using an existing connection and optional transaction.
    /// This allows outbox writes to participate in the event store transaction.
    /// <see cref="OutboxMessage.SequencePosition"/> must be the event's stored position.
    /// </summary>
    public async Task WriteAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        OutboxMessage message,
        CancellationToken cancellationToken = default)
    {
        var sql = $@"
            INSERT INTO {_qualifiedTableName} (
                global_position, event_id, event_type, schema_version, codec_id, payload, metadata, created_at,
                attempts, stream_id
            )
            VALUES (
                @SequencePosition, @Id, @EventType, @SchemaVersion, @CodecId, @Payload, @Metadata, @CreatedAt,
                @Attempts, @StreamId
            )";

        using var command = new SqlCommand(sql, connection, transaction);
        command.Parameters.Add("@SequencePosition", SqlDbType.BigInt).Value = message.SequencePosition;
        command.Parameters.Add("@Id", SqlDbType.UniqueIdentifier).Value = message.Id;
        command.Parameters.Add("@EventType", SqlDbType.NVarChar, 500).Value = message.EventType;
        command.Parameters.Add("@SchemaVersion", SqlDbType.Int).Value = message.SchemaVersion;
        command.Parameters.Add("@CodecId", SqlDbType.TinyInt).Value = message.CodecId;
        command.Parameters.Add(PayloadParameter("@Payload", message.Payload));
        command.Parameters.Add("@Metadata", SqlDbType.NVarChar, -1).Value = message.Metadata;
        command.Parameters.Add("@CreatedAt", SqlDbType.DateTime2).Value = message.CreatedAt;
        command.Parameters.Add("@Attempts", SqlDbType.Int).Value = message.Attempts;
        command.Parameters.Add("@StreamId", SqlDbType.NVarChar, 500).Value = message.StreamId;

        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        _logger?.LogDebug("Wrote outbox message {MessageId} at position {SequencePosition}", message.Id, message.SequencePosition);
    }

    /// <inheritdoc/>
    public async Task<IReadOnlyList<OutboxMessage>> GetUnprocessedAsync(int batchSize, CancellationToken cancellationToken = default)
    {
        var pendingIndex = SqlIdentifier.Quote(SqlServerOutboxSchema.PendingIndex(_tableName));
        // The filtered index is eligible, and a clustered scan is cheaper on a small
        // table, so the optimizer skips it. The hint keeps the claim on that index.
        var sql = $@"
            DECLARE @now datetime2 = SYSUTCDATETIME();
            ;WITH claim AS (
                SELECT TOP (@BatchSize) *
                FROM {_qualifiedTableName} WITH (UPDLOCK, READPAST, ROWLOCK, INDEX({pendingIndex}))
                WHERE processed_at IS NULL
                  AND dead_lettered_at IS NULL
                  AND (claimed_until IS NULL OR claimed_until <= @now)
                ORDER BY global_position
            )
            UPDATE claim
            SET claimed_until = DATEADD(second, @LeaseSeconds, @now)
            OUTPUT
                inserted.global_position, inserted.event_id, inserted.event_type, inserted.payload, inserted.metadata,
                inserted.created_at, inserted.processed_at, inserted.attempts, inserted.last_error, inserted.last_attempt_at,
                inserted.stream_id, inserted.dead_lettered_at, inserted.schema_version, inserted.codec_id, inserted.published_to;";

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var command = new SqlCommand(sql, connection, transaction);
            command.Parameters.Add("@BatchSize", SqlDbType.Int).Value = batchSize;
            command.Parameters.Add("@LeaseSeconds", SqlDbType.Int).Value = ClaimLeaseSeconds;
            var messages = new List<OutboxMessage>();
            using (var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
            {
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    messages.Add(ReadMessage(reader));
            }

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            return messages;
        }
        catch
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc/>
    public async Task<IReadOnlyList<OutboxMessage>> GetDeadLetteredAsync(int batchSize, CancellationToken cancellationToken = default)
    {
        var sql = $@"
            SELECT TOP (@BatchSize)
                global_position, event_id, event_type, payload, metadata, created_at, processed_at,
                attempts, last_error, last_attempt_at, stream_id, dead_lettered_at,
                schema_version, codec_id, published_to
            FROM {_qualifiedTableName}
            WHERE dead_lettered_at IS NOT NULL
            ORDER BY global_position ASC";

        return await QueryMessagesAsync(sql, batchSize, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async Task MarkAsProcessedAsync(long sequencePosition, CancellationToken cancellationToken = default)
    {
        var sql = OutboxRetention.DeletesOnMark(_sentRetention)
            ? $@"
            DELETE FROM {_qualifiedTableName}
            WHERE global_position = @Position
              AND dead_lettered_at IS NULL"
            : $@"
            UPDATE {_qualifiedTableName}
            SET processed_at = SYSUTCDATETIME(),
                claimed_until = NULL
            WHERE global_position = @Position";

        await ExecutePositionAsync(sql, sequencePosition, cancellationToken).ConfigureAwait(false);
        _logger?.LogDebug("Marked outbox position {SequencePosition} as processed", sequencePosition);
    }

    /// <inheritdoc/>
    public async Task RecordFailureAsync(
        long sequencePosition, string error, long publishedTo = 0, CancellationToken cancellationToken = default)
    {
        var sql = $@"
            UPDATE {_qualifiedTableName}
            SET attempts = attempts + 1,
                published_to = published_to | @PublishedTo,
                last_error = @LastError,
                last_attempt_at = SYSUTCDATETIME(),
                claimed_until = NULL
            WHERE global_position = @Position";

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using var command = new SqlCommand(sql, connection);
        command.Parameters.Add("@LastError", SqlDbType.NVarChar, -1).Value = error;
        command.Parameters.Add("@PublishedTo", SqlDbType.BigInt).Value = publishedTo;
        command.Parameters.Add("@Position", SqlDbType.BigInt).Value = sequencePosition;
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        _logger?.LogWarning("Recorded failure for outbox position {SequencePosition}: {Error}", sequencePosition, error);
    }

    /// <inheritdoc/>
    public async Task MarkAsDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default)
    {
        var sql = $@"
            UPDATE {_qualifiedTableName}
            SET dead_lettered_at = SYSUTCDATETIME()
            WHERE global_position = @Position AND dead_lettered_at IS NULL";

        await ExecutePositionAsync(sql, sequencePosition, cancellationToken).ConfigureAwait(false);
        _logger?.LogWarning("Dead-lettered outbox position {SequencePosition}", sequencePosition);
    }

    /// <inheritdoc/>
    public async Task<bool> ResetDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default)
    {
        var sql = $@"
            UPDATE {_qualifiedTableName}
            SET dead_lettered_at = NULL,
                attempts = 0
            WHERE global_position = @Position AND dead_lettered_at IS NOT NULL AND processed_at IS NULL";

        var updated = await ExecutePositionAsync(sql, sequencePosition, cancellationToken).ConfigureAwait(false);
        if (updated > 0)
            _logger?.LogInformation("Reset dead-lettered outbox position {SequencePosition}", sequencePosition);
        return updated > 0;
    }

    /// <inheritdoc/>
    public async Task<int> ResetAllDeadLetteredAsync(CancellationToken cancellationToken = default)
    {
        var sql = $@"
            UPDATE {_qualifiedTableName}
            SET dead_lettered_at = NULL,
                attempts = 0
            WHERE dead_lettered_at IS NOT NULL AND processed_at IS NULL";

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using var command = new SqlCommand(sql, connection);
        var updated = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        _logger?.LogInformation("Reset {Count} dead-lettered outbox messages", updated);
        return updated;
    }

    /// <inheritdoc/>
    public async Task<int> DeleteSentAsync(int batchSize, CancellationToken cancellationToken = default)
    {
        if (batchSize < 1)
            throw new ArgumentOutOfRangeException(nameof(batchSize), batchSize, "Batch size must be at least 1.");
        if (OutboxRetention.KeepsForever(_sentRetention))
            return 0;

        var (days, milliseconds) = OutboxRetention.Split(_sentRetention);
        var sql = $@"
            DELETE TOP (@BatchSize) FROM {_qualifiedTableName} WITH (ROWLOCK, READPAST)
            WHERE processed_at IS NOT NULL
              AND processed_at < DATEADD(millisecond, -@RetentionMs, DATEADD(day, -@RetentionDays, SYSUTCDATETIME()))";

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using var command = new SqlCommand(sql, connection);
        command.Parameters.Add("@BatchSize", SqlDbType.Int).Value = batchSize;
        command.Parameters.Add("@RetentionDays", SqlDbType.Int).Value = days;
        command.Parameters.Add("@RetentionMs", SqlDbType.Int).Value = milliseconds;
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Moves one sent row's processed time back by <paramref name="age"/>, using the database clock.
    /// </summary>
    internal async Task AgeSentRowAsync(long sequencePosition, TimeSpan age, CancellationToken cancellationToken = default)
    {
        var (days, milliseconds) = OutboxRetention.Split(age);
        var sql = $@"
            UPDATE {_qualifiedTableName}
            SET processed_at = DATEADD(millisecond, -@AgeMs, DATEADD(day, -@AgeDays, SYSUTCDATETIME()))
            WHERE global_position = @Position AND processed_at IS NOT NULL";
        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using var command = new SqlCommand(sql, connection);
        command.Parameters.Add("@Position", SqlDbType.BigInt).Value = sequencePosition;
        command.Parameters.Add("@AgeDays", SqlDbType.Int).Value = days;
        command.Parameters.Add("@AgeMs", SqlDbType.Int).Value = milliseconds;
        var updated = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        if (updated != 1)
            throw new InvalidOperationException($"Outbox position {sequencePosition.ToString(CultureInfo.InvariantCulture)} is not a sent row.");
    }

    /// <summary>Counts the rows in this outbox table.</summary>
    internal async Task<int> CountRowsAsync(CancellationToken cancellationToken = default)
    {
        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using var command = new SqlCommand($"SELECT COUNT(*) FROM {_qualifiedTableName}", connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Reads the outbox format stamp, the outbox table, and both indexes.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Whether the outbox schema matches, which stamp was found, and any missing objects.</returns>
    /// <remarks>
    /// This method does not create or change objects. It uses the connection passed to the constructor,
    /// not the setup connection.
    /// Call it at startup. <see cref="SchemaCheckResult.ThrowIfMismatch"/> throws when the result does not match.
    /// A stamp that is not 7 is reported as the found format, and the missing list says to recreate the outbox table.
    /// </remarks>
    public async Task<SchemaCheckResult> VerifySchemaAsync(CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var disposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.RequireViewDefinitionAsync(connection, _schemaName, cancellationToken).ConfigureAwait(false);
        var check = await SqlServerOutboxSchema.CheckAsync(connection, _schemaName, _tableName, cancellationToken).ConfigureAwait(false);
        return SchemaCheckResult.FromRead(CurrentSchemaFormat, check.FoundFormat, check.Problems);
    }

    /// <summary>
    /// Initializes the outbox table. A format 7 table is left in place.
    /// Any other stamp is refused and nothing is changed.
    /// </summary>
    /// <remarks>
    /// Run this from a deploy step. Normal app startup should not call it.
    /// When a setup connection was passed to the constructor, this method uses that connection.
    /// </remarks>
    public async Task InitializeSchemaAsync(CancellationToken cancellationToken = default)
    {
        var schemaSql = $@"
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '{SqlIdentifier.Literal(_schemaName)}')
            BEGIN
                EXEC('CREATE SCHEMA {SqlIdentifier.Literal(SqlIdentifier.Quote(_schemaName))} AUTHORIZATION dbo');
            END";

        using var connection = new SqlConnection(MigrationConnectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using (var schemaCmd = new SqlCommand(schemaSql, connection))
            await schemaCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

        using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await SqlServerOutboxSchema.EnsureAsync(
                connection, transaction, _schemaName, _tableName, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            if (transaction.Connection is not null)
            {
                try
                {
                    await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception)
                {
                }
            }

            throw;
        }

        _logger?.LogInformation("Outbox schema initialized");
    }

    private async Task<IReadOnlyList<OutboxMessage>> QueryMessagesAsync(
        string sql, int batchSize, CancellationToken cancellationToken)
    {
        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using var command = new SqlCommand(sql, connection);
        command.Parameters.Add("@BatchSize", SqlDbType.Int).Value = batchSize;
        var messages = new List<OutboxMessage>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            messages.Add(ReadMessage(reader));
        return messages;
    }

    private async Task<int> ExecutePositionAsync(string sql, long sequencePosition, CancellationToken cancellationToken)
    {
        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using var command = new SqlCommand(sql, connection);
        command.Parameters.Add("@Position", SqlDbType.BigInt).Value = sequencePosition;
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static OutboxMessage ReadMessage(SqlDataReader reader)
        => new()
        {
            Id = reader.GetGuid(reader.GetOrdinal("event_id")),
            EventType = reader.GetString(reader.GetOrdinal("event_type")),
            SchemaVersion = reader.GetInt32(reader.GetOrdinal("schema_version")),
            CodecId = reader.GetByte(reader.GetOrdinal("codec_id")),
            Payload = (byte[])reader.GetValue(reader.GetOrdinal("payload")),
            Metadata = reader.GetString(reader.GetOrdinal("metadata")),
            CreatedAt = reader.GetDateTime(reader.GetOrdinal("created_at")),
            ProcessedAt = reader.IsDBNull(reader.GetOrdinal("processed_at"))
                ? null
                : reader.GetDateTime(reader.GetOrdinal("processed_at")),
            Attempts = reader.GetInt32(reader.GetOrdinal("attempts")),
            LastError = reader.IsDBNull(reader.GetOrdinal("last_error"))
                ? null
                : reader.GetString(reader.GetOrdinal("last_error")),
            LastAttemptAt = reader.IsDBNull(reader.GetOrdinal("last_attempt_at"))
                ? null
                : reader.GetDateTime(reader.GetOrdinal("last_attempt_at")),
            StreamId = reader.GetString(reader.GetOrdinal("stream_id")),
            SequencePosition = reader.GetInt64(reader.GetOrdinal("global_position")),
            DeadLetteredAt = reader.IsDBNull(reader.GetOrdinal("dead_lettered_at"))
                ? null
                : reader.GetDateTime(reader.GetOrdinal("dead_lettered_at")),
            PublishedTo = reader.GetInt64(reader.GetOrdinal("published_to"))
        };

    internal static SqlParameter PayloadParameter(string name, ReadOnlyMemory<byte> payload)
    {
        var bytes = payload.IsEmpty ? Array.Empty<byte>() : payload.ToArray();
        return new SqlParameter(name, SqlDbType.VarBinary, -1) { Value = bytes };
    }
}
