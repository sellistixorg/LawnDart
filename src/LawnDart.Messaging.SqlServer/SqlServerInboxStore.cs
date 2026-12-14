using System.Data;
using System.Globalization;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using LawnDart;
using LawnDart.Sql;

namespace LawnDart.Messaging.SqlServer;

/// <summary>
/// SQL Server <see cref="IInboxStore"/>. Dedup rows survive process restarts and are
/// visible to every instance that uses the same table.
/// </summary>
public sealed class SqlServerInboxStore : IInboxStore
{
    /// <summary>Maximum characters stored in <c>message_id</c>.</summary>
    public const int MaxKeyLength = 256;

    private readonly string _connectionString;
    private readonly string _schemaName;
    private readonly string _tableName;
    private readonly string _qualifiedTableName;
    private readonly MessagingOptions _messagingOptions;
    private readonly ILogger<SqlServerInboxStore>? _logger;

    /// <summary>
    /// Creates a store from options. <see cref="MessagingOptions.InboxDeduplicationWindow"/>
    /// decides which rows <see cref="IsProcessedAsync"/> still treats as processed.
    /// </summary>
    /// <param name="options">Connection string, schema, and table.</param>
    /// <param name="messagingOptions">Dedup window.</param>
    /// <param name="logger">Optional logger.</param>
    public SqlServerInboxStore(
        IOptions<SqlServerInboxStoreOptions> options,
        IOptions<MessagingOptions> messagingOptions,
        ILogger<SqlServerInboxStore>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(messagingOptions);

        var inbox = options.Value;
        if (string.IsNullOrWhiteSpace(inbox.ConnectionString))
            throw new ArgumentException("Connection string must not be null or whitespace.", nameof(options));

        _connectionString = inbox.ConnectionString;
        _schemaName = string.IsNullOrWhiteSpace(inbox.SchemaName) ? "lawndart" : inbox.SchemaName;
        _tableName = string.IsNullOrWhiteSpace(inbox.TableName) ? "inbox" : inbox.TableName;
        _qualifiedTableName = SqlIdentifier.Qualify(_schemaName, _tableName);
        _messagingOptions = messagingOptions.Value;
        _logger = logger;
    }

    internal string QualifiedTableName => _qualifiedTableName;

    internal string SchemaNameLiteral => SqlIdentifier.Literal(_schemaName);

    internal string TableNameLiteral => SqlIdentifier.Literal(_tableName);

    internal string QualifiedSchemaInfo => SqlIdentifier.Qualify(_schemaName, SqlServerInboxSchema.SchemaInfoTableName);

    internal string QuotedPrimaryKey => SqlIdentifier.Quote(SqlServerInboxSchema.PrimaryKey(_tableName));

    internal string QuotedMessageIdUnique => SqlIdentifier.Quote(SqlServerInboxSchema.MessageIdUnique(_tableName));

    internal string QuotedProcessedAtIndex => SqlIdentifier.Quote(SqlServerInboxSchema.ProcessedAtIndex(_tableName));

    /// <inheritdoc />
    public async Task<bool> IsProcessedAsync(string messageId, CancellationToken cancellationToken = default)
    {
        ValidateKey(messageId);

        var sql = $"""
            SELECT CASE WHEN EXISTS (
                SELECT 1
                FROM {_qualifiedTableName}
                WHERE [message_id] = @MessageId AND [processed_at] >= @Cutoff
            ) THEN 1 ELSE 0 END
            """;

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using var command = new SqlCommand(sql, connection);
        AddKey(command, messageId);
        command.Parameters.Add("@Cutoff", SqlDbType.DateTimeOffset).Value = Cutoff();

        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return Convert.ToInt32(result, CultureInfo.InvariantCulture) == 1;
    }

    /// <inheritdoc />
    public async Task MarkProcessedAsync(
        string messageId,
        DateTimeOffset processedAt,
        CancellationToken cancellationToken = default)
    {
        ValidateKey(messageId);

        var sql = $"""
            MERGE {_qualifiedTableName} WITH (HOLDLOCK) AS target
            USING (SELECT @MessageId AS [message_id]) AS source
            ON target.[message_id] = source.[message_id]
            WHEN MATCHED THEN
                UPDATE SET [processed_at] = @ProcessedAt, [claimed_at] = NULL
            WHEN NOT MATCHED THEN
                INSERT ([message_id], [processed_at]) VALUES (@MessageId, @ProcessedAt);
            """;

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        const int maxAttempts = 5;
        for (var attempt = 1; ; attempt++)
        {
            using var transaction = (SqlTransaction)await connection
                .BeginTransactionAsync(cancellationToken)
                .ConfigureAwait(false);
            try
            {
                using var command = new SqlCommand(sql, connection, transaction);
                AddKey(command, messageId);
                command.Parameters.Add("@ProcessedAt", SqlDbType.DateTimeOffset).Value = processedAt;
                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (SqlException ex) when (attempt < maxAttempts && ex.Number is 2627 or 2601 or 1205)
            {
                await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                _logger?.LogDebug(
                    ex,
                    "Retrying inbox mark after SQL error {Number} (attempt {Attempt})",
                    ex.Number,
                    attempt);
            }
        }
    }

    /// <summary>
    /// Creates the schema, <c>schema_info</c>, and the inbox table when they are missing.
    /// A second call is a no-op when the table is already format 7.
    /// An existing table with another stamp throws <see cref="IncompatibleInboxSchemaException"/> and is not changed.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <remarks>
    /// Run this from a deploy step. Normal app startup should not call it.
    /// <c>schema_info</c> is created only when it is missing, so the inbox and the event store
    /// can be initialized in either order in the same schema.
    /// </remarks>
    public async Task InitializeSchemaAsync(CancellationToken cancellationToken = default)
    {
        var schemaSql = $@"
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '{SqlIdentifier.Literal(_schemaName)}')
            BEGIN
                EXEC('CREATE SCHEMA {SqlIdentifier.Literal(SqlIdentifier.Quote(_schemaName))} AUTHORIZATION dbo');
            END";

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        using (var schemaCmd = new SqlCommand(schemaSql, connection))
            await schemaCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

        using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await SqlServerInboxSchema.EnsureAsync(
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

        _logger?.LogInformation("Inbox schema initialized for {Table}", _qualifiedTableName);
    }

    /// <summary>
    /// Reads the inbox format stamp and the inbox table.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Whether the inbox schema matches, which stamp was found, and any missing objects.</returns>
    /// <remarks>
    /// This method does not create or change objects. Call it at startup.
    /// The stamp is the <c>schema_info</c> row for component <c>inbox</c>.
    /// A stamp that is not 7 is reported as the found format, and the missing list says to recreate the inbox table.
    /// <see cref="SchemaCheckResult.ThrowIfMismatch"/> throws when the result does not match.
    /// </remarks>
    public async Task<SchemaCheckResult> VerifySchemaAsync(CancellationToken cancellationToken = default)
    {
        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await SqlSchemaProbe.RequireViewDefinitionAsync(connection, _schemaName, cancellationToken).ConfigureAwait(false);
        var check = await SqlServerInboxSchema.CheckAsync(connection, _schemaName, _tableName, cancellationToken).ConfigureAwait(false);
        return SchemaCheckResult.FromRead(SqlServerInboxSchema.FormatText(), check.FoundFormat, check.Problems);
    }

    /// <summary>
    /// Deletes rows older than <see cref="MessagingOptions.InboxDeduplicationWindow"/>.
    /// Each pass deletes up to 1000 rows. A row another session has locked stays until a later call.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token. A cancel between passes leaves rows already deleted.</param>
    /// <returns>The number of rows deleted.</returns>
    public async Task<int> PurgeExpiredAsync(CancellationToken cancellationToken = default)
    {
        // claimed_at is not in the processed_at index, so the read looks up the clustered row.
        // READPAST then skips a row whose clustered key another session has locked.
        var sql = $"""
            WITH batch AS (
                SELECT TOP (@BatchSize) [id]
                FROM {_qualifiedTableName} WITH (ROWLOCK, UPDLOCK, READPAST)
                WHERE [processed_at] < @Cutoff
                  AND [claimed_at] IS NULL
            )
            DELETE target
            FROM {_qualifiedTableName} AS target
            INNER JOIN batch ON target.[id] = batch.[id];
            """;

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var cutoff = Cutoff();
        var total = 0;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            using var command = new SqlCommand(sql, connection);
            command.Parameters.Add("@BatchSize", SqlDbType.Int).Value = SqlServerInboxSchema.PurgeBatchSize;
            command.Parameters.Add("@Cutoff", SqlDbType.DateTimeOffset).Value = cutoff;
            var deleted = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            total += deleted;
            if (deleted < SqlServerInboxSchema.PurgeBatchSize)
                break;
        }

        _logger?.LogInformation("Purged {Count} expired inbox row(s) from {Table}", total, _qualifiedTableName);
        return total;
    }

    /// <inheritdoc />
    public async Task<bool> TryClaimAsync(string messageId, CancellationToken cancellationToken = default)
    {
        ValidateKey(messageId);
        var now = DateTimeOffset.UtcNow;
        var lease = _messagingOptions.InboxClaimLease;
        var leaseCutoff = lease > TimeSpan.Zero ? now - lease : DateTimeOffset.MaxValue;

        var sql = $"""
            DECLARE @processed DATETIMEOFFSET(7);
            DECLARE @claimed DATETIMEOFFSET(7);
            SELECT @processed = [processed_at], @claimed = [claimed_at]
            FROM {_qualifiedTableName} WITH (UPDLOCK, HOLDLOCK)
            WHERE [message_id] = @MessageId;

            IF @@ROWCOUNT = 0
            BEGIN
                INSERT INTO {_qualifiedTableName} ([message_id], [claimed_at]) VALUES (@MessageId, @Now);
                SELECT 1;
                RETURN;
            END

            IF @processed IS NOT NULL AND @processed >= @Cutoff
            BEGIN
                SELECT 0;
                RETURN;
            END

            IF @claimed IS NOT NULL AND @claimed >= @LeaseCutoff AND @processed IS NULL
            BEGIN
                SELECT 0;
                RETURN;
            END

            UPDATE {_qualifiedTableName}
            SET [claimed_at] = @Now, [processed_at] = NULL
            WHERE [message_id] = @MessageId;
            SELECT 1;
            """;

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var command = new SqlCommand(sql, connection, transaction);
            AddKey(command, messageId);
            command.Parameters.Add("@Now", SqlDbType.DateTimeOffset).Value = now;
            command.Parameters.Add("@Cutoff", SqlDbType.DateTimeOffset).Value = Cutoff();
            command.Parameters.Add("@LeaseCutoff", SqlDbType.DateTimeOffset).Value = leaseCutoff;
            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            return Convert.ToInt32(result, CultureInfo.InvariantCulture) == 1;
        }
        catch
        {
            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async Task ReleaseClaimAsync(string messageId, CancellationToken cancellationToken = default)
    {
        ValidateKey(messageId);
        var sql = $"""
            DELETE FROM {_qualifiedTableName}
            WHERE [message_id] = @MessageId AND [processed_at] IS NULL
            """;

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        using var command = new SqlCommand(sql, connection);
        AddKey(command, messageId);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private DateTimeOffset Cutoff()
        => DateTimeOffset.UtcNow - _messagingOptions.InboxDeduplicationWindow;

    private static void ValidateKey(string messageId)
    {
        if (string.IsNullOrEmpty(messageId))
            throw new ArgumentException("Inbox key must not be null or empty.", nameof(messageId));
        if (messageId.Length > MaxKeyLength)
        {
            throw new ArgumentException(
                $"Inbox key is {messageId.Length} characters. SQL Server inbox keys must be {MaxKeyLength} characters or fewer.",
                nameof(messageId));
        }
    }

    private static void AddKey(SqlCommand command, string messageId)
        => command.Parameters.Add("@MessageId", SqlDbType.NVarChar, MaxKeyLength).Value = messageId;
}
