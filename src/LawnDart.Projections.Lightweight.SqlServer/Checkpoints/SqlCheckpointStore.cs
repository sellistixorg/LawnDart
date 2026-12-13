using System.Collections.Concurrent;
using System.Data;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using LawnDart;
using LawnDart.Projections;
using LawnDart.Projections.Checkpoints;
using LawnDart.Projections.Lightweight.Hosting;
using LawnDart.Projections.Storage;
using LawnDart.Sql;

namespace LawnDart.Projections.Lightweight.SqlServer;

/// <summary>
/// SQL Server checkpoint store. A save keeps the stored position when the new
/// position is older. When this copy took the lead, the save also has to carry
/// the epoch it started with.
/// </summary>
public class SqlCheckpointStore : ICheckpointStore, IAtomicProjectionFlush
{
    private readonly string _connectionString;
    private readonly ILogger<SqlCheckpointStore>? _logger;
    private readonly string _schemaName;
    private readonly string _qualifiedTableName;
    private readonly IViewStore _viewStore;
    private readonly ConcurrentDictionary<(string Type, int Node), long> _epochs = new();
    private int _failNextFlush;

    /// <summary>
    /// Runs after the checkpoint reset and before the view delete, inside the
    /// same transaction. Tests use this to save from a waiting copy in that gap.
    /// </summary>
    internal Func<SqlConnection, SqlTransaction, CancellationToken, Task>? BeforeDeletingViews { get; set; }

    /// <summary>Schema-qualified <c>projection_checkpoints</c> table.</summary>
    internal string QualifiedTableName => _qualifiedTableName;

    /// <summary>Schema that owns <c>projection_checkpoints</c>.</summary>
    internal string SchemaName => _schemaName;

    /// <summary>
    /// Creates a checkpoint store. Call <see cref="InitializeSchemaAsync"/> from a deploy or admin step before the first write.
    /// </summary>
    /// <param name="connectionString">SQL Server connection string.</param>
    /// <param name="viewStore">View store used for stream checkpoint reads and for view rows in a flush.</param>
    /// <param name="logger">Optional logger.</param>
    /// <param name="schemaName">
    /// SQL schema that owns <c>projection_checkpoints</c>. Null or whitespace uses <c>lawndart</c>.
    /// Pass <c>dbo</c> to keep that schema.
    /// </param>
    public SqlCheckpointStore(
        string connectionString,
        IViewStore viewStore,
        ILogger<SqlCheckpointStore>? logger = null,
        string? schemaName = null)
    {
        _connectionString = connectionString ?? throw new ArgumentNullException(nameof(connectionString));
        _viewStore = viewStore ?? throw new ArgumentNullException(nameof(viewStore));
        _logger = logger;
        _schemaName = string.IsNullOrWhiteSpace(schemaName) ? SqlServerProjectionSchema.DefaultSchemaName : schemaName;
        _qualifiedTableName = SqlIdentifier.Qualify(_schemaName, SqlServerProjectionSchema.CheckpointsTable);
    }

    /// <summary>
    /// Creates <c>projection_views</c>, <c>projection_checkpoints</c>, and the format 7 stamp when they are missing.
    /// A later call leaves the rows.
    /// </summary>
    /// <remarks>
    /// Run this from a deploy job, a migration step, or an admin tool, once per deploy.
    /// Normal app startup should not call it. The same work runs from
    /// <see cref="SqlViewStore.InitializeSchemaAsync"/>.
    /// </remarks>
    public async Task InitializeSchemaAsync(CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await SqlServerProjectionSchema.EnsureAsync(connection, _schemaName, cancellationToken).ConfigureAwait(false);
        _logger?.LogInformation("Initialized SQL Server projection schema {SchemaName}.", _schemaName);
    }

    /// <summary>
    /// Reads <c>projection_views</c>, <c>projection_checkpoints</c>, and the <c>projections</c> stamp.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A match when the stamp is format 7 and the tables and index are present.</returns>
    /// <remarks>
    /// This method does not create or change objects. Call it at startup.
    /// <see cref="SchemaCheckResult.ThrowIfMismatch"/> throws when the result does not match.
    /// </remarks>
    public async Task<SchemaCheckResult> VerifySchemaAsync(CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var disposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        return await SqlServerProjectionSchema.VerifyAsync(connection, _schemaName, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The next <see cref="SaveViewsAndCheckpointAsync"/> writes the views and then throws
    /// before the checkpoint write. Both stay as they were. Used by tests.
    /// </summary>
    internal void FailNextFlushAfterViews() => Interlocked.Exchange(ref _failNextFlush, 1);

    /// <summary>Remembers the epoch this copy must send on later checkpoint saves.</summary>
    internal void BindLeaderEpoch(string projectionType, int nodeId, long epoch)
        => _epochs[(projectionType, nodeId)] = epoch;

    /// <summary>
    /// Maps SQL error 51001 to <see cref="ProjectionLeadershipLostException"/>.
    /// Any other error is returned unchanged.
    /// </summary>
    internal static Exception MapFlushException(Exception exception)
    {
        if (exception is SqlException { Number: 51001 } sql)
            return new ProjectionLeadershipLostException(sql.Message, sql);
        return exception;
    }

    /// <inheritdoc/>
    public async Task<ProjectionCheckpoint?> GetCheckpointAsync(
        string projectionType,
        int nodeId,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = $@"
            SELECT projection_type, node_id, last_position, last_updated, total_events
            FROM {_qualifiedTableName}
            WHERE projection_type = @ProjectionType AND node_id = @NodeId AND last_position >= 0";

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("@ProjectionType", projectionType);
        command.Parameters.AddWithValue("@NodeId", nodeId);

        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            return ReadCheckpoint(reader);

        return null;
    }

    /// <inheritdoc/>
    public async Task SaveCheckpointAsync(
        ProjectionCheckpoint checkpoint,
        CancellationToken cancellationToken = default)
    {
        const int maxRetries = 3;
        var retryCount = 0;

        while (retryCount < maxRetries)
        {
            try
            {
                await SaveViewsAndCheckpointAsync(
                    checkpoint.ProjectionType,
                    [],
                    checkpoint,
                    cancellationToken).ConfigureAwait(false);

                if (_logger is not null)
                    SqlCheckpointStoreLog.CheckpointSaved(
                        _logger, checkpoint.ProjectionType, checkpoint.NodeId, checkpoint.LastSequencePosition);
                return;
            }
            catch (ProjectionLeadershipLostException)
            {
                throw;
            }
            catch (SqlException sqlEx) when (
                (sqlEx.Number == 2 || sqlEx.Number == 10053) &&
                retryCount < maxRetries - 1)
            {
                retryCount++;
                var delay = TimeSpan.FromMilliseconds(50 * Math.Pow(2, retryCount));
                if (_logger is not null)
                    SqlCheckpointStoreLog.CheckpointSaveRetry(
                        _logger, retryCount, maxRetries, checkpoint.ProjectionType, checkpoint.NodeId, delay.TotalMilliseconds);
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                if (_logger is not null)
                    SqlCheckpointStoreLog.CheckpointSaveFailed(
                        _logger, ex, checkpoint.ProjectionType, checkpoint.NodeId,
                        ex.GetType().FullName, ex.Message, retryCount);
                throw;
            }
        }
    }

    /// <inheritdoc/>
    public async Task SaveViewsAndCheckpointAsync(
        string projectionType,
        IReadOnlyList<(string InstanceId, string ViewData, long Checkpoint)> views,
        ProjectionCheckpoint checkpoint,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(views);
        ArgumentNullException.ThrowIfNull(checkpoint);
        var rows = views.Count == 0
            ? new List<SqlViewStore.BulkViewRow>()
            : SqlViewStore.Dedupe(views);
        var requireEpoch = _epochs.TryGetValue((projectionType, checkpoint.NodeId), out var epoch);

        if (Interlocked.Exchange(ref _failNextFlush, 0) == 1)
        {
            var failing = new SqlConnection(_connectionString);
            await using var failingDisposal = failing.ConfigureAwait(false);
            await failing.OpenAsync(cancellationToken).ConfigureAwait(false);
            var failingTransaction = (SqlTransaction)await failing.BeginTransactionAsync(
                IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
            await using var failingTransactionDisposal = failingTransaction.ConfigureAwait(false);
            if (rows.Count > 0)
            {
                await ViewStore().SaveViewsInTransactionAsync(
                    failing, failingTransaction, projectionType, RowsOf(rows), checkpoint.LastUpdated, cancellationToken).ConfigureAwait(false);
            }

            throw new InvalidOperationException(
                "The flush stopped after the view writes. Views and the checkpoint are unchanged.");
        }

        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var transaction = (SqlTransaction)await connection.BeginTransactionAsync(
            IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        await using var transactionDisposal = transaction.ConfigureAwait(false);
        var committed = false;
        try
        {
            await ExecuteAsync(connection, transaction, "SET XACT_ABORT ON;", cancellationToken).ConfigureAwait(false);
            if (requireEpoch)
                await RequireEpochAsync(connection, transaction, projectionType, checkpoint.NodeId, epoch, cancellationToken).ConfigureAwait(false);
            if (rows.Count > 0)
            {
                await ViewStore().SaveViewsInTransactionAsync(
                    connection, transaction, projectionType, RowsOf(rows), checkpoint.LastUpdated, cancellationToken).ConfigureAwait(false);
            }

            if (requireEpoch)
                await UpdateFencedCheckpointAsync(connection, transaction, projectionType, checkpoint, epoch, cancellationToken).ConfigureAwait(false);
            else
                await MergeCheckpointAsync(connection, transaction, projectionType, checkpoint, cancellationToken).ConfigureAwait(false);

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            committed = true;
        }
        catch (SqlException ex) when (ex.Number == 51001)
        {
            throw new ProjectionLeadershipLostException(ex.Message, ex);
        }
        finally
        {
            if (!committed)
                await RollbackQuietAsync(transaction).ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    public async Task<IEnumerable<ProjectionCheckpoint>> GetCheckpointsForProjectionAsync(
        string projectionType,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = $@"
            SELECT projection_type, node_id, last_position, last_updated, total_events
            FROM {_qualifiedTableName}
            WHERE projection_type = @ProjectionType AND last_position >= 0
            ORDER BY node_id";

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("@ProjectionType", projectionType);
        return await ReadAllAsync(command, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async Task<IEnumerable<ProjectionCheckpoint>> GetAllCheckpointsAsync(
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = $@"
            SELECT projection_type, node_id, last_position, last_updated, total_events
            FROM {_qualifiedTableName}
            WHERE last_position >= 0
            ORDER BY projection_type, node_id";

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        return await ReadAllAsync(command, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async Task<long?> GetStreamCheckpointAsync(
        string projectionType,
        string streamId,
        CancellationToken cancellationToken = default)
    {
        var result = await _viewStore.GetViewWithCheckpointAsync(
            projectionType, streamId, cancellationToken).ConfigureAwait(false);

        if (result.HasValue)
        {
            if (_logger is not null)
                SqlCheckpointStoreLog.StreamCheckpointRetrieved(
                    _logger, projectionType, streamId, result.Value.Checkpoint);
            return result.Value.Checkpoint;
        }

        return null;
    }

    /// <inheritdoc/>
    public Task SaveStreamCheckpointAsync(
        string projectionType,
        string streamId,
        long sequencePosition,
        CancellationToken cancellationToken = default)
    {
        if (_logger is not null)
            SqlCheckpointStoreLog.StreamCheckpointSaveNoOp(_logger, projectionType, streamId, sequencePosition);
        return Task.CompletedTask;
    }

    /// <summary>
    /// Sets the checkpoint position below zero and adds 1 to <c>leader_epoch</c>.
    /// The row stays. A later save that still has the old epoch is rejected.
    /// </summary>
    /// <inheritdoc/>
    public Task DeleteCheckpointAsync(
        string projectionType,
        int? nodeId = null,
        CancellationToken cancellationToken = default)
        => ResetCheckpointsAsync(connection: null, transaction: null, projectionType, nodeId, cancellationToken);

    /// <summary>
    /// Sets every checkpoint for <paramref name="projectionType"/> below zero, raises its epoch,
    /// and deletes its views. Both happen in one transaction. The checkpoint is cleared first.
    /// </summary>
    internal async Task ClearCheckpointAndViewsAsync(
        string projectionType,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var transaction = (SqlTransaction)await connection.BeginTransactionAsync(
            IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        await using var transactionDisposal = transaction.ConfigureAwait(false);
        await ExecuteAsync(connection, transaction, "SET XACT_ABORT ON;", cancellationToken).ConfigureAwait(false);
        await ResetCheckpointsAsync(connection, transaction, projectionType, nodeId: null, cancellationToken).ConfigureAwait(false);
        if (BeforeDeletingViews is { } beforeViews)
            await beforeViews(connection, transaction, cancellationToken).ConfigureAwait(false);

        var views = ViewStore();
        var deleteViews = $"DELETE FROM {views.QualifiedTableName} WHERE projection_type = @type";
        var command = new SqlCommand(deleteViews, connection, transaction);
        await using (command.ConfigureAwait(false))
        {
            command.Parameters.AddWithValue("@type", projectionType);
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task RequireEpochAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string projectionType,
        int nodeId,
        long epoch,
        CancellationToken cancellationToken)
    {
        var sql = $@"
            DECLARE @current bigint;
            SELECT @current = leader_epoch
            FROM {_qualifiedTableName} WITH (UPDLOCK, HOLDLOCK)
            WHERE projection_type = @type AND node_id = @node;

            IF @@ROWCOUNT = 0 OR @current IS NULL OR @current <> @epoch
            BEGIN
                DECLARE @stored nvarchar(30) = COALESCE(CONVERT(nvarchar(30), @current), N'');
                DECLARE @msg nvarchar(2048) =
                    N'The checkpoint for ' + @type + N' on node ' + CONVERT(nvarchar(11), @node) +
                    N' was not saved. This copy started with epoch ' + CONVERT(nvarchar(30), @epoch) +
                    N' and the stored epoch is ' + @stored +
                    N'. Another copy has taken the lead.';
                THROW 51001, @msg, 1;
            END";
        var command = new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("@type", projectionType);
        command.Parameters.AddWithValue("@node", nodeId);
        command.Parameters.AddWithValue("@epoch", epoch);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task UpdateFencedCheckpointAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string projectionType,
        ProjectionCheckpoint checkpoint,
        long epoch,
        CancellationToken cancellationToken)
    {
        var sql = $@"
            UPDATE {_qualifiedTableName}
            SET last_position = @pos,
                last_updated = @updated,
                total_events = @total
            WHERE projection_type = @type
              AND node_id = @node
              AND leader_epoch = @epoch
              AND last_position <= @pos";
        var command = new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        AddCheckpointParameters(command, projectionType, checkpoint);
        command.Parameters.AddWithValue("@epoch", epoch);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task MergeCheckpointAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string projectionType,
        ProjectionCheckpoint checkpoint,
        CancellationToken cancellationToken)
    {
        var sql = $@"
            MERGE {_qualifiedTableName} AS target
            USING (SELECT @type AS projection_type, @node AS node_id) AS source
            ON target.projection_type = source.projection_type AND target.node_id = source.node_id
            WHEN MATCHED AND target.last_position <= @pos THEN
                UPDATE SET
                    last_position = @pos,
                    last_updated = @updated,
                    total_events = @total
            WHEN NOT MATCHED THEN
                INSERT (projection_type, node_id, last_position, last_updated, total_events, leader_epoch)
                VALUES (@type, @node, @pos, @updated, @total, 0);";
        var command = new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        AddCheckpointParameters(command, projectionType, checkpoint);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task ResetCheckpointsAsync(
        SqlConnection? connection,
        SqlTransaction? transaction,
        string projectionType,
        int? nodeId,
        CancellationToken cancellationToken)
    {
        var ownsConnection = connection is null;
        if (connection is null)
        {
            connection = new SqlConnection(_connectionString);
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        }

        try
        {
            var sql = nodeId.HasValue
                ? $"""
                  UPDATE {_qualifiedTableName}
                  SET last_position = -1, total_events = 0, last_updated = SYSUTCDATETIME(), leader_epoch = leader_epoch + 1
                  WHERE projection_type = @type AND node_id = @node
                  """
                : $"""
                  UPDATE {_qualifiedTableName}
                  SET last_position = -1, total_events = 0, last_updated = SYSUTCDATETIME(), leader_epoch = leader_epoch + 1
                  WHERE projection_type = @type
                  """;
            var command = transaction is null
                ? new SqlCommand(sql, connection)
                : new SqlCommand(sql, connection, transaction);
            await using var commandDisposal = command.ConfigureAwait(false);
            command.Parameters.AddWithValue("@type", projectionType);
            if (nodeId.HasValue)
                command.Parameters.AddWithValue("@node", nodeId.Value);
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            _logger?.LogDebug(
                "Reset checkpoint for {ProjectionType} (nodeId={NodeId})",
                projectionType,
                nodeId?.ToString() ?? "all");
        }
        finally
        {
            if (ownsConnection)
                await connection.DisposeAsync().ConfigureAwait(false);
        }
    }

    private SqlViewStore ViewStore()
        => _viewStore as SqlViewStore
            ?? throw new InvalidOperationException("SqlCheckpointStore writes views through a SqlViewStore.");

    private static List<(string InstanceId, string ViewData, long Checkpoint)> RowsOf(
        List<SqlViewStore.BulkViewRow> rows)
    {
        var list = new List<(string, string, long)>(rows.Count);
        foreach (var row in rows)
            list.Add((row.InstanceId, row.ViewData, row.Checkpoint));
        return list;
    }

    private static void AddCheckpointParameters(SqlCommand command, string projectionType, ProjectionCheckpoint checkpoint)
    {
        command.Parameters.AddWithValue("@type", projectionType);
        command.Parameters.AddWithValue("@node", checkpoint.NodeId);
        command.Parameters.AddWithValue("@pos", checkpoint.LastSequencePosition);
        command.Parameters.AddWithValue("@updated", checkpoint.LastUpdated);
        command.Parameters.AddWithValue("@total", checkpoint.TotalEventsProcessed);
    }

    private static async Task ExecuteAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string sql,
        CancellationToken cancellationToken)
    {
        var command = new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task RollbackQuietAsync(SqlTransaction transaction)
    {
        try
        {
            await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The transaction is already finished.
        }
    }

    private static async Task<List<ProjectionCheckpoint>> ReadAllAsync(SqlCommand command, CancellationToken cancellationToken)
    {
        var list = new List<ProjectionCheckpoint>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            list.Add(ReadCheckpoint(reader));
        return list;
    }

    private static ProjectionCheckpoint ReadCheckpoint(SqlDataReader reader)
        => new()
        {
            ProjectionType = reader.GetString(0),
            NodeId = reader.GetInt32(1),
            LastSequencePosition = reader.GetInt64(2),
            LastUpdated = reader.GetDateTime(3),
            TotalEventsProcessed = reader.GetInt64(4)
        };
}
