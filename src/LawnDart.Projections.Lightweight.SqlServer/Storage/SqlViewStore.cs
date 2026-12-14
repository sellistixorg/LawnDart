using System.Text.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using LawnDart;
using LawnDart.Projections.Storage;
using LawnDart.Sql;

namespace LawnDart.Projections.Lightweight.SqlServer;

/// <summary>
/// SQL Server view store. One row per projection instance in <c>projection_views</c>.
/// </summary>
public class SqlViewStore : IViewStore
{
    internal const int ViewChunkSize = 250;

    private readonly string _connectionString;
    private readonly ILogger<SqlViewStore>? _logger;
    private readonly string _schemaName;
    private readonly string _qualifiedTableName;

    /// <summary>Schema-qualified <c>projection_views</c> table.</summary>
    internal string QualifiedTableName => _qualifiedTableName;

    /// <summary>Schema that owns <c>projection_views</c>.</summary>
    internal string SchemaName => _schemaName;

    /// <summary>
    /// Creates a SQL Server view store.
    /// </summary>
    /// <param name="connectionString">SQL Server connection string.</param>
    /// <param name="logger">Optional logger.</param>
    /// <param name="schemaName">
    /// SQL schema that owns <c>projection_views</c>. Null or whitespace uses <c>lawndart</c>.
    /// Pass <c>dbo</c> to keep that schema.
    /// </param>
    public SqlViewStore(
        string connectionString,
        ILogger<SqlViewStore>? logger = null,
        string? schemaName = null)
    {
        _connectionString = connectionString ?? throw new ArgumentNullException(nameof(connectionString));
        _logger = logger;
        _schemaName = string.IsNullOrWhiteSpace(schemaName) ? SqlServerProjectionSchema.DefaultSchemaName : schemaName;
        _qualifiedTableName = SqlIdentifier.Qualify(_schemaName, SqlServerProjectionSchema.ViewsTable);
    }

    /// <inheritdoc/>
    public async Task SaveViewAsync(
        string projectionType,
        string instanceId,
        string viewData,
        long checkpoint,
        CancellationToken cancellationToken = default)
    {
        const int maxRetries = 3;
        var retryCount = 0;

        while (retryCount < maxRetries)
        {
            try
            {
                var connection = new SqlConnection(_connectionString);
                await using var connectionDisposal = connection.ConfigureAwait(false);
                await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

                var sql = $@"
                    UPDATE {_qualifiedTableName}
                    SET view_data = @ViewData,
                        [checkpoint] = @Checkpoint,
                        last_updated = @LastUpdated
                    WHERE projection_type = @ProjectionType
                      AND instance_id = @InstanceId;

                    IF @@ROWCOUNT = 0
                    BEGIN
                        INSERT INTO {_qualifiedTableName} (projection_type, instance_id, view_data, [checkpoint], last_updated)
                        VALUES (@ProjectionType, @InstanceId, @ViewData, @Checkpoint, @LastUpdated);
                    END";

                var command = new SqlCommand(sql, connection);
                await using var commandDisposal = command.ConfigureAwait(false);
                command.Parameters.AddWithValue("@ProjectionType", projectionType);
                command.Parameters.AddWithValue("@InstanceId", instanceId);
                command.Parameters.AddWithValue("@ViewData", viewData);
                command.Parameters.AddWithValue("@Checkpoint", checkpoint);
                command.Parameters.AddWithValue("@LastUpdated", DateTime.UtcNow);

                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

                if (_logger is not null)
                    SqlViewStoreLog.ViewSaved(_logger, projectionType, instanceId, viewData?.Length ?? 0, checkpoint);
                return;
            }
            catch (SqlException sqlEx) when (
                (sqlEx.Number == 2627 || sqlEx.Number == 2 || sqlEx.Number == 10053) &&
                retryCount < maxRetries - 1)
            {
                retryCount++;
                var delay = TimeSpan.FromMilliseconds(50 * Math.Pow(2, retryCount));
                var errorType = sqlEx.Number == 2627 ? "Primary key violation" : "Connection pool timeout";
                if (_logger is not null)
                    SqlViewStoreLog.ViewSaveRetry(
                        _logger, errorType, retryCount, maxRetries, projectionType, instanceId, delay.TotalMilliseconds);
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
            catch (SqlException sqlEx)
            {
                if (_logger is not null)
                    SqlViewStoreLog.ViewSaveSqlFailed(
                        _logger, sqlEx, projectionType, instanceId,
                        sqlEx.Number, sqlEx.Message, sqlEx.State, sqlEx.Class,
                        sqlEx.Procedure, sqlEx.LineNumber,
                        viewData?.Length ?? 0, instanceId?.Length ?? 0,
                        new SqlConnectionStringBuilder(_connectionString).InitialCatalog,
                        retryCount);
                throw;
            }
            catch (Exception ex)
            {
                if (_logger is not null)
                    SqlViewStoreLog.ViewSaveFailed(
                        _logger, ex, projectionType, instanceId, ex.GetType().FullName, ex.Message,
                        viewData?.Length ?? 0, instanceId?.Length ?? 0, retryCount);
                throw;
            }
        }
    }

    /// <summary>
    /// Writes view rows with one <c>OPENJSON</c> <c>MERGE</c> per chunk of 250.
    /// Duplicate instance ids keep the last row.
    /// </summary>
    /// <inheritdoc/>
    public async Task SaveViewsAsync(
        string projectionType,
        IReadOnlyList<(string InstanceId, string ViewData, long Checkpoint)> views,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(views);
        if (views.Count == 0)
            return;

        if (views.Count == 1)
        {
            var single = views[0];
            await SaveViewAsync(
                projectionType,
                single.InstanceId,
                single.ViewData,
                single.Checkpoint,
                cancellationToken).ConfigureAwait(false);
            return;
        }

        var items = Dedupe(views);
        for (var offset = 0; offset < items.Count; offset += ViewChunkSize)
        {
            var count = Math.Min(ViewChunkSize, items.Count - offset);
            var chunk = items.GetRange(offset, count);
            await SaveViewsChunkAsync(projectionType, chunk, cancellationToken).ConfigureAwait(false);
        }

        if (_logger is not null)
            SqlViewStoreLog.ViewsSaved(_logger, items.Count, projectionType);
    }

    /// <summary>
    /// Writes <paramref name="rows"/> on an open transaction. Duplicate instance ids keep the last row.
    /// </summary>
    internal async Task SaveViewsInTransactionAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string projectionType,
        IReadOnlyList<(string InstanceId, string ViewData, long Checkpoint)> rows,
        DateTime updated,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(rows);
        if (rows.Count == 0)
            return;

        var items = Dedupe(rows);
        for (var offset = 0; offset < items.Count; offset += ViewChunkSize)
        {
            var count = Math.Min(ViewChunkSize, items.Count - offset);
            var chunk = items.GetRange(offset, count);
            await ExecuteMergeAsync(connection, transaction, projectionType, chunk, updated, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task SaveViewsChunkAsync(
        string projectionType,
        IReadOnlyList<BulkViewRow> chunk,
        CancellationToken cancellationToken)
    {
        const int maxRetries = 3;
        var retryCount = 0;

        while (retryCount < maxRetries)
        {
            try
            {
                var connection = new SqlConnection(_connectionString);
                await using var connectionDisposal = connection.ConfigureAwait(false);
                await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
                await ExecuteMergeAsync(
                    connection,
                    transaction: null,
                    projectionType,
                    chunk,
                    DateTime.UtcNow,
                    cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (SqlException sqlEx) when (
                (sqlEx.Number == 2627 || sqlEx.Number == 2 || sqlEx.Number == 10053) &&
                retryCount < maxRetries - 1)
            {
                retryCount++;
                var delay = TimeSpan.FromMilliseconds(50 * Math.Pow(2, retryCount));
                if (_logger is not null)
                    SqlViewStoreLog.ViewsSaveRetry(
                        _logger, retryCount, maxRetries, projectionType, chunk.Count, delay.TotalMilliseconds, sqlEx.Number);
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                if (_logger is not null)
                    SqlViewStoreLog.ViewsSaveFailed(_logger, ex, projectionType, chunk.Count, retryCount);
                throw;
            }
        }

        throw new InvalidOperationException(
            $"Bulk view save for '{projectionType}' failed after {maxRetries} retries.");
    }

    private async Task ExecuteMergeAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string projectionType,
        IReadOnlyList<BulkViewRow> chunk,
        DateTime updated,
        CancellationToken cancellationToken)
    {
        var json = JsonSerializer.Serialize(chunk);
        var command = transaction is null
            ? new SqlCommand(MergeSql(_qualifiedTableName), connection)
            : new SqlCommand(MergeSql(_qualifiedTableName), connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("@ProjectionType", projectionType);
        command.Parameters.AddWithValue("@Json", json);
        command.Parameters.AddWithValue("@LastUpdated", updated);
        command.CommandTimeout = Math.Max(command.CommandTimeout, 120);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    internal static string MergeSql(string qualifiedTable)
        => $@"
            MERGE {qualifiedTable} AS target
            USING (
                SELECT
                    @ProjectionType AS projection_type,
                    instance_id,
                    view_data,
                    [checkpoint]
                FROM OPENJSON(@Json)
                WITH (
                    instance_id nvarchar(500) '$.InstanceId',
                    view_data nvarchar(max) '$.ViewData',
                    [checkpoint] bigint '$.Checkpoint'
                )
            ) AS source
            ON target.projection_type = source.projection_type
               AND target.instance_id = source.instance_id
            WHEN MATCHED THEN
                UPDATE SET
                    view_data = source.view_data,
                    [checkpoint] = source.[checkpoint],
                    last_updated = @LastUpdated
            WHEN NOT MATCHED THEN
                INSERT (projection_type, instance_id, view_data, [checkpoint], last_updated)
                VALUES (source.projection_type, source.instance_id, source.view_data, source.[checkpoint], @LastUpdated);";

    internal static List<BulkViewRow> Dedupe(
        IReadOnlyList<(string InstanceId, string ViewData, long Checkpoint)> views)
    {
        var deduped = new Dictionary<string, (string ViewData, long Checkpoint)>(views.Count, StringComparer.Ordinal);
        foreach (var (instanceId, viewData, checkpoint) in views)
            deduped[instanceId] = (viewData, checkpoint);

        var items = new List<BulkViewRow>(deduped.Count);
        foreach (var pair in deduped)
            items.Add(new BulkViewRow(pair.Key, pair.Value.ViewData, pair.Value.Checkpoint));
        return items;
    }

    /// <inheritdoc/>
    public async Task<string?> GetViewAsync(
        string projectionType,
        string instanceId,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = $@"
            SELECT view_data
            FROM {_qualifiedTableName}
            WHERE projection_type = @ProjectionType AND instance_id = @InstanceId";

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("@ProjectionType", projectionType);
        command.Parameters.AddWithValue("@InstanceId", instanceId);

        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result as string;
    }

    /// <inheritdoc/>
    public async Task<IEnumerable<(string InstanceId, string ViewData)>> GetViewsByTypeAsync(
        string projectionType,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = $@"
            SELECT instance_id, view_data
            FROM {_qualifiedTableName}
            WHERE projection_type = @ProjectionType
            ORDER BY last_updated DESC";

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("@ProjectionType", projectionType);

        var results = new List<(string, string)>();
        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            results.Add((reader.GetString(0), reader.GetString(1)));

        return results;
    }

    /// <inheritdoc/>
    public async Task DeleteViewAsync(
        string projectionType,
        string instanceId,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = $@"
            DELETE FROM {_qualifiedTableName}
            WHERE projection_type = @ProjectionType AND instance_id = @InstanceId";

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("@ProjectionType", projectionType);
        command.Parameters.AddWithValue("@InstanceId", instanceId);

        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        _logger?.LogDebug("Deleted view from SQL: {ProjectionType}:{InstanceId}", projectionType, instanceId);
    }

    /// <inheritdoc/>
    public async Task<(string ViewData, long Checkpoint)?> GetViewWithCheckpointAsync(
        string projectionType,
        string instanceId,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = $@"
            SELECT view_data, [checkpoint]
            FROM {_qualifiedTableName}
            WHERE projection_type = @ProjectionType AND instance_id = @InstanceId";

        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("@ProjectionType", projectionType);
        command.Parameters.AddWithValue("@InstanceId", instanceId);

        var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var viewData = reader.GetString(0);
            var checkpoint = reader.GetInt64(1);
            if (_logger is not null)
                SqlViewStoreLog.ViewRetrieved(_logger, projectionType, instanceId, checkpoint);
            return (viewData, checkpoint);
        }

        return null;
    }

    /// <inheritdoc/>
    public async Task DeleteAllViewsAsync(
        string projectionType,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var sql = $"DELETE FROM {_qualifiedTableName} WHERE projection_type = @ProjectionType";
        var command = new SqlCommand(sql, connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.AddWithValue("@ProjectionType", projectionType);

        var rows = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        _logger?.LogDebug("Deleted {Rows} view row(s) for {ProjectionType}", rows, projectionType);
    }

    /// <summary>
    /// Creates <c>projection_views</c>, <c>projection_checkpoints</c>, and the format 7 stamp when they are missing.
    /// A later call leaves the rows.
    /// </summary>
    /// <remarks>
    /// Run this from a deploy job, a migration step, or an admin tool, once per deploy.
    /// Normal app startup should not call it. The same work runs from
    /// <see cref="SqlCheckpointStore.InitializeSchemaAsync"/>.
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

    internal sealed record BulkViewRow(string InstanceId, string ViewData, long Checkpoint);
}
