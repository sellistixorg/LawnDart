using System.Data;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using LawnDart.Projections.Lightweight.Hosting;
using LawnDart.Sql;

namespace LawnDart.Projections.Lightweight.SqlServer;

/// <summary>
/// One running copy per projection per node number.
/// </summary>
/// <remarks>
/// This holds a session application lock. A second copy with the same node number
/// waits and logs a warning. If the holder's connection drops, the holder drops
/// its in-memory state and tries to take the lead again. The waiting copy takes
/// over while it waits. Each new leader stores a higher epoch on the checkpoint row.
/// A checkpoint save from a copy that started with an older epoch is rejected.
/// Set <see cref="SqlProjectionStoreOptions.EnableSingleRunnerLock"/> to false and
/// do not register this type to let every copy run.
/// </remarks>
public sealed class SqlProjectionRunnerLock : IProjectionRunnerLock
{
    private readonly SqlCheckpointStore _checkpoints;
    private readonly SqlProjectionStoreOptions _options;
    private readonly ILogger? _logger;

    /// <summary>Creates a lock that writes its epoch through <paramref name="checkpoints"/>.</summary>
    public SqlProjectionRunnerLock(
        SqlCheckpointStore checkpoints,
        SqlProjectionStoreOptions options,
        ILogger<SqlProjectionRunnerLock>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(checkpoints);
        ArgumentNullException.ThrowIfNull(options);
        options.EnsureValid();
        _checkpoints = checkpoints;
        _options = options;
        _logger = logger;
    }

    /// <inheritdoc/>
    public async Task<IProjectionRunnerLease> AcquireAsync(
        string projectionType,
        int nodeId,
        CancellationToken cancellationToken = default)
    {
        var resource = SqlProjectionLockResource.For(_options.SchemaName, projectionType, nodeId);
        var warned = false;
        var loggedSql = false;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var connection = new SqlConnection(Dedicated(_options.ConnectionString!));
            var handedOff = false;
            var opened = false;
            try
            {
                await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
                opened = true;
                var code = await AppLockAsync(connection, resource, timeoutMs: 0, cancellationToken).ConfigureAwait(false);
                if (code == -1)
                {
                    if (!warned)
                    {
                        warned = true;
                        if (_logger is not null)
                            SqlProjectionLockLog.WaitingForNode(_logger, projectionType, nodeId);
                    }

                    code = await AppLockAsync(connection, resource, timeoutMs: -1, cancellationToken).ConfigureAwait(false);
                }

                if (code is 0 or 1)
                {
                    var epoch = await RaiseEpochAsync(connection, projectionType, nodeId, cancellationToken).ConfigureAwait(false);
                    _checkpoints.BindLeaderEpoch(projectionType, nodeId, epoch);
                    var spid = await ReadSpidAsync(connection, cancellationToken).ConfigureAwait(false);
                    if (_logger is not null)
                        SqlProjectionLockLog.LockAcquired(_logger, projectionType, nodeId, epoch);
                    var lease = new SqlSessionLease(
                        connection, _logger, resource, projectionType, nodeId, epoch, spid, _options.LockProbeInterval);
                    lease.Start();
                    handedOff = true;
                    return lease;
                }

                await connection.DisposeAsync().ConfigureAwait(false);
                if (cancellationToken.IsCancellationRequested)
                    throw new OperationCanceledException(cancellationToken);
                await Task.Delay(TimeSpan.FromMilliseconds(50), cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                if (!handedOff)
                    await connection.DisposeAsync().ConfigureAwait(false);
                throw;
            }
            catch (Exception ex) when (cancellationToken.IsCancellationRequested && ex is not OperationCanceledException)
            {
                if (!handedOff)
                    await connection.DisposeAsync().ConfigureAwait(false);
                throw new OperationCanceledException(cancellationToken);
            }
            catch (Exception ex) when (IsRetryableAcquireFailure(ex, opened) && !cancellationToken.IsCancellationRequested)
            {
                if (!loggedSql)
                {
                    loggedSql = true;
                    if (_logger is not null)
                        SqlProjectionLockLog.LockRetry(
                            _logger, projectionType, nodeId, ex is SqlException sql ? sql.Number : 0);
                }

                if (!handedOff)
                    await connection.DisposeAsync().ConfigureAwait(false);
                await Task.Delay(TimeSpan.FromMilliseconds(50), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private async Task<long> RaiseEpochAsync(
        SqlConnection connection,
        string projectionType,
        int nodeId,
        CancellationToken cancellationToken)
    {
        var table = SqlIdentifier.Qualify(_options.SchemaName, SqlServerProjectionSchema.CheckpointsTable);
        var sql = $"""
            SET XACT_ABORT ON;
            DECLARE @out TABLE (epoch bigint);
            UPDATE {table} WITH (UPDLOCK, HOLDLOCK)
            SET leader_epoch = leader_epoch + 1
            OUTPUT inserted.leader_epoch INTO @out (epoch)
            WHERE projection_type = @type AND node_id = @node;

            IF NOT EXISTS (SELECT 1 FROM @out)
            BEGIN
                INSERT INTO {table}
                    (projection_type, node_id, last_position, last_updated, total_events, leader_epoch)
                OUTPUT inserted.leader_epoch INTO @out (epoch)
                VALUES (@type, @node, -1, SYSUTCDATETIME(), 0, 1);
            END

            SELECT epoch FROM @out;
            """;
        var transaction = (SqlTransaction)await connection.BeginTransactionAsync(
            IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        await using var transactionDisposal = transaction.ConfigureAwait(false);
        var command = new SqlCommand(sql, connection, transaction);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add("@type", SqlDbType.NVarChar, 200).Value = projectionType;
        command.Parameters.Add("@node", SqlDbType.Int).Value = nodeId;
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return Convert.ToInt64(result);
    }

    // OpenAsync reports a server that is still starting as SqlException, and also as
    // InvalidOperationException, IOException, SocketException, or TimeoutException.
    // Those other types are retried only while the connection is still closed.
    // After it is open, only SqlException is retried. That includes the command
    // timeout on the blocking lock wait, which surfaces as SqlException number -2.
    private static bool IsRetryableAcquireFailure(Exception ex, bool opened)
    {
        if (ex is SqlException)
            return true;
        return !opened && ex is InvalidOperationException
            or System.IO.IOException
            or TimeoutException
            or System.Net.Sockets.SocketException;
    }

    private static async Task<int> AppLockAsync(
        SqlConnection connection,
        string resource,
        int timeoutMs,
        CancellationToken cancellationToken)
    {
        var command = new SqlCommand(
            """
            DECLARE @result int;
            EXEC @result = sp_getapplock
                @Resource = @resource,
                @LockMode = N'Exclusive',
                @LockOwner = N'Session',
                @LockTimeout = @timeout,
                @DbPrincipal = N'public';
            SELECT @result;
            """,
            connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        if (timeoutMs < 0)
        {
            // A stopped server does not answer an infinite wait. This limit lets the
            // caller drop the connection and try again.
            command.CommandTimeout = 15;
        }
        command.Parameters.Add("@resource", SqlDbType.NVarChar, 255).Value = resource;
        command.Parameters.Add("@timeout", SqlDbType.Int).Value = timeoutMs;
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return Convert.ToInt32(result);
    }

    private static async Task<int> ReadSpidAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        var command = new SqlCommand("SELECT @@SPID", connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false));
    }

    private static string Dedicated(string connectionString)
    {
        var builder = new SqlConnectionStringBuilder(connectionString) { Pooling = false };
        return builder.ConnectionString;
    }
}

internal sealed class SqlSessionLease : IProjectionRunnerLease
{
    private readonly SqlConnection _connection;
    private readonly ILogger? _logger;
    private readonly string _resource;
    private readonly string _projectionType;
    private readonly int _nodeId;
    private readonly TimeSpan _interval;
    private readonly CancellationTokenSource _stop = new();
    private readonly SemaphoreSlim _gate = new(1, 1);
    private int _held = 1;
    private int _disposed;
    private Task? _probe;

    internal SqlSessionLease(
        SqlConnection connection,
        ILogger? logger,
        string resource,
        string projectionType,
        int nodeId,
        long epoch,
        int spid,
        TimeSpan interval)
    {
        _connection = connection;
        _logger = logger;
        _resource = resource;
        _projectionType = projectionType;
        _nodeId = nodeId;
        Epoch = epoch;
        Spid = spid;
        _interval = interval;
    }

    public bool IsHeld => Volatile.Read(ref _held) == 1;

    public long Epoch { get; }

    /// <summary>Session id of the connection that holds the lock. Tests use it with <c>KILL</c>.</summary>
    internal int Spid { get; }

    internal void Start() => _probe = ProbeAsync(_stop.Token);

    /// <summary>Stops the probe and closes the session so the lock drops.</summary>
    internal void Abandon()
    {
        Volatile.Write(ref _held, 0);
        _stop.Cancel();
        try
        {
            _connection.Close();
        }
        catch (SqlException)
        {
            // The session is already gone.
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
            return;
        Volatile.Write(ref _held, 0);
        await _stop.CancelAsync().ConfigureAwait(false);
        if (_probe is not null)
        {
            try
            {
                await _probe.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // The probe stopped.
            }
        }

        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_connection.State == ConnectionState.Open)
            {
                var command = new SqlCommand(
                    """
                    DECLARE @result int;
                    EXEC @result = sp_releaseapplock
                        @Resource = @resource,
                        @LockOwner = N'Session',
                        @DbPrincipal = N'public';
                    """,
                    _connection);
                await using var commandDisposal = command.ConfigureAwait(false);
                command.Parameters.Add("@resource", SqlDbType.NVarChar, 255).Value = _resource;
                try
                {
                    await command.ExecuteNonQueryAsync().ConfigureAwait(false);
                }
                catch (SqlException)
                {
                    // The session is already gone, so the lock is gone with it.
                }
            }
        }
        finally
        {
            _gate.Release();
            await _connection.DisposeAsync().ConfigureAwait(false);
            _stop.Dispose();
        }
    }

    private async Task ProbeAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await Task.Delay(_interval, cancellationToken).ConfigureAwait(false);
                await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    var command = new SqlCommand(
                        "SELECT APPLOCK_MODE(N'public', @resource, N'Session')",
                        _connection)
                    {
                        CommandTimeout = 5
                    };
                    await using var commandDisposal = command.ConfigureAwait(false);
                    command.Parameters.Add("@resource", SqlDbType.NVarChar, 255).Value = _resource;
                    var mode = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                    if (mode is not string text || !string.Equals(text, "Exclusive", StringComparison.OrdinalIgnoreCase))
                    {
                        MarkLost();
                        return;
                    }
                }
                finally
                {
                    _gate.Release();
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Dispose or abandon.
        }
        catch (Exception)
        {
            MarkLost();
        }
    }

    private void MarkLost()
    {
        if (Interlocked.Exchange(ref _held, 0) == 1 && _logger is not null)
            SqlProjectionLockLog.LockLost(_logger, _projectionType, _nodeId);
    }
}
