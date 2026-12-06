using System.Globalization;
using LawnDart.Sql;
using Microsoft.Data.SqlClient;

namespace LawnDart.EventSourcing.SqlServer.EventStore;

public partial class SqlServerEventStore
{
    /// <summary>Procedure that splits empty position ranges. One per context schema.</summary>
    internal const string EnsurePartitionsProcedureName = "ensure_event_partitions";

    /// <summary>
    /// Extended property on <see cref="EnsurePartitionsProcedureName"/>.
    /// A later body change uses a new name so an older procedure does not match.
    /// </summary>
    internal const string EnsurePartitionsMarkerName = "LawnDart:ensure_event_partitions:1";

    /// <summary>Empty ranges kept above the range that holds the newest position.</summary>
    internal const int RangesAhead = 2;

    /// <summary>How long one <c>SPLIT RANGE</c> waits for the schema lock.</summary>
    internal const int SplitLockTimeoutMilliseconds = 200;

    /// <summary>How many times one call tries a split before it gives up.</summary>
    internal const int SplitAttempts = 4;

    /// <summary>How long background range checks pause after one fails or makes no progress.</summary>
    internal static readonly TimeSpan RangesAheadPause = TimeSpan.FromSeconds(30);

    // First position with no dedicated range that this store knows of.
    // 0 until the first read, so the first appends check for themselves.
    private long _partitionLimit;

    // Newest position this store has seen from its own appends.
    private long _knownHead;

    // 1 while a background range check runs. Only one runs at a time.
    private int _rangesAheadRunning;

    // After a background range check fails or makes no progress, no new one starts
    // before this Environment.TickCount64 value, so a lasting failure logs once per
    // pause instead of once per append.
    private long _rangesAheadPausedUntil;

    // Calls to the range procedure made by background checks. Read by tests.
    private long _rangesAheadCalls;

    // Start of the last range this process has already warned about.
    private long _warnedLastBoundary;

    /// <summary>
    /// Creates position ranges up to the range that holds the newest position handed out,
    /// plus two empty ranges above it. Does nothing when position ranges are off.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <remarks>
    /// The store already does this on its own: <see cref="InitializeSchemaAsync"/> runs it, and
    /// appends start it in the background as the newest position nears the last range.
    /// Those automatic splits touch only empty ranges. They stop at the first boundary that
    /// already has rows, and they do not split later empty boundaries past that one.
    /// <see cref="InitializeSchemaAsync"/> does not report a hole and does not repair one.
    /// Call this method from an admin tool, or after a bulk load that set the position sequence.
    /// This call creates every missing boundary from the first range through the target,
    /// including a gap in the middle. If a range already holds rows, the split moves those
    /// rows. That takes a schema lock, so run it when the database is quiet.
    /// Safe to run from many nodes at once. Uses the app connection. The procedure runs as its owner,
    /// so the login needs only <c>EXECUTE</c> on <c>ensure_event_partitions</c>.
    /// </remarks>
    public async Task EnsurePartitionsAsync(CancellationToken cancellationToken = default)
        => await EnsureRangesAsync(_connectionString, position: null, moveRows: true, cancellationToken).ConfigureAwait(false);

    /// <summary>Test seam. The first position with no dedicated range that this store knows of.</summary>
    internal long KnownPartitionLimit => Volatile.Read(ref _partitionLimit);

    /// <summary>Test seam. True while background range checks pause after a failure or no progress.</summary>
    internal bool RangesAheadPaused => Environment.TickCount64 < Volatile.Read(ref _rangesAheadPausedUntil);

    /// <summary>Test seam. How many times background checks called the range procedure.</summary>
    internal long RangesAheadCalls => Interlocked.Read(ref _rangesAheadCalls);

    /// <summary>Test seam. Stops background range checks so a test can fill the last range.</summary>
    internal void HoldRangesAheadForTests()
        => Volatile.Write(ref _rangesAheadPausedUntil, Environment.TickCount64 + (long)TimeSpan.FromHours(1).TotalMilliseconds);

    /// <summary>Test seam. Completes when no background range check is running.</summary>
    internal async Task WaitForRangesAheadAsync(CancellationToken cancellationToken = default)
    {
        while (Volatile.Read(ref _rangesAheadRunning) != 0)
            await Task.Delay(10, cancellationToken).ConfigureAwait(false);
    }

    internal string PartitionFunctionName =>
        SqlServerEventStoreOptions.PartitionFunctionName(_schemaName, _tableName);

    internal string PartitionSchemeName =>
        SqlServerEventStoreOptions.PartitionSchemeName(_schemaName, _tableName);

    private string QualifiedEnsureProcedure =>
        SqlIdentifier.Qualify(_schemaName, EnsurePartitionsProcedureName);

    private async Task EnsureRangesAsync(
        string connectionString,
        long? position,
        bool moveRows,
        CancellationToken cancellationToken)
    {
        if (!_options.UsesPositionPartitions)
            return;

        var connection = new SqlConnection(connectionString);
        await using var connectionDisposal = connection.ConfigureAwait(false);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        var command = new SqlCommand(
            "EXEC " + QualifiedEnsureProcedure + " @position, @ahead, @moveRows",
            connection);
        await using var commandDisposal = command.ConfigureAwait(false);
        command.Parameters.Add(new SqlParameter("@position", System.Data.SqlDbType.BigInt)
        {
            Value = (object?)position ?? DBNull.Value
        });
        command.Parameters.Add(new SqlParameter("@ahead", System.Data.SqlDbType.Int) { Value = RangesAhead });
        command.Parameters.Add(new SqlParameter("@moveRows", System.Data.SqlDbType.Bit) { Value = moveRows });
        var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        if (result is long limit)
            RaiseLimit(limit);
        else if (result is int narrow)
            RaiseLimit(narrow);
    }

    private void RaiseLimit(long limit)
    {
        long observed;
        do
        {
            observed = Volatile.Read(ref _partitionLimit);
            if (limit <= observed)
                return;
        }
        while (Interlocked.CompareExchange(ref _partitionLimit, limit, observed) != observed);
    }

    private void NoteHead(long position)
    {
        long observed;
        do
        {
            observed = Volatile.Read(ref _knownHead);
            if (position <= observed)
                return;
        }
        while (Interlocked.CompareExchange(ref _knownHead, position, observed) != observed);
    }

    /// <summary>
    /// After an append, starts a background check when fewer than two empty ranges are
    /// known above the range that holds <paramref name="newest"/>. Never blocks the append.
    /// </summary>
    private void KeepRangesAhead(long newest)
    {
        NoteHead(newest);
        if (!_options.UsesPositionPartitions || newest < 1)
            return;
        WarnIfLastRangeFilling(newest);
        StartRangesAhead();
    }

    /// <summary>
    /// One warning when the newest position enters the last range this process knows of.
    /// The next split should have happened before that. A later last range warns once more.
    /// </summary>
    private void WarnIfLastRangeFilling(long newest)
    {
        var limit = Volatile.Read(ref _partitionLimit);
        if (limit <= 0)
            return;
        var lastStart = limit - _options.PartitionSize;
        if (newest < lastStart)
            return;
        if (Interlocked.Exchange(ref _warnedLastBoundary, lastStart) == lastStart)
            return;
        if (_logger is not null)
            SqlServerEventStoreLog.LastRangeFilling(_logger, newest, (int)RangesAheadPause.TotalSeconds);
    }

    /// <summary>
    /// True when the store does not yet know of two empty ranges above the range
    /// that holds <paramref name="newest"/>.
    /// </summary>
    private bool NeedsRangesAhead(long newest)
    {
        if (newest < 1)
            return false;
        var size = _options.PartitionSize;
        var range = (newest - 1) / size;
        var needed = range > (long.MaxValue / size) - RangesAhead - 2
            ? long.MaxValue
            : ((range + RangesAhead + 1) * size) + 1;
        return Volatile.Read(ref _partitionLimit) < needed;
    }

    /// <summary>
    /// One background check at a time. It keeps going while appends move the newest
    /// position on, so the last append before a quiet spell still gets its two empty
    /// ranges even when its own start lost to a check that was already running.
    /// </summary>
    private void StartRangesAhead()
    {
        while (NeedsRangesAhead(Volatile.Read(ref _knownHead)))
        {
            if (Environment.TickCount64 < Volatile.Read(ref _rangesAheadPausedUntil))
                return;
            if (Interlocked.CompareExchange(ref _rangesAheadRunning, 1, 0) != 0)
                return;

            _ = Task.Run(RunRangesAheadAsync);
            return;
        }
    }

    private async Task RunRangesAheadAsync()
    {
        long head = 0;
        try
        {
            while (NeedsRangesAhead(head = Volatile.Read(ref _knownHead)))
            {
                var before = Volatile.Read(ref _partitionLimit);
                Interlocked.Increment(ref _rangesAheadCalls);
                await EnsureRangesAsync(_connectionString, head, moveRows: false, CancellationToken.None).ConfigureAwait(false);
                // No progress means the procedure cannot split an empty range above this
                // position: the last range already holds it, or the sequence is behind
                // the position this store saw. Pause so later appends do not call it
                // again in a tight loop.
                if (Volatile.Read(ref _partitionLimit) <= before)
                {
                    Volatile.Write(ref _rangesAheadPausedUntil, Environment.TickCount64 + (long)RangesAheadPause.TotalMilliseconds);
                    if (_logger is not null)
                        SqlServerEventStoreLog.PartitionsAheadNoProgress(_logger, head, (int)RangesAheadPause.TotalSeconds);
                    break;
                }
            }
        }
        catch (Exception ex)
        {
            Volatile.Write(ref _rangesAheadPausedUntil, Environment.TickCount64 + (long)RangesAheadPause.TotalMilliseconds);
            if (_logger is not null)
                SqlServerEventStoreLog.PartitionsAheadFailed(_logger, ex, head, (int)RangesAheadPause.TotalSeconds);
        }
        finally
        {
            Volatile.Write(ref _rangesAheadRunning, 0);
        }

        StartRangesAhead();
    }

    private string RowCompressionClause(bool enabled)
        => enabled ? " WITH (DATA_COMPRESSION = ROW)" : "";

    private string OnPositionClause()
        => _options.UsesPositionPartitions
            ? " ON " + SqlIdentifier.Quote(PartitionSchemeName) + "([global_position])"
            : " ON [PRIMARY]";

    private string IndexStorage(bool compress, bool partitioned)
    {
        var with = compress ? " WITH (DATA_COMPRESSION = ROW)" : "";
        var on = partitioned ? OnPositionClause() : "";
        return with + on;
    }

    private string CreatePartitionObjectsSql()
    {
        var size = _options.PartitionSize;
        var first = (size + 1).ToString(CultureInfo.InvariantCulture);
        var second = ((2 * size) + 1).ToString(CultureInfo.InvariantCulture);
        var function = SqlIdentifier.Quote(PartitionFunctionName);
        return $"""
            IF NOT EXISTS (SELECT 1 FROM sys.partition_functions WHERE name = N'{SqlIdentifier.Literal(PartitionFunctionName)}')
                CREATE PARTITION FUNCTION {function} (BIGINT)
                AS RANGE RIGHT FOR VALUES (1, {first}, {second});
            IF NOT EXISTS (SELECT 1 FROM sys.partition_schemes WHERE name = N'{SqlIdentifier.Literal(PartitionSchemeName)}')
                CREATE PARTITION SCHEME {SqlIdentifier.Quote(PartitionSchemeName)}
                AS PARTITION {function} ALL TO ([PRIMARY]);
            """;
    }

    private string EnsurePartitionsProcedureSql()
        => _options.UsesPositionPartitions
            ? PartitionedEnsureProcedureSql()
            : PlainEnsureProcedureSql();

    private string PlainEnsureProcedureSql()
        => $"""
            CREATE OR ALTER PROCEDURE {QualifiedEnsureProcedure}
                @position bigint = NULL,
                @ahead int = 2,
                @moveRows bit = 0
            WITH EXECUTE AS OWNER
            AS
            BEGIN
                SET NOCOUNT ON;
                SELECT CAST(NULL AS bigint);
            END
            """;

    private string PartitionedEnsureProcedureSql()
    {
        var size = _options.PartitionSize.ToString(CultureInfo.InvariantCulture);
        var function = SqlIdentifier.Literal(PartitionFunctionName);
        var scheme = SqlIdentifier.Literal(PartitionSchemeName);
        var quotedFunction = SqlIdentifier.Quote(PartitionFunctionName);
        var quotedScheme = SqlIdentifier.Quote(PartitionSchemeName);
        var sequence = SqlIdentifier.Literal(_qSequence);
        var resource = "LawnDart.partitions:" + _schemaName + ":" + _tableName;
        if (resource.Length > 255)
            resource = resource[..255];
        var attempts = (SplitAttempts - 1).ToString(CultureInfo.InvariantCulture);
        var timeout = SplitLockTimeoutMilliseconds.ToString(CultureInfo.InvariantCulture);
        return $"""
            CREATE OR ALTER PROCEDURE {QualifiedEnsureProcedure}
                @position bigint = NULL,
                @ahead int = 2,
                @moveRows bit = 0
            WITH EXECUTE AS OWNER
            AS
            BEGIN
                SET NOCOUNT ON;
                DECLARE @previousTimeout int = @@LOCK_TIMEOUT;
                DECLARE @xactAbort bit = CASE WHEN (16384 & @@OPTIONS) = 16384 THEN 1 ELSE 0 END;
                SET XACT_ABORT OFF;

                DECLARE @size bigint = {size};
                DECLARE @last bigint = 0;
                DECLARE @used sql_variant;
                DECLARE @startv sql_variant;
                DECLARE @incrementv sql_variant;
                DECLARE @start bigint;
                DECLARE @increment bigint;
                SELECT
                    @used = s.last_used_value,
                    @startv = s.start_value,
                    @incrementv = s.increment
                FROM sys.sequences AS s
                WHERE s.object_id = OBJECT_ID(N'{sequence}');
                SET @start = CONVERT(bigint, @startv);
                SET @increment = CONVERT(bigint, @incrementv);
                -- A restart replaces start_value and clears last_used_value.
                -- The sequence is created at 1, so a later start means the next
                -- value is that start and the newest handed-out position is one before it.
                IF @used IS NOT NULL
                    SET @last = CONVERT(bigint, @used);
                ELSE IF @start IS NOT NULL AND @start > 1
                    SET @last = @start - ISNULL(@increment, 1);

                DECLARE @stored bigint;
                SELECT @stored = MAX([global_position]) FROM {SqlIdentifier.Quote(_schemaName)}.{SqlIdentifier.Quote(_tableName)};
                IF @stored IS NOT NULL AND @stored > @last
                    SET @last = @stored;

                DECLARE @pos bigint = CASE
                    WHEN @position IS NULL THEN @last
                    WHEN @position > @last THEN @last
                    ELSE @position END;
                IF @pos < 1 SET @pos = 1;
                DECLARE @aheadUse int = CASE
                    WHEN @ahead IS NULL OR @ahead < 0 THEN 0
                    WHEN @ahead > 2 THEN 2
                    ELSE @ahead END;
                DECLARE @target bigint = (@pos - 1) / @size + @aheadUse;

                DECLARE @maxBoundary bigint;
                DECLARE @maxRange bigint;
                DECLARE @limit bigint;
                DECLARE @errorNumber int = 0;
                DECLARE @errorMessage nvarchar(2048) = N'';
                DECLARE @lockResult int;
                DECLARE @k bigint;
                DECLARE @boundary bigint;
                DECLARE @attempt int;
                DECLARE @split bit;
                DECLARE @filled bit;
                DECLARE @repair bit = 0;
                DECLARE @present bigint = 0;
                DECLARE @splitSql nvarchar(400);
                SELECT @maxBoundary = MAX(CAST(bounds.boundary_value AS bigint))
                FROM (
                    SELECT rv.value AS boundary_value
                    FROM sys.partition_range_values AS rv
                    INNER JOIN sys.partition_functions AS pf ON pf.function_id = rv.function_id
                    WHERE pf.name = N'{function}'
                ) AS bounds;
                SET @maxRange = CASE WHEN @maxBoundary IS NULL THEN -1 ELSE (@maxBoundary - 1) / @size END;
                SET @limit = CASE WHEN @maxRange < 0 THEN 1 ELSE (@maxRange + 1) * @size + 1 END;

                -- An explicit call repairs gaps below the highest boundary. A count of the
                -- expected boundaries is enough to see that a gap exists, without walking
                -- every range number when the sequence is far ahead and the ranges are whole.
                IF @moveRows = 1 AND @maxBoundary IS NOT NULL AND @target < 9223372036854775807
                BEGIN
                    SELECT @present = COUNT_BIG(*)
                    FROM (
                        SELECT CAST(rv.value AS bigint) AS boundary_value
                        FROM sys.partition_range_values AS rv
                        INNER JOIN sys.partition_functions AS pf ON pf.function_id = rv.function_id
                        WHERE pf.name = N'{function}'
                    ) AS bounds
                    WHERE bounds.boundary_value >= 1
                      AND (bounds.boundary_value - 1) % @size = 0
                      AND (bounds.boundary_value - 1) / @size BETWEEN 0 AND @target;
                    IF @present < @target + 1
                        SET @repair = 1;
                END

                IF @maxBoundary IS NOT NULL AND (@repair = 1 OR (@moveRows = 0 AND @maxRange < @target))
                BEGIN
                    EXEC @lockResult = sp_getapplock
                        @Resource = N'{SqlIdentifier.Literal(resource)}',
                        @LockMode = N'Exclusive',
                        @LockOwner = N'Session',
                        @LockTimeout = 10000;
                    IF @lockResult < 0
                    BEGIN
                        SET @errorNumber = 50002;
                        SET @errorMessage = N'Could not lock event position ranges.';
                    END
                    ELSE
                    BEGIN
                        BEGIN TRY
                            SELECT @maxBoundary = MAX(CAST(bounds.boundary_value AS bigint))
                            FROM (
                                SELECT rv.value AS boundary_value
                                FROM sys.partition_range_values AS rv
                                INNER JOIN sys.partition_functions AS pf ON pf.function_id = rv.function_id
                                WHERE pf.name = N'{function}'
                            ) AS bounds;
                            SET @maxRange = CASE WHEN @maxBoundary IS NULL THEN -1 ELSE (@maxBoundary - 1) / @size END;
                            -- Empty-only work starts after the highest boundary. An explicit call
                            -- starts at the first range so a gap below that boundary is filled.
                            SET @k = CASE WHEN @moveRows = 1 THEN 0 ELSE @maxRange + 1 END;
                            WHILE @k <= @target AND @errorNumber = 0
                            BEGIN
                                IF @k > (9223372036854775807 - 1) / @size
                                    BREAK;
                                SET @boundary = @k * @size + 1;
                                SET @attempt = 0;
                                SET @split = 0;
                                SET @filled = 0;
                                IF EXISTS (
                                    SELECT 1
                                    FROM sys.partition_range_values AS rv
                                    INNER JOIN sys.partition_functions AS pf ON pf.function_id = rv.function_id
                                    WHERE pf.name = N'{function}'
                                      AND CAST(rv.value AS bigint) = @boundary)
                                    SET @split = 1;
                                WHILE @split = 0 AND @attempt < {SplitAttempts.ToString(CultureInfo.InvariantCulture)} AND @errorNumber = 0
                                BEGIN
                                    BEGIN TRY
                                        SET LOCK_TIMEOUT {timeout};
                                        IF @moveRows = 0 AND EXISTS (
                                            SELECT 1
                                            FROM {SqlIdentifier.Quote(_schemaName)}.{SqlIdentifier.Quote(_tableName)}
                                            WHERE [global_position] >= @boundary)
                                            SET @filled = 1;
                                        ELSE
                                        BEGIN
                                            SET @splitSql = N'ALTER PARTITION SCHEME {quotedScheme} NEXT USED [PRIMARY]';
                                            EXEC (@splitSql);
                                            SET @splitSql = N'ALTER PARTITION FUNCTION {quotedFunction}() SPLIT RANGE ('
                                                + CONVERT(varchar(30), @boundary) + N')';
                                            EXEC (@splitSql);
                                        END
                                        SET @split = 1;
                                    END TRY
                                    BEGIN CATCH
                                        SET @errorNumber = ERROR_NUMBER();
                                        SET @errorMessage = ERROR_MESSAGE();
                                    END CATCH
                                    IF @errorNumber = 1222 AND @attempt < {attempts}
                                    BEGIN
                                        SET @errorNumber = 0;
                                        SET @errorMessage = N'';
                                        SET @attempt = @attempt + 1;
                                        IF @attempt = 1 WAITFOR DELAY '00:00:00.050';
                                        ELSE IF @attempt = 2 WAITFOR DELAY '00:00:00.100';
                                        ELSE WAITFOR DELAY '00:00:00.200';
                                    END
                                END
                                IF @errorNumber <> 0 OR @filled = 1
                                    BREAK;
                                IF @k > @maxRange
                                    SET @maxRange = @k;
                                SET @k = @k + 1;
                            END
                            IF @errorNumber = 0
                                SET @limit = (@maxRange + 1) * @size + 1;
                        END TRY
                        BEGIN CATCH
                            SET @errorNumber = ERROR_NUMBER();
                            SET @errorMessage = ERROR_MESSAGE();
                        END CATCH
                        EXEC sp_releaseapplock
                            @Resource = N'{SqlIdentifier.Literal(resource)}',
                            @LockOwner = N'Session';
                    END
                END

                DECLARE @restore nvarchar(40) = N'SET LOCK_TIMEOUT ' + CONVERT(nvarchar(12), @previousTimeout);
                EXEC (@restore);
                IF @xactAbort = 1 SET XACT_ABORT ON;

                IF @errorNumber <> 0
                BEGIN
                    DECLARE @throw nvarchar(2048) = N'Position range split failed ('
                        + CONVERT(nvarchar(10), @errorNumber) + N'): ' + ISNULL(@errorMessage, N'');
                    THROW 50003, @throw, 1;
                END

                SELECT @limit;
            END
            """;
    }

    private string EnsurePartitionsMarkerSql()
    {
        var schema = SqlIdentifier.Literal(_schemaName);
        var procedure = SqlIdentifier.Literal(EnsurePartitionsProcedureName);
        var marker = SqlIdentifier.Literal(EnsurePartitionsMarkerName);
        return $"""
            IF NOT EXISTS (
                SELECT 1
                FROM sys.extended_properties ep
                INNER JOIN sys.objects o ON o.object_id = ep.major_id
                INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
                WHERE ep.class = 1 AND ep.minor_id = 0
                  AND ep.name = N'{marker}'
                  AND s.name = N'{schema}'
                  AND o.name = N'{procedure}')
                EXEC sys.sp_addextendedproperty
                    @name = N'{marker}',
                    @value = N'1',
                    @level0type = N'SCHEMA', @level0name = N'{schema}',
                    @level1type = N'PROCEDURE', @level1name = N'{procedure}';
            GRANT EXECUTE ON {QualifiedEnsureProcedure} TO PUBLIC;
            """;
    }
}
