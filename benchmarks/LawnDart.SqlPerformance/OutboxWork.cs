using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using LawnDart.EventSourcing.Outbox;
using LawnDart.EventStore;
using LawnDart.Outbox;
using LawnDart.Publishing;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;

namespace LawnDart.SqlPerformance;

/// <summary>
/// Outbox cases on a context of their own, with the outbox on.
/// The loaded event log stays as the other cases left it.
/// A timed step is an append, <c>GetUnprocessedAsync</c>, or one processor batch.
/// Table statistics are refreshed after seeding and before the timed samples.
/// </summary>
internal static class OutboxWork
{
    internal const int ClaimBatch = 100;
    internal const int ClaimBacklog = 100_000;
    internal const int DrainBacklog = 50_000;
    internal const int SentRows = 1_000_000;
    internal const int PendingBehindSent = 1_000;
    internal const string AppendSchema = "ob_append";
    internal const string ClaimSchema = "ob_claim";
    internal const string DrainSchema = "ob_drain";
    internal const string SentSchema = "ob_sent";
    internal const string SweepSchema = "ob_sweep";
    internal const string SteadyZeroSchema = "ob_steady_zero";
    internal const string SteadyShortSchema = "ob_steady_short";
    internal const int SweepBatch = 1000;
    internal const int SteadyTotal = 1_000_000;
    internal const int SteadyCheckpoint = 100_000;

    internal static readonly int[] AppendWriters = [1, 8, 16];

    private const int WarmAppends = 32;
    private const int SeedWriters = 8;
    private const int ProgressStep = 100_000;
    private const string Tenant = "t0";

    private static readonly AppendEvent TimedEvent;
    private static readonly AppendEvent SeedEvent;

    static OutboxWork()
    {
        var payload = PayloadFactory.Make("order-placed", 1, 400);
        var metadata = Encoding.UTF8.GetBytes("{\"TenantId\":\"" + Tenant + "\"}");
        var notice = new OutboundEvent("order-notice", payload, Encoding.UTF8.GetBytes("{}"));
        TimedEvent = new AppendEvent(
            "order-placed",
            payload,
            metadata,
            tags: [Tag.Create("bench", "outbox"), Tag.Create("sku", "1")],
            outbound: notice);
        SeedEvent = new AppendEvent("order-placed", payload, metadata, outbound: notice);
    }

    public static async Task<List<CaseResult>> RunAsync(
        EngineEndpoint endpoint,
        int samples,
        CancellationToken cancellationToken,
        bool includeRecorded = true)
    {
        var results = new List<CaseResult>();
        results.AddRange(await AppendCasesAsync(endpoint, samples, cancellationToken).ConfigureAwait(false));
        results.Add(await ClaimAsync(endpoint, samples, cancellationToken).ConfigureAwait(false));
        results.Add(await DrainAsync(endpoint, samples, cancellationToken).ConfigureAwait(false));
        results.Add(await ClaimBehindSentAsync(endpoint, samples, cancellationToken).ConfigureAwait(false));
        if (!includeRecorded)
            return results;

        results.Add(await SweepAsync(endpoint, samples, cancellationToken).ConfigureAwait(false));
        results.Add(await SteadySizeAsync(endpoint, cancellationToken).ConfigureAwait(false));
        return results;
    }

    /// <summary>
    /// Version after <paramref name="written"/> events land on a stream whose current
    /// version is <paramref name="current"/>. A missing stream is <c>-1</c>.
    /// </summary>
    internal static long NextVersion(long current, int written)
    {
        if (written < 1)
            throw new ArgumentOutOfRangeException(nameof(written), "An append writes at least one event.");
        return current < 0 ? written : current + written;
    }

    internal static int RowsFor(int rounds, int floor)
    {
        if (rounds < 1)
            throw new ArgumentOutOfRangeException(nameof(rounds));
        if (rounds > int.MaxValue / ClaimBatch)
            throw new ArgumentOutOfRangeException(nameof(rounds));
        return Math.Max(floor, rounds * ClaimBatch);
    }

    private static async Task<List<CaseResult>> AppendCasesAsync(
        EngineEndpoint endpoint,
        int samples,
        CancellationToken cancellationToken)
    {
        var session = await StoreFactory.OpenOutboxAsync(
            endpoint, AppendSchema, claimLease: null, notifyOnAppend: true, cancellationToken).ConfigureAwait(false);
        try
        {
            var streams = new StreamId[AppendWriters[^1]];
            for (var i = 0; i < streams.Length; i++)
                streams[i] = StreamId.For(Tenant, "order", "a" + i.ToString(CultureInfo.InvariantCulture));

            var versions = new Dictionary<int, long>();
            versions[0] = await WarmAsync(session.Log, streams[0], cancellationToken).ConfigureAwait(false);
            var warmed = await session.Writer.GetUnprocessedAsync(WarmAppends, cancellationToken).ConfigureAwait(false);
            if (warmed.Count != WarmAppends)
            {
                throw new InvalidOperationException(
                    "The outbox warm-up left " + warmed.Count.ToString(CultureInfo.InvariantCulture)
                    + " rows, expected " + WarmAppends.ToString(CultureInfo.InvariantCulture) + ".");
            }

            // Table statistics, after seeding and before the timed samples.
            await StoreFactory.RefreshOutboxStatisticsAsync(endpoint, AppendSchema, cancellationToken).ConfigureAwait(false);

            var results = new List<CaseResult>();
            var cursor = 0;
            foreach (var writers in AppendWriters)
            {
                if (streams.Length < writers)
                    throw new InvalidOperationException("Not enough streams for the outbox append writers.");

                var start = cursor;
                if (start + writers > streams.Length)
                    start = 0;
                var rounds = Math.Max(1, (samples + writers - 1) / writers);
                var operations = new OperationLog();
                operations.Start();
                var tasks = new Task[writers];
                for (var writer = 0; writer < writers; writer++)
                {
                    var index = start + writer;
                    var version = versions.TryGetValue(index, out var seen) ? seen : -1L;
                    versions[index] = NextVersion(version, rounds);
                    tasks[writer] = AppendOneAsync(session.Log, streams[index], version, rounds, operations, cancellationToken);
                }

                cursor = start + writers;
                await Task.WhenAll(tasks).ConfigureAwait(false);
                results.Add(operations.Freeze("outbox", "outbox append " + writers.ToString(CultureInfo.InvariantCulture)));
            }

            return results;
        }
        finally
        {
            await DisposeLogAsync(session.Log).ConfigureAwait(false);
        }
    }

    private static async Task<long> WarmAsync(IEventLog log, StreamId stream, CancellationToken cancellationToken)
    {
        long version = -1;
        var one = new[] { TimedEvent };
        for (var i = 0; i < WarmAppends; i++)
        {
            var result = await log.AppendAsync(stream, one, version, cancellationToken).ConfigureAwait(false);
            if (result.SequencePositions.Count != 1)
                throw new InvalidOperationException("An outbox warm-up append returned no position.");
            version = NextVersion(version, 1);
        }

        return version;
    }

    private static async Task AppendOneAsync(
        IEventLog log,
        StreamId stream,
        long version,
        int rounds,
        OperationLog operations,
        CancellationToken cancellationToken)
    {
        var one = new[] { TimedEvent };
        for (var round = 0; round < rounds; round++)
        {
            var began = Stopwatch.GetTimestamp();
            var result = await log.AppendAsync(stream, one, version, cancellationToken).ConfigureAwait(false);
            operations.Add(began, Stopwatch.GetTimestamp(), 1);
            if (result.SequencePositions.Count != 1)
                throw new InvalidOperationException("An outbox append returned no position.");
            version = NextVersion(version, 1);
        }
    }

    private static async Task<CaseResult> ClaimAsync(
        EngineEndpoint endpoint,
        int samples,
        CancellationToken cancellationToken)
    {
        var rounds = Math.Max(1, samples);
        var backlog = RowsFor(rounds, ClaimBacklog);
        var session = await StoreFactory.OpenOutboxAsync(
            endpoint, ClaimSchema, claimLease: null, notifyOnAppend: false, cancellationToken).ConfigureAwait(false);
        try
        {
            var word = Engines.Word(endpoint.Kind);
            Console.WriteLine(word + " outbox claim 100 seeding " + backlog.ToString(CultureInfo.InvariantCulture) + " pending rows");
            await AppendManyAsync(session.Log, endpoint.Kind, "c", backlog, progressLabel: null, cancellationToken).ConfigureAwait(false);
            // Table statistics, after seeding and before the timed samples.
            await StoreFactory.RefreshOutboxStatisticsAsync(endpoint, ClaimSchema, cancellationToken).ConfigureAwait(false);
            var operations = new OperationLog();
            operations.Start();
            for (var round = 0; round < rounds; round++)
            {
                var began = Stopwatch.GetTimestamp();
                var rows = await session.Writer.GetUnprocessedAsync(ClaimBatch, cancellationToken).ConfigureAwait(false);
                operations.Add(began, Stopwatch.GetTimestamp(), rows.Count);
                if (rows.Count != ClaimBatch)
                {
                    throw new InvalidOperationException(
                        "outbox claim 100 returned " + rows.Count.ToString(CultureInfo.InvariantCulture)
                        + " rows, expected " + ClaimBatch.ToString(CultureInfo.InvariantCulture) + ".");
                }
            }

            return operations.Freeze("outbox", "outbox claim 100");
        }
        finally
        {
            await DisposeLogAsync(session.Log).ConfigureAwait(false);
        }
    }

    private static async Task<CaseResult> DrainAsync(
        EngineEndpoint endpoint,
        int samples,
        CancellationToken cancellationToken)
    {
        var rounds = Math.Max(1, samples);
        var backlog = RowsFor(rounds, DrainBacklog);
        var session = await StoreFactory.OpenOutboxAsync(
            endpoint, DrainSchema, claimLease: null, notifyOnAppend: false, cancellationToken).ConfigureAwait(false);
        try
        {
            var word = Engines.Word(endpoint.Kind);
            Console.WriteLine(word + " outbox drain seeding " + backlog.ToString(CultureInfo.InvariantCulture) + " pending rows");
            await AppendManyAsync(session.Log, endpoint.Kind, "d", backlog, progressLabel: null, cancellationToken).ConfigureAwait(false);
            // Table statistics, after seeding and before the timed samples.
            await StoreFactory.RefreshOutboxStatisticsAsync(endpoint, DrainSchema, cancellationToken).ConfigureAwait(false);
            var publisher = new CountingPublisher();
            var processor = new OutboxBatchProcessor(session.Writer, publisher, ClaimBatch);
            var operations = new OperationLog();
            operations.Start();
            for (var round = 0; round < rounds; round++)
            {
                var before = publisher.Count;
                var began = Stopwatch.GetTimestamp();
                await processor.RunAsync(cancellationToken).ConfigureAwait(false);
                var ended = Stopwatch.GetTimestamp();
                var count = publisher.Count - before;
                operations.Add(began, ended, count);
                if (count != ClaimBatch)
                {
                    throw new InvalidOperationException(
                        "outbox drain published " + count.ToString(CultureInfo.InvariantCulture)
                        + " rows, expected " + ClaimBatch.ToString(CultureInfo.InvariantCulture) + ".");
                }
            }

            return operations.Freeze("outbox", "outbox drain");
        }
        finally
        {
            await DisposeLogAsync(session.Log).ConfigureAwait(false);
        }
    }

    private static async Task<CaseResult> ClaimBehindSentAsync(
        EngineEndpoint endpoint,
        int samples,
        CancellationToken cancellationToken)
    {
        var session = await StoreFactory.OpenOutboxAsync(
            endpoint, SentSchema, claimLease: null, notifyOnAppend: false, cancellationToken).ConfigureAwait(false);
        try
        {
            var word = Engines.Word(endpoint.Kind);
            var seedLabel = word + " outbox claim behind sent seeded";
            await AppendManyAsync(session.Log, endpoint.Kind, "s", SentRows, seedLabel, cancellationToken).ConfigureAwait(false);
            await SendAllAsync(session.Writer, SentRows, word + " outbox claim behind sent marked", cancellationToken).ConfigureAwait(false);
            var leftover = await session.Writer.GetUnprocessedAsync(1, cancellationToken).ConfigureAwait(false);
            if (leftover.Count != 0)
                throw new InvalidOperationException("Sent rows are still pending.");

            Console.WriteLine(
                word + " outbox claim behind sent seeding "
                + PendingBehindSent.ToString(CultureInfo.InvariantCulture) + " pending rows");
            await AppendManyAsync(
                session.Log, endpoint.Kind, "p", PendingBehindSent, progressLabel: null, cancellationToken).ConfigureAwait(false);
            // Table statistics, after sent rows are marked and pending rows are appended, before the timed samples.
            await StoreFactory.RefreshOutboxStatisticsAsync(endpoint, SentSchema, cancellationToken).ConfigureAwait(false);

            // The claim lease is zero so each sample claims against this same backlog.
            var measuring = StoreFactory.CreateOutboxWriter(endpoint, SentSchema, TimeSpan.Zero);
            var rounds = Math.Max(1, samples);
            var operations = new OperationLog();
            operations.Start();
            for (var round = 0; round < rounds; round++)
            {
                var began = Stopwatch.GetTimestamp();
                var rows = await measuring.GetUnprocessedAsync(ClaimBatch, cancellationToken).ConfigureAwait(false);
                operations.Add(began, Stopwatch.GetTimestamp(), rows.Count);
                if (rows.Count != ClaimBatch)
                {
                    throw new InvalidOperationException(
                        "outbox claim behind sent returned " + rows.Count.ToString(CultureInfo.InvariantCulture)
                        + " rows, expected " + ClaimBatch.ToString(CultureInfo.InvariantCulture) + ".");
                }
            }

            return operations.Freeze("outbox", "outbox claim behind sent");
        }
        finally
        {
            await DisposeLogAsync(session.Log).ConfigureAwait(false);
        }
    }

    private static async Task<CaseResult> SweepAsync(
        EngineEndpoint endpoint,
        int samples,
        CancellationToken cancellationToken)
    {
        var session = await StoreFactory.OpenOutboxAsync(
            endpoint,
            SweepSchema,
            claimLease: null,
            notifyOnAppend: false,
            cancellationToken,
            sentRetention: TimeSpan.FromMilliseconds(1)).ConfigureAwait(false);
        try
        {
            var word = Engines.Word(endpoint.Kind);
            var rounds = Math.Max(1, samples);
            var backlog = rounds * SweepBatch;
            await AppendManyAsync(session.Log, endpoint.Kind, "w", backlog, word + " outbox sweep 1000 seeded", cancellationToken).ConfigureAwait(false);
            await SendAllAsync(session.Writer, backlog, word + " outbox sweep 1000 marked", cancellationToken).ConfigureAwait(false);
            await StoreFactory.RefreshOutboxStatisticsAsync(endpoint, SweepSchema, cancellationToken).ConfigureAwait(false);
            var operations = new OperationLog();
            operations.Start();
            for (var round = 0; round < rounds; round++)
            {
                var began = Stopwatch.GetTimestamp();
                var deleted = await session.Writer.DeleteSentAsync(SweepBatch, cancellationToken).ConfigureAwait(false);
                operations.Add(began, Stopwatch.GetTimestamp(), deleted);
            }

            return operations.Freeze("outbox", "outbox sweep 1000");
        }
        finally
        {
            await DisposeLogAsync(session.Log).ConfigureAwait(false);
        }
    }

    private static async Task<CaseResult> SteadySizeAsync(EngineEndpoint endpoint, CancellationToken cancellationToken)
    {
        await MeasureSteadyAsync(endpoint, SteadyZeroSchema, TimeSpan.Zero, "zero", cancellationToken).ConfigureAwait(false);
        await MeasureSteadyAsync(endpoint, SteadyShortSchema, TimeSpan.FromMilliseconds(1), "short", cancellationToken).ConfigureAwait(false);
        return new CaseResult { Workload = "outbox", Name = "outbox steady size" };
    }

    private static async Task MeasureSteadyAsync(
        EngineEndpoint endpoint,
        string schema,
        TimeSpan retention,
        string label,
        CancellationToken cancellationToken)
    {
        var session = await StoreFactory.OpenOutboxAsync(
            endpoint,
            schema,
            claimLease: null,
            notifyOnAppend: false,
            cancellationToken,
            sentRetention: retention).ConfigureAwait(false);
        try
        {
            var word = Engines.Word(endpoint.Kind);
            var written = 0;
            while (written < SteadyTotal)
            {
                var step = Math.Min(SteadyCheckpoint, SteadyTotal - written);
                await AppendManyAsync(
                    session.Log,
                    endpoint.Kind,
                    label + written.ToString(CultureInfo.InvariantCulture),
                    step,
                    progressLabel: null,
                    cancellationToken).ConfigureAwait(false);
                await SendAllAsync(
                    session.Writer,
                    step,
                    word + " outbox steady size " + label + " sent",
                    cancellationToken).ConfigureAwait(false);
                written += step;
                if (retention > TimeSpan.Zero)
                    await DrainSentAsync(session.Writer, cancellationToken).ConfigureAwait(false);
                if (written == SteadyCheckpoint || written == SteadyTotal)
                {
                    await ReclaimAsync(endpoint, schema, cancellationToken).ConfigureAwait(false);
                    await PrintSizesAsync(endpoint, schema, label, written, cancellationToken).ConfigureAwait(false);
                }
            }
        }
        finally
        {
            await DisposeLogAsync(session.Log).ConfigureAwait(false);
        }
    }

    private static async Task DrainSentAsync(IOutboxWriter writer, CancellationToken cancellationToken)
    {
        while (true)
        {
            var deleted = await writer.DeleteSentAsync(SweepBatch, cancellationToken).ConfigureAwait(false);
            if (deleted < SweepBatch)
                return;
        }
    }

    private static async Task ReclaimAsync(EngineEndpoint endpoint, string schema, CancellationToken cancellationToken)
    {
        if (endpoint.Kind != DatabaseKind.Postgres)
            return;

        var statement = "VACUUM (ANALYZE) " + DatabaseNames.QuotePostgres(schema) + ".\"outbox\"";
        await using var connection = new NpgsqlConnection(endpoint.DatabaseConnectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(statement, connection) { CommandTimeout = 0 };
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task PrintSizesAsync(
        EngineEndpoint endpoint,
        string schema,
        string label,
        int written,
        CancellationToken cancellationToken)
    {
        var sizes = endpoint.Kind == DatabaseKind.Postgres
            ? await PostgresSizesAsync(endpoint.DatabaseConnectionString, schema, cancellationToken).ConfigureAwait(false)
            : await SqlSizesAsync(endpoint.DatabaseConnectionString, schema, cancellationToken).ConfigureAwait(false);
        Console.WriteLine(
            "outbox steady size " + label
            + " after " + written.ToString(CultureInfo.InvariantCulture)
            + " heap=" + sizes.Heap.ToString(CultureInfo.InvariantCulture)
            + " primary=" + sizes.Primary.ToString(CultureInfo.InvariantCulture)
            + " pending=" + sizes.Pending.ToString(CultureInfo.InvariantCulture)
            + " sent=" + sizes.Sent.ToString(CultureInfo.InvariantCulture)
            + " total=" + sizes.Total.ToString(CultureInfo.InvariantCulture));
    }

    private static async Task<OutboxSizes> PostgresSizesAsync(string connectionString, string schema, CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT c.relname, pg_relation_size(c.oid)
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = @schema
              AND c.relname IN ('outbox', 'outbox_pkey', 'ix_outbox_pending', 'ix_outbox_sent')
            """;
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue("schema", schema);
        return await ReadSizesAsync(command, "outbox", "outbox_pkey", cancellationToken).ConfigureAwait(false);
    }

    private static async Task<OutboxSizes> SqlSizesAsync(string connectionString, string schema, CancellationToken cancellationToken)
    {
        var sql = """
            SELECT i.name, SUM(a.used_pages) * 8192
            FROM sys.indexes i
            JOIN sys.partitions p ON p.object_id = i.object_id AND p.index_id = i.index_id
            JOIN sys.allocation_units a ON a.container_id = p.partition_id
            WHERE i.object_id = OBJECT_ID(@table)
            GROUP BY i.name
            """;
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new SqlCommand(sql, connection);
        command.Parameters.AddWithValue("@table", schema + ".outbox");
        return await ReadSizesAsync(command, "outbox", "pk_outbox", cancellationToken).ConfigureAwait(false);
    }

    private static async Task<OutboxSizes> ReadSizesAsync(
        System.Data.Common.DbCommand command,
        string tableName,
        string primaryName,
        CancellationToken cancellationToken)
    {
        long table = 0;
        long primary = 0;
        long pending = 0;
        long sent = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var name = reader.GetString(0);
            var bytes = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
            if (string.Equals(name, tableName, StringComparison.Ordinal))
                table = bytes;
            else if (string.Equals(name, primaryName, StringComparison.Ordinal))
                primary = bytes;
            else if (string.Equals(name, "ix_outbox_pending", StringComparison.Ordinal))
                pending = bytes;
            else if (string.Equals(name, "ix_outbox_sent", StringComparison.Ordinal))
                sent = bytes;
        }

        return new OutboxSizes(table, primary, pending, sent);
    }

    private readonly record struct OutboxSizes(long Heap, long Primary, long Pending, long Sent)
    {
        public long Total => Heap + Primary + Pending + Sent;
    }

    private static async Task AppendManyAsync(
        IEventLog log,
        DatabaseKind kind,
        string streamPrefix,
        int count,
        string? progressLabel,
        CancellationToken cancellationToken)
    {
        if (progressLabel is not null)
            Console.WriteLine(progressLabel + " 0 of " + count.ToString(CultureInfo.InvariantCulture));

        var batchSize = AppendBatchSize(kind);
        var counter = new Counter();
        var total = count;
        // One append registers the event type before several writers append together.
        var remaining = count;
        if (remaining > 0)
        {
            await AppendBatchAsync(
                log,
                StreamId.For(Tenant, "order", streamPrefix + "w"),
                1,
                batchSize,
                counter,
                total,
                progressLabel,
                cancellationToken).ConfigureAwait(false);
            remaining--;
        }

        var tasks = new Task[SeedWriters];
        var baseCount = remaining / SeedWriters;
        var extra = remaining % SeedWriters;
        for (var i = 0; i < SeedWriters; i++)
        {
            var n = baseCount + (i < extra ? 1 : 0);
            var stream = StreamId.For(Tenant, "order", streamPrefix + i.ToString(CultureInfo.InvariantCulture));
            tasks[i] = AppendBatchAsync(log, stream, n, batchSize, counter, total, progressLabel, cancellationToken);
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
        if (counter.Value != total)
        {
            throw new InvalidOperationException(
                "An outbox seed wrote " + counter.Value.ToString(CultureInfo.InvariantCulture)
                + " rows, expected " + total.ToString(CultureInfo.InvariantCulture) + ".");
        }
    }

    private static async Task AppendBatchAsync(
        IEventLog log,
        StreamId stream,
        int count,
        int batchSize,
        Counter counter,
        int total,
        string? progressLabel,
        CancellationToken cancellationToken)
    {
        if (count == 0)
            return;

        long version = -1;
        var written = 0;
        var batch = new AppendEvent[batchSize];
        Array.Fill(batch, SeedEvent);
        while (written < count)
        {
            var n = Math.Min(batchSize, count - written);
            var events = n == batchSize ? batch : batch.Take(n).ToArray();
            var result = await log.AppendAsync(stream, events, version, cancellationToken).ConfigureAwait(false);
            if (result.SequencePositions.Count != n)
            {
                throw new InvalidOperationException(
                    "An outbox seed append wrote " + result.SequencePositions.Count.ToString(CultureInfo.InvariantCulture)
                    + " events, expected " + n.ToString(CultureInfo.InvariantCulture) + ".");
            }

            version = NextVersion(version, n);
            written += n;
            var after = Interlocked.Add(ref counter.Value, n);
            if (progressLabel is not null)
                ReportProgress(progressLabel, after - n, after, total);
        }
    }

    private static async Task SendAllAsync(
        IOutboxWriter writer,
        int total,
        string label,
        CancellationToken cancellationToken)
    {
        Console.WriteLine(label + " 0 of " + total.ToString(CultureInfo.InvariantCulture));
        var sent = new Counter();
        var workers = new Task[SeedWriters];
        for (var i = 0; i < workers.Length; i++)
            workers[i] = SendWorkerAsync(writer, total, sent, label, cancellationToken);
        await Task.WhenAll(workers).ConfigureAwait(false);
        if (sent.Value != total)
        {
            throw new InvalidOperationException(
                "The outbox send marked " + sent.Value.ToString(CultureInfo.InvariantCulture)
                + " rows, expected " + total.ToString(CultureInfo.InvariantCulture) + ".");
        }
    }

    private static async Task SendWorkerAsync(
        IOutboxWriter writer,
        int total,
        Counter sent,
        string label,
        CancellationToken cancellationToken)
    {
        var publisher = new CountingPublisher();
        var processor = new OutboxBatchProcessor(writer, publisher, ClaimBatch);
        while (Volatile.Read(ref sent.Value) < total)
        {
            var before = publisher.Count;
            await processor.RunAsync(cancellationToken).ConfigureAwait(false);
            var count = publisher.Count - before;
            if (count == 0)
                return;

            var after = Interlocked.Add(ref sent.Value, count);
            ReportProgress(label, after - count, after, total);
        }
    }

    /// <summary>
    /// SQL Server rejects a command with more than 2100 parameters.
    /// One hundred events stay under that limit. Postgres sends a larger batch.
    /// </summary>
    private static int AppendBatchSize(DatabaseKind kind)
        => kind == DatabaseKind.Postgres ? 400 : 100;

    private static void ReportProgress(string label, int before, int after, int total)
    {
        if (after == total || before / ProgressStep != after / ProgressStep)
            Console.WriteLine(label + " " + after.ToString(CultureInfo.InvariantCulture) + " of " + total.ToString(CultureInfo.InvariantCulture));
    }

    private static async ValueTask DisposeLogAsync(IEventLog log)
    {
        if (log is IAsyncDisposable asyncDisposable)
            await asyncDisposable.DisposeAsync().ConfigureAwait(false);
        else if (log is IDisposable disposable)
            disposable.Dispose();
    }

    private sealed class Counter
    {
        public int Value;
    }
}

internal sealed class CountingPublisher : IOutboxPublisher
{
    public int Count;

    public Task PublishAsync(OutboxMessage message, CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref Count);
        return Task.CompletedTask;
    }
}

internal sealed class OutboxBatchProcessor : OutboxProcessor
{
    public OutboxBatchProcessor(IOutboxWriter writer, IOutboxPublisher publisher, int batchSize)
        : base(
            writer,
            publisher,
            NullLogger<OutboxProcessor>.Instance,
            TimeSpan.FromHours(1),
            batchSize,
            maxAttempts: 10)
    {
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        try
        {
            await OutboxProcessorBatch.Invoke(this, cancellationToken).ConfigureAwait(false);
        }
        catch (MissingMethodException ex)
        {
            throw new InvalidOperationException("The outbox processor batch method is not available.", ex);
        }
    }
}

/// <summary>
/// Calls one <see cref="OutboxProcessor"/> batch. That method is internal.
/// The harness uses it so a timed drain stays claim, publish, and mark,
/// and does not call the row methods on <see cref="IOutboxWriter"/>.
/// </summary>
internal static class OutboxProcessorBatch
{
    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ProcessBatchAsync")]
    internal static extern Task Invoke(OutboxProcessor processor, CancellationToken cancellationToken);
}
