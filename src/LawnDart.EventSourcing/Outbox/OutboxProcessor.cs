using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using LawnDart.EventSourcing.Telemetry;
using LawnDart.EventStore;
using LawnDart.Outbox;

namespace LawnDart.EventSourcing.Outbox;

/// <summary>
/// Background service that processes outbox messages.
/// Polls for unprocessed messages and publishes them to external systems.
/// </summary>
/// <remarks>
/// With more than one publisher, each row goes to each publisher once.
/// When a publisher fails, the row records which publishers already published it,
/// and the retry calls only the publishers that have not.
/// </remarks>
public class OutboxProcessor : BackgroundService
{
    private readonly IOutboxWriter _outboxWriter;
    private readonly IOutboxPublisher[] _publishers;
    private readonly ILogger<OutboxProcessor> _logger;
    private readonly TimeSpan _pollingInterval;
    private readonly int _batchSize;
    private readonly int _maxAttempts;
    private readonly NewEventsSignal? _newEvents;
    private readonly IHostApplicationLifetime? _lifetime;
    private readonly TimeSpan? _sentRetention;
    private readonly TimeSpan _retentionFirstDelay;
    private readonly TimeSpan _retentionInterval;
    private readonly TimeSpan _retentionBatchPause;
    private readonly CancellationTokenSource _sendStop = new();
    private readonly TaskCompletionSource _sendIdle = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Rows deleted in one retention batch. Stays under SQL Server lock escalation.</summary>
    internal const int RetentionBatchSize = 1000;

    internal static readonly TimeSpan RetentionFirstDelay = TimeSpan.FromSeconds(5);

    internal static readonly TimeSpan RetentionInterval = TimeSpan.FromSeconds(60);

    internal static readonly TimeSpan RetentionBatchPause = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Initializes a new instance of the OutboxProcessor.
    /// </summary>
    /// <param name="outboxWriter">Outbox writer for reading and updating messages.</param>
    /// <param name="outboxPublisher">Publisher for sending messages to external systems.</param>
    /// <param name="logger">Logger.</param>
    /// <param name="pollingInterval">How often to poll for new messages. Default is 5 seconds.</param>
    /// <param name="batchSize">Number of messages to process per batch. Default is 100.</param>
    /// <param name="maxAttempts">Maximum retry attempts before giving up. Default is 10.</param>
    /// <param name="newEvents">
    /// Optional wake-up shared with the event store. When set, the processor waits on
    /// this signal or <paramref name="pollingInterval"/>, whichever comes first.
    /// When null, it waits for the poll interval only.
    /// </param>
    /// <param name="sentRetention">
    /// How long a sent row is kept. Null does not start the retention sweep.
    /// <see cref="Timeout.InfiniteTimeSpan"/> keeps sent rows and does not start the sweep.
    /// The host passes <c>OutboxSentRetention</c>.
    /// </param>
    public OutboxProcessor(
        IOutboxWriter outboxWriter,
        IOutboxPublisher outboxPublisher,
        ILogger<OutboxProcessor> logger,
        TimeSpan? pollingInterval = null,
        int batchSize = 100,
        int maxAttempts = 10,
        NewEventsSignal? newEvents = null,
        TimeSpan? sentRetention = null)
        : this(outboxWriter, outboxPublisher, logger, null, pollingInterval, batchSize, maxAttempts, newEvents, sentRetention)
    {
    }

    /// <summary>
    /// Host registration. Waits until every hosted service has started, then publishes.
    /// </summary>
    internal OutboxProcessor(
        IOutboxWriter outboxWriter,
        IOutboxPublisher outboxPublisher,
        ILogger<OutboxProcessor> logger,
        IHostApplicationLifetime? lifetime,
        TimeSpan? pollingInterval = null,
        int batchSize = 100,
        int maxAttempts = 10,
        NewEventsSignal? newEvents = null,
        TimeSpan? sentRetention = null)
        : this(
            outboxWriter,
            [outboxPublisher ?? throw new ArgumentNullException(nameof(outboxPublisher))],
            logger,
            lifetime,
            pollingInterval,
            batchSize,
            maxAttempts,
            newEvents,
            sentRetention)
    {
    }

    /// <summary>
    /// Host registration with every registered publisher, in registration order.
    /// A publisher's position is its bit in <see cref="OutboxMessage.PublishedTo"/>.
    /// </summary>
    internal OutboxProcessor(
        IOutboxWriter outboxWriter,
        IReadOnlyList<IOutboxPublisher> publishers,
        ILogger<OutboxProcessor> logger,
        IHostApplicationLifetime? lifetime,
        TimeSpan? pollingInterval = null,
        int batchSize = 100,
        int maxAttempts = 10,
        NewEventsSignal? newEvents = null,
        TimeSpan? sentRetention = null,
        TimeSpan? retentionFirstDelay = null,
        TimeSpan? retentionInterval = null,
        TimeSpan? retentionBatchPause = null)
    {
        _outboxWriter = outboxWriter ?? throw new ArgumentNullException(nameof(outboxWriter));
        ArgumentNullException.ThrowIfNull(publishers);
        if (publishers.Count == 0)
            throw new ArgumentException("At least one outbox publisher is required.", nameof(publishers));
        if (publishers.Count > MaxPublishers)
            throw new ArgumentException(
                $"The outbox supports at most {MaxPublishers} publishers. {publishers.Count} are registered.",
                nameof(publishers));
        _publishers = new IOutboxPublisher[publishers.Count];
        for (var i = 0; i < publishers.Count; i++)
            _publishers[i] = publishers[i] ?? throw new ArgumentException("Outbox publishers must not be null.", nameof(publishers));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _lifetime = lifetime;
        _pollingInterval = pollingInterval ?? TimeSpan.FromSeconds(5);
        _batchSize = batchSize;
        _maxAttempts = maxAttempts;
        _newEvents = newEvents;
        _sentRetention = sentRetention;
        _retentionFirstDelay = retentionFirstDelay ?? RetentionFirstDelay;
        _retentionInterval = retentionInterval ?? RetentionInterval;
        _retentionBatchPause = retentionBatchPause ?? RetentionBatchPause;
    }

    /// <summary>Most publishers one processor can track. <see cref="OutboxMessage.PublishedTo"/> has one bit per publisher.</summary>
    internal const int MaxPublishers = 64;

    /// <summary>Stops the loop from starting another row. The current row finishes.</summary>
    internal void RequestStop()
    {
        try
        {
            _sendStop.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    /// <summary>
    /// Completes when the loop is idle, or when <paramref name="cancellationToken"/> fires.
    /// A fired token is the host shutdown timeout. The current row is left running.
    /// </summary>
    internal async Task WaitUntilIdleAsync(CancellationToken cancellationToken)
    {
        if (_sendIdle.Task.IsCompleted)
            return;

        try
        {
            await _sendIdle.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning("Outbox processor was still publishing when the host shutdown timed out.");
        }
    }

    /// <inheritdoc/>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, _sendStop.Token);
        var send = linked.Token;
        using var sweepStop = CancellationTokenSource.CreateLinkedTokenSource(send);
        Task? sweep = null;
        try
        {
            if (_lifetime is not null)
                await WaitForHostStartAsync(_lifetime, send).ConfigureAwait(false);

            _logger.LogInformation("Outbox processor starting");

            if (StartsRetentionSweep)
                sweep = RunSweepAsync(sweepStop.Token);

            while (!send.IsCancellationRequested)
            {
                var ticket = _newEvents?.TakeTicket();
                try
                {
                    await ProcessBatchAsync(send).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (send.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error processing outbox batch");
                }

                if (send.IsCancellationRequested)
                    break;

                try
                {
                    if (_newEvents is { } signal && ticket is { } since)
                        await signal.WaitAsync(since, _pollingInterval, send).ConfigureAwait(false);
                    else
                        await Task.Delay(_pollingInterval, send).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (send.IsCancellationRequested)
                {
                    break;
                }
            }
        }
        catch (OperationCanceledException) when (send.IsCancellationRequested)
        {
        }
        finally
        {
            try
            {
                sweepStop.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }

            try
            {
                if (sweep is not null)
                    await sweep.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Outbox retention sweep stopped");
            }

            _sendIdle.TrySetResult();
            _sendStop.Dispose();
            _logger.LogInformation("Outbox processor stopping");
        }
    }

    private bool StartsRetentionSweep
        => _sentRetention is { } retention && !OutboxRetention.KeepsForever(retention);

    private async Task RunSweepAsync(CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(_retentionFirstDelay, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return;
        }

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await SweepOnceAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Outbox retention sweep failed");
            }

            try
            {
                await Task.Delay(_retentionInterval, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
        }
    }

    private async Task SweepOnceAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            var deleted = await _outboxWriter.DeleteSentAsync(RetentionBatchSize, cancellationToken).ConfigureAwait(false);
            OutboxTelemetry.RecordDeleted(deleted);
            if (deleted < RetentionBatchSize)
                return;

            await Task.Delay(_retentionBatchPause, cancellationToken).ConfigureAwait(false);
        }
    }

    private static async Task WaitForHostStartAsync(IHostApplicationLifetime lifetime, CancellationToken cancellationToken)
    {
        if (lifetime.ApplicationStarted.IsCancellationRequested)
            return;

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var ready = lifetime.ApplicationStarted.Register(() => started.TrySetResult());
        using var cancel = cancellationToken.Register(() => started.TrySetCanceled(cancellationToken));
        if (lifetime.ApplicationStarted.IsCancellationRequested)
            started.TrySetResult();
        await started.Task.ConfigureAwait(false);
    }

    /// <summary>
    /// Processes a batch of outbox messages.
    /// A stop requested through <paramref name="cancellationToken"/> finishes the current row
    /// and leaves later rows unprocessed.
    /// </summary>
    internal async Task ProcessBatchAsync(CancellationToken cancellationToken)
    {
        var messages = await _outboxWriter.GetUnprocessedAsync(_batchSize, cancellationToken).ConfigureAwait(false);

        if (messages.Count == 0)
            return;

        _logger.LogDebug("Processing {Count} outbox messages", messages.Count);

        foreach (var message in messages)
        {
            if (cancellationToken.IsCancellationRequested || _sendStop.IsCancellationRequested)
                return;

            if (message.Attempts >= _maxAttempts)
            {
                _logger.LogWarning(
                    "Outbox message {MessageId} has exceeded max attempts ({MaxAttempts}), dead-lettering",
                    message.Id, _maxAttempts);
                OutboxTelemetry.RecordDeadLettered(message.EventType);
                await _outboxWriter.MarkAsDeadLetteredAsync(message.SequencePosition, CancellationToken.None).ConfigureAwait(false);
                continue;
            }

            // Publishers that published this row during this attempt.
            var publishedNow = 0L;
            var current = -1;
            try
            {
                // The current row runs to completion. Shutdown cancels the next row, not this one.
                for (var i = 0; i < _publishers.Length; i++)
                {
                    var bit = 1L << i;
                    if ((message.PublishedTo & bit) != 0)
                        continue;

                    current = i;
                    await _publishers[i].PublishAsync(message, CancellationToken.None).ConfigureAwait(false);
                    publishedNow |= bit;
                }

                current = -1;
                await _outboxWriter.MarkAsProcessedAsync(message.SequencePosition, CancellationToken.None).ConfigureAwait(false);

                _logger.LogDebug("Successfully published outbox message {MessageId}", message.Id);
            }
            catch (Exception ex)
            {
                if (current >= 0 && _publishers.Length > 1)
                {
                    _logger.LogWarning(
                        ex,
                        "Failed to publish outbox message {MessageId} through publisher {PublisherIndex} ({PublisherType}). Publishers that already published it are skipped on retry",
                        message.Id, current, _publishers[current].GetType().Name);
                }
                else
                {
                    _logger.LogWarning(ex, "Failed to publish outbox message {MessageId}", message.Id);
                }

                OutboxTelemetry.RecordPublishFailure(message.EventType);
                await _outboxWriter.RecordFailureAsync(message.SequencePosition, ex.Message, publishedNow, CancellationToken.None).ConfigureAwait(false);
                if (message.Attempts + 1 >= _maxAttempts)
                {
                    _logger.LogWarning(
                        "Outbox message {MessageId} reached max attempts ({MaxAttempts}), dead-lettering",
                        message.Id, _maxAttempts);
                    OutboxTelemetry.RecordDeadLettered(message.EventType);
                    await _outboxWriter.MarkAsDeadLetteredAsync(message.SequencePosition, CancellationToken.None).ConfigureAwait(false);
                }
            }
        }
    }
}
