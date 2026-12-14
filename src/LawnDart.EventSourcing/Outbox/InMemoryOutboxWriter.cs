using System.Globalization;
using LawnDart;
using LawnDart.Outbox;

namespace LawnDart.EventSourcing.Outbox;

/// <summary>
/// Process-local <see cref="IOutboxWriter"/>. Registered by <c>UseInMemory()</c>.
/// </summary>
/// <remarks>
/// Messages live in memory for the lifetime of the writer. There is no schema
/// to initialize. Concurrent calls are serialized with a lock.
/// Rows are addressed by <see cref="OutboxMessage.SequencePosition"/>.
/// A second write of a position already held is rejected.
/// </remarks>
public sealed class InMemoryOutboxWriter : IOutboxWriter
{
    private readonly TimeSpan _claimLease;
    private readonly TimeSpan _sentRetention;
    private readonly List<OutboxMessage> _messages = [];
    private readonly Dictionary<long, OutboxMessage> _byPosition = [];
    private readonly Dictionary<long, DateTime> _claims = [];
    private readonly object _lock = new();

    /// <summary>Copies the messages currently held, in the order they were written. Tests read attempt counts after a host run.</summary>
    internal OutboxMessage[] Snapshot()
    {
        lock (_lock)
            return _messages.Select(Clone).ToArray();
    }

    /// <summary>
    /// Creates a writer. <paramref name="claimLease"/> defaults to 30 seconds.
    /// <paramref name="sentRetention"/> defaults to 7 days.
    /// <see cref="TimeSpan.Zero"/> deletes a row when it is marked sent.
    /// <see cref="Timeout.InfiniteTimeSpan"/> keeps sent rows.
    /// </summary>
    public InMemoryOutboxWriter(TimeSpan? claimLease = null, TimeSpan? sentRetention = null)
    {
        _claimLease = claimLease ?? TimeSpan.FromSeconds(30);
        _sentRetention = OutboxRetention.Normalize(sentRetention);
    }

    /// <summary>
    /// Completes at once. This writer keeps messages in memory and has no schema to create.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <remarks>
    /// Run this from a deploy step. Normal app startup should not call it.
    /// This method does not touch a database.
    /// </remarks>
    public Task InitializeSchemaAsync(CancellationToken cancellationToken = default)
        => Task.CompletedTask;

    /// <summary>
    /// Returns a match. This writer keeps messages in memory and has no database schema.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A match with no format stamp and no missing objects.</returns>
    public Task<SchemaCheckResult> VerifySchemaAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(SchemaCheckResult.Match());
    }

    /// <inheritdoc/>
    public Task WriteAsync(OutboxMessage message, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
            Add(Clone(message));
        return Task.CompletedTask;
    }

    /// <inheritdoc/>
    public Task WriteBatchAsync(IEnumerable<OutboxMessage> messages, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        cancellationToken.ThrowIfCancellationRequested();
        var copies = new List<OutboxMessage>();
        foreach (var message in messages)
        {
            ArgumentNullException.ThrowIfNull(message);
            copies.Add(Clone(message));
        }

        lock (_lock)
        {
            var seen = new HashSet<long>();
            foreach (var copy in copies)
            {
                if (!seen.Add(copy.SequencePosition) || _byPosition.ContainsKey(copy.SequencePosition))
                    throw AlreadyHeld(copy.SequencePosition);
            }

            foreach (var copy in copies)
                Add(copy);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<OutboxMessage>> GetUnprocessedAsync(
        int batchSize, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            var now = DateTime.UtcNow;
            var unprocessed = _messages
                .Where(m => m.ProcessedAt is null && m.DeadLetteredAt is null)
                .Where(m => !_claims.TryGetValue(m.SequencePosition, out var until) || until <= now)
                .OrderBy(m => m.SequencePosition)
                .Take(batchSize)
                .ToList();
            var lease = now + _claimLease;
            foreach (var message in unprocessed)
                _claims[message.SequencePosition] = lease;
            return Task.FromResult<IReadOnlyList<OutboxMessage>>(unprocessed.Select(Clone).ToList());
        }
    }

    /// <inheritdoc/>
    public Task<IReadOnlyList<OutboxMessage>> GetDeadLetteredAsync(
        int batchSize, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            var dead = _messages
                .Where(m => m.DeadLetteredAt is not null)
                .OrderBy(m => m.SequencePosition)
                .Take(batchSize)
                .ToList();
            return Task.FromResult<IReadOnlyList<OutboxMessage>>(dead.Select(Clone).ToList());
        }
    }

    /// <inheritdoc/>
    public Task MarkAsProcessedAsync(long sequencePosition, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            if (_byPosition.TryGetValue(sequencePosition, out var message))
            {
                if (OutboxRetention.DeletesOnMark(_sentRetention))
                {
                    if (message.DeadLetteredAt is null)
                        Remove(message);
                }
                else
                    message.ProcessedAt = DateTime.UtcNow;
            }

            _claims.Remove(sequencePosition);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc/>
    public Task MarkAsDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            if (_byPosition.TryGetValue(sequencePosition, out var message) && message.DeadLetteredAt is null)
                message.DeadLetteredAt = DateTime.UtcNow;
            _claims.Remove(sequencePosition);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc/>
    public Task<bool> ResetDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            if (!_byPosition.TryGetValue(sequencePosition, out var message) || !CanReset(message))
                return Task.FromResult(false);

            message.DeadLetteredAt = null;
            message.Attempts = 0;
            return Task.FromResult(true);
        }
    }

    /// <inheritdoc/>
    public Task<int> ResetAllDeadLetteredAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            var count = 0;
            foreach (var message in _messages)
            {
                if (!CanReset(message))
                    continue;

                message.DeadLetteredAt = null;
                message.Attempts = 0;
                count++;
            }

            return Task.FromResult(count);
        }
    }

    /// <inheritdoc/>
    public Task RecordFailureAsync(
        long sequencePosition, string error, long publishedTo = 0, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_lock)
        {
            if (_byPosition.TryGetValue(sequencePosition, out var message))
            {
                message.PublishedTo |= publishedTo;
                message.Attempts++;
                message.LastError = error;
                message.LastAttemptAt = DateTime.UtcNow;
            }

            _claims.Remove(sequencePosition);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc/>
    public Task<int> DeleteSentAsync(int batchSize, CancellationToken cancellationToken = default)
    {
        if (batchSize < 1)
            throw new ArgumentOutOfRangeException(nameof(batchSize), batchSize, "Batch size must be at least 1.");
        cancellationToken.ThrowIfCancellationRequested();
        if (OutboxRetention.KeepsForever(_sentRetention))
            return Task.FromResult(0);

        lock (_lock)
        {
            var cutoff = DateTime.UtcNow - _sentRetention;
            var expired = _messages
                .Where(m => m.ProcessedAt is { } sent && sent < cutoff)
                .OrderBy(m => m.ProcessedAt)
                .Take(batchSize)
                .ToList();
            foreach (var message in expired)
                Remove(message);
            return Task.FromResult(expired.Count);
        }
    }

    /// <summary>
    /// Moves one sent row's processed time back by <paramref name="age"/>, using the process clock.
    /// </summary>
    internal void AgeSentRow(long sequencePosition, TimeSpan age)
    {
        lock (_lock)
        {
            if (!_byPosition.TryGetValue(sequencePosition, out var message) || message.ProcessedAt is null)
            {
                throw new InvalidOperationException(
                    $"Outbox position {sequencePosition.ToString(CultureInfo.InvariantCulture)} is not a sent row.");
            }

            message.ProcessedAt = DateTime.UtcNow - age;
        }
    }

    /// <summary>Counts the rows this writer holds.</summary>
    internal int CountRows()
    {
        lock (_lock)
            return _messages.Count;
    }

    private static bool CanReset(OutboxMessage? message)
        => message is not null && message.DeadLetteredAt is not null && message.ProcessedAt is null;

    private void Add(OutboxMessage message)
    {
        if (_byPosition.ContainsKey(message.SequencePosition))
            throw AlreadyHeld(message.SequencePosition);
        _messages.Add(message);
        _byPosition.Add(message.SequencePosition, message);
    }

    private void Remove(OutboxMessage message)
    {
        _messages.Remove(message);
        _byPosition.Remove(message.SequencePosition);
        _claims.Remove(message.SequencePosition);
    }

    private static InvalidOperationException AlreadyHeld(long position)
        => new($"The outbox already holds position {position.ToString(CultureInfo.InvariantCulture)}.");

    private static OutboxMessage Clone(OutboxMessage message)
        => new()
        {
            Id = message.Id,
            EventType = message.EventType,
            SchemaVersion = message.SchemaVersion,
            CodecId = message.CodecId,
            Payload = message.Payload.IsEmpty ? ReadOnlyMemory<byte>.Empty : message.Payload.ToArray(),
            Metadata = message.Metadata,
            CreatedAt = message.CreatedAt,
            ProcessedAt = message.ProcessedAt,
            Attempts = message.Attempts,
            LastError = message.LastError,
            LastAttemptAt = message.LastAttemptAt,
            DeadLetteredAt = message.DeadLetteredAt,
            PublishedTo = message.PublishedTo,
            StreamId = message.StreamId,
            SequencePosition = message.SequencePosition
        };
}
