using LawnDart;

namespace LawnDart.Outbox;

/// <summary>
/// Interface for writing outbox messages.
/// Implementations should ensure transactional consistency with event store operations.
/// </summary>
public interface IOutboxWriter
{
    /// <summary>
    /// Writes an outbox message to the outbox table.
    /// Do this in the same transaction as the event store append.
    /// <see cref="OutboxMessage.SequencePosition"/> must be the event's stored position.
    /// </summary>
    /// <param name="message">Outbox message to write.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Task representing the async operation.</returns>
    Task WriteAsync(OutboxMessage message, CancellationToken cancellationToken = default);
    
    /// <summary>
    /// Writes multiple outbox messages to the outbox table.
    /// This should be done in the same transaction as the event store append.
    /// </summary>
    /// <param name="messages">Outbox messages to write.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Task representing the async operation.</returns>
    Task WriteBatchAsync(IEnumerable<OutboxMessage> messages, CancellationToken cancellationToken = default);
    
    /// <summary>
    /// Gets unprocessed messages from the outbox, ordered by sequence position.
    /// </summary>
    /// <param name="batchSize">Maximum number of messages to return.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>List of unprocessed outbox messages.</returns>
    Task<IReadOnlyList<OutboxMessage>> GetUnprocessedAsync(int batchSize, CancellationToken cancellationToken = default);
    
    /// <summary>
    /// Marks the row at <paramref name="sequencePosition"/> as processed.
    /// </summary>
    /// <param name="sequencePosition">Position of the outbox row. This is the row identity.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Task representing the async operation.</returns>
    /// <remarks>
    /// Event ids are not unique, so the row is addressed by position.
    /// When sent retention is <see cref="TimeSpan.Zero"/>, the writer deletes the row instead of marking it.
    /// </remarks>
    Task MarkAsProcessedAsync(long sequencePosition, CancellationToken cancellationToken = default);
    
    /// <summary>
    /// Records a failed processing attempt on the row at <paramref name="sequencePosition"/>.
    /// </summary>
    /// <param name="sequencePosition">Position of the outbox row. This is the row identity.</param>
    /// <param name="error">Error message.</param>
    /// <param name="publishedTo">
    /// Publishers that published the message during this attempt, one bit per publisher.
    /// The writer adds these bits to <see cref="OutboxMessage.PublishedTo"/> and keeps the bits already set.
    /// 0 adds none.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Task representing the async operation.</returns>
    Task RecordFailureAsync(long sequencePosition, string error, long publishedTo = 0, CancellationToken cancellationToken = default);

    /// <summary>
    /// Marks the row at <paramref name="sequencePosition"/> as dead-lettered. The processor will not retry it.
    /// Does not set <see cref="OutboxMessage.ProcessedAt"/>.
    /// </summary>
    /// <param name="sequencePosition">Position of the outbox row. This is the row identity.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task MarkAsDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default);

    /// <summary>
    /// Gets dead-lettered messages, ordered by sequence position.
    /// </summary>
    /// <param name="batchSize">Maximum number of messages to return.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IReadOnlyList<OutboxMessage>> GetDeadLetteredAsync(int batchSize, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns one dead-lettered message to the publish queue.
    /// Clears <see cref="OutboxMessage.DeadLetteredAt"/> and sets
    /// <see cref="OutboxMessage.Attempts"/> to 0 so the outbox processor
    /// publishes it again. <see cref="OutboxMessage.LastError"/> and
    /// <see cref="OutboxMessage.LastAttemptAt"/> stay until the next attempt.
    /// </summary>
    /// <param name="sequencePosition">Position of the outbox row. This is the row identity.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>
    /// <see langword="true"/> when a dead-lettered, unprocessed row was reset.
    /// <see langword="false"/> when the position is unknown, not dead-lettered, or already processed.
    /// </returns>
    /// <remarks>
    /// The row keeps its event id. <c>MessageTransportOutboxPublisher</c> uses that
    /// id as <c>MessageContext.MessageId</c>. A consumer whose inbox already
    /// marked the id processed inside the deduplication window drops the
    /// redelivery. That is the expected at-least-once behavior.
    /// </remarks>
    Task<bool> ResetDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns every dead-lettered, unprocessed message to the publish queue.
    /// Clears <see cref="OutboxMessage.DeadLetteredAt"/> and sets
    /// <see cref="OutboxMessage.Attempts"/> to 0 on each row. Processed rows
    /// are left alone. <see cref="OutboxMessage.LastError"/> and
    /// <see cref="OutboxMessage.LastAttemptAt"/> stay until the next attempt.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The number of rows reset.</returns>
    /// <remarks>
    /// Republished rows keep their ids. A consumer that already recorded an
    /// id in its inbox drops that redelivery inside the deduplication window.
    /// </remarks>
    Task<int> ResetAllDeadLetteredAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes up to <paramref name="batchSize"/> sent rows whose processed time is older than this writer's sent retention.
    /// </summary>
    /// <param name="batchSize">Maximum number of rows to delete.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The number of rows deleted.</returns>
    /// <remarks>
    /// Dead-lettered rows are not deleted. A writer that keeps sent rows returns 0.
    /// The in-memory, SQL Server, and Postgres writers delete rows older than
    /// <c>OutboxSentRetention</c>. <see cref="Timeout.InfiniteTimeSpan"/> deletes nothing.
    /// </remarks>
    Task<int> DeleteSentAsync(int batchSize, CancellationToken cancellationToken = default)
        => Task.FromResult(0);

    /// <summary>
    /// Initializes the outbox schema (creates tables if they don't exist).
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Task representing the async operation.</returns>
    /// <remarks>
    /// Run this from a deploy step. Normal app startup should not call it.
    /// The in-memory writer completes without a database.
    /// </remarks>
    Task InitializeSchemaAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads the outbox schema and reports whether it matches this version.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>
    /// A match when the schema is the one this version writes.
    /// The in-memory writer returns a match without a database.
    /// </returns>
    /// <remarks>
    /// This method does not create or change objects. Call it at startup.
    /// <see cref="SchemaCheckResult.ThrowIfMismatch"/> throws when the result does not match.
    /// A custom writer returns a match until it overrides this method.
    /// Override it when the writer has a database schema to read.
    /// </remarks>
    Task<SchemaCheckResult> VerifySchemaAsync(CancellationToken cancellationToken = default)
        => Task.FromResult(SchemaCheckResult.Match());
}
