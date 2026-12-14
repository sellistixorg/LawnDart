using LawnDart.EventSourcing.Outbox;
using LawnDart.EventSourcing.Postgres.Outbox;
using LawnDart.EventSourcing.SqlServer.Outbox;
using LawnDart.Outbox;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>
/// Ages a sent row and counts outbox rows. The database writers use the database clock.
/// The in-memory writer edits the row.
/// </summary>
internal static class OutboxRows
{
    internal static async Task AgeSentAsync(
        IOutboxWriter writer, long position, TimeSpan age, CancellationToken cancellationToken = default)
    {
        switch (writer)
        {
            case InMemoryOutboxWriter memory:
                memory.AgeSentRow(position, age);
                return;
            case SqlServerOutboxWriter sql:
                await sql.AgeSentRowAsync(position, age, cancellationToken).ConfigureAwait(false);
                return;
            case PostgresOutboxWriter postgres:
                await postgres.AgeSentRowAsync(position, age, cancellationToken).ConfigureAwait(false);
                return;
            default:
                throw new InvalidOperationException("This outbox writer has no sent-row clock hook.");
        }
    }

    internal static async Task<int> CountAsync(IOutboxWriter writer, CancellationToken cancellationToken = default)
        => writer switch
        {
            InMemoryOutboxWriter memory => memory.CountRows(),
            SqlServerOutboxWriter sql => await sql.CountRowsAsync(cancellationToken).ConfigureAwait(false),
            PostgresOutboxWriter postgres => await postgres.CountRowsAsync(cancellationToken).ConfigureAwait(false),
            _ => throw new InvalidOperationException("This outbox writer has no row count hook.")
        };
}
