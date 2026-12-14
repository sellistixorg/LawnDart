namespace LawnDart.EventSourcing.Outbox;

/// <summary>
/// Sent-row retention shared by the in-memory, SQL Server, and Postgres writers.
/// </summary>
internal static class OutboxRetention
{
    internal static readonly TimeSpan Default = TimeSpan.FromDays(7);

    internal static TimeSpan Normalize(TimeSpan? value)
    {
        var retention = value ?? Default;
        if (retention < TimeSpan.Zero && retention != Timeout.InfiniteTimeSpan)
        {
            throw new ArgumentOutOfRangeException(
                nameof(value),
                retention,
                "OutboxSentRetention must be zero, positive, or Timeout.InfiniteTimeSpan.");
        }

        return retention;
    }

    internal static bool KeepsForever(TimeSpan retention)
        => retention == Timeout.InfiniteTimeSpan;

    internal static bool DeletesOnMark(TimeSpan retention)
        => retention == TimeSpan.Zero;

    /// <summary>
    /// Splits a non-negative span into whole days and the remaining milliseconds.
    /// SQL Server <c>DATEADD</c> takes each part as an int.
    /// </summary>
    internal static (int Days, int Milliseconds) Split(TimeSpan value)
    {
        if (value < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(value), value, "Retention must not be negative.");

        var days = (int)value.TotalDays;
        var rest = value - TimeSpan.FromDays(days);
        return (days, (int)rest.TotalMilliseconds);
    }
}
