namespace LawnDart.EventSourcing;

/// <summary>
/// Configuration options for event sourcing operations.
/// </summary>
public class EventSourcingOptions
{
    /// <summary>
    /// Enforce tenant isolation for DCB operations.
    /// When true, all DCB operations must include a tenant tag or have ITenantContextProvider available.
    /// When false, DCB operations can use any tags without tenant enforcement.
    /// Default: false
    /// </summary>
    public bool EnforceDcbTenantIsolation { get; set; } = false;

    /// <summary>
    /// When true, an append writes an outbox message for each event this context
    /// declares with <c>PublishEvents</c>. A context that declares nothing fails
    /// when the store is resolved. Default: false.
    /// It takes effect on the store's options for each context.
    /// </summary>
    /// <remarks>
    /// Stream appends and dynamic consistency boundary appends use the same rule.
    /// A raw append writes a message only when the caller sets <c>AppendEvent.Outbound</c>.
    /// The in-memory writer holds the messages in the process. SQL Server and Postgres
    /// write the row in the append transaction. Call <c>InitializeSchemaAsync</c> so
    /// that outbox table exists. Register an <c>IOutboxPublisher</c> so the outbox
    /// processor can send the messages.
    /// </remarks>
    public bool EnableOutbox { get; set; }

    /// <summary>
    /// How long a processor claim hides an outbox row from other processors.
    /// Default: 30 seconds.
    /// </summary>
    /// <remarks>
    /// SQL Server stores the deadline in <c>claimed_until</c>, in whole seconds
    /// rounded up. Postgres stores <c>claimed_until</c> as a timestamp with the
    /// full time span. The in-memory writer uses the full time span.
    /// <see cref="TimeSpan.Zero"/> expires the claim at once, so the next poll
    /// can take the row.
    /// </remarks>
    public TimeSpan OutboxClaimLease { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long a sent outbox row is kept. Default: 7 days.
    /// </summary>
    /// <remarks>
    /// A positive value is deleted by the sweep after that window.
    /// <see cref="TimeSpan.Zero"/> deletes the row when it is marked sent.
    /// <see cref="Timeout.InfiniteTimeSpan"/> keeps sent rows and does not sweep them.
    /// Any other negative value is rejected when the context is registered.
    /// Dead-lettered rows are not deleted. Each context has its own value.
    /// The in-memory writer, SQL Server, and Postgres use the same rule.
    /// </remarks>
    public TimeSpan OutboxSentRetention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>
    /// Rejects a sent retention that is negative and is not <see cref="Timeout.InfiniteTimeSpan"/>.
    /// </summary>
    public void EnsureOutboxSentRetention()
    {
        if (OutboxSentRetention < TimeSpan.Zero && OutboxSentRetention != Timeout.InfiniteTimeSpan)
        {
            throw new ArgumentOutOfRangeException(
                nameof(OutboxSentRetention),
                OutboxSentRetention,
                "OutboxSentRetention must be zero, positive, or Timeout.InfiniteTimeSpan.");
        }
    }

    /// <summary>
    /// Log once per tag type, in this context, when a queried tag does not
    /// round-trip through the context <see cref="LawnDart.Tagging.ITagFormat"/>.
    /// </summary>
    /// <remarks>
    /// Default: true. The check covers Dynamic Consistency Boundary loads
    /// (<c>QueryItem.ByTags</c>), append fences (<c>AppendCondition.FailIfMatches</c>),
    /// and projector or reactor tags after <c>UseTagFormat</c>. Different ids of
    /// one type share one warning. After 128 tag types, further unknown tag
    /// warnings in that context are suppressed. It does not throw and does not
    /// change which events match. Set false to skip the log. A host with no
    /// <see cref="LawnDart.Tagging.ITagFormat"/> skips the check.
    /// </remarks>
    public bool WarnOnUnknownTag { get; set; } = true;

    /// <summary>
    /// When true, the aggregate fallback tag is built with the context
    /// <see cref="LawnDart.Tagging.ITagFormat"/> instead of <c>{ClrTypeName}:{id}</c>.
    /// </summary>
    /// <remarks>
    /// Default: false. The stored fallback stays <c>{ClrTypeName}:{id}</c>
    /// (<c>Student:{id}</c>). Leave this false on a store that already has events.
    /// Those events stay under the old tag. A query for the formatted tag does not
    /// see them. Set this only on a new store, where every fallback tag will use
    /// the format. With no format registered, the fallback uses
    /// <see cref="LawnDart.Tagging.LowercaseTagFormat"/>.
    /// </remarks>
    public bool FormatAggregateFallbackTag { get; set; } = false;
}
