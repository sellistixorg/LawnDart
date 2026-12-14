namespace LawnDart.Metadata;

/// <summary>
/// Metadata for an event, including identity, network context, tracing, authorization, and schema information.
/// </summary>
/// <remarks>
/// Three clocks. Keep them apart:
/// <list type="bullet">
/// <item><description><b>Event time</b>: <see cref="Timestamp"/> is the time
/// stored in the metadata. Enrich copies <c>IEvent.Timestamp</c> onto it.
/// The in-memory, SQL Server, and Postgres stores leave it as written.
/// Time-travel (<c>toTimestamp</c>) uses this value. Put the business time
/// on the event.</description></item>
/// <item><description><b>Commit time</b>: the store assigns this when the
/// event is committed. In memory it is <see cref="CommitTimestamp"/>
/// (<see cref="DateTime.UtcNow"/>). SQL Server and Postgres write
/// <c>recorded_at</c>, and a read copies that column to
/// <see cref="CommitTimestamp"/>. Postgres cuts <c>recorded_at</c> to whole
/// microseconds and reuses that instant for every retry of the same
/// append.</description></item>
/// <item><description><b>Trace</b>: <see cref="TraceId"/> / <see cref="SpanId"/>
/// (W3C trace context hex). The Activity clock is not stored as a third <see cref="DateTime"/>.</description></item>
/// </list>
/// </remarks>
public class EventMetadata
{
    // Identity (inherited from command)
    /// <summary>
    /// User who initiated the command that caused this event.
    /// </summary>
    public string? UserId { get; set; }

    /// <summary>
    /// User display name.
    /// </summary>
    public string? UserName { get; set; }

    /// <summary>
    /// Tenant/organization context.
    /// </summary>
    public string? TenantId { get; set; }

    /// <summary>
    /// Account/billing context.
    /// </summary>
    public string? AccountId { get; set; }

    // Network Context (inherited from command)
    /// <summary>
    /// Client IP address.
    /// </summary>
    public string? IpAddress { get; set; }

    /// <summary>
    /// User agent string.
    /// </summary>
    public string? UserAgent { get; set; }

    // Tracing (inherited and extended)
    /// <summary>
    /// Request correlation ID.
    /// </summary>
    public string? CorrelationId { get; set; }

    /// <summary>
    /// Command ID that caused this event.
    /// </summary>
    public string? CausationId { get; set; }

    /// <summary>
    /// Event id. The default is a new UUID version 7 (<see cref="Guid.CreateVersion7()"/>),
    /// which starts with the current time so newer ids sort after older ones. A typed append
    /// replaces it with <see cref="IEvent.Id"/>.
    /// </summary>
    public string EventId { get; set; } = Guid.CreateVersion7().ToString();

    // Authorization Context (inherited from command)
    /// <summary>
    /// Who authorized the command.
    /// </summary>
    public string? AuthorizedBy { get; set; }

    /// <summary>
    /// When authorization occurred.
    /// </summary>
    public DateTime? AuthorizedAt { get; set; }

    /// <summary>
    /// Policies that authorized the command.
    /// </summary>
    public string[]? AuthorizationPolicies { get; set; }

    // Timing
    /// <summary>
    /// Time stored in the metadata.
    /// </summary>
    /// <remarks>
    /// Enrich copies <c>IEvent.Timestamp</c> here and does not replace it with
    /// <see cref="DateTime.UtcNow"/>. A typed append with no metadata does the
    /// same. The in-memory, SQL Server, and Postgres stores leave this value
    /// as it was written. <c>toTimestamp</c> uses it.
    /// The store assigns the commit time when the event is committed. In memory
    /// that value is <see cref="CommitTimestamp"/>. SQL Server and Postgres write
    /// it to <c>recorded_at</c>, and a read copies that column to
    /// <see cref="CommitTimestamp"/>. Put the business time on the event.
    /// </remarks>
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;

    /// <summary>
    /// Commit time assigned by the store when the event is committed (UTC).
    /// </summary>
    /// <remarks>
    /// The in-memory store sets <c>RecordedEvent.CommitTimestamp</c> to
    /// <see cref="DateTime.UtcNow"/> when it stores the record. SQL Server writes
    /// <see cref="DateTime.UtcNow"/> to <c>recorded_at</c>. Postgres writes
    /// <see cref="DateTime.UtcNow"/> cut to whole microseconds, and reuses that
    /// instant for every retry of the same append. A read copies <c>recorded_at</c>
    /// to <c>RecordedEvent.CommitTimestamp</c>. The typed session copies that
    /// value here. The stored record is authority. Metadata JSON does not have
    /// to contain this field. This value is not written to <see cref="Timestamp"/>.
    /// </remarks>
    public DateTime? CommitTimestamp { get; set; }

    // Schema
    /// <summary>
    /// Event schema version. Compatibility mirror of the stored
    /// <c>SchemaVersion</c> written by the typed session on append and when it reads.
    /// The stored record, and the SQL column, are authority. Missing or zero on old rows is 1.
    /// </summary>
    public int SchemaVersion { get; set; } = 1;

    /// <summary>
    /// Event schema name.
    /// </summary>
    public string? SchemaName { get; set; }

    // Custom
    /// <summary>
    /// Additional custom context.
    /// </summary>
    public Dictionary<string, string> Custom { get; set; } = new();

    /// <summary>
    /// W3C trace id (32 hex characters). Inherited from the command envelope.
    /// </summary>
    public string? TraceId { get; set; }

    /// <summary>
    /// W3C span id (16 hex characters). Inherited from the command envelope.
    /// </summary>
    public string? SpanId { get; set; }
}


