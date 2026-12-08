using LawnDart.EventSourcing;
using LawnDart.EventStore;

namespace LawnDart.EventSourcing.SqlServer;

/// <summary>
/// Configuration options for the SQL Server event store.
/// </summary>
public class SqlServerEventStoreOptions : EventSourcingOptions
{
    /// <summary>
    /// The bounded context name used as the DI key when registering multiple SQL Server
    /// event stores in a single application (one per bounded context).
    /// Defaults to <c>"default"</c>.
    /// </summary>
    /// <remarks>
    /// This is the logical identifier consumed by <c>BoundedContextBuilder</c> and
    /// <see cref="Microsoft.Extensions.DependencyInjection.IKeyedServiceProvider"/>.
    /// It also names the default <see cref="SchemaName"/> for every context except <c>default</c>.
    /// </remarks>
    public string ContextName { get; set; } = "default";

    private string? _schemaName;

    /// <summary>
    /// The SQL Server schema that contains all tables and sequences for this context.
    /// When it is not set, the <c>default</c> context uses <c>lawndart</c> and any other
    /// context uses its <see cref="ContextName"/>.
    /// </summary>
    /// <remarks>
    /// Each bounded context needs its own schema. Two contexts on one database that resolve
    /// to the same schema are refused when the second one is registered.
    /// The schema is created by <c>InitializeSchemaAsync</c> if it does not yet exist.
    /// Earlier releases used <c>dbo</c>. A store in <c>dbo</c> is not opened by default.
    /// Set <c>SchemaName</c> to <c>dbo</c> to keep using it, or recreate the database.
    /// <c>InitializeSchemaAsync</c> and <c>VerifySchemaAsync</c> refuse to run when this value
    /// is not set, the default schema holds no store, and <c>dbo</c> holds one.
    /// </remarks>
    public string SchemaName
    {
        get => _schemaName ?? DefaultSchemaFor(ContextName);
        set => _schemaName = value;
    }

    /// <summary>True when <see cref="SchemaName"/> was never assigned.</summary>
    internal bool SchemaNameIsDefault => _schemaName is null;

    /// <summary>The schema a context uses when <see cref="SchemaName"/> is not set.</summary>
    internal static string DefaultSchemaFor(string? contextName)
        => string.IsNullOrWhiteSpace(contextName)
            || string.Equals(contextName, LawnDart.LawnDartNames.DefaultContextName, StringComparison.Ordinal)
                ? "lawndart"
                : contextName;

    /// <summary>
    /// SQL Server connection string for ordinary reads and appends. A pooled connection is fine.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>
    /// Optional setup connection used only to create tables and split position ranges.
    /// When null, <see cref="ConnectionString"/> does that work.
    /// </summary>
    /// <remarks>
    /// The procedure <c>ensure_event_partitions</c> runs as the owner of that procedure,
    /// so the app login needs only <c>EXECUTE</c> on it.
    /// </remarks>
    public string? MigrationConnectionString { get; set; }

    /// <summary>
    /// Events table name.
    /// Default: "events"
    /// </summary>
    public string EventsTableName { get; set; } = "events";

    /// <summary>
    /// Normalized event tags table name. Used for indexed tag lookups.
    /// Default: "event_tags"
    /// </summary>
    public string EventTagsTableName { get; set; } = "event_tags";

    /// <summary>
    /// Stream registry table name.
    /// Default: "streams"
    /// </summary>
    public string StreamsTableName { get; set; } = "streams";

    /// <summary>
    /// Controls how tenants share the store. Defaults to <see cref="LawnDart.Tenancy.Shared"/>.
    /// </summary>
    /// <remarks>
    /// <c>UseSqlServer</c> copies <see cref="LawnDart.LawnDartOptions.Tenancy"/> onto this property
    /// before the configure callback runs. The callback can change it.
    /// <see cref="LawnDart.Tenancy.Isolated"/> is not supported in this release and is refused at startup.
    /// </remarks>
    public Tenancy Tenancy { get; set; } = Tenancy.Shared;

    /// <summary>
    /// Optional fixed tenant id when <see cref="Tenancy"/> is <see cref="LawnDart.Tenancy.Single"/>.
    /// Leave null for no tenant. Must be null when <see cref="Tenancy"/> is <see cref="LawnDart.Tenancy.Shared"/>.
    /// </summary>
    public string? SingleTenantId { get; set; }

    /// <summary>
    /// Obsolete alias for <see cref="Tenancy"/>.
    /// <c>true</c> maps to <see cref="LawnDart.Tenancy.Shared"/>; <c>false</c> maps to <see cref="LawnDart.Tenancy.Single"/>.
    /// </summary>
    [Obsolete("Use Tenancy instead. RequireTenantId = true maps to Tenancy.Shared; false maps to Tenancy.Single.")]
    public bool RequireTenantId
    {
        get => Tenancy != Tenancy.Single;
        set => Tenancy = value ? Tenancy.Shared : Tenancy.Single;
    }

    /// <summary>
    /// Check tenant ids on append and query against <see cref="LawnDartNames.Pattern"/> when
    /// <see cref="Tenancy"/> is <see cref="LawnDart.Tenancy.Shared"/> or <see cref="SingleTenantId"/> is set.
    /// </summary>
    /// <remarks>
    /// Default: true. <c>UseSqlServer</c> copies <see cref="LawnDartOptions.ValidateNames"/>
    /// onto this property before the configure callback runs. The callback can change it.
    /// When this is false, a tenant id of <c>default</c> in any casing is allowed.
    /// An empty tenant id is still rejected. A colon in a tenant id is still rejected.
    /// </remarks>
    public bool ValidateNames { get; set; } = true;

    /// <summary>
    /// DCB snapshot table name. Primary key is a 64-character SHA-256 hex
    /// (<see cref="LawnDart.Dcb.DcbSnapshotId"/>), not plaintext tags.
    /// Default: "dcb_snapshots"
    /// </summary>
    public string DcbSnapshotsTableName { get; set; } = "dcb_snapshots";

    /// <summary>
    /// Stream (aggregate) snapshot table name.
    /// Default: "event_snapshots"
    /// </summary>
    public string EventSnapshotsTableName { get; set; } = "event_snapshots";

    /// <summary>
    /// Maximum number of retry attempts for transient SQL errors (e.g. deadlocks, timeouts).
    /// Default: 3
    /// </summary>
    public int MaxRetryCount { get; set; } = 3;

    /// <summary>
    /// Base delay between retry attempts. Actual delay is multiplied by the attempt number (linear back-off).
    /// Default: 200 ms
    /// </summary>
    public TimeSpan RetryDelay { get; set; } = TimeSpan.FromMilliseconds(200);

    /// <summary>
    /// An append that writes or checks more distinct tags than this takes one
    /// store-wide lock instead of one lock per tag. Default: 64. Must be at least 1.
    /// </summary>
    public int AppendLockTagThreshold { get; set; } = 64;

    /// <summary>
    /// Outbox table name.
    /// Default: "outbox"
    /// </summary>
    public string OutboxTableName { get; set; } = "outbox";

    /// <summary>
    /// The default number of positions in one events range. 100 million.
    /// </summary>
    public const long DefaultPartitionSize = 100_000_000;

    /// <summary>
    /// When true, <c>events</c> and <c>event_tags</c> are split into ranges of
    /// <see cref="PartitionSize"/> positions on one partition function.
    /// When null (the default), ranges are on. <see cref="LawnDart.Tenancy.Isolated"/> is
    /// refused at startup in this release, so in practice ranges are on for
    /// <see cref="LawnDart.Tenancy.Single"/> and <see cref="LawnDart.Tenancy.Shared"/>.
    /// Chosen when the schema is created. A later open with a different choice is rejected.
    /// </summary>
    /// <remarks>
    /// The store keeps two empty ranges above the newest position.
    /// An append never waits on that work. A position past the last boundary
    /// lands in the last range, so an append does not fail when a range is missing.
    /// These ranges are only a storage layout. They are not the projection work split by
    /// partition hash (<c>PartitionFilter</c>, <c>QueryItem.ForPartition</c>,
    /// <c>ConsistentHashPartitioningService</c>), which works the same with ranges on or off.
    /// </remarks>
    public bool? PositionPartitioning { get; set; }

    /// <summary>
    /// How many positions one events range holds. Default 100 million.
    /// Must be from 10,000 to 10^15. Chosen when the schema is created and stamped in <c>schema_info</c>.
    /// A later open with a different size is rejected. Ignored when position ranges are off.
    /// </summary>
    /// <remarks>
    /// A storage layout only. It does not change the projection work split by partition hash
    /// (<c>PartitionFilter</c>, <c>QueryItem.ForPartition</c>, <c>ConsistentHashPartitioningService</c>).
    /// </remarks>
    public long PartitionSize { get; set; } = DefaultPartitionSize;

    /// <summary>Smallest <see cref="PartitionSize"/> allowed.</summary>
    internal const long MinimumPartitionSize = 10_000;

    /// <summary>Largest <see cref="PartitionSize"/> allowed.</summary>
    internal const long MaximumPartitionSize = 1_000_000_000_000_000;

    /// <summary>
    /// Test seam. Allows a <see cref="PartitionSize"/> below <see cref="MinimumPartitionSize"/>,
    /// so tests cross many ranges with few events.
    /// </summary>
    internal bool AllowTinyPartitionsForTests { get; set; }

    /// <summary>True when this store uses position ranges, after the tenancy default is applied.</summary>
    internal bool UsesPositionPartitions => PositionPartitioning ?? Tenancy != Tenancy.Isolated;

    /// <summary>
    /// Row compression on the <c>events</c> table and its indexes. Default true.
    /// Set false to create that table uncompressed. Chosen when the schema is created.
    /// A later open with a different choice is rejected.
    /// </summary>
    public bool RowCompressionOnEvents { get; set; } = true;

    /// <summary>
    /// Row compression on the <c>event_tags</c> table and its indexes. Default true.
    /// Set false to create that table uncompressed. Chosen when the schema is created.
    /// A later open with a different choice is rejected.
    /// </summary>
    public bool RowCompressionOnEventTags { get; set; } = true;

    /// <summary>
    /// Row compression on the <c>stream_tags</c> table and its indexes. Default true.
    /// <c>stream_tags</c> is not split into position ranges. Set false to create that table uncompressed.
    /// Chosen when the schema is created. A later open with a different choice is rejected.
    /// </summary>
    public bool RowCompressionOnStreamTags { get; set; } = true;

    /// <summary>
    /// Per-handle bounded channel capacity for portable <see cref="IEventStoreSubscriptions"/>.
    /// When full, the delivery loop blocks (no silent drop). Default: 10000.
    /// </summary>
    public int SubscriptionChannelCapacity { get; set; } = 10_000;

    /// <summary>
    /// How long an idle subscription waits before it reads again.
    /// A save that commits in this process also wakes the subscription through
    /// <see cref="LawnDart.EventStore.ISignalsNewEvents"/>. Saves from another process
    /// are still picked up on this timer. Default: 75 ms.
    /// </summary>
    public TimeSpan SubscriptionPollInterval { get; set; } = TimeSpan.FromMilliseconds(75);

    /// <summary>
    /// Maximum matching events to deliver per catch-up / poll page before looping again.
    /// Default: 500.
    /// </summary>
    public int SubscriptionBatchSize { get; set; } = 500;

    /// <summary>
    /// How long one unfinished write may hold the <c>MIN_ACTIVE_ROWVERSION()</c> read horizon.
    /// Default: 30 seconds.
    /// </summary>
    /// <remarks>
    /// Global reads stop at that horizon, so a later commit cannot pass an open append.
    /// Thirty seconds covers a lock wait or a slow batch. A stuck write then stops
    /// holding every reader. When the same write is still open after this period,
    /// readers move to the highest committed sequence and the store logs a warning.
    /// The warning names the blocking session when SQL Server reports it, and how
    /// long the write has been open.
    /// <see cref="Timeout.InfiniteTimeSpan"/>, <see cref="TimeSpan.MaxValue"/>, and any
    /// negative value wait until the write ends. <see cref="TimeSpan.Zero"/> moves
    /// readers forward once the write has been open for more than zero milliseconds.
    /// A row that commits below a head returned after this move is a skipped event.
    /// This process logs an error when a later check sees that row. The watch list
    /// is in memory: a restart, or a process that exits before the commit, stays quiet.
    /// </remarks>
    public TimeSpan ReadHorizonGracePeriod { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Checks tenancy, tenant name, and lock threshold before the store is used.</summary>
    public void EnsureValid()
    {
        TenancyValidation.EnsureValid(Tenancy, SingleTenantId, ValidateNames);

        EnsureOutboxSentRetention();

        if (AppendLockTagThreshold < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(AppendLockTagThreshold),
                AppendLockTagThreshold,
                "AppendLockTagThreshold must be at least 1.");
        }

        var minimumSize = AllowTinyPartitionsForTests ? 1 : MinimumPartitionSize;
        if (PartitionSize < minimumSize || PartitionSize > MaximumPartitionSize)
        {
            throw new ArgumentOutOfRangeException(
                nameof(PartitionSize),
                PartitionSize,
                "PartitionSize must be from 10,000 to 1,000,000,000,000,000.");
        }

        if (UsesPositionPartitions && PartitionFunctionName(SchemaName, EventsTableName).Length > 128)
        {
            throw new ArgumentException(
                "SchemaName and EventsTableName must be short enough for the partition function name (128 characters).",
                nameof(EventsTableName));
        }
    }

    /// <summary>
    /// Database-scoped partition function name for one schema and events table.
    /// Partition functions are not schema-scoped, so the name includes both.
    /// </summary>
    internal static string PartitionFunctionName(string schema, string eventsTable)
        => "pf_" + schema + "_" + eventsTable + "_position";

    /// <summary>Database-scoped partition scheme that matches <see cref="PartitionFunctionName"/>.</summary>
    internal static string PartitionSchemeName(string schema, string eventsTable)
        => "ps_" + schema + "_" + eventsTable + "_position";
}
