namespace LawnDart.Projections.Lightweight.SqlServer;

/// <summary>
/// Configuration for the SQL Server view store, checkpoint store, and single-runner lock.
/// </summary>
public sealed class SqlProjectionStoreOptions
{
    /// <summary>
    /// Connection string for view and checkpoint reads and writes. A pooled connection is fine.
    /// The single-runner lock opens its own connection with pooling off.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>
    /// SQL Server schema for <c>projection_views</c> and <c>projection_checkpoints</c>.
    /// <c>AddSqlProjectionStores</c> sets this to <c>lawndart</c> for the <c>default</c> context
    /// and to the context name otherwise. The callback can change it. <c>dbo</c> is allowed.
    /// </summary>
    public string SchemaName { get; set; } = "lawndart";

    /// <summary>
    /// When true (the default), one copy runs each projection for each node number.
    /// Set false to let every copy run.
    /// </summary>
    public bool EnableSingleRunnerLock { get; set; } = true;

    /// <summary>
    /// How often the lock holder checks that its session still holds the lock.
    /// Default 2 seconds. After a failed check the copy tries to take the lead again.
    /// </summary>
    public TimeSpan LockProbeInterval { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>Checks the connection string, schema, and probe interval.</summary>
    public void EnsureValid()
    {
        if (string.IsNullOrWhiteSpace(ConnectionString))
            throw new ArgumentException("ConnectionString is required.", nameof(ConnectionString));

        if (string.IsNullOrWhiteSpace(SchemaName))
            throw new ArgumentException("SchemaName is required.", nameof(SchemaName));

        if (LockProbeInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(LockProbeInterval),
                LockProbeInterval,
                "LockProbeInterval must be greater than zero.");
        }
    }
}
