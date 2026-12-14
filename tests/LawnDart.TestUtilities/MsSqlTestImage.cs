namespace LawnDart.TestUtilities;

/// <summary>
/// Pinned SQL Server images for Testcontainers.
/// Do not use a floating tag.
/// </summary>
public static class MsSqlTestImage
{
    /// <summary>
    /// SQL Server 2025 CU9 GDR1 on Ubuntu 22.04. Used by every pull request.
    /// The Ubuntu 22.04 base is pinned because the 24.04 base fails to start more often in CI.
    /// </summary>
    public const string Version2025 = "mcr.microsoft.com/mssql/server:2025-CU9-GDR1-ubuntu-22.04";

    /// <summary>Oldest supported SQL Server. SQL Server 2019 CU32 GDR14 on Ubuntu 20.04.</summary>
    public const string Version2019 = "mcr.microsoft.com/mssql/server:2019-CU32-GDR14-ubuntu-20.04";

    /// <summary>
    /// Image for this process. <c>LAWNDART_MSSQL_IMAGE</c> overrides the default.
    /// </summary>
    public static string Current =>
        Environment.GetEnvironmentVariable("LAWNDART_MSSQL_IMAGE") is { Length: > 0 } image
            ? image
            : Version2025;
}

/// <summary>
/// Pinned Postgres images for Testcontainers. Do not use a floating tag.
/// </summary>
public static class PostgresTestImage
{
    /// <summary>Postgres 18. Used by every pull request.</summary>
    public const string Version18 = "postgres:18.1";

    /// <summary>Oldest supported Postgres. Runs when the path filter matches.</summary>
    public const string Version15 = "postgres:15.15";

    /// <summary>
    /// Image for this process. <c>LAWNDART_POSTGRES_IMAGE</c> overrides the default.
    /// </summary>
    public static string Current =>
        Environment.GetEnvironmentVariable("LAWNDART_POSTGRES_IMAGE") is { Length: > 0 } image
            ? image
            : Version18;
}
