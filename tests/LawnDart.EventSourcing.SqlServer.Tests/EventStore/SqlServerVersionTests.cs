using System.Globalization;
using Microsoft.Data.SqlClient;
using Testcontainers.MsSql;
using Xunit;

namespace LawnDart.EventSourcing.SqlServer.Tests.EventStore;

/// <summary>
/// The SQL Server 2019 CI job sets <c>LAWNDART_EXPECT_SQL_MAJOR_VERSION</c> so a container
/// of any other release fails this test. The store packages do not check the server version.
/// </summary>
[Trait("Category", "Integration")]
public class SqlServerVersionTests
{
    [Fact]
    public async Task ProductMajorVersion_IsAtLeast2019_AndMatchesTheExpectedRelease()
    {
        var container = await MsSqlContainerStartup.StartAsync(() =>
            new MsSqlBuilder(MsSqlTestImage.Current)
                .WithPassword("Test123!")
                .Build());
        await using var containerDisposal = container;

        var connection = new SqlConnection(container.GetConnectionString());
        await using var connectionDisposal = connection;
        await connection.OpenAsync();

        var command = new SqlCommand("SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS int)", connection);
        await using var commandDisposal = command;
        var major = Convert.ToInt32(await command.ExecuteScalarAsync(), CultureInfo.InvariantCulture);

        Assert.True(major >= 15, "SQL Server 2019 (major version 15) is the oldest supported release.");

        var expected = Environment.GetEnvironmentVariable("LAWNDART_EXPECT_SQL_MAJOR_VERSION");
        if (!string.IsNullOrWhiteSpace(expected))
            Assert.Equal(int.Parse(expected, CultureInfo.InvariantCulture), major);
    }
}
