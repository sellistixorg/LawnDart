using Microsoft.Data.SqlClient;
using LawnDart.Projections.Lightweight.SqlServer;
using Testcontainers.MsSql;

namespace LawnDart.Projections.Lightweight.SqlServer.Tests.Integration;

/// <summary>
/// Verifies that <see cref="SqlViewStore"/> creates and uses schema-qualified tables,
/// and that two view stores for different contexts do not share state.
/// </summary>
[Trait("Category", "Integration")]
public class SqlViewStoreMultiContextTests : IAsyncLifetime
{
    private MsSqlContainer? _container;
    private string _connectionString = string.Empty;

    public async Task InitializeAsync()
    {
        _container = await MsSqlContainerStartup.StartAsync(() =>
            new MsSqlBuilder(MsSqlTestImage.Server2025)
                .WithPassword("Test123!")
                .Build());
        _connectionString = _container.GetConnectionString();
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
            await _container.DisposeAsync();
    }

    [Fact]
    public async Task InitializeSchemaAsync_CreatesProjectionViewsInConfiguredSchema()
    {
        var store = new SqlViewStore(_connectionString, schemaName: "ordering");

        await store.InitializeSchemaAsync();

        Assert.True(await TableExistsAsync("ordering", "projection_views"));
        Assert.False(await TableExistsAsync("dbo", "projection_views"));
    }

    [Fact]
    public async Task TwoViewStores_UseIndependentTables()
    {
        var storeOrdering = new SqlViewStore(_connectionString, schemaName: "ordering");
        var storeContext2 = new SqlViewStore(_connectionString, schemaName: "context2");

        await storeOrdering.InitializeSchemaAsync();
        await storeContext2.InitializeSchemaAsync();

        Assert.True(await TableExistsAsync("ordering", "projection_views"));
        Assert.True(await TableExistsAsync("context2", "projection_views"));
    }


    [Fact]
    public async Task DefaultCtor_CreatesLawndartProjectionViews()
    {
        var store = new SqlViewStore(_connectionString);

        await store.InitializeSchemaAsync();

        Assert.True(await TableExistsAsync("lawndart", "projection_views"));
    }

    [Fact]
    public async Task WhitespaceSchemaName_DefaultsToLawndart()
    {
        var store = new SqlViewStore(_connectionString, schemaName: "   ");

        await store.InitializeSchemaAsync();

        Assert.True(await TableExistsAsync("lawndart", "projection_views"));
    }


    private async Task<bool> TableExistsAsync(string schemaName, string tableName)
    {
        await using var conn = new SqlConnection(_connectionString);
        await conn.OpenAsync();
        await using var cmd = new SqlCommand(
            "SELECT COUNT(1) FROM sys.objects " +
            "WHERE object_id = OBJECT_ID(N'[' + @schema + '].[' + @table + ']') AND type = 'U'", conn);
        cmd.Parameters.AddWithValue("@schema", schemaName);
        cmd.Parameters.AddWithValue("@table", tableName);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync()) > 0;
    }
}
