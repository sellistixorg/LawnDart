using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using LawnDart.Messaging;
using LawnDart.Messaging.InMemory;

namespace LawnDart.Messaging.SqlServer.Tests;

public class SqlServerInboxStoreOptionsTests
{
    [Fact]
    public void Defaults_are_lawndart_inbox()
    {
        var options = new SqlServerInboxStoreOptions();
        Assert.Equal("lawndart", options.SchemaName);
        Assert.Equal("inbox", options.TableName);
        Assert.Equal(string.Empty, options.ConnectionString);
    }
}

public class SqlServerInboxStoreIdentifierTests
{
    [Fact]
    public void Qualifies_schema_and_table_that_contain_bracket_and_quote()
    {
        var store = new SqlServerInboxStore(
            Options.Create(new SqlServerInboxStoreOptions
            {
                ConnectionString = "Server=localhost;Database=test;",
                SchemaName = "a]'b",
                TableName = "In]'box"
            }),
            Options.Create(new MessagingOptions()));

        Assert.Equal("[a]]'b].[In]]'box]", store.QualifiedTableName);
        Assert.Equal("a]''b", store.SchemaNameLiteral);
        Assert.Equal("In]''box", store.TableNameLiteral);
        Assert.Equal("[a]]'b].[schema_info]", store.QualifiedSchemaInfo);
        Assert.Equal("[pk_In]]'box]", store.QuotedPrimaryKey);
        Assert.Equal("[ux_In]]'box_message_id]", store.QuotedMessageIdUnique);
        Assert.Equal("[ix_In]]'box_processed_at]", store.QuotedProcessedAtIndex);

        var schemaInfo = SqlServerInboxSchema.SchemaInfoTableSql(store.QualifiedSchemaInfo);
        Assert.Contains("[pk_schema_info]", schemaInfo, StringComparison.Ordinal);
        Assert.Contains("NVARCHAR(128) COLLATE Latin1_General_100_BIN2", schemaInfo, StringComparison.Ordinal);
        Assert.Contains("[partition_size] BIGINT NULL", schemaInfo, StringComparison.Ordinal);
    }

    [Fact]
    public void Exception_names_the_found_stamp_and_says_to_recreate()
    {
        var stamped = new IncompatibleInboxSchemaException("[dbo].[inbox]", "2", "7");
        Assert.Equal("2", stamped.FoundFormat);
        Assert.Equal("7", stamped.RequiredFormat);
        Assert.Equal(
            "Inbox table '[dbo].[inbox]' is not LawnDart inbox schema format 7 (found '2'). Recreate the inbox table.",
            stamped.Message);

        var missing = new IncompatibleInboxSchemaException("[dbo].[inbox]", null, "7");
        Assert.Null(missing.FoundFormat);
        Assert.Contains("no format stamp", missing.Message, StringComparison.Ordinal);
        Assert.Contains("Recreate the inbox table", missing.Message, StringComparison.Ordinal);

        var layout = new IncompatibleInboxSchemaException("[dbo].[inbox]", "7", "7", layoutMismatch: true);
        Assert.Equal("7", layout.FoundFormat);
        Assert.Equal(
            "Inbox table '[dbo].[inbox]' is not LawnDart inbox schema format 7 (found '7'). The table layout does not match format 7. Recreate the inbox table.",
            layout.Message);
        Assert.Equal("inbox format 2 (recreate the inbox table)", SqlServerInboxSchema.RecreateText("2"));
        Assert.Equal("inbox format none (recreate the inbox table)", SqlServerInboxSchema.RecreateText(null));
    }
}

public class SqlInboxStoreRegistrationTests
{
    private const string ConnectionString = "Server=localhost;Database=test;";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AddSqlInboxStore_replaces_in_memory_inbox_in_either_order(bool sqlFirst)
    {
        var services = new ServiceCollection();
        if (sqlFirst)
        {
            services.AddSqlInboxStore(ConnectionString);
            services.AddInMemoryMessaging();
        }
        else
        {
            services.AddInMemoryMessaging();
            services.AddSqlInboxStore(ConnectionString);
        }

        using var provider = services.BuildServiceProvider();
        var inbox = provider.GetRequiredService<IInboxStore>();
        var store = Assert.IsType<SqlServerInboxStore>(inbox);
        Assert.Equal("[lawndart].[inbox]", store.QualifiedTableName);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void AddSqlInboxStore_rejects_missing_connection_string(string? connectionString)
    {
        var services = new ServiceCollection();
        var ex = Assert.Throws<ArgumentException>(() => services.AddSqlInboxStore(connectionString!));
        Assert.Equal("connectionString", ex.ParamName);
    }

    [Fact]
    public void Configure_overrides_schema_and_table()
    {
        var services = new ServiceCollection();
        services.AddSqlInboxStore(ConnectionString, options =>
        {
            options.SchemaName = "ordering";
            options.TableName = "ReactorInbox";
        });

        using var provider = services.BuildServiceProvider();
        var store = provider.GetRequiredService<SqlServerInboxStore>();
        Assert.Equal("[ordering].[ReactorInbox]", store.QualifiedTableName);
    }

    [Fact]
    public async Task InitializeSqlInboxStoreAsync_when_inbox_is_in_memory_throws()
    {
        var services = new ServiceCollection();
        services.AddInMemoryMessaging();
        using var provider = services.BuildServiceProvider();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(
            () => provider.InitializeSqlInboxStoreAsync());
        Assert.Contains("AddSqlInboxStore", ex.Message, StringComparison.Ordinal);
    }
}
