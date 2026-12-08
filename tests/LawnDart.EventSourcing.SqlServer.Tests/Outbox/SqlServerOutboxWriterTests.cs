using System.Xml.Linq;
using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventSourcing.SqlServer.Outbox;
using LawnDart.EventStore;
using LawnDart.Outbox;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.MsSql;
using Xunit;

namespace LawnDart.EventSourcing.SqlServer.Tests.Outbox;

[Trait("Category", "Integration")]
public class SqlServerOutboxWriterTests : IAsyncLifetime
{
    private MsSqlContainer? _container;
    private SqlServerOutboxWriter? _writer;
    private string? _connectionString;

    public async Task InitializeAsync()
    {
        _container = await MsSqlContainerStartup.StartAsync(() =>
            new MsSqlBuilder(MsSqlTestImage.Server2025).Build());
        _connectionString = _container.GetConnectionString();

        _writer = new SqlServerOutboxWriter(_connectionString, logger: NullLogger<SqlServerOutboxWriter>.Instance);
        await _writer.InitializeSchemaAsync();
    }

    public async Task DisposeAsync()
    {
        if (_container != null)
            await _container.DisposeAsync();
    }

    [Fact]
    public async Task Outbox_table_is_position_keyed_with_both_indexes_and_a_schema_info_stamp()
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();

        var columns = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        await using (var cmd = new SqlCommand(
            """
            SELECT c.name, t.name AS type_name
            FROM sys.columns c
            JOIN sys.types t ON t.user_type_id = c.user_type_id
            WHERE c.object_id = OBJECT_ID(N'[dbo].[outbox]')
            """,
            connection))
        {
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                columns[reader.GetString(0)] = reader.GetString(1);
        }

        Assert.Equal("bigint", columns["global_position"]);
        Assert.Equal("uniqueidentifier", columns["event_id"]);
        Assert.Equal("varbinary", columns["payload"]);
        Assert.Equal("tinyint", columns["codec_id"]);
        Assert.Equal("int", columns["schema_version"]);
        Assert.Equal("bigint", columns["published_to"]);
        Assert.False(columns.ContainsKey("Id"));
        Assert.False(columns.ContainsKey("SequencePosition"));

        await using (var defaults = new SqlCommand(
            """
            SELECT c.name
            FROM sys.default_constraints dc
            JOIN sys.columns c
                ON c.object_id = dc.parent_object_id AND c.column_id = dc.parent_column_id
            WHERE dc.parent_object_id = OBJECT_ID(N'[dbo].[outbox]')
              AND c.name IN (N'schema_version', N'codec_id')
            """,
            connection))
        {
            Assert.Null(await defaults.ExecuteScalarAsync());
        }

        await using (var published = new SqlCommand(
            """
            SELECT dc.definition
            FROM sys.default_constraints dc
            JOIN sys.columns c
                ON c.object_id = dc.parent_object_id AND c.column_id = dc.parent_column_id
            WHERE dc.parent_object_id = OBJECT_ID(N'[dbo].[outbox]') AND c.name = N'published_to'
            """,
            connection))
        {
            var definition = (string)(await published.ExecuteScalarAsync())!;
            Assert.Contains("0", definition, StringComparison.Ordinal);
        }

        await using (var key = new SqlCommand(
            """
            SELECT c.name
            FROM sys.indexes i
            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal = 1
            JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            WHERE i.object_id = OBJECT_ID(N'[dbo].[outbox]') AND i.is_primary_key = 1 AND i.type = 1
            """,
            connection))
        {
            Assert.Equal("global_position", (string)(await key.ExecuteScalarAsync())!);
        }

        await using (var unique = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.indexes i
            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal > 0
            JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            WHERE i.object_id = OBJECT_ID(N'[dbo].[outbox]') AND i.is_unique = 1 AND i.is_primary_key = 0 AND c.name = N'event_id'
            """,
            connection))
        {
            Assert.Equal(0, Convert.ToInt32(await unique.ExecuteScalarAsync()));
        }

        var filters = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        await using (var indexes = new SqlCommand(
            """
            SELECT i.name, i.filter_definition
            FROM sys.indexes i
            WHERE i.object_id = OBJECT_ID(N'[dbo].[outbox]') AND i.name IN (N'ix_outbox_pending', N'ix_outbox_sent')
            """,
            connection))
        {
            await using var reader = await indexes.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                filters[reader.GetString(0)] = reader.GetString(1);
        }

        Assert.Contains("processed_at", filters["ix_outbox_pending"], StringComparison.OrdinalIgnoreCase);
        Assert.Contains("IS NULL", filters["ix_outbox_pending"], StringComparison.OrdinalIgnoreCase);
        Assert.Contains("dead_lettered_at", filters["ix_outbox_pending"], StringComparison.OrdinalIgnoreCase);
        Assert.Contains("processed_at", filters["ix_outbox_sent"], StringComparison.OrdinalIgnoreCase);
        Assert.Contains("IS NOT NULL", filters["ix_outbox_sent"], StringComparison.OrdinalIgnoreCase);

        await using (var created = new SqlCommand(
            """
            SELECT COUNT(*) FROM sys.indexes
            WHERE object_id = OBJECT_ID(N'[dbo].[outbox]') AND name LIKE N'%CreatedAt%'
            """,
            connection))
        {
            Assert.Equal(0, Convert.ToInt32(await created.ExecuteScalarAsync()));
        }

        await using (var stamp = new SqlCommand(
            """
            SELECT [format] FROM [dbo].[schema_info] WHERE [component] = N'outbox'
            """,
            connection))
        {
            Assert.Equal(7, Convert.ToInt32(await stamp.ExecuteScalarAsync()));
        }

        await using (var property = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.extended_properties
            WHERE major_id = OBJECT_ID(N'[dbo].[outbox]') AND name = N'LawnDart_OutboxSchemaFormat'
            """,
            connection))
        {
            Assert.Equal(0, Convert.ToInt32(await property.ExecuteScalarAsync()));
        }

        var check = await _writer!.VerifySchemaAsync();
        Assert.True(check.Matches);
        Assert.Equal("7", check.FoundFormat);
    }

    [Theory]
    [InlineData("1")]
    [InlineData("2")]
    [InlineData("3")]
    public async Task Older_extended_property_stamp_is_refused_and_keeps_rows(string format)
    {
        var schema = "old" + format;
        var table = "outbox";
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using (var schemaCmd = new SqlCommand($"CREATE SCHEMA [{schema}]", connection))
            await schemaCmd.ExecuteNonQueryAsync();
        await using (var create = new SqlCommand($@"
            CREATE TABLE [{schema}].[{table}] (
                Id UNIQUEIDENTIFIER PRIMARY KEY,
                EventType NVARCHAR(500) NOT NULL,
                SchemaVersion INT NOT NULL,
                CodecId TINYINT NOT NULL,
                Payload VARBINARY(MAX) NOT NULL,
                Metadata NVARCHAR(MAX) NOT NULL,
                CreatedAt DATETIME2 NOT NULL,
                ProcessedAt DATETIME2 NULL,
                Attempts INT NOT NULL,
                LastError NVARCHAR(MAX) NULL,
                LastAttemptAt DATETIME2 NULL,
                StreamId NVARCHAR(500) NOT NULL,
                SequencePosition BIGINT NOT NULL,
                DeadLetteredAt DATETIME2 NULL,
                ClaimedUntil DATETIME2 NULL,
                PublishedTo BIGINT NOT NULL DEFAULT 0
            );
            EXEC sys.sp_addextendedproperty
                @name = N'LawnDart_OutboxSchemaFormat', @value = N'{format}',
                @level0type = N'SCHEMA', @level0name = N'{schema}',
                @level1type = N'TABLE', @level1name = N'{table}';
            INSERT INTO [{schema}].[{table}] (
                Id, EventType, SchemaVersion, CodecId, Payload, Metadata, CreatedAt,
                Attempts, StreamId, SequencePosition)
            VALUES (NEWID(), N'TestEvent', 1, 1, 0x7B7D, N'{{}}', SYSUTCDATETIME(), 0, N'stream-1', 1);",
            connection))
        {
            await create.ExecuteNonQueryAsync();
        }

        var writer = new SqlServerOutboxWriter(
            _connectionString!, table, NullLogger<SqlServerOutboxWriter>.Instance, schema);
        var ex = await Assert.ThrowsAsync<IncompatibleOutboxSchemaException>(() => writer.InitializeSchemaAsync());
        Assert.Equal(format, ex.FoundFormat);
        Assert.Equal("7", ex.RequiredFormat);
        Assert.Contains("Recreate the outbox table", ex.Message, StringComparison.Ordinal);

        await using var count = new SqlCommand($"SELECT COUNT(*) FROM [{schema}].[{table}]", connection);
        Assert.Equal(1, Convert.ToInt32(await count.ExecuteScalarAsync()));
        await using var still = new SqlCommand(
            $"SELECT COL_LENGTH(N'[{schema}].[{table}]', N'Id')", connection);
        Assert.NotNull(await still.ExecuteScalarAsync());
    }

    [Fact]
    public async Task Pre_stamp_outbox_table_is_refused()
    {
        const string schema = "legacy";
        const string table = "outbox";
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using (var schemaCmd = new SqlCommand($"CREATE SCHEMA [{schema}]", connection))
            await schemaCmd.ExecuteNonQueryAsync();
        await using (var create = new SqlCommand($@"
            CREATE TABLE [{schema}].[{table}] (
                Id UNIQUEIDENTIFIER PRIMARY KEY,
                EventType NVARCHAR(500) NOT NULL,
                Payload NVARCHAR(MAX) NOT NULL,
                Metadata NVARCHAR(MAX) NOT NULL,
                CreatedAt DATETIME2 NOT NULL,
                StreamId NVARCHAR(500) NOT NULL,
                SequencePosition BIGINT NOT NULL
            );", connection))
        {
            await create.ExecuteNonQueryAsync();
        }

        var legacyWriter = new SqlServerOutboxWriter(
            _connectionString!, table, NullLogger<SqlServerOutboxWriter>.Instance, schema);
        var ex = await Assert.ThrowsAsync<IncompatibleOutboxSchemaException>(
            () => legacyWriter.InitializeSchemaAsync());
        Assert.Null(ex.FoundFormat);
        Assert.Equal("7", ex.RequiredFormat);
        Assert.Contains("Recreate the outbox table", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Schema_info_stamp_other_than_7_is_refused_and_keeps_rows()
    {
        var writer = new SqlServerOutboxWriter(
            _connectionString!, schemaName: "stamp4", logger: NullLogger<SqlServerOutboxWriter>.Instance);
        await writer.InitializeSchemaAsync();
        await writer.WriteAsync(Row(1));

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using (var stamp = new SqlCommand(
            "UPDATE [stamp4].[schema_info] SET [format] = 4 WHERE [component] = N'outbox'", connection))
        {
            Assert.Equal(1, await stamp.ExecuteNonQueryAsync());
        }

        var ex = await Assert.ThrowsAsync<IncompatibleOutboxSchemaException>(() => writer.InitializeSchemaAsync());
        Assert.Equal("4", ex.FoundFormat);
        Assert.Contains("Recreate the outbox table", ex.Message, StringComparison.Ordinal);
        Assert.Equal(1, await writer.CountRowsAsync());
    }

    [Fact]
    public async Task Initialize_twice_is_safe_and_the_setup_connection_creates_the_table()
    {
        await _writer!.InitializeSchemaAsync();
        var check = await _writer.VerifySchemaAsync();
        Assert.True(check.Matches);

        var writer = new SqlServerOutboxWriter(
            "Server=127.0.0.1,1;User Id=nope;Password=nope;TrustServerCertificate=True;Connect Timeout=1",
            schemaName: "setup_only",
            migrationConnectionString: _connectionString);
        await writer.InitializeSchemaAsync();
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var exists = new SqlCommand(
            "SELECT OBJECT_ID(N'[setup_only].[outbox]', N'U')", connection);
        Assert.NotNull(await exists.ExecuteScalarAsync());
    }

    [Fact]
    public async Task Event_store_initialize_creates_the_outbox_before_or_after_the_writer()
    {
        var afterWriter = "ord_writer";
        var writerFirst = new SqlServerOutboxWriter(_connectionString!, schemaName: afterWriter);
        await writerFirst.InitializeSchemaAsync();
        var storeAfter = new SqlServerEventStore(
            _connectionString!,
            options: new SqlServerEventStoreOptions { SchemaName = afterWriter, Tenancy = Tenancy.Single });
        await storeAfter.InitializeSchemaAsync();
        Assert.True((await storeAfter.VerifySchemaAsync()).Matches);

        var beforeWriter = "ord_store";
        var storeFirst = new SqlServerEventStore(
            _connectionString!,
            options: new SqlServerEventStoreOptions { SchemaName = beforeWriter, Tenancy = Tenancy.Single });
        await storeFirst.InitializeSchemaAsync();
        var writerSecond = new SqlServerOutboxWriter(_connectionString!, schemaName: beforeWriter);
        await writerSecond.InitializeSchemaAsync();
        Assert.True((await writerSecond.VerifySchemaAsync()).Matches);

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using (var drop = new SqlCommand(
            $"DROP INDEX [ix_outbox_sent] ON [{beforeWriter}].[outbox]", connection))
        {
            await drop.ExecuteNonQueryAsync();
        }

        var missingIndex = await storeFirst.VerifySchemaAsync();
        Assert.False(missingIndex.Matches);
        Assert.Contains(missingIndex.Missing, item => item.Contains("ix_outbox_sent", StringComparison.Ordinal));

        await using (var stamp = new SqlCommand(
            $"UPDATE [{beforeWriter}].[schema_info] SET [format] = 2 WHERE [component] = N'outbox'", connection))
        {
            await stamp.ExecuteNonQueryAsync();
        }

        var wrongStamp = await writerSecond.VerifySchemaAsync();
        Assert.False(wrongStamp.Matches);
        Assert.Equal("2", wrongStamp.FoundFormat);
        Assert.Contains(wrongStamp.Missing, item => item.Contains("recreate the outbox table", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Processed_time_comes_from_the_database_clock()
    {
        var writer = new SqlServerOutboxWriter(_connectionString!, schemaName: "clock", claimLease: TimeSpan.Zero);
        await writer.InitializeSchemaAsync();
        await writer.WriteAsync(Row(1));

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        var before = await ReadDatabaseNowAsync(connection);
        await writer.MarkAsProcessedAsync(1);
        var after = await ReadDatabaseNowAsync(connection);

        await using var read = new SqlCommand(
            "SELECT processed_at FROM [clock].[outbox] WHERE global_position = 1", connection);
        var processed = (DateTime)(await read.ExecuteScalarAsync())!;
        Assert.InRange(processed, before.AddSeconds(-1), after.AddSeconds(1));
    }

    [Fact]
    public async Task Claim_plan_uses_the_pending_index()
    {
        var writer = new SqlServerOutboxWriter(_connectionString!, schemaName: "planbox", claimLease: TimeSpan.Zero);
        await writer.InitializeSchemaAsync();
        // Sent rows sit at the low positions. The claim names ix_outbox_pending,
        // and the plan has to use it.
        var sent = new List<OutboxMessage>();
        for (var i = 1; i <= 8000; i++)
            sent.Add(Row(i));
        await writer.WriteBatchAsync(sent);
        await using (var mark = new SqlConnection(_connectionString))
        {
            await mark.OpenAsync();
            await using var update = new SqlCommand(
                "UPDATE [planbox].[outbox] SET processed_at = SYSUTCDATETIME() WHERE global_position <= 8000",
                mark);
            await update.ExecuteNonQueryAsync();
        }

        var pending = new List<OutboxMessage>();
        for (var i = 8001; i <= 9000; i++)
            pending.Add(Row(i));
        await writer.WriteBatchAsync(pending);

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using (var stats = new SqlCommand("UPDATE STATISTICS [planbox].[outbox]", connection))
            await stats.ExecuteNonQueryAsync();

        await writer.GetUnprocessedAsync(10);
        await using var plan = new SqlCommand(
            """
            SELECT TOP (1) CONVERT(nvarchar(max), qp.query_plan)
            FROM sys.dm_exec_query_stats qs
            CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) st
            CROSS APPLY sys.dm_exec_query_plan(qs.plan_handle) qp
            WHERE st.text LIKE N'%UPDLOCK, READPAST, ROWLOCK%'
              AND st.text LIKE N'%planbox%'
            ORDER BY qs.last_execution_time DESC
            """,
            connection);
        var xml = (string?)await plan.ExecuteScalarAsync();
        Assert.False(string.IsNullOrEmpty(xml));
        Assert.True(PlanUsesPendingIndex(xml!));
    }

    private static bool PlanUsesPendingIndex(string xml)
    {
        var document = XDocument.Parse(xml);
        XNamespace showplan = "http://schemas.microsoft.com/sqlserver/2004/07/showplan";
        return document.Descendants(showplan + "RelOp").Any(op =>
        {
            var physical = op.Attribute("PhysicalOp")?.Value;
            if (physical is not ("Index Seek" or "Index Scan"))
                return false;
            return op.Descendants(showplan + "Object").Any(item =>
                string.Equals(item.Attribute("Index")?.Value, "[ix_outbox_pending]", StringComparison.OrdinalIgnoreCase));
        });
    }

    private static async Task<DateTime> ReadDatabaseNowAsync(SqlConnection connection)
    {
        await using var command = new SqlCommand("SELECT SYSUTCDATETIME()", connection);
        return (DateTime)(await command.ExecuteScalarAsync())!;
    }

    private static OutboxMessage Row(long position)
        => new()
        {
            Id = Guid.NewGuid(),
            EventType = "TestEvent",
            SchemaVersion = 1,
            CodecId = 1,
            Payload = "{}"u8.ToArray(),
            Metadata = "{}",
            CreatedAt = DateTime.UtcNow,
            StreamId = "stream-1",
            SequencePosition = position
        };
}
