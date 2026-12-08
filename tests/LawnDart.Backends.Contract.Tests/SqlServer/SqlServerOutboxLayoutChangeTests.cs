using LawnDart.EventSourcing.SqlServer;
using LawnDart.EventSourcing.SqlServer.EventStore;
using LawnDart.EventSourcing.SqlServer.Outbox;
using LawnDart.EventStore;
using LawnDart.Outbox;
using Microsoft.Data.SqlClient;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>
/// Drain and recreate, and rename then copy. The statements are the ones in docs/OUTBOX_PATTERN.md.
/// </summary>
[Collection("SqlServerContract")]
[Trait("Category", "Integration")]
public sealed class SqlServerOutboxLayoutChangeTests(SqlServerContractFixture fixture)
{
    [Fact]
    public async Task Drain_Drop_AndInitialize_KeepsEvents_AndStartsAnEmptyOutbox()
    {
        var schema = "ob" + Guid.NewGuid().ToString("N");
        var store = await OpenAsync(schema);
        var id = Guid.NewGuid();
        var stream = StreamId.For("Order", id.ToString("N"));
        await store.AppendAsync(stream, [new AppendEvent("kept", "{}"u8.ToArray(), "{}"u8.ToArray())]);
        var writer = new SqlServerOutboxWriter(fixture.ConnectionString, schemaName: schema);
        await writer.WriteAsync(Pending(42, id));

        await using (var connection = new SqlConnection(fixture.ConnectionString))
        {
            await connection.OpenAsync();
            await using var drop = new SqlCommand($"""
                DROP TABLE [{schema}].[outbox];
                DELETE FROM [{schema}].[schema_info] WHERE [component] = N'outbox';
                """, connection);
            await drop.ExecuteNonQueryAsync();
        }

        await store.InitializeSchemaAsync();
        Assert.True((await store.VerifySchemaAsync()).Matches);
        Assert.Equal(0, await writer.CountRowsAsync());
        var kept = Assert.Single(await ((IEventLog)store).ReadStreamAsync(stream));
        Assert.Equal("kept", kept.EventType);
    }

    [Fact]
    public async Task Rename_Initialize_AndCopy_KeepsThePendingRow()
    {
        var schema = "ob" + Guid.NewGuid().ToString("N");
        var store = await OpenAsync(schema);
        var stream = StreamId.For("Order", Guid.NewGuid().ToString("N"));
        await store.AppendAsync(stream, [new AppendEvent("kept", "{}"u8.ToArray(), "{}"u8.ToArray())]);
        var eventId = Guid.NewGuid();

        await using (var connection = new SqlConnection(fixture.ConnectionString))
        {
            await connection.OpenAsync();
            // SQL Server compiles each batch against the table that already exists.
            // Drop first, then create, then insert, so the insert sees the old columns.
            await using (var drop = new SqlCommand($"""
                DROP TABLE [{schema}].[outbox];
                DELETE FROM [{schema}].[schema_info] WHERE [component] = N'outbox';
                """, connection))
                await drop.ExecuteNonQueryAsync();

            await using (var create = new SqlCommand($"""
                CREATE TABLE [{schema}].[Outbox] (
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
                    PublishedTo BIGINT NOT NULL CONSTRAINT [DF_Outbox_PublishedTo] DEFAULT 0
                );
                CREATE INDEX [IX_Outbox_ProcessedAt_SequencePosition]
                ON [{schema}].[Outbox](ProcessedAt, SequencePosition)
                WHERE ProcessedAt IS NULL;
                CREATE INDEX [IX_Outbox_CreatedAt]
                ON [{schema}].[Outbox](CreatedAt);
                EXEC sys.sp_addextendedproperty
                    @name = N'LawnDart_OutboxSchemaFormat',
                    @value = N'3',
                    @level0type = N'SCHEMA', @level0name = N'{schema}',
                    @level1type = N'TABLE', @level1name = N'Outbox';
                """, connection))
                await create.ExecuteNonQueryAsync();

            await using (var insert = new SqlCommand($"""
                INSERT INTO [{schema}].[Outbox] (
                    Id, EventType, SchemaVersion, CodecId, Payload, Metadata, CreatedAt,
                    Attempts, StreamId, SequencePosition, PublishedTo)
                VALUES (@id, N'notice', 1, 1, 0x7B7D, @meta, SYSUTCDATETIME(), 3, @stream, 42, 5);
                """, connection))
            {
                insert.Parameters.AddWithValue("@id", eventId);
                insert.Parameters.AddWithValue("@meta", "{}");
                insert.Parameters.AddWithValue("@stream", stream.ToString());
                await insert.ExecuteNonQueryAsync();
            }

            await using (var rename = new SqlCommand(
                $"EXEC sp_rename N'{schema}.outbox', N'outbox_old';", connection))
                await rename.ExecuteNonQueryAsync();
        }

        await store.InitializeSchemaAsync();
        Assert.True((await store.VerifySchemaAsync()).Matches);
        await using (var connection = new SqlConnection(fixture.ConnectionString))
        {
            await connection.OpenAsync();
            await using var copy = new SqlCommand($"""
                INSERT INTO [{schema}].[outbox] (
                    global_position, event_id, event_type, schema_version, codec_id, payload, metadata,
                    created_at, processed_at, attempts, last_error, last_attempt_at, stream_id,
                    dead_lettered_at, claimed_until, published_to)
                SELECT
                    SequencePosition, Id, EventType, SchemaVersion, CodecId, Payload, Metadata,
                    CreatedAt, ProcessedAt, Attempts, LastError, LastAttemptAt, StreamId,
                    DeadLetteredAt, ClaimedUntil, PublishedTo
                FROM [{schema}].[outbox_old];
                """, connection);
            Assert.Equal(1, await copy.ExecuteNonQueryAsync());
        }

        var writer = new SqlServerOutboxWriter(fixture.ConnectionString, schemaName: schema, claimLease: TimeSpan.Zero);
        Assert.True((await writer.VerifySchemaAsync()).Matches);
        var row = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(42, row.SequencePosition);
        Assert.Equal(eventId, row.Id);
        Assert.Equal(3, row.Attempts);
        Assert.Equal(5, row.PublishedTo);
        var kept = Assert.Single(await ((IEventLog)store).ReadStreamAsync(stream));
        Assert.Equal("kept", kept.EventType);
    }

    private async Task<SqlServerEventStore> OpenAsync(string schema)
    {
        var store = new SqlServerEventStore(
            fixture.ConnectionString,
            options: new SqlServerEventStoreOptions
            {
                SchemaName = schema,
                Tenancy = Tenancy.Single,
                EnableOutbox = true,
                AllowTinyPartitionsForTests = true,
                PartitionSize = 10
            });
        await store.InitializeSchemaAsync();
        return store;
    }

    private static OutboxMessage Pending(long position, Guid id)
        => new()
        {
            Id = id,
            EventType = "notice",
            Payload = "{}"u8.ToArray(),
            Metadata = "{}",
            CreatedAt = DateTime.UtcNow,
            StreamId = "acme:Order:1",
            SequencePosition = position
        };
}
