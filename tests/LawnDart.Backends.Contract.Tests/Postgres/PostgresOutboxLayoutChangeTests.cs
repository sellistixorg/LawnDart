using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventSourcing.Postgres.Outbox;
using LawnDart.EventStore;
using Npgsql;

namespace LawnDart.Backends.Contract.Tests;

/// <summary>
/// Drain and recreate, and rename then copy. The statements are the ones in docs/OUTBOX_PATTERN.md.
/// </summary>
[Collection("PostgresContract")]
[Trait("Category", "Integration")]
public sealed class PostgresOutboxLayoutChangeTests(PostgresContractFixture fixture)
{
    [Fact]
    public async Task Drain_Drop_AndInitialize_KeepsEvents_AndStartsAnEmptyOutbox()
    {
        var schema = "ob" + Guid.NewGuid().ToString("N");
        var store = await OpenAsync(schema);
        var stream = StreamId.For("Order", Guid.NewGuid().ToString("N"));
        await store.AppendAsync(stream, [new AppendEvent("kept", "{}"u8.ToArray(), "{}"u8.ToArray())]);

        await using (var connection = new NpgsqlConnection(fixture.AdminConnectionString))
        {
            await connection.OpenAsync();
            await using var drop = new NpgsqlCommand($"""
                DROP TABLE {Pg(schema)}.outbox;
                DELETE FROM {Pg(schema)}.schema_info WHERE component = 'outbox';
                """, connection);
            await drop.ExecuteNonQueryAsync();
        }

        await store.InitializeSchemaAsync();
        Assert.True((await store.VerifySchemaAsync()).Matches);
        var writer = new PostgresOutboxWriter(fixture.AdminConnectionString, schemaName: schema);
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

        await using (var connection = new NpgsqlConnection(fixture.AdminConnectionString))
        {
            await connection.OpenAsync();
            await using (var oldShape = new NpgsqlCommand($"""
                DROP TABLE {Pg(schema)}.outbox;
                UPDATE {Pg(schema)}.schema_info SET format = 2 WHERE component = 'outbox';
                CREATE TABLE {Pg(schema)}.outbox (
                    id uuid PRIMARY KEY,
                    event_type text NOT NULL,
                    schema_version int NOT NULL,
                    codec_id smallint NOT NULL,
                    payload bytea NOT NULL,
                    metadata jsonb NOT NULL,
                    created_at timestamptz NOT NULL,
                    processed_at timestamptz NULL,
                    attempts int NOT NULL,
                    last_error text NULL,
                    last_attempt_at timestamptz NULL,
                    stream_id text NOT NULL,
                    sequence_position bigint NOT NULL,
                    dead_lettered_at timestamptz NULL,
                    claimed_until timestamptz NULL,
                    published_to bigint NOT NULL DEFAULT 0
                );
                CREATE INDEX ix_outbox_pending
                ON {Pg(schema)}.outbox (sequence_position)
                WHERE processed_at IS NULL AND dead_lettered_at IS NULL;
                ALTER TABLE {Pg(schema)}.outbox SET (
                    autovacuum_vacuum_scale_factor = 0.01,
                    autovacuum_vacuum_threshold = 1000,
                    autovacuum_analyze_scale_factor = 0.02,
                    autovacuum_analyze_threshold = 1000
                );
                """, connection))
                await oldShape.ExecuteNonQueryAsync();

            await using (var insert = new NpgsqlCommand($"""
                INSERT INTO {Pg(schema)}.outbox (
                    id, event_type, schema_version, codec_id, payload, metadata, created_at,
                    attempts, stream_id, sequence_position, published_to)
                VALUES (@id, 'notice', 1, 1, decode('7b7d', 'hex'), @meta::jsonb, clock_timestamp(), 3, @stream, 42, 5);
                """, connection))
            {
                insert.Parameters.AddWithValue("id", eventId);
                insert.Parameters.AddWithValue("meta", "{}");
                insert.Parameters.AddWithValue("stream", stream.ToString());
                await insert.ExecuteNonQueryAsync();
            }

            await using (var move = new NpgsqlCommand($"""
                ALTER TABLE {Pg(schema)}.outbox RENAME TO outbox_old;
                ALTER INDEX {Pg(schema)}.ix_outbox_pending RENAME TO ix_outbox_old_pending;
                ALTER TABLE {Pg(schema)}.outbox_old RENAME CONSTRAINT outbox_pkey TO outbox_old_pkey;
                DELETE FROM {Pg(schema)}.schema_info WHERE component = 'outbox';
                """, connection))
                await move.ExecuteNonQueryAsync();
        }

        await store.InitializeSchemaAsync();
        Assert.True((await store.VerifySchemaAsync()).Matches);
        await using (var connection = new NpgsqlConnection(fixture.AdminConnectionString))
        {
            await connection.OpenAsync();
            await using var copy = new NpgsqlCommand($"""
                INSERT INTO {Pg(schema)}.outbox (
                    global_position, event_id, event_type, schema_version, codec_id, payload, metadata,
                    created_at, processed_at, attempts, last_error, last_attempt_at, stream_id,
                    dead_lettered_at, claimed_until, published_to)
                SELECT
                    sequence_position, id, event_type, schema_version, codec_id, payload, metadata,
                    created_at, processed_at, attempts, last_error, last_attempt_at, stream_id,
                    dead_lettered_at, claimed_until, published_to
                FROM {Pg(schema)}.outbox_old;
                """, connection);
            Assert.Equal(1, await copy.ExecuteNonQueryAsync());
        }

        var writer = new PostgresOutboxWriter(fixture.AdminConnectionString, schemaName: schema, claimLease: TimeSpan.Zero);
        Assert.True((await writer.VerifySchemaAsync()).Matches);
        var row = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(42, row.SequencePosition);
        Assert.Equal(eventId, row.Id);
        Assert.Equal(3, row.Attempts);
        Assert.Equal(5, row.PublishedTo);
        var kept = Assert.Single(await ((IEventLog)store).ReadStreamAsync(stream));
        Assert.Equal("kept", kept.EventType);
    }

    private async Task<PostgresEventStore> OpenAsync(string schema)
    {
        var store = new PostgresEventStore(
            fixture.AdminConnectionString,
            options: new PostgresEventStoreOptions
            {
                ConnectionString = fixture.AdminConnectionString,
                SchemaName = schema,
                Tenancy = Tenancy.Single,
                EnableOutbox = true,
                AllowTinyPartitionsForTests = true,
                PartitionSize = 10
            });
        await store.InitializeSchemaAsync();
        return store;
    }

    private static string Pg(string schema) => "\"" + schema + "\"";
}
