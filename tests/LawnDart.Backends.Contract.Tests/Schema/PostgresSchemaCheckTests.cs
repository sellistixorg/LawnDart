using System.Text;
using LawnDart;
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventSourcing.Postgres.Outbox;
using LawnDart.EventSourcing.Postgres.Snapshots;
using LawnDart.Messaging;
using LawnDart.Messaging.Postgres;
using LawnDart.Projections.Lightweight.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;
using Testcontainers.PostgreSql;

namespace LawnDart.Backends.Contract.Tests;

[Trait("Category", "Integration")]
[Collection("SchemaCheck")]
public sealed class PostgresSchemaCheckTests(PostgresSchemaCheckFixture fixture)
    : IClassFixture<PostgresSchemaCheckFixture>
{
    [Fact]
    public async Task VerifySchemaAsync_MatchesAfterSetup()
    {
        var bundle = await fixture.CreateAsync("chk_match");

        AssertMatch(await bundle.Store.VerifySchemaAsync(), "7");
        AssertMatch(await bundle.Outbox.VerifySchemaAsync(), "7");
        AssertMatch(await bundle.Snapshots.VerifySchemaAsync(), null);
        AssertMatch(await bundle.Views.VerifySchemaAsync(), null);
        AssertMatch(await bundle.Checkpoints.VerifySchemaAsync(), null);
        AssertMatch(await bundle.Projections.VerifySchemaAsync(), null);
        AssertMatch(await bundle.Inbox.VerifySchemaAsync(), "1");

        var services = new ServiceCollection();
        services.AddPostgresProjectionStores("default", fixture.AdminConnectionString, bundle.Schema);
        services.AddPostgresInboxStore(fixture.AdminConnectionString, options => options.SchemaName = bundle.Schema);
        await using var provider = services.BuildServiceProvider();
        AssertMatch(await provider.VerifyPostgresProjectionStoresAsync("default"), null);
        AssertMatch(await provider.VerifyPostgresInboxStoreAsync(), "1");
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesWhenATableIsMissing()
    {
        var bundle = await fixture.CreateAsync("chk_miss");
        await fixture.ExecuteAsync($"""DROP TABLE {LawnDart.EventSourcing.Postgres.PgIdentifier.Qualify(bundle.Schema, "stream_tags")}""");

        var result = await bundle.Store.VerifySchemaAsync();

        Assert.False(result.Matches);
        Assert.Equal("7", result.ExpectedFormat);
        Assert.Equal("7", result.FoundFormat);
        Assert.Contains("stream_tags", result.Missing);
        Assert.Throws<SchemaMismatchException>(result.ThrowIfMismatch);
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesWhenTheTenantsTableIsMissing()
    {
        var bundle = await fixture.CreateAsync("chk_tenants");
        await fixture.ExecuteAsync($"""DROP TABLE {LawnDart.EventSourcing.Postgres.PgIdentifier.Qualify(bundle.Schema, "tenants")}""");

        var result = await bundle.Store.VerifySchemaAsync();

        Assert.False(result.Matches);
        Assert.Equal("7", result.ExpectedFormat);
        Assert.Equal("7", result.FoundFormat);
        Assert.Contains("tenants", result.Missing);
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesWhenTheTagAndTypeIndexIsMissing()
    {
        var bundle = await fixture.CreateAsync("chk_tagtype");
        await fixture.ExecuteAsync($"""DROP INDEX {LawnDart.EventSourcing.Postgres.PgIdentifier.Qualify(bundle.Schema, "ix_event_tags_type")}""");

        var result = await bundle.Store.VerifySchemaAsync();

        Assert.False(result.Matches);
        Assert.Contains("ix_event_tags_type", result.Missing);

        await bundle.Store.InitializeSchemaAsync();
        Assert.True((await bundle.Store.VerifySchemaAsync()).Matches);
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesWhenAnOutboxIndexIsMissing()
    {
        var bundle = await fixture.CreateAsync("chk_outbox_idx");
        var pending = LawnDart.EventSourcing.Postgres.PgIdentifier.Qualify(bundle.Schema, "ix_outbox_pending");
        var sent = LawnDart.EventSourcing.Postgres.PgIdentifier.Qualify(bundle.Schema, "ix_outbox_sent");
        await fixture.ExecuteAsync($"""
            DROP INDEX {pending};
            DROP INDEX {sent};
            """);

        var store = await bundle.Store.VerifySchemaAsync();
        var writer = await bundle.Outbox.VerifySchemaAsync();

        Assert.False(store.Matches);
        Assert.False(writer.Matches);
        Assert.Contains("ix_outbox_pending", store.Missing);
        Assert.Contains("ix_outbox_sent", store.Missing);
        Assert.Contains("ix_outbox_pending", writer.Missing);
        Assert.Contains("ix_outbox_sent", writer.Missing);
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesWhenTheTagRegistryIsMissing()
    {
        var bundle = await fixture.CreateAsync("chk_tagreg");
        await fixture.ExecuteAsync($"""DROP TABLE {LawnDart.EventSourcing.Postgres.PgIdentifier.Qualify(bundle.Schema, "tags")}""");

        var result = await bundle.Store.VerifySchemaAsync();

        Assert.False(result.Matches);
        Assert.Equal("7", result.FoundFormat);
        Assert.Contains("tags", result.Missing);
        Assert.Contains(result.Missing, item => item.Contains("earlier table layout", StringComparison.Ordinal));
    }

    /// <summary>
    /// The layout written by step 6b-1: tenant and stream keys, but tag text on
    /// event_tags and stream_tags and no tag registry.
    /// </summary>
    [Fact]
    public async Task InitializeSchemaAsync_RefusesTheTextTagLayout()
    {
        var schema = "chk_txt7_" + Guid.NewGuid().ToString("N")[..8];
        await fixture.ExecuteAsync($"""
            CREATE SCHEMA {schema};
            CREATE TABLE {schema}.schema_info (
                component text PRIMARY KEY,
                format int NOT NULL,
                partition_count int NOT NULL,
                partitioning boolean NOT NULL,
                partition_size bigint,
                updated_at timestamptz NOT NULL);
            INSERT INTO {schema}.schema_info VALUES ('events', 7, 0, true, 100000000, now());
            CREATE TABLE {schema}.tenants (tenant_key int PRIMARY KEY, tenant_id text NOT NULL UNIQUE);
            CREATE TABLE {schema}.events (global_position bigint, stream_key bigint, tenant_key int, tags text[]);
            CREATE TABLE {schema}.streams (stream_key bigint, tenant_key int, stream_id text);
            CREATE TABLE {schema}.event_tags (global_position bigint, event_type_id int, tag text, tenant_key int);
            CREATE TABLE {schema}.stream_tags (tenant_key int, tag text, stream_key bigint);
            """);

        var store = new PostgresEventStore(
            fixture.AdminConnectionString,
            options: new PostgresEventStoreOptions
            {
                ConnectionString = fixture.AdminConnectionString,
                SchemaName = schema
            });
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => store.InitializeSchemaAsync());
        Assert.Contains("Recreate the database", ex.Message, StringComparison.Ordinal);
        Assert.Contains(schema, ex.Message, StringComparison.Ordinal);

        var check = await store.VerifySchemaAsync();
        Assert.False(check.Matches);
        Assert.Contains(check.Missing, item => item.Contains("earlier table layout", StringComparison.Ordinal));
        Assert.Contains("tags", check.Missing);

        // A registry alone does not make the layout current while the tag tables still hold text.
        await fixture.ExecuteAsync($"""
            CREATE TABLE {schema}.tags (tag_id bigint PRIMARY KEY, tenant_key int NOT NULL, tag text NOT NULL);
            """);
        ex = await Assert.ThrowsAsync<InvalidOperationException>(() => store.InitializeSchemaAsync());
        Assert.Contains("Recreate the database", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task InitializeSchemaAsync_RefusesEarlierFormat7Layout()
    {
        var schema = "chk_old7_" + Guid.NewGuid().ToString("N")[..8];
        await fixture.ExecuteAsync($"""
            CREATE SCHEMA {schema};
            CREATE TABLE {schema}.schema_info (
                component text PRIMARY KEY,
                format int NOT NULL,
                partitioning boolean NOT NULL,
                partition_size bigint,
                updated_at timestamptz NOT NULL);
            INSERT INTO {schema}.schema_info VALUES ('events', 7, true, 100000000, now());
            CREATE TABLE {schema}.events (global_position bigint, tenant_id text, stream_id text);
            CREATE TABLE {schema}.streams (tenant_id text, stream_id text, tags text[]);
            """);

        var store = new PostgresEventStore(
            fixture.AdminConnectionString,
            options: new PostgresEventStoreOptions
            {
                ConnectionString = fixture.AdminConnectionString,
                SchemaName = schema
            });
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => store.InitializeSchemaAsync());
        Assert.Contains("Recreate the database", ex.Message, StringComparison.Ordinal);
        Assert.Contains(schema, ex.Message, StringComparison.Ordinal);

        var check = await store.VerifySchemaAsync();
        Assert.False(check.Matches);
        Assert.Contains(check.Missing, item => item.Contains("earlier table layout", StringComparison.Ordinal));
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesOnAnOlderStamp()
    {
        var bundle = await fixture.CreateAsync("chk_stamp");
        var info = LawnDart.EventSourcing.Postgres.PgIdentifier.Qualify(bundle.Schema, "schema_info");
        await fixture.ExecuteAsync($"""
            UPDATE {info} SET format = 0 WHERE component IN ('events', 'outbox', 'inbox')
            """);

        var events = await bundle.Store.VerifySchemaAsync();
        var outbox = await bundle.Outbox.VerifySchemaAsync();
        var inbox = await bundle.Inbox.VerifySchemaAsync();

        Assert.False(events.Matches);
        Assert.Equal("7", events.ExpectedFormat);
        Assert.Equal("0", events.FoundFormat);
        Assert.False(outbox.Matches);
        Assert.Equal("0", outbox.FoundFormat);
        Assert.False(inbox.Matches);
        Assert.Equal("0", inbox.FoundFormat);
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesWhenTheFunctionBodyIsReplaced()
    {
        var bundle = await fixture.CreateAsync("chk_body");
        var quoted = LawnDart.EventSourcing.Postgres.PgIdentifier.Quote(bundle.Schema);
        var escaped = bundle.Schema.Replace("'", "''", StringComparison.Ordinal);
        await fixture.ExecuteAsync($"""
            DO $drop$
            DECLARE sig regprocedure;
            BEGIN
                FOR sig IN
                    SELECT p.oid::regprocedure
                    FROM pg_proc p
                    JOIN pg_namespace n ON n.oid = p.pronamespace
                    WHERE n.nspname = '{escaped}'
                      AND p.proname IN ('append_to_stream', 'save_projection_flush')
                LOOP
                    EXECUTE 'DROP FUNCTION ' || sig::text;
                END LOOP;
            END
            $drop$;
            CREATE FUNCTION {quoted}.append_to_stream() RETURNS void LANGUAGE sql AS 'SELECT 1';
            CREATE FUNCTION {quoted}.save_projection_flush() RETURNS void LANGUAGE sql AS 'SELECT 1';
            """);

        var events = await bundle.Store.VerifySchemaAsync();
        var projections = await bundle.Projections.VerifySchemaAsync();

        Assert.False(events.Matches);
        Assert.Equal("7", events.FoundFormat);
        Assert.Contains("append_to_stream body", events.Missing);
        Assert.False(projections.Matches);
        Assert.Contains("save_projection_flush body", projections.Missing);
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesOnANewerMarkerVersion()
    {
        var bundle = await fixture.CreateAsync("chk_ver");
        await ReplaceBodyAsync(bundle.Schema, "append_to_stream", "LawnDart:append_to_stream:7", "LawnDart:append_to_stream:8");
        await ReplaceBodyAsync(bundle.Schema, "save_projection_flush", "LawnDart:save_projection_flush:1", "LawnDart:save_projection_flush:2");

        var version2Events = await bundle.Store.VerifySchemaAsync();
        var version2Flush = await bundle.Projections.VerifySchemaAsync();
        Assert.False(version2Events.Matches);
        Assert.Contains("append_to_stream body", version2Events.Missing);
        Assert.False(version2Flush.Matches);
        Assert.Contains("save_projection_flush body", version2Flush.Missing);

        await ReplaceBodyAsync(bundle.Schema, "append_to_stream", "LawnDart:append_to_stream:8", "LawnDart:append_to_stream:50");
        await ReplaceBodyAsync(bundle.Schema, "save_projection_flush", "LawnDart:save_projection_flush:2", "LawnDart:save_projection_flush:10");

        var version10Events = await bundle.Store.VerifySchemaAsync();
        var version10Flush = await bundle.Projections.VerifySchemaAsync();
        Assert.False(version10Events.Matches);
        Assert.Contains("append_to_stream body", version10Events.Missing);
        Assert.False(version10Flush.Matches);
        Assert.Contains("save_projection_flush body", version10Flush.Missing);
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesWhenTheBodyChangesAndKeepsTheMarker()
    {
        var bundle = await fixture.CreateAsync("chk_edit");
        await ReplaceBodyAsync(bundle.Schema, "append_to_stream", "PERFORM pg_current_xact_id();", "PERFORM pg_current_xact_id(); PERFORM 1;");
        await ReplaceBodyAsync(bundle.Schema, "save_projection_flush", "RETURN 1;", "RETURN 2;");

        var events = await bundle.Store.VerifySchemaAsync();
        var projections = await bundle.Projections.VerifySchemaAsync();

        Assert.False(events.Matches);
        Assert.Contains("append_to_stream body", events.Missing);
        Assert.False(projections.Matches);
        Assert.Contains("save_projection_flush body", projections.Missing);
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesWhenAnExtraOverloadExists()
    {
        var bundle = await fixture.CreateAsync("chk_over");
        var quoted = LawnDart.EventSourcing.Postgres.PgIdentifier.Quote(bundle.Schema);
        await fixture.ExecuteAsync($"""
            CREATE FUNCTION {quoted}.append_to_stream(x text) RETURNS void LANGUAGE sql AS 'SELECT 1';
            CREATE FUNCTION {quoted}.save_projection_flush(x text) RETURNS void LANGUAGE sql AS 'SELECT 1';
            """);

        var events = await bundle.Store.VerifySchemaAsync();
        var projections = await bundle.Projections.VerifySchemaAsync();

        Assert.False(events.Matches);
        Assert.Contains("append_to_stream body", events.Missing);
        Assert.False(projections.Matches);
        Assert.Contains("save_projection_flush body", projections.Missing);
    }

    [Fact]
    public async Task VerifySchemaAsync_MismatchesWhenARangeIndexOrTheRangeFunctionIsMissing()
    {
        var range = await fixture.CreateAsync("chk_part");
        await fixture.ExecuteAsync($"""DROP TABLE {LawnDart.EventSourcing.Postgres.PgIdentifier.Qualify(range.Schema, "events_p0")}""");
        var droppedRange = await range.Store.VerifySchemaAsync();
        Assert.False(droppedRange.Matches);
        Assert.Contains("events_p0", droppedRange.Missing);

        var index = await fixture.CreateAsync("chk_key");
        await fixture.ExecuteAsync($"""DROP INDEX {LawnDart.EventSourcing.Postgres.PgIdentifier.Qualify(index.Schema, "ix_events_stream")}""");
        var droppedIndex = await index.Store.VerifySchemaAsync();
        Assert.False(droppedIndex.Matches);
        Assert.Contains("ix_events_stream", droppedIndex.Missing);

        var function = await fixture.CreateAsync("chk_ens");
        await ReplaceBodyAsync(function.Schema, "ensure_event_partitions", "LawnDart:ensure_event_partitions:1", "LawnDart:ensure_event_partitions:2");
        var changed = await function.Store.VerifySchemaAsync();
        Assert.False(changed.Matches);
        Assert.Contains(changed.Missing, m => m.StartsWith("ensure_event_partitions", StringComparison.Ordinal));
    }

    private Task ReplaceBodyAsync(string schema, string function, string from, string to)
    {
        var escapedSchema = schema.Replace("'", "''", StringComparison.Ordinal);
        var escapedFrom = from.Replace("'", "''", StringComparison.Ordinal);
        var escapedTo = to.Replace("'", "''", StringComparison.Ordinal);
        return fixture.ExecuteAsync($"""
            UPDATE pg_proc AS p
            SET prosrc = replace(p.prosrc, '{escapedFrom}', '{escapedTo}')
            FROM pg_namespace AS n
            WHERE n.oid = p.pronamespace
              AND n.nspname = '{escapedSchema}'
              AND p.proname = '{function}'
            """);
    }

    [Fact]
    public async Task VerifySchemaAsync_DoesNotChangeTheCatalog()
    {
        var bundle = await fixture.CreateAsync("chk_still");
        var before = await fixture.CatalogAsync(bundle.Schema);

        await bundle.Store.VerifySchemaAsync();
        await bundle.Outbox.VerifySchemaAsync();
        await bundle.Snapshots.VerifySchemaAsync();
        await bundle.Views.VerifySchemaAsync();
        await bundle.Checkpoints.VerifySchemaAsync();
        await bundle.Projections.VerifySchemaAsync();
        await bundle.Inbox.VerifySchemaAsync();

        var after = await fixture.CatalogAsync(bundle.Schema);
        Assert.Equal(before, after);
    }

    [Fact]
    public async Task VerifySchemaAsync_WorksForAReadOnlyLogin()
    {
        var bundle = await fixture.CreateAsync("chk_read");
        var reader = await fixture.ReaderConnectionAsync(bundle.Schema);
        var read = fixture.Open(reader, bundle.Schema);
        var before = await fixture.CatalogAsync(bundle.Schema);

        AssertMatch(await read.Store.VerifySchemaAsync(), "7");
        AssertMatch(await read.Outbox.VerifySchemaAsync(), "7");
        AssertMatch(await read.Snapshots.VerifySchemaAsync(), null);
        AssertMatch(await read.Views.VerifySchemaAsync(), null);
        AssertMatch(await read.Checkpoints.VerifySchemaAsync(), null);
        AssertMatch(await read.Projections.VerifySchemaAsync(), null);
        AssertMatch(await read.Inbox.VerifySchemaAsync(), "1");

        var after = await fixture.CatalogAsync(bundle.Schema);
        Assert.Equal(before, after);

        await using var connection = new NpgsqlConnection(reader);
        await connection.OpenAsync();
        var info = LawnDart.EventSourcing.Postgres.PgIdentifier.Qualify(bundle.Schema, "schema_info");
        await using var write = new NpgsqlCommand(
            $"UPDATE {info} SET format = format WHERE component = 'events'",
            connection);
        var denied = await Assert.ThrowsAsync<PostgresException>(() => write.ExecuteNonQueryAsync());
        Assert.Equal("42501", denied.SqlState);
    }

    private static void AssertMatch(SchemaCheckResult result, string? format)
    {
        Assert.True(
            result.Matches,
            $"expected {format}, found {result.FoundFormat}, missing {string.Join(", ", result.Missing)}");
        Assert.Equal(format, result.ExpectedFormat);
        Assert.Equal(format, result.FoundFormat);
        Assert.Empty(result.Missing);
        result.ThrowIfMismatch();
    }
}

public sealed class PostgresSchemaCheckFixture : IAsyncLifetime
{
    private PostgreSqlContainer? _container;

    public string AdminConnectionString { get; private set; } = "";

    public async Task InitializeAsync()
    {
        _container = new PostgreSqlBuilder(PostgresTestImage.Current)
            .WithDatabase("lawndart")
            .WithUsername("postgres")
            .WithPassword("postgres")
            .Build();
        await _container.StartAsync();
        AdminConnectionString = _container.GetConnectionString();
        await ExecuteAsync("""
            DO $$ BEGIN
                CREATE ROLE lawndart_schema_reader LOGIN PASSWORD 'lawndart_schema_reader'
                    NOSUPERUSER NOCREATEDB NOCREATEROLE;
            EXCEPTION
                WHEN duplicate_object THEN NULL;
            END $$;
            GRANT CONNECT ON DATABASE lawndart TO lawndart_schema_reader;
            """);
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
            await _container.DisposeAsync();
    }

    public PgBundle Open(string connectionString, string schema)
    {
        var options = new PostgresEventStoreOptions
        {
            ConnectionString = connectionString,
            SchemaName = schema,
            Tenancy = Tenancy.Single
        };
        var projectionOptions = new PostgresProjectionStoreOptions
        {
            ConnectionString = connectionString,
            SchemaName = schema
        };
        var views = new PostgresViewStore(projectionOptions);
        var checkpoints = new PostgresCheckpointStore(projectionOptions, views);
        return new PgBundle(
            schema,
            new PostgresEventStore(connectionString, options: options),
            new PostgresOutboxWriter(connectionString, schemaName: schema),
            new PostgresSnapshotStore(options),
            views,
            checkpoints,
            new PostgresProjectionStore(views, checkpoints),
            new PostgresInboxStore(
                Options.Create(new PostgresInboxStoreOptions
                {
                    ConnectionString = connectionString,
                    SchemaName = schema
                }),
                Options.Create(new MessagingOptions())));
    }

    public async Task<PgBundle> CreateAsync(string schema)
    {
        var bundle = Open(AdminConnectionString, schema);
        await bundle.Store.InitializeSchemaAsync();
        await bundle.Outbox.InitializeSchemaAsync();
        await bundle.Snapshots.InitializeSchemaAsync();
        await bundle.Projections.InitializeSchemaAsync();
        await bundle.Inbox.InitializeSchemaAsync();
        return bundle;
    }

    public async Task<string> ReaderConnectionAsync(string schema)
    {
        var quoted = LawnDart.EventSourcing.Postgres.PgIdentifier.Quote(schema);
        await ExecuteAsync($"""
            GRANT USAGE ON SCHEMA {quoted} TO lawndart_schema_reader;
            GRANT SELECT ON {quoted}.schema_info TO lawndart_schema_reader;
            """);
        var builder = new NpgsqlConnectionStringBuilder(AdminConnectionString)
        {
            Username = "lawndart_schema_reader",
            Password = "lawndart_schema_reader"
        };
        return builder.ConnectionString;
    }

    public async Task ExecuteAsync(string sql)
    {
        await using var connection = new NpgsqlConnection(AdminConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    public async Task<string> CatalogAsync(string schema)
    {
        await using var connection = new NpgsqlConnection(AdminConnectionString);
        await connection.OpenAsync();
        var builder = new StringBuilder();
        await AppendAsync(connection, builder, """
            SELECT c.relkind::text || ' ' || c.relname
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = @schema
            ORDER BY 1
            """, schema);
        await AppendAsync(connection, builder, """
            SELECT p.proname || ' ' || md5(p.prosrc)
            FROM pg_proc p
            JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = @schema
            ORDER BY 1
            """, schema);
        await AppendAsync(connection, builder, """
            SELECT t.tgname || ' ' || c.relname
            FROM pg_trigger t
            JOIN pg_class c ON c.oid = t.tgrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = @schema AND NOT t.tgisinternal
            ORDER BY 1
            """, schema);
        await AppendAsync(connection, builder, """
            SELECT typname
            FROM pg_type t
            JOIN pg_namespace n ON n.oid = t.typnamespace
            WHERE n.nspname = @schema
            ORDER BY 1
            """, schema);
        var info = LawnDart.EventSourcing.Postgres.PgIdentifier.Qualify(schema, "schema_info");
        await using (var command = new NpgsqlCommand($"""
            SELECT component || ' ' || format::text || ' ' || partition_count::text
                || ' ' || partitioning::text || ' ' || coalesce(partition_size::text, '-') || ' ' || updated_at::text
            FROM {info}
            ORDER BY component
            """, connection))
        await using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                builder.Append(reader.GetString(0));
                builder.Append('\n');
            }
        }

        return builder.ToString();
    }

    private static async Task AppendAsync(
        NpgsqlConnection connection,
        StringBuilder builder,
        string sql,
        string schema)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue("schema", schema);
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            builder.Append(reader.GetString(0));
            builder.Append('\n');
        }
    }
}

public sealed record PgBundle(
    string Schema,
    PostgresEventStore Store,
    PostgresOutboxWriter Outbox,
    PostgresSnapshotStore Snapshots,
    PostgresViewStore Views,
    PostgresCheckpointStore Checkpoints,
    PostgresProjectionStore Projections,
    PostgresInboxStore Inbox);

[CollectionDefinition("SchemaCheck", DisableParallelization = true)]
public sealed class SchemaCheckCollection;
