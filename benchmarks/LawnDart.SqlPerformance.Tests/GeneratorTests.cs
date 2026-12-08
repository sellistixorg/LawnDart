namespace LawnDart.SqlPerformance.Tests;

public sealed class GeneratorTests
{
    [Fact]
    public void Same_seed_makes_the_same_rows()
    {
        GeneratorChecks.AssertStable();
    }

    [Fact]
    public void Sizes_cover_the_configured_counts()
    {
        Assert.Equal(1_000_000, SizeParser.Parse("1M"));
        Assert.Equal(10_000_000, SizeParser.Parse("10M"));
        Assert.Equal(10_000_000, SizeParser.Parse("10m"));
        Assert.Equal(10_000_000, DatasetPlan.TenMillion);
        Assert.Equal(100_000_000, SizeParser.Parse("100M"));
        Assert.Equal(1_000_000_000, SizeParser.Parse("1B"));
        Assert.Equal(1_000_000, SizeParser.Parse("1000000"));
        Assert.Equal(1_000_000, DatasetPlan.Default.Size);
    }

    [Fact]
    public void Catalog_exposes_rare_type_and_many_tags()
    {
        var catalog = new EventGenerator(new DatasetPlan(20_000, seed: 7, tenants: 4)).Catalog();
        Assert.Equal(EventGenerator.RareType, catalog.RareType);
        Assert.Contains(EventGenerator.RareType, EventGenerator.EventTypeNames);
        Assert.Equal(TagPicker.ManyTagCount, catalog.ManyTags.Length);
        Assert.Equal("sku:0", catalog.ManyTags[0]);
        Assert.Equal("sku:15", catalog.ManyTags[^1]);
    }

    [Fact]
    public void Default_one_million_lengths_are_unchanged()
    {
        var lengths = new EventGenerator(DatasetPlan.Default).StreamLengths;
        Assert.Equal(7818, lengths.Count);
        Assert.Equal(149, lengths[^1]);
        Assert.Equal(36, lengths.Count(length => length == DatasetPlan.EntityReadShort));
        Assert.Equal(40, lengths.Count(length => length == DatasetPlan.EntityReadMedian));
        Assert.Equal(40, lengths.Count(length => length == DatasetPlan.EntityReadLong));
    }

    [Fact]
    public void Default_one_million_catalog_lists_the_known_entity_streams()
    {
        var catalog = new EventGenerator(DatasetPlan.Default).Catalog();
        Assert.Equal(DatasetPlan.EntityReadSampleLimit, catalog.EntityReads5.Count);
        Assert.Equal(DatasetPlan.EntityReadSampleLimit, catalog.EntityReads102.Count);
        Assert.Equal(DatasetPlan.EntityReadSampleLimit, catalog.EntityReads200.Count);
        Assert.Equal("t0:shipment:1bb6ddcd-b3c1-4351-aa5f-181e6175e803", catalog.EntityReads5[0].StreamId);
        Assert.Equal("t0", catalog.EntityReads5[0].Tenant);
        Assert.Equal("shipment:1bb6ddcdb3c14351aa5f181e6175e803", catalog.EntityReads5[0].Tag);
        Assert.Equal(5, catalog.EntityReads5[0].EventCount);
        Assert.Equal("t0:order:2a938c60-21ce-441d-87ed-44c6a3b0ea8e", catalog.EntityReads102[0].StreamId);
        Assert.Equal("order:2a938c6021ce441d87ed44c6a3b0ea8e", catalog.EntityReads102[0].Tag);
        Assert.Equal(102, catalog.EntityReads102[0].EventCount);
        Assert.Equal("t0:order:a8e0393e-44c8-4ee6-8939-6d1ce8c7b2aa", catalog.EntityReads200[0].StreamId);
        Assert.Equal("order:a8e0393e44c84ee689396d1ce8c7b2aa", catalog.EntityReads200[0].Tag);
        Assert.Equal(200, catalog.EntityReads200[0].EventCount);
    }

    [Fact]
    public void Small_supported_size_still_has_entity_read_streams()
    {
        var plan = new DatasetPlan(1_000, seed: 1, tenants: 8);
        Assert.True(plan.Size >= DatasetPlan.MinimumEntityReadSize);
        var generator = new EventGenerator(plan);
        Assert.Contains(DatasetPlan.EntityReadShort, generator.StreamLengths);
        Assert.Contains(DatasetPlan.EntityReadMedian, generator.StreamLengths);
        Assert.Contains(DatasetPlan.EntityReadLong, generator.StreamLengths);
        var catalog = generator.Catalog();
        GeneratorChecks.AssertEntityReadsAvoidWrites(catalog);
        Assert.Equal(GeneratorChecks.Fingerprint(plan), GeneratorChecks.Fingerprint(plan));
    }

    [Fact]
    public void Workload_set_accepts_all_entity_reads_and_outbox()
    {
        Assert.Equal(WorkloadSet.All, WorkloadSets.Parse(null));
        Assert.Equal(WorkloadSet.All, WorkloadSets.Parse("all"));
        Assert.Equal(WorkloadSet.EntityReads, WorkloadSets.Parse("entity-reads"));
        Assert.Equal(WorkloadSet.Outbox, WorkloadSets.Parse("outbox"));
        Assert.Equal(WorkloadSet.Outbox, WorkloadSets.Parse("OUTBOX"));
        Assert.Equal(WorkloadSet.Ci, WorkloadSets.Parse("ci"));
        Assert.Throws<ArgumentException>(() => WorkloadSets.Parse("appends"));
    }

    [Fact]
    public void Outbox_cases_keep_the_planned_shape()
    {
        Assert.Equal([1, 8, 16], OutboxWork.AppendWriters);
        Assert.Equal(100, OutboxWork.ClaimBatch);
        Assert.Equal(100_000, OutboxWork.ClaimBacklog);
        Assert.Equal(50_000, OutboxWork.DrainBacklog);
        Assert.Equal(1_000_000, OutboxWork.SentRows);
        Assert.Equal(1_000, OutboxWork.PendingBehindSent);
        Assert.Equal(1, OutboxWork.NextVersion(-1, 1));
        Assert.Equal(100, OutboxWork.NextVersion(-1, 100));
        Assert.Equal(200, OutboxWork.NextVersion(100, 100));
        Assert.Equal(82, OutboxWork.NextVersion(32, 50));
        Assert.Equal(100_000, OutboxWork.RowsFor(50, OutboxWork.ClaimBacklog));
        Assert.Equal(200_000, OutboxWork.RowsFor(2_000, OutboxWork.ClaimBacklog));
        Assert.Equal(50_000, OutboxWork.RowsFor(1, OutboxWork.DrainBacklog));
    }

    [Fact]
    public void Outbox_statistics_statement_quotes_the_configured_names()
    {
        const string pgConnection = "Host=127.0.0.1;Username=postgres;Password=postgres;Database=bench";
        const string sqlConnection = "Server=127.0.0.1;User Id=sa;Password=Test123!;Initial Catalog=bench;TrustServerCertificate=True";
        var schemas = new[]
        {
            OutboxWork.AppendSchema,
            OutboxWork.ClaimSchema,
            OutboxWork.DrainSchema,
            OutboxWork.SentSchema
        };

        foreach (var schema in schemas)
        {
            var pg = StoreFactory.PgOutboxOptions(pgConnection, schema, claimLease: null, notifyOnAppend: false);
            Assert.Equal(schema, pg.SchemaName);
            Assert.Equal("outbox", pg.OutboxTableName);
            Assert.Equal(
                "ANALYZE \"" + schema + "\".\"outbox\"",
                StoreFactory.OutboxStatisticsSql(DatabaseKind.Postgres, pg.SchemaName, pg.OutboxTableName));

            var sql = StoreFactory.SqlOutboxOptions(sqlConnection, schema, claimLease: null);
            Assert.Equal(schema, sql.SchemaName);
            Assert.Equal("outbox", sql.OutboxTableName);
            Assert.Equal(
                "UPDATE STATISTICS [" + schema + "].[outbox]",
                StoreFactory.OutboxStatisticsSql(DatabaseKind.SqlServer, sql.SchemaName, sql.OutboxTableName));
        }

        Assert.Equal(
            "ANALYZE \"ob\"\"claim\".\"out\"\"box\"",
            StoreFactory.OutboxStatisticsSql(DatabaseKind.Postgres, "ob\"claim", "out\"box"));
        Assert.Equal(
            "UPDATE STATISTICS [ob]]claim].[Out]]box]",
            StoreFactory.OutboxStatisticsSql(DatabaseKind.SqlServer, "ob]claim", "Out]box"));
        Assert.Throws<ArgumentException>(() => StoreFactory.OutboxStatisticsSql(DatabaseKind.Postgres, " ", "outbox"));
        Assert.Throws<ArgumentException>(() => StoreFactory.OutboxStatisticsSql(DatabaseKind.SqlServer, "ob_claim", ""));
        Assert.Throws<ArgumentOutOfRangeException>(() => StoreFactory.OutboxStatisticsSql((DatabaseKind)9, "ob_claim", "outbox"));
    }

    [Fact]
    public void Default_one_million_entity_reads_are_outside_the_write_set()
    {
        var catalog = new EventGenerator(DatasetPlan.Default).Catalog();
        var written = WriteSelection.StreamIds(catalog);
        Assert.Contains("t0:shipment:8f4024fb-d499-4be6-ae7c-75742c29dbc4", written);
        Assert.DoesNotContain(
            catalog.EntityReads102,
            sample => sample.StreamId == "t0:shipment:8f4024fb-d499-4be6-ae7c-75742c29dbc4");
        GeneratorChecks.AssertEntityReadsAvoidWrites(catalog);
        Assert.Equal(DatasetPlan.EntityReadSampleLimit, catalog.EntityReads5.Count);
        Assert.Equal(DatasetPlan.EntityReadSampleLimit, catalog.EntityReads102.Count);
        Assert.Equal(DatasetPlan.EntityReadSampleLimit, catalog.EntityReads200.Count);
    }

    [Theory]
    [InlineData(384)]
    [InlineData(1000)]
    [InlineData(20_000)]
    [InlineData(1_000_000)]
    public void Entity_read_samples_stay_off_written_streams(long size)
    {
        var plan = new DatasetPlan(size, seed: 1, tenants: 8);
        Assert.True(plan.Size >= DatasetPlan.MinimumEntityReadSize);
        var catalog = new EventGenerator(plan).Catalog();
        GeneratorChecks.AssertEntityReadsAvoidWrites(catalog);
        if (catalog.EntityReads5.Count > 0)
            Assert.Equal(DatasetPlan.EntityReadShort, catalog.EntityReads5[0].EventCount);
        if (catalog.EntityReads102.Count > 0)
            Assert.Equal(DatasetPlan.EntityReadMedian, catalog.EntityReads102[0].EventCount);
        if (catalog.EntityReads200.Count > 0)
            Assert.Equal(DatasetPlan.EntityReadLong, catalog.EntityReads200[0].EventCount);
    }
}
