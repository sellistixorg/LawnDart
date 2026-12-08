# SQL performance harness

This folder loads a fixed data set and times event store workloads on SQL Server and on Postgres. The short Postgres append counter stays in `LawnDart.Postgres.Benchmarks`.

Timings are printed only when you run the harness yourself. They are written under `results/`, which is gitignored. The `check` command loads data and runs each workload. On Postgres it prints whether the cold stream load cleared shared buffers. It prints no timings.

## Load

```bash
dotnet run --project benchmarks/LawnDart.SqlPerformance -c Release -- load --save
```

The default size is one million events. Pass `--size 10M` for ten million, `--size 100M` for one hundred million, or `--size 1B` for one billion. One billion is accepted for a later machine. The usual entity-read cases need at least 384 events.

`--database postgres` or `--database sqlserver` runs one database. The default is both, one after the other.

`--seed` and `--tenants` change the generator. The same seed and size produce the same rows.

Ten million events on SQL Server use an 8 gigabyte container. One hundred million events, and one billion, raise the cap again. Give the container engine about forty gigabytes for those sizes, and put its data on a large disk.

## Save and restore

`load --save` keeps a copy. Postgres uses a template database. SQL Server uses a backup file. The copy stays in the container volume, so the next run can start from it.

```bash
dotnet run --project benchmarks/LawnDart.SqlPerformance -c Release -- restore --database postgres
dotnet run --project benchmarks/LawnDart.SqlPerformance -c Release -- save --database sqlserver
```

## Run

```bash
dotnet run --project benchmarks/LawnDart.SqlPerformance -c Release -- run --from-saved
```

`--from-saved` restores the copy, then runs the cases below.

`--samples` sets how many operations a case records. Catch-up still reads the loaded log.

`--cases entity-reads` runs only the usual entity-read cases listed below. `--cases outbox` runs only the outbox cases, including `outbox sweep 1000` and `outbox steady size`. `--cases ci` runs every case except those two. The default is all cases.

The result file is under `results/`. It records the commit, the database, the size, and the timings.

## Cases

Appends:

- `stream writers 1`, `stream writers 8`, `stream writers 16`, `stream writers 32`, and `stream writers 128`. That many streams each append one event per round, at the same time. The harness writes an untimed series on the first stream before these cases, so the timed appends are not the first use of that path.
- `hot stream`. One stream appends one event after another.
- `dcb append recent after`. One event is appended under a condition. The condition looks for the tag `bench-absent` after the loaded head. That tag is not in the loaded data.
- `dcb heavy write`. Sixteen concurrent writers append dynamic consistency boundary events with three tags each under an `AppendCondition`.

Queries:

- `first read after restart`. Opens a fresh event store instance and times the first `tag` query (up to five rounds).
- `tag`, `tag and type`, `rare type and tag`, `two tags`, and `many tags` (sixteen tags). Each read asks for up to 50 events.
- `condition recent after`. The same `bench-absent` condition, read from the index, starting after the loaded head. This is a read. No event is written.
- `condition empty after`. The same read with no start position. This is a read. No event is written.
- `entity 5`, `entity 102`, and `entity 200`. Each read is one entity tag in one tenant, every matching event, no limit. The load includes streams of those lengths at the default 1M size, and at any smaller size of at least 384 events. The samples are taken only from streams that the append, hot-stream, and other writing cases do not write.
- `first entity read after open`. Opens a fresh event store instance and times the first entity read of length 102 (up to five rounds). Schema setup is not timed as the read.

`dcb append recent after` writes. `condition recent after` only reads. They are separate cases.

Stream loads. Each load reads the snapshot and the tail.

- `cold`. The buffer cache is cleared before the read. SQL Server runs `CHECKPOINT` and `DBCC DROPCLEANBUFFERS`. Postgres runs `CHECKPOINT` and `pg_buffercache_evict_all` when that function is available. On a container the harness started, when that function is not available, Postgres restarts so shared buffers start empty.
- `connection-cold`. Postgres uses this name when shared buffers cannot be cleared. The harness runs `DISCARD ALL` on its own session. Shared buffers stay, and the timed read uses the store connection.
- `warm`. The same read, with the cache left as it is.

Catch-up:

- `batch 1000` and `batch 5000`. Read the log in pages of that size.
- `subscription poll`. One event is appended while another transaction is open. The subscription then waits until that transaction ends. The recorded time and the throughput are that wait. The open transaction and the append are outside the throughput.

## Outbox

These cases run in their own context with the outbox on. The loaded event log stays as the other cases left it. The backlogs are fixed. They do not follow `--size`. Table statistics on the outbox table are refreshed after seeding and before the timed samples.

- `outbox append 1`, `outbox append 8`, and `outbox append 16`. That many streams each append one event per round, at the same time. Every event carries an outbound notice, so the append writes an outbox row. The harness writes an untimed series on the first stream before these cases, so the timed appends are not the first use of that path.
- `outbox claim 100`. One `GetUnprocessedAsync(100)` against 100,000 pending rows. When the sample count needs more rows than that, the harness appends the extra pending rows so each sample still returns 100.
- `outbox drain`. One processor batch of 100 against a backlog of 50,000 pending rows. The batch claims, publishes, and marks. The publisher counts the rows. When the sample count needs more rows than 50,000, the harness appends the extra pending rows.
- `outbox claim behind sent`. One `GetUnprocessedAsync(100)` with 1,000 pending rows behind 1,000,000 sent rows. The claim lease is zero, so each sample claims against that same backlog.
- `outbox sweep 1000`. One `DeleteSentAsync` batch of 1,000. The harness seeds one expired batch for each sample. It runs after the cases above, on its own schema. Sent rows are deleted by the sweep after the retention window, or on mark when retention is zero. `--cases outbox` runs this case. The CI check does not.
- `outbox steady size`. Writes, claims, and sends 1,000,000 messages with retention zero, and again with a short retention. It records the heap, each index, and the total after 100,000 messages and after 1,000,000 messages. On Postgres a vacuum runs before each size reading. It runs on its own schemas. Sent rows are deleted by the sweep after the retention window, or on mark when retention is zero. `--cases outbox` runs this case. The CI check does not.

## Compare

```bash
dotnet run --project benchmarks/LawnDart.SqlPerformance -c Release -- compare --left results/left.json --right results/right.json
```

Compare two runs of the same database and the same size. The text is written under `results/` and printed on the machine that ran it.

```bash
dotnet run --project benchmarks/LawnDart.SqlPerformance -c Release -- compare-commits --baseline <commit> --candidate <commit> --database postgres
```

Save a database first. This command restores that copy, builds this harness against each commit's stores, and runs the workloads. The commit has to build with this harness.

## Check

```bash
dotnet run --project benchmarks/LawnDart.SqlPerformance -c Release -- check
```

Continuous integration runs `check --size 1M --cases ci` in its own job. That job does not print timings. `--cases ci` leaves out `outbox sweep 1000` and `outbox steady size`.

## Databases that are already running

Set `LAWNDART_SQLPERF_PG` or `LAWNDART_SQLPERF_SQL` to a connection string. The harness uses that database and does not start a container.

Set `LAWNDART_SQLPERF_PG_IMAGE` or `LAWNDART_SQLPERF_SQL_IMAGE` to choose the image when the harness starts a container. `LAWNDART_SQLPERF_PG_MEMORY`, `LAWNDART_SQLPERF_SQL_MEMORY`, and `LAWNDART_SQLPERF_SQL_LIMIT` set the container memory cap (for example `4g`) and SQL Server memory limit in megabytes. At `100M` and above, Postgres raises `shared_buffers`, `max_wal_size`, `effective_cache_size`, `maintenance_work_mem`, `work_mem`, and `checkpoint_timeout`, and SQL Server sets larger data and log file growth increments.
