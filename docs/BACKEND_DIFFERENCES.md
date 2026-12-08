# Backend differences

In-memory, SQL Server, and Postgres share one store contract. A few
behaviors differ. The shared contract tests record those differences as
capability flags, so a test shows the difference instead of hiding it.

Event ids are stored, not unique, on every store. The same event id on a second
stream, a second tenant, or a second append is a second row. An append retried
after a lost reply can be saved twice when it has no expected version and no
condition. Use an expected version or a condition to make retries safe. With
the outbox on, a repeated event id is still two rows. The outbox primary key
is the position.

Stream ids are case sensitive on every store. `acme:Order:1` and
`acme:order:1` are different streams. SQL Server and Postgres use a binary or `C` collation
for the stream id, and a prefix filter is case sensitive too. Tenant ids are case sensitive on every store as well.

Tags match exactly, including case, on every store.

Postgres stores JavaScript Object Notation (JSON) payloads and projection
views as jsonb. Spacing and key order can change. The decoded value is the
same. A JSON payload that contains a null character is stored as bytes and
comes back unchanged. SQL Server stores payload bytes as they were written.

Position ranges use the same options and the same numbering on both stores.
Postgres creates one child table per range and can fail an insert when that
range is missing, then try the append again after creating it. SQL Server
uses one table, a `RANGE RIGHT` partition function, and a partition scheme.
A row past the last boundary lands in the last range, so an append does not
fail for a missing range. Postgres compresses payload bytes with lz4.
SQL Server uses row compression on `events`, `event_tags`, and `stream_tags`.
The outbox is not compressed on either store, and it is not split into
position ranges. Claims use `READPAST` on SQL Server and `SKIP LOCKED` on
Postgres. Postgres sets `fillfactor = 70` and autovacuum on the outbox.
SQL Server does not. The pending and sent indexes are filtered on SQL Server
and partial on Postgres. The predicates match.
See [Position ranges](POSITION_RANGES.md).

## Related

- [Backend selection](BACKEND_SELECTION.md)
- [Position ranges](POSITION_RANGES.md)
- [Postgres event store](packages/eventsourcing-postgres.md)
- [SQL Server event store](packages/eventsourcing-sqlserver.md)
