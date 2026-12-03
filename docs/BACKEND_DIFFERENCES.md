# Backend differences

In-memory, SQL Server, and Postgres share one store contract. A few
behaviors differ. The shared contract tests record those differences as
capability flags, so a test shows the difference instead of hiding it.

Event ids are stored, not unique, on every store. The same event id on a second
stream, a second tenant, or a second append is a second row. An append retried
after a lost reply can be saved twice when it has no expected version and no
condition. Use an expected version or a condition to make retries safe. With
the outbox on, the outbox table keeps a primary key on the event id, so a
repeated id throws `InvalidOperationException` on SQL Server and Postgres. The message names the
outbox table.

Stream ids are case sensitive on every store. `acme:Order:1` and
`acme:order:1` are different streams. SQL Server and Postgres use a binary or `C` collation
for the stream id, and a prefix filter is case sensitive too. Tenant ids are case sensitive on every store as well.

Tags match exactly, including case, on every store.

Postgres stores JavaScript Object Notation (JSON) payloads and projection
views as jsonb. Spacing and key order can change. The decoded value is the
same. A JSON payload that contains a null character is stored as bytes and
comes back unchanged. SQL Server stores payload bytes as they were written.

## Related

- [Backend selection](BACKEND_SELECTION.md)
- [Postgres partitions and tenants](POSTGRES_PARTITIONS.md)
- [Postgres event store](packages/eventsourcing-postgres.md)
- [SQL Server event store](packages/eventsourcing-sqlserver.md)
