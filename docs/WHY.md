# Why LawnDart

LawnDart is the .NET runtime that event-modeled systems compile into.

You model slices in Eventhesis or on a whiteboard, and LawnDart is what they
become: commands, events, state, projections, with a production path that
swaps the event store, views, and checkpoints to SQL Server or Postgres by
dependency injection.

That is a different product from the ones readers usually compare first.

## Versus Marten

[Marten](https://martendb.io) is a document database that also does events.
LawnDart stores events. It does not store documents and does not replace a
general-purpose persistence library.

## Versus Cratis

[Cratis](https://cratis.io) is a kernel. LawnDart runs in-process in your host,
on your DI, on `net10.0`. There is no LawnDart server.

## Versus Axon

[Axon](https://axoniq.io) is a JVM platform. LawnDart is a .NET library and
framework.

## Closed set

Supported today:

- **Stores:** InMemory, SQL Server, and Postgres. The log (`IEventLog`) is recorded events; `IEventStore` is the typed session. Third-party stores implement the log.
- **Messaging:** in-process transport (`LawnDart.Messaging.InMemory`), RabbitMQ (`LawnDart.Messaging.RabbitMQ`), Azure Service Bus (`LawnDart.Messaging.AzureServiceBus`), and Amazon SQS (`LawnDart.Messaging.AwsSqs`). Inbox deduplication is in-process, SQL Server (`LawnDart.Messaging.SqlServer`), or Postgres (`LawnDart.Messaging.Postgres`). When the outbox is on, a row is written only for an event the context declares with `PublishEvents`. SQL Server and Postgres commit that row with the event. The in-memory store records it in the process.
- **Runtime:** in-process, `net10.0`, your host, your DI.
- **Modelling:** aggregates and DCB behind one store contract.

That set is the product.
