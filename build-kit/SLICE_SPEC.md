# Slice spec

A slice is one JSON file for one bounded context. It names the commands, events, entity, views, processes, and given / when / then cases to implement. It does not name a modelling tool. `specVersion` is `"1"`. The shape is [`slice.schema.json`](slice.schema.json) (JSON Schema draft 2020-12).

Both example files set `"$schema": "./slice.schema.json"`.

When a value is missing, or two values disagree, stop. List the questions. Do not guess a type, a token, or a test name.

## Keys

| Key | Required | What it is |
|---|---|---|
| `$schema` | no | Path or URL of this schema. |
| `specVersion` | yes | `"1"`. |
| `slice` | yes | Kebab-case id of this slice, such as `library-book`. |
| `context` | yes | Bounded context name. Lowercase. The reference slices use `library`. A single-store host passes `"default"` to `AddBoundedContext` instead, so unkeyed handlers resolve. Use `context` when the process has more than one store. |
| `commands` | yes | Array. May be empty only when the slice is a read model with no command. |
| `events` | yes | Array. May be empty only when this slice does not define events. |
| `entity` | yes | The consistency boundary. |
| `views` | no | Read models. Omit when there are none. |
| `process` | no | Reactions. The key is singular. The value is an array. |
| `gwt` | yes | Given / when / then cases. May be empty only when the slice has no scenario yet. |

`description` on a command, event, field, view, entity, process, or case is optional. The runtime does not read it.

## Fields

Each field is an object:

| Key | Required | What it is |
|---|---|---|
| `name` | yes | PascalCase. It becomes a property or a record parameter. |
| `type` | yes | One of `Guid`, `string`, `bool`, `int`, `long`, `decimal`, `DateTime`. |
| `required` | no | Default true. `false` means the C# member is nullable (`string?`, `Guid?`). |
| `description` | no | One sentence. Not code. |

Command `fields` do not include `Id`. The command record always starts with `Guid Id`, then the fields in order.

Event `fields` start with `Id` (`Guid`) and `Timestamp` (`DateTime`), then the domain fields. Declaration order is not a runtime rule. Putting those two first matches the reference records.

## Commands, events, views, process

| Key | Required | What it is |
|---|---|---|
| `commands[].name` | yes | PascalCase. The record is `{name}Command`. |
| `commands[].fields` | yes | Domain fields after `Id`. |
| `events[].name` | yes | PascalCase record name. |
| `events[].token` | yes | Kebab-case catalog name. It is the argument of `[EventTypeName]`. |
| `events[].fields` | yes | `Id`, `Timestamp`, then domain fields. |
| `views[].name` | yes | View DTO name. |
| `views[].fields` | yes | View properties. Not the entity's decision state. |
| `views[].removedOn` | no | Event name that removes the view row. |
| `process[].name` | yes | Reaction name. The class is `{name}Reactor`. |
| `process[].on` | yes | Event name the reactor handles. |
| `process[].command` | yes | Command name the reactor returns. |

## Entity

| Key | Required | What it is |
|---|---|---|
| `entity.name` | yes | Class name. |
| `entity.kind` | yes | `aggregate` or `dcb`. |
| `entity.state` | yes | State class name. It implements `IState`. |
| `entity.stateFields` | yes | Decision state only. |
| `entity.queries` | when `kind` is `dcb` | Decision queries. |
| `entity.rules` | no | Short rule text. Each rule is enforced in `Handle`. |

`kind: aggregate` is `AggregateRoot<TState>`. Load with `GetOrCreateAsync`. `kind: dcb` is `DcbEntity<TState>`. Load with `GetOrCreateEntityAsync` and the query named in the slice.

A query item has `tags`, `types`, or both. `types` are event tokens. A tag template `book:{bookId}` is key `book` and value `{bookId}`. `{bookId}` is the command field `BookId`, rendered with `ToString()`. The code is `Query.FromItems(QueryItem.ByTags(Tag.Create("book", bookId.ToString())))`. A second item in the same query is another `QueryItem` argument. `types` plus `tags` is `QueryItem.ByTypeAndTags`.

`Emit` takes tag text (`params string[]`), such as `$"book:{cmd.BookId}"`. Query tags use `Tag.Create` or `Tag.Parse`.

## Given / when / then

| Key | Required | What it is |
|---|---|---|
| `gwt[].name` | yes | Snake case. It is the test method name. |
| `gwt[].given` | yes | Event names already stored, or command names when the case goes through handlers. A suffix such as ` x3 other books` means that many other identities, not the subject of `when`. |
| `gwt[].when` | yes | Command name under test. |
| `gwt[].then` | yes | One or more results. |

Each `then` entry is one of:

- an event name, such as `BookBorrowed`
- a view or state phrase, such as `catalog OnLoan`, `catalog not OnLoan`, `BorrowedBooks`, `BorrowedBooks empty`, `OnLoan`, `not OnLoan`, `Exists`, or `MemberActiveLoans 1`
- `throws <ExceptionType>`, such as `throws DomainException`

A phrase is an assertion in `AndAssert` on the reference test with the same name. It is not a new type. Domain rules throw `DomainException`. The test uses `ThenThrows<DomainException>()`.

## Where each key goes

The reference layout is `{Context}.Domain`, `{Context}.Host`, and `{Context}.Domain.Tests`. Context `library` is `Library.Domain`, `Library.Host`, and `Library.Domain.Tests`.

| Slice key | File | Type |
|---|---|---|
| `commands[]` | `{Context}.Domain/Commands.cs` | `sealed record {Name}Command(Guid Id, ...) : ICommand` |
| `events[]` | `{Context}.Domain/Events.cs` | `sealed record` with `[EventTypeName("token")]` |
| `entity.state` and `stateFields` | `{Context}.Domain/{State}.cs` | `sealed class {State} : IState` |
| `entity` `aggregate` | `{Context}.Domain/{Name}.cs` | `AggregateRoot<{State}>` with `Handle` per command |
| `entity` `dcb` | `{Context}.Domain/{Name}.cs` | `DcbEntity<{State}>` with `Handle`, queries, and `Emit` |
| handlers | `{Context}.Domain/Handlers.cs` | `ICommandHandler<TCommand>` |
| `views[]` | domain projections, hosted by a `ProjectionBase<TView>` | view DTO plus a scope attribute |
| `process[]` | `{Context}.Domain/{Name}Reactor.cs` | `IReactor<TEvent>` returning the named command |
| `gwt[]` | `{Context}.Domain.Tests` | one test method per `gwt[].name` |
| `context` | host | `AddBoundedContext(context)` |

Aggregate reference: [`samples/Library.Domain`](../samples/Library.Domain), [`samples/Library.Host`](../samples/Library.Host), [`samples/Library.Domain.Tests`](../samples/Library.Domain.Tests), input [`library-slice.json`](library-slice.json).

DCB reference: [`samples/Library.Dcb.Domain`](../samples/Library.Dcb.Domain), [`samples/Library.Dcb.Host`](../samples/Library.Dcb.Host), [`samples/Library.Dcb.Domain.Tests`](../samples/Library.Dcb.Domain.Tests), input [`library-dcb-slice.json`](library-dcb-slice.json).

An Eventhesis export is mapped onto these keys in [docs/EVENTHESIS.md](../docs/EVENTHESIS.md). This file does not depend on that export.
