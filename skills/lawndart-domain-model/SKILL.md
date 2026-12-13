---
name: lawndart-domain-model
description: Author LawnDart commands, events, aggregates, and DCB entities. Use when adding or changing domain types, stream IDs, or tags.
---

# Domain model

App-facing dispatch is `ICommandHandler<T>`. Aggregates and DCB entities
declare closed `Handle(TCommand)`. Persist with `HandleCommandAsync`.

**Load:** aggregate `GetOrCreateAsync<T>(Guid)` when the stream is
`{type}:{guid}` (or `{tenant}:{type}:{guid}`). Otherwise pass a `StreamId`:
`StreamId.For(type, id)`, `StreamId.For(tenantId, type, id)`, `StreamId.Dcb(tenantId)`, or `StreamId.Parse(text)`. There is no implicit conversion from `string`.
DCB uses `GetOrCreateEntityAsync<T>(query)` then `Emit(event, tags)`.
`Emit` takes tag text (`params string[]`). Query tags are `Tag.Create(key, value)` or `Tag.Parse(text)`.
Do not implement `IProjector<TState>`.

See `docs/STREAM_IDS.md` and `docs/TAGGING.md`. Tenancy is in [`lawndart-tenancy`](../lawndart-tenancy/SKILL.md).

Every written `IEvent` needs `[EventTypeName]`. `Id` and `Timestamp` are
required properties. Putting them first keeps events easy to scan.
Declaration order is not a runtime rule. See `docs/EVENT_SCHEMA_VERSIONING.md`.

When append metadata has no event id, the stores assign a UUID version 7 (`Guid.CreateVersion7()`). A caller id on the event is kept. Event ids are not unique on SQL Server or Postgres. The reference handlers pass `Guid.CreateVersion7()` as `IEvent.Id`.

## Aggregate

Excerpt from `samples/Library.Domain/Commands.cs`, `Events.cs`, `BookState.cs`,
`Book.cs`, `Handlers.cs`:

```csharp
public sealed record BorrowBookCommand(Guid Id, Guid BookId, string MemberName) : ICommand;

[EventTypeName("book-borrowed")]
public sealed record BookBorrowed(
    Guid Id,
    DateTime Timestamp,
    Guid BookId,
    string MemberName) : IEvent;

public sealed class BookState : IState
{
    public Guid BookId { get; set; }
    public bool Exists { get; set; }
    public bool OnLoan { get; set; }
    public string? BorrowedBy { get; set; }
}

public sealed class Book : AggregateRoot<BookState>
{
    public void Handle(BorrowBookCommand cmd)
    {
        if (!State.Exists)
            throw new DomainException("Book does not exist.");
        if (State.OnLoan)
            throw new DomainException("Book is already on loan.");

        Apply(new BookBorrowed(Guid.CreateVersion7(), DateTime.UtcNow, cmd.BookId, cmd.MemberName));
    }

    protected override void ApplyEventToState(IEvent @event)
    {
        switch (@event)
        {
            case BookAdded e:
                State.BookId = e.BookId;
                State.Exists = true;
                State.OnLoan = false;
                State.BorrowedBy = null;
                break;
            case BookBorrowed e:
                State.OnLoan = true;
                State.BorrowedBy = e.MemberName;
                break;
            case BookReturned:
                State.OnLoan = false;
                State.BorrowedBy = null;
                break;
        }
    }
}

public sealed class BorrowBookHandler : ICommandHandler<BorrowBookCommand>
{
    private readonly IAggregateRepository _books;

    public BorrowBookHandler(IAggregateRepository books) => _books = books;

    public async Task HandleAsync(BorrowBookCommand command, CancellationToken cancellationToken = default)
    {
        var book = await _books.GetOrCreateAsync<Book>(command.BookId, cancellationToken).ConfigureAwait(false);
        await _books.HandleCommandAsync(book, command, cancellationToken: cancellationToken).ConfigureAwait(false);
    }
}
```

`BookState` is decision state only. Catalog fields live on `BookCatalogView`.

## DCB

DCB when a rule spans identities. `DcbEntity` + `IDcbRepository`, not two
aggregates plus a distributed transaction. Aggregates `Apply` events; DCB
entities `Emit` with tags. Input: `build-kit/library-dcb-slice.json`.

Every DCB append goes to one stream per tenant: `dcb`, or `{tenantId}:dcb` (`StreamId.Dcb(tenantId)`). Versions in that stream only increase, and they have gaps. Rely on `SequencePosition`. `ReadStreamAsync`, `ReadStreamEnumerableAsync`, and `EventSubscriptionFilter.ForStream` throw `ArgumentException` for that stream. Read it with a tag or type query. An expected version on `AppendAsync(StreamId.Dcb(tenantId), ...)` throws `ArgumentException`.

DCB entities still override `ApplyEventToState`. The aggregate excerpt shows the switch. In `samples/Library.Dcb.Domain/BookLoan.cs`, `BookAdded` sets `Exists`, `BookBorrowed` increments `MemberActiveLoans` and sets `OnLoan` when the event is for this book, and `BookReturned` decrements that count and clears the loan for this book. Add loads `ForBook`. Borrow and return load `ForLoan`.

Excerpt from `samples/Library.Dcb.Domain/BookLoan.cs`, `Handlers.cs`:

```csharp
public sealed class BookLoan : DcbEntity<BookLoanState>
{
    public const int MaxLoansPerMember = 3;

    public static Query ForBook(Guid bookId) =>
        Query.FromItems(QueryItem.ByTags(Tag.Create("book", bookId.ToString())));

    public static Query ForLoan(Guid bookId, Guid memberId) => Query.FromItems(
        QueryItem.ByTags(Tag.Create("book", bookId.ToString())),
        QueryItem.ByTypeAndTags(
            ["book-borrowed", "book-returned"],
            [Tag.Create("member", memberId.ToString())]));

    public void Handle(BorrowBookCommand cmd)
    {
        if (!State.Exists)
            throw new DomainException("Book does not exist.");
        if (State.OnLoan)
            throw new DomainException("Book is already on loan.");
        if (State.MemberActiveLoans >= MaxLoansPerMember)
            throw new DomainException("Member is at the loan limit.");

        Emit(new BookBorrowed(Guid.CreateVersion7(), DateTime.UtcNow, cmd.BookId, cmd.MemberId, cmd.MemberName),
            $"book:{cmd.BookId}", $"member:{cmd.MemberId}");
    }
}

public sealed class BorrowBookHandler : ICommandHandler<BorrowBookCommand>
{
    private readonly IDcbRepository _loans;

    public BorrowBookHandler(IDcbRepository loans) => _loans = loans;

    public async Task HandleAsync(BorrowBookCommand command, CancellationToken cancellationToken = default)
    {
        var loan = await _loans.GetOrCreateEntityAsync<BookLoan>(
            BookLoan.ForLoan(command.BookId, command.MemberId), cancellationToken).ConfigureAwait(false);
        await _loans.HandleCommandAsync(loan, command, cancellationToken: cancellationToken).ConfigureAwait(false);
    }
}
```

Broker reactions are `IReactor`; in-process DCB reactions are `IDcbReactor`.
See `lawndart-reactions` and `docs/DCB_PATTERNS.md`.

Read models are not part of the aggregate. Use Lightweight
`ProjectionBase<TView>` (see `lawndart-projection-authoring`) or your own
projector (`LibraryProjector` in `samples/Library.Domain/Projections`).
