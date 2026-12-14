# DCB patterns

A Dynamic Consistency Boundary (DCB) decision takes a query. The same
query loads the entity and guards the append. Items combine with OR.
Inside one item, tags combine with AND and event types combine with OR.
Each new event is stored with only its own tags.

Use DCB when a rule spans more than one identity (book and member,
student and section). Use an aggregate when one stream owns the rule.

Every DCB append lands in the tenant's fixed `dcb` stream (`{tenantId}:dcb`).
Read and subscribe to those events with a query, not with `ReadStreamAsync`
or a stream subscription. See
[STREAM_IDS.md](STREAM_IDS.md#dcb).

Academy `EnrollmentEntity` is the runnable host. Its decision is one
item, so that item requires both the student tag and the section tag.

The Library borrow decision is `BookLoan.ForLoan`. Add book is
`BookLoan.ForBook`. Source: `samples/Library.Dcb.Domain/BookLoan.cs`.

```csharp
public static Query ForBook(Guid bookId) =>
    Query.FromItems(QueryItem.ByTags(Tag.Create("book", bookId.ToString())));

public static Query ForLoan(Guid bookId, Guid memberId) => Query.FromItems(
    QueryItem.ByTags(Tag.Create("book", bookId.ToString())),
    QueryItem.ByTypeAndTags(
        ["book-borrowed", "book-returned"],
        [Tag.Create("member", memberId.ToString())]));
```

`AddBookHandler` loads `ForBook`. `BorrowBookHandler` and
`ReturnBookHandler` load `ForLoan`. `BookAdded` is stored with the book
tag only. `BookBorrowed` and `BookReturned` are stored with the book
tag and the member tag. Each of those events matches at least one item
of the query that wrote it.

## Shape

Academy `EnrollmentEntity` declares closed `Handle(TCommand)`:

```csharp
public class EnrollmentEntity : DcbEntity<EnrollmentState>
{
    public static string[] GetTags(Guid studentId, Guid sectionId)
        => [$"student:{studentId}", $"section:{sectionId}"];

    public void Handle(EnrollStudentCommand cmd)
    {
        if (!State.StudentIsActive)
            throw new InvalidOperationException("Student must be registered before enrolling.");

        if (State.SeatsAvailable <= 0)
            throw new InvalidOperationException(
                $"No seats available in section {_sectionId}. Enrollment denied.");

        if (State.StudentEnrolled)
            throw new InvalidOperationException($"Student {_studentId} is already enrolled in this section.");

        if (State.IsCancelled)
            throw new InvalidOperationException("Enrollment has been cancelled.");

        Emit(new SeatReserved(Guid.CreateVersion7(), DateTime.UtcNow, _sectionId, _studentId),
            $"student:{_studentId}", $"section:{_sectionId}", $"course:{cmd.CourseId}");

        Emit(new StudentEnrolled(Guid.CreateVersion7(), DateTime.UtcNow, _studentId, cmd.CourseId),
            $"student:{_studentId}", $"section:{_sectionId}", $"course:{cmd.CourseId}");
    }
}
```

`Handle(SendConfirmationCommand)` and `Handle(CancelRegistrationCommand)`
are on the same type. Source:
`demos/LawnDart.Demo.Academy/Enrollment/EnrollmentEntity.cs`.

`EnrollmentEntity.GetTags` and each `Emit` in that file use the same
lowercase prefixes: `student:`, `section:`, and `course:`. Build the
load, `Emit`, and the provider with the context `ITagFormat`. A second
spelling is a different tag. See [TAGGING.md](TAGGING.md).

The repository:

1. Reads events for the query passed to `GetOrCreateEntityAsync`.
2. Rebuilds the entity and stores that query on it.
3. Runs the command.
4. Appends with `FailIfMatches` on that query, after the last sequence the entity has seen.

Each event the command emits should match at least one item of the query.
The fence position is the last appended sequence. A matching event that
lands at or before that position does not fail the append.

Academy loads one item:

```csharp
var query = Query.FromItems(QueryItem.ByTags(enrollmentTags));
var entity = await _dcbRepository.GetOrCreateEntityAsync<EnrollmentEntity>(query);
```

`enrollmentTags` is `student:{id}` and `section:{id}`. That one item
requires both tags.

## Versions and position

The version of a dynamic consistency boundary event only increases. It is not a count of events in that stream, and it has gaps. That is the whole promise. The in-memory store, SQL Server, and Postgres currently set that version to the event's global position (`SequencePosition`). `DcbStreamContractTests.DcbStreamVersions_OnlyIncrease` checks that each later event has a higher version. An ordinary stream append between two DCB appends consumes a position, so the next DCB version skips. `AppendResult.LastStreamVersion` stays -1 for a DCB append. `PostgresAppendClosureTests.ClosureAfterCommit_DcbConditionOnItsOwnTag_ReturnsTheSavedAppendOnce` checks that on a saved DCB event.

Order events, fence an append, and resume a read or a subscription with `SequencePosition`. This is `AppendCondition.FailIfMatches` from `tests/LawnDart.Tests/EventStore/AppendConditionTests.cs` (`FailIfMatches_CreatesCondition`):

```csharp
var query = Query.FromItems(QueryItem.ByType("TestEvent"));
var condition = AppendCondition.FailIfMatches(query, 100);
```

`FailIfMatches` stores the query on `FailIfEventsMatch`. The append throws `ConcurrencyException` when an event matches that query. `After` (here `100`) ignores events at that position and earlier. Only a later position can fail the append. A null `After` checks every event. There is no separate condition exception.

`ReadStreamAsync`, `ReadStreamEnumerableAsync`, and `EventSubscriptionFilter.ForStream` throw `ArgumentException` for `StreamId.Dcb` and for `StreamId.Dcb(tenantId)`. `DcbStreamContractTests.ReadStream_DcbStream_IsRefused` and `Subscription_ToDcbStream_IsRefused` cover those calls. Read with `ReadByQueryAsync` or `ReadByQueryStreamAsync`. Subscribe with `EventSubscriptionFilter.ForQuery`. `DcbStreamContractTests.QuerySubscription_SeesDcbStreamEvents` delivers the event at the append's sequence position.

`AppendAsync(StreamId.Dcb(tenantId), events)` writes with no condition. An expected version throws `ArgumentException` and writes nothing (`AppendToDcbStream_WithExpectedVersion_ThrowsAndWritesNothing`).

A retried conditional append is stopped by the condition, not by the event id. `DcbStreamContractTests.RetriedAppend_IsCaughtByTheCondition_NotByEventId` sends the same `FailIfMatches` condition again with new events. The second call throws `ConcurrencyException`, and one event is stored. Event ids are stored, not unique. See [Backend differences](BACKEND_DIFFERENCES.md).

## Versus choreography

Academy Showcase A (aggregate + in-memory broker) is eventually consistent.
Showcase B (DCB) appends `SeatReserved` and `StudentEnrolled` in one write.

DCB records pending events with `Emit` (tags), not aggregate `Apply`.
`HandleCommandAsync` is the repository; author `Handle(TCommand)` on the
entity. See [Intentional verb differences](GLOSSARY.md#intentional-verb-differences).

See [TAGGING.md](TAGGING.md).
