using LawnDart;
using LawnDart.EventStore;

namespace Library.Domain;

[EventTypeName("book-added")]
public sealed record BookAdded(
    Guid Id,
    DateTime Timestamp,
    Guid BookId,
    string Title,
    string Isbn) : IEvent;

[EventTypeName("book-borrowed")]
public sealed record BookBorrowed(
    Guid Id,
    DateTime Timestamp,
    Guid BookId,
    string MemberName) : IEvent;

[EventTypeName("book-returned")]
public sealed record BookReturned(
    Guid Id,
    DateTime Timestamp,
    Guid BookId) : IEvent;

/// <summary>
/// Integration event published in place of <see cref="BookBorrowed"/>.
/// The stored event stays in the library context. The outbox row is this notice.
/// </summary>
[EventTypeName("book-borrowed-notice")]
public sealed record BookBorrowedNotice(
    Guid Id,
    DateTime Timestamp,
    Guid BookId,
    string MemberName) : IEvent;
