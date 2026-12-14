# Regression proof

If a public API the sample host calls is removed, `samples/Library.Host` stops compiling. CI builds the samples, so the break is caught. This file records one time that check was tried by hand. It is not a CI job.

**When:** 2026-09-14.

**What:** The marker overload of `WithCommandHandlers<TMarker>()` was commented out of the bounded-context builder.

**Result:** `dotnet build samples/Library.Host` failed. The host calls that method. The method was restored, and `dotnet test samples/Library.Domain.Tests` passed again.

Repeat the edit only if you are checking the tripwire itself. Put the method back. Do not automate it.
