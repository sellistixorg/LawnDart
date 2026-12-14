using Xunit.Abstractions;
using Xunit.Sdk;

namespace LawnDart.EventSourcing.Testing;

/// <summary>
/// Skips the current test with a reason a person can read.
/// The test result is skipped, not passed and not failed.
/// </summary>
public static class ContractSkip
{
    /// <summary>
    /// Skips the current test when <paramref name="available"/> is false.
    /// </summary>
    /// <param name="available">True when this backend can run the test.</param>
    /// <param name="reason">Why this backend skips. Required, and not blank.</param>
    /// <exception cref="ArgumentException">The reason is null, empty, or whitespace.</exception>
    public static void Unless(bool available, string reason)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        if (!available)
            throw new ContractSkipException(reason);
    }
}

/// <summary>
/// The current contract test does not apply to this backend.
/// <see cref="ContractFactAttribute"/> records it as skipped.
/// </summary>
public sealed class ContractSkipException : Exception
{
    /// <summary>Creates the skip with the reason shown on the test result.</summary>
    /// <param name="reason">Why this backend skips.</param>
    public ContractSkipException(string reason)
        : base(reason)
    {
    }
}

/// <summary>
/// A contract test. A <see cref="ContractSkipException"/> from the test is a skipped result.
/// </summary>
[XunitTestCaseDiscoverer(
    "LawnDart.EventSourcing.Testing.ContractFactDiscoverer",
    "LawnDart.EventSourcing.Testing")]
[AttributeUsage(AttributeTargets.Method)]
public sealed class ContractFactAttribute : FactAttribute;

/// <summary>Builds a <see cref="ContractTestCase"/> for each <see cref="ContractFactAttribute"/>.</summary>
public sealed class ContractFactDiscoverer : IXunitTestCaseDiscoverer
{
    private readonly IMessageSink _diagnosticMessageSink;

    /// <summary>Creates the discoverer.</summary>
    /// <param name="diagnosticMessageSink">xUnit diagnostic sink.</param>
    public ContractFactDiscoverer(IMessageSink diagnosticMessageSink)
        => _diagnosticMessageSink = diagnosticMessageSink;

    /// <summary>Returns the one test case for this method.</summary>
    public IEnumerable<IXunitTestCase> Discover(
        ITestFrameworkDiscoveryOptions discoveryOptions,
        ITestMethod testMethod,
        IAttributeInfo factAttribute)
    {
        yield return new ContractTestCase(
            _diagnosticMessageSink,
            discoveryOptions.MethodDisplayOrDefault(),
            discoveryOptions.MethodDisplayOptionsOrDefault(),
            testMethod);
    }
}

/// <summary>
/// Runs a <see cref="ContractFactAttribute"/> test and turns <see cref="ContractSkipException"/> into a skip.
/// </summary>
public sealed class ContractTestCase : XunitTestCase
{
    /// <summary>Called by the xUnit de-serializer.</summary>
    [Obsolete("Called by the de-serializer", true)]
    public ContractTestCase()
    {
    }

    /// <summary>Creates the test case.</summary>
    public ContractTestCase(
        IMessageSink diagnosticMessageSink,
        TestMethodDisplay defaultMethodDisplay,
        TestMethodDisplayOptions defaultMethodDisplayOptions,
        ITestMethod testMethod,
        object[]? testMethodArguments = null)
        : base(diagnosticMessageSink, defaultMethodDisplay, defaultMethodDisplayOptions, testMethod, testMethodArguments)
    {
    }

    /// <summary>Runs the test. A <see cref="ContractSkipException"/> counts as skipped.</summary>
    public override async Task<RunSummary> RunAsync(
        IMessageSink diagnosticMessageSink,
        IMessageBus messageBus,
        object[] constructorArguments,
        ExceptionAggregator aggregator,
        CancellationTokenSource cancellationTokenSource)
    {
        var bus = new ContractSkipMessageBus(messageBus);
        var summary = await base.RunAsync(
            diagnosticMessageSink,
            bus,
            constructorArguments,
            aggregator,
            cancellationTokenSource).ConfigureAwait(false);

        if (bus.DynamicallySkippedTestCount > 0)
        {
            summary.Failed -= bus.DynamicallySkippedTestCount;
            summary.Skipped += bus.DynamicallySkippedTestCount;
        }

        return summary;
    }
}

sealed class ContractSkipMessageBus : IMessageBus
{
    private readonly IMessageBus _inner;

    public ContractSkipMessageBus(IMessageBus inner) => _inner = inner;

    public int DynamicallySkippedTestCount { get; private set; }

    public bool QueueMessage(IMessageSinkMessage message)
    {
        if (message is ITestFailed failed
            && failed.ExceptionTypes?.Any(type => type == typeof(ContractSkipException).FullName) == true)
        {
            DynamicallySkippedTestCount++;
            var reason = failed.Messages?.FirstOrDefault() ?? "Skipped.";
            return _inner.QueueMessage(new TestSkipped(failed.Test, reason));
        }

        return _inner.QueueMessage(message);
    }

    public void Dispose() => _inner.Dispose();
}
