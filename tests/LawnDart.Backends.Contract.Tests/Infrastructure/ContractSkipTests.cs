using LawnDart.EventSourcing.Testing;
using Xunit;

namespace LawnDart.Backends.Contract.Tests.Infrastructure;

public class ContractSkipTests
{
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("\t")]
    public void Unless_RejectsABlankReason(string? reason)
    {
        var ex = Assert.ThrowsAny<ArgumentException>(() => ContractSkip.Unless(false, reason!));
        Assert.Equal("reason", ex.ParamName);
    }

    [Fact]
    public void Unless_RejectsABlankReasonEvenWhenTheTestWouldRun()
    {
        Assert.Throws<ArgumentException>(() => ContractSkip.Unless(true, " "));
    }

    [Fact]
    public void Unless_ThrowsContractSkipExceptionWhenTheBackendCannotRunTheTest()
    {
        var ex = Assert.Throws<ContractSkipException>(() =>
            ContractSkip.Unless(false, "This backend does not have an outbox yet."));
        Assert.Equal("This backend does not have an outbox yet.", ex.Message);
    }

    [Fact]
    public void Unless_ContinuesWhenTheBackendCanRunTheTest()
    {
        ContractSkip.Unless(true, "This backend does not have an outbox yet.");
    }
}
