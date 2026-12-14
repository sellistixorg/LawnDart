using LawnDart.Cli;

namespace LawnDart.Cli.Tests;

public sealed class KitLinksTests
{
    [Theory]
    [InlineData("0.8.0-alpha.1", "v0.8.0-alpha.1")]
    [InlineData("0.8.0-alpha.1.32", "main")]
    [InlineData("0.8.0", "v0.8.0")]
    [InlineData("0.8.0-alpha.1+abc", "main")]
    public void GitRef_maps_version_text_to_a_git_ref(string version, string gitRef)
    {
        Assert.Equal(gitRef, KitLinks.GitRef(version));
    }
}
