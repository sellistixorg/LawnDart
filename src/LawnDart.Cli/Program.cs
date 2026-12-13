namespace LawnDart.Cli;

/// <summary>Entry point for the <c>lawndart</c> tool.</summary>
internal static class Program
{
    /// <summary>Runs the tool and returns the process exit code.</summary>
    /// <param name="args">Command line arguments.</param>
    /// <returns>0 on success, 1 on a usage or IO error, 2 when an edited file was left in place.</returns>
    public static int Main(string[] args) => KitCommand.Execute(args);
}
