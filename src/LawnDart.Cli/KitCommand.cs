namespace LawnDart.Cli;

/// <summary>Parses <c>lawndart</c> arguments and runs kit init or kit update.</summary>
internal static class KitCommand
{
    /// <summary>The command finished.</summary>
    public const int ExitOk = 0;

    /// <summary>The arguments are wrong, kit.json is missing on update, or a file could not be written.</summary>
    public const int ExitError = 1;

    /// <summary>An owned file was edited, so it was left unchanged.</summary>
    public const int ExitEdited = 2;

    /// <summary>Runs the tool.</summary>
    /// <param name="args">Command line arguments.</param>
    /// <returns>An exit code. See <see cref="ExitOk"/>, <see cref="ExitError"/>, and <see cref="ExitEdited"/>.</returns>
    public static int Execute(string[] args) => Execute(args, Console.Out, Console.Error);

    /// <summary>Runs the tool and writes messages to the given writers.</summary>
    /// <param name="args">Command line arguments.</param>
    /// <param name="stdout">Standard output.</param>
    /// <param name="stderr">Standard error.</param>
    /// <returns>An exit code.</returns>
    public static int Execute(string[] args, TextWriter stdout, TextWriter stderr)
    {
        ArgumentNullException.ThrowIfNull(args);
        ArgumentNullException.ThrowIfNull(stdout);
        ArgumentNullException.ThrowIfNull(stderr);

        if (args.Length == 0)
        {
            stdout.Write(RootHelp);
            return ExitOk;
        }

        if (ContainsHelp(args))
        {
            stdout.Write(HelpFor(args));
            return ExitOk;
        }

        if (args[0] is "--version")
        {
            stdout.WriteLine(EmbeddedKit.Version);
            return ExitOk;
        }

        if (args[0] != "kit")
        {
            stderr.WriteLine($"Unknown command '{args[0]}'.");
            stderr.Write(RootHelp);
            return ExitError;
        }

        return ExecuteKit(args.Skip(1).ToArray(), stdout, stderr);
    }

    private static int ExecuteKit(string[] args, TextWriter stdout, TextWriter stderr)
    {
        if (args.Length == 0 || IsHelp(args[0]))
        {
            stdout.Write(KitHelp);
            return ExitOk;
        }

        if (args[0] is "--version")
        {
            stdout.WriteLine(EmbeddedKit.Version);
            return ExitOk;
        }

        if (args[0] is not ("init" or "update"))
        {
            stderr.WriteLine($"Unknown kit command '{args[0]}'.");
            stderr.Write(KitHelp);
            return ExitError;
        }

        var command = args[0];
        string? path = null;
        var force = false;
        var claude = false;
        var cursor = false;
        var copilot = false;
        var agentsMd = false;

        for (var i = 1; i < args.Length; i++)
        {
            var arg = args[i];
            if (IsHelp(arg))
            {
                stdout.Write(command == "init" ? InitHelp : UpdateHelp);
                return ExitOk;
            }

            switch (arg)
            {
                case "--force":
                    force = true;
                    break;
                case "--claude":
                    claude = true;
                    break;
                case "--cursor":
                    cursor = true;
                    break;
                case "--copilot":
                    copilot = true;
                    break;
                case "--agents-md":
                    agentsMd = true;
                    break;
                case "--path":
                    if (i + 1 >= args.Length)
                    {
                        stderr.WriteLine("--path needs a directory.");
                        return ExitError;
                    }

                    path = args[++i];
                    break;
                default:
                    if (arg.StartsWith("--path=", StringComparison.Ordinal))
                    {
                        path = arg["--path=".Length..];
                        if (path.Length == 0)
                        {
                            stderr.WriteLine("--path needs a directory.");
                            return ExitError;
                        }

                        break;
                    }

                    stderr.WriteLine($"Unknown option '{arg}'.");
                    return ExitError;
            }
        }

        if (command == "update" && (claude || cursor || copilot || agentsMd))
        {
            stderr.WriteLine("kit update does not take target flags. Targets come from .lawndart/kit.json.");
            return ExitError;
        }

        var root = path is null
            ? Directory.GetCurrentDirectory()
            : Path.GetFullPath(path);
        if (!Directory.Exists(root))
        {
            stderr.WriteLine($"Directory does not exist: {root}");
            return ExitError;
        }

        try
        {
            if (command == "update")
                return KitInstaller.Update(root, force, stdout, stderr);

            var targets = new HashSet<string>(StringComparer.Ordinal);
            if (claude)
                targets.Add("claude");
            if (cursor)
                targets.Add("cursor");
            if (copilot)
                targets.Add("copilot");
            if (agentsMd)
                targets.Add("agents-md");
            if (targets.Count == 0)
                targets = KitInstaller.DetectTargets(root).ToHashSet(StringComparer.Ordinal);

            return KitInstaller.Init(root, targets, force, stdout, stderr);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            stderr.WriteLine(ex.Message);
            return ExitError;
        }
    }

    private static bool IsHelp(string arg) => arg is "--help" or "-h" or "help";

    private static bool ContainsHelp(IReadOnlyList<string> args)
    {
        for (var i = 0; i < args.Count; i++)
        {
            if (args[i] == "--path" && i + 1 < args.Count)
            {
                i++;
                continue;
            }

            if (args[i].StartsWith("--path=", StringComparison.Ordinal))
                continue;

            if (IsHelp(args[i]))
                return true;
        }

        return false;
    }

    private static string HelpFor(IReadOnlyList<string> args)
    {
        var kit = Array.IndexOf(args.ToArray(), "kit");
        if (kit < 0)
            return RootHelp;

        for (var i = kit + 1; i < args.Count; i++)
        {
            if (args[i] == "init")
                return InitHelp;
            if (args[i] == "update")
                return UpdateHelp;
        }

        return KitHelp;
    }

    private const string RootHelp =
        """
        lawndart

        Commands:
          lawndart kit init      Write the build kit into a repository.
          lawndart kit update    Rewrite files the tool owns.
          lawndart --version     Print the tool version.
          lawndart --help        Print this help.

        Exit codes:
          0  The command finished.
          1  The arguments are wrong, kit.json is missing on update, or a file could not be written.
          2  An owned file was edited and was left unchanged. Pass --force to overwrite it.

        """;

    private const string KitHelp =
        """
        lawndart kit

        Commands:
          init     Write skills, the slice spec, and a marked section for the chosen tools.
          update   Rewrite owned files from .lawndart/kit.json.

        lawndart kit init [--claude] [--cursor] [--copilot] [--agents-md] [--path <dir>] [--force]
        lawndart kit update [--path <dir>] [--force]

        With no target flag, init uses .claude, .cursor, and .github when those folders exist.
        If none exist, init writes the AGENTS.md section.

        Exit codes:
          0  The command finished.
          1  The arguments are wrong, kit.json is missing on update, or a file could not be written.
          2  An owned file was edited and was left unchanged.

        """;

    private const string InitHelp =
        """
        lawndart kit init [--claude] [--cursor] [--copilot] [--agents-md] [--path <dir>] [--force]

        --claude      .claude/skills and a section in CLAUDE.md
        --cursor      .cursor/skills, .cursor/rules/lawndart.mdc, and a section in AGENTS.md
        --copilot     .github/copilot-instructions.md and .github/instructions/lawndart-*.instructions.md
        --agents-md   a section in AGENTS.md
        --path        directory to write into (default: the working directory)
        --force       overwrite an owned file whose contents no longer match the recorded hash

        Several target flags may be combined. With none, existing .claude, .cursor, and .github
        folders are used. If none of those folders exist, --agents-md is used.

        The slice spec, schema, example slices, and skills are always copied under lawndart/.

        """;

    private const string UpdateHelp =
        """
        lawndart kit update [--path <dir>] [--force]

        Reads .lawndart/kit.json and rewrites files the tool owns.
        A file whose current hash differs from the recorded hash is left in place
        unless --force is given. The command prints each skipped path.
        A file that is no longer in the kit is deleted when it still matches.
        An edited file that left the kit stays, is kept in kit.json as retired,
        and is printed again on each update until you delete it or pass --force.

        """;
}
