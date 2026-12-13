using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace LawnDart.Cli;

/// <summary>Writes and updates the build kit in an application repository.</summary>
internal static class KitInstaller
{
    internal const string Begin = "<!-- lawndart-kit:begin -->";
    internal const string End = "<!-- lawndart-kit:end -->";
    internal const string ManifestRelative = ".lawndart/kit.json";

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    internal static int Init(string root, IReadOnlySet<string> requestedTargets, bool force, TextWriter stdout, TextWriter stderr)
        => Apply(root, requestedTargets, force, updating: false, stdout, stderr);

    internal static int Update(string root, bool force, TextWriter stdout, TextWriter stderr)
    {
        var manifestPath = Path.Combine(root, ".lawndart", "kit.json");
        if (!File.Exists(manifestPath))
        {
            stderr.WriteLine("No .lawndart/kit.json in this directory. Run lawndart kit init first.");
            return KitCommand.ExitError;
        }

        KitManifest previous;
        try
        {
            previous = ReadManifest(manifestPath);
        }
        catch (Exception ex) when (ex is JsonException or InvalidDataException)
        {
            stderr.WriteLine(".lawndart/kit.json could not be read: " + ex.Message);
            return KitCommand.ExitError;
        }

        var targets = previous.Targets.ToHashSet(StringComparer.Ordinal);
        return Apply(root, targets, force, updating: true, stdout, stderr);
    }

    internal static IReadOnlySet<string> DetectTargets(string root)
    {
        var found = new List<string>();
        if (Directory.Exists(Path.Combine(root, ".claude")))
            found.Add("claude");
        if (Directory.Exists(Path.Combine(root, ".cursor")))
            found.Add("cursor");
        if (Directory.Exists(Path.Combine(root, ".github")))
            found.Add("copilot");
        if (found.Count == 0)
            found.Add("agents-md");
        return found.ToHashSet(StringComparer.Ordinal);
    }

    private static int Apply(
        string root,
        IReadOnlySet<string> requestedTargets,
        bool force,
        bool updating,
        TextWriter stdout,
        TextWriter stderr)
    {
        KitManifest? previous = null;
        var manifestPath = Path.Combine(root, ".lawndart", "kit.json");
        if (File.Exists(manifestPath))
        {
            try
            {
                previous = ReadManifest(manifestPath);
            }
            catch (Exception ex) when (ex is JsonException or InvalidDataException)
            {
                stderr.WriteLine(".lawndart/kit.json could not be read: " + ex.Message);
                return KitCommand.ExitError;
            }
        }
        else if (updating)
        {
            stderr.WriteLine("No .lawndart/kit.json in this directory. Run lawndart kit init first.");
            return KitCommand.ExitError;
        }

        IReadOnlyDictionary<string, string> kit;
        try
        {
            kit = EmbeddedKit.Load();
        }
        catch (Exception ex)
        {
            stderr.WriteLine(ex.Message);
            return KitCommand.ExitError;
        }

        var targets = new SortedSet<string>(requestedTargets, StringComparer.Ordinal);
        if (previous is not null)
        {
            foreach (var target in previous.Targets)
                targets.Add(target);
        }

        Dictionary<string, KitFileRecord> previousFiles;
        try
        {
            previousFiles = IndexFiles(root, previous?.Files);
        }
        catch (InvalidDataException ex)
        {
            stderr.WriteLine(ex.Message);
            return KitCommand.ExitError;
        }

        var planned = Plan(kit, targets);
        var skipped = 0;
        var records = new List<KitFileRecord>();
        var plannedPaths = new HashSet<string>(planned.Select(file => file.RelativePath), StringComparer.Ordinal);

        foreach (var file in planned)
        {
            var full = Path.Combine(root, file.RelativePath.Replace('/', Path.DirectorySeparatorChar));
            previousFiles.TryGetValue(file.RelativePath, out var prior);
            var outcome = WriteOne(full, file, prior?.Sha256, force);
            stdout.WriteLine($"{outcome.Action} {file.RelativePath}");
            if (outcome.Action == "skipped")
            {
                skipped++;
                stderr.WriteLine($"skipped {file.RelativePath}: {outcome.Reason} Pass --force to overwrite.");
                if (prior is not null)
                    records.Add(prior);
                continue;
            }

            records.Add(new KitFileRecord
            {
                Path = file.RelativePath,
                Sha256 = Hash(outcome.StoredText),
                Kind = file.Kind,
            });
        }

        if (updating && previous is not null)
            skipped += RetireStale(root, previous.Files, plannedPaths, force, records, stdout, stderr);

        var manifest = new KitManifest
        {
            Tool = "LawnDart.Cli",
            Version = EmbeddedKit.Version,
            Targets = targets.ToList(),
            Files = records.OrderBy(file => file.Path, StringComparer.Ordinal).ToList(),
        };
        Directory.CreateDirectory(Path.GetDirectoryName(manifestPath)!);
        var json = JsonSerializer.Serialize(manifest, JsonOptions).Replace("\r\n", "\n", StringComparison.Ordinal);
        if (!json.EndsWith('\n'))
            json += "\n";
        File.WriteAllText(manifestPath, json, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));

        return skipped == 0 ? KitCommand.ExitOk : KitCommand.ExitEdited;
    }

    private static List<PlannedFile> Plan(IReadOnlyDictionary<string, string> kit, IReadOnlySet<string> targets)
    {
        var gitRef = KitLinks.GitRef(EmbeddedKit.Version);
        var files = new List<PlannedFile>();
        foreach (var (key, text) in kit.OrderBy(pair => pair.Key, StringComparer.Ordinal))
        {
            var relative = "lawndart/" + key["kit/".Length..];
            var prepared = Prepare(key, relative, text, gitRef);
            files.Add(new PlannedFile(relative, "file", prepared));
        }

        var skills = kit.Keys
            .Where(key => key.StartsWith("kit/skills/", StringComparison.Ordinal) && key.EndsWith("/SKILL.md", StringComparison.Ordinal))
            .OrderBy(key => key, StringComparer.Ordinal)
            .Select(key => (Key: key, Name: SkillName(key), Text: kit[key]))
            .ToList();

        if (targets.Contains("claude"))
        {
            foreach (var skill in skills)
            {
                var relative = $".claude/skills/{skill.Name}/SKILL.md";
                files.Add(new PlannedFile(relative, "file", Prepare(skill.Key, relative, skill.Text, gitRef)));
            }
        }

        if (targets.Contains("cursor"))
        {
            foreach (var skill in skills)
            {
                var relative = $".cursor/skills/{skill.Name}/SKILL.md";
                files.Add(new PlannedFile(relative, "file", Prepare(skill.Key, relative, skill.Text, gitRef)));
            }

            var rule = CursorRule();
            files.Add(new PlannedFile(".cursor/rules/lawndart.mdc", "file", rule));
        }

        if (targets.Contains("copilot"))
        {
            foreach (var skill in skills)
            {
                var body = StripFrontmatter(skill.Text);
                var relative = $".github/instructions/{skill.Name}.instructions.md";
                var rewritten = KitLinks.Rewrite(body, "skills/" + skill.Name, ".github/instructions", gitRef);
                var instructions = "---\napplyTo: \"**/*.cs\"\n---\n\n" + rewritten.TrimStart('\n');
                if (!instructions.EndsWith('\n'))
                    instructions += "\n";
                files.Add(new PlannedFile(relative, "file", instructions));
            }
        }

        if (targets.Contains("claude") || targets.Contains("cursor") || targets.Contains("copilot") || targets.Contains("agents-md"))
        {
            var section = Section(Prepare("kit/build-kit/CONSUMER_AGENTS.md", "lawndart/build-kit/CONSUMER_AGENTS.md", kit["kit/build-kit/CONSUMER_AGENTS.md"], gitRef));
            if (targets.Contains("claude"))
                files.Add(new PlannedFile("CLAUDE.md", "section", section));
            if (targets.Contains("cursor") || targets.Contains("agents-md"))
                files.Add(new PlannedFile("AGENTS.md", "section", section));
            if (targets.Contains("copilot"))
                files.Add(new PlannedFile(".github/copilot-instructions.md", "section", section));
        }

        return files
            .GroupBy(file => file.RelativePath, StringComparer.Ordinal)
            .Select(group => group.First())
            .OrderBy(file => file.RelativePath, StringComparer.Ordinal)
            .ToList();
    }

    private static WriteOutcome WriteOne(string fullPath, PlannedFile file, string? recordedHash, bool force)
    {
        if (file.Kind == "file")
            return WriteWholeFile(fullPath, file.OwnedText, recordedHash, force);

        return WriteSection(fullPath, file.OwnedText, recordedHash, force);
    }

    private static WriteOutcome WriteWholeFile(string fullPath, string desired, string? recordedHash, bool force)
    {
        if (!File.Exists(fullPath))
        {
            WriteText(fullPath, desired);
            return new WriteOutcome("wrote", null, desired);
        }

        var current = ReadOwnedText(fullPath);
        if (current == desired)
            return new WriteOutcome("unchanged", null, desired);

        if (!force && recordedHash is null)
            return new WriteOutcome("skipped", "a file you wrote is already at that path.", desired);

        if (!force && Hash(current) != recordedHash)
            return new WriteOutcome("skipped", "edited since the last write.", desired);

        WriteText(fullPath, desired);
        return new WriteOutcome("wrote", null, desired);
    }

    private static WriteOutcome WriteSection(string fullPath, string desired, string? recordedHash, bool force)
    {
        if (!File.Exists(fullPath))
        {
            WriteText(fullPath, desired);
            return new WriteOutcome("wrote", null, desired);
        }

        var text = File.ReadAllText(fullPath);
        var newline = text.Contains("\r\n", StringComparison.Ordinal) ? "\r\n" : "\n";
        var desiredLocal = newline == "\n" ? desired : desired.Replace("\n", "\r\n", StringComparison.Ordinal);
        if (!TryExtract(text, out var section, out var start, out var length))
        {
            if (!force && recordedHash is not null)
                return new WriteOutcome("skipped", "the marked section is missing.", desiredLocal);

            WriteText(fullPath, AppendSection(text, desiredLocal, newline));
            return new WriteOutcome("wrote", null, desiredLocal);
        }

        if (section == desiredLocal)
            return new WriteOutcome("unchanged", null, desiredLocal);

        if (!force && recordedHash is not null && Hash(section) != recordedHash)
            return new WriteOutcome("skipped", "edited since the last write.", desiredLocal);

        if (!force && recordedHash is null)
            return new WriteOutcome("skipped", "a file you wrote is already at that path.", desiredLocal);

        WriteText(fullPath, string.Concat(text.AsSpan(0, start), desiredLocal, text.AsSpan(start + length)));
        return new WriteOutcome("wrote", null, desiredLocal);
    }

    private static int RetireStale(
        string root,
        List<KitFileRecord> previous,
        HashSet<string> plannedPaths,
        bool force,
        List<KitFileRecord> records,
        TextWriter stdout,
        TextWriter stderr)
    {
        var skipped = 0;
        foreach (var prior in previous)
        {
            if (prior is null || string.IsNullOrWhiteSpace(prior.Path) || plannedPaths.Contains(prior.Path) || prior.Kind == "section")
                continue;

            var full = Path.Combine(root, prior.Path.Replace('/', Path.DirectorySeparatorChar));
            if (!File.Exists(full))
                continue;

            var current = ReadOwnedText(full);
            if (force || Hash(current) == prior.Sha256)
            {
                File.Delete(full);
                stdout.WriteLine($"removed {prior.Path}");
                continue;
            }

            skipped++;
            stderr.WriteLine($"left {prior.Path}: edited since the last write, and this file is no longer in the kit. Pass --force to remove it.");
            records.Add(new KitFileRecord
            {
                Path = prior.Path,
                Sha256 = prior.Sha256,
                Kind = "retired",
            });
        }

        return skipped;
    }

    private static string ReadOwnedText(string fullPath)
        => File.ReadAllText(fullPath).Replace("\r\n", "\n", StringComparison.Ordinal);

    private static void WriteText(string fullPath, string text)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(fullPath)!);
        File.WriteAllText(fullPath, text, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));
    }

    internal static string Section(string body)
    {
        body = Normalize(body).TrimEnd() + "\n";
        return Begin + "\n" + body + End + "\n";
    }

    private static string AppendSection(string existing, string section, string newline)
    {
        if (existing.Length == 0)
            return section;

        var separator = existing.EndsWith('\n') ? newline : newline + newline;
        return existing + separator + section;
    }

    private static string Prepare(string resourceKey, string installRelative, string text, string gitRef)
    {
        var repoPath = resourceKey["kit/".Length..];
        var slash = repoPath.LastIndexOf('/');
        var repoDirectory = slash < 0 ? "" : repoPath[..slash];
        var installSlash = installRelative.LastIndexOf('/');
        var installDirectory = installSlash < 0 ? "" : installRelative[..installSlash];
        return Normalize(KitLinks.Rewrite(text, repoDirectory, installDirectory, gitRef));
    }

    private static Dictionary<string, KitFileRecord> IndexFiles(string root, List<KitFileRecord>? files)
    {
        var index = new Dictionary<string, KitFileRecord>(StringComparer.Ordinal);
        if (files is null)
            return index;

        foreach (var file in files)
        {
            if (file is null)
                throw new InvalidDataException("kit.json has a null file entry.");
            if (string.IsNullOrWhiteSpace(file.Path))
                throw new InvalidDataException("kit.json has a file entry with no path.");
            EnsureInsideTarget(root, file.Path);
            if (string.IsNullOrWhiteSpace(file.Sha256))
                throw new InvalidDataException($"kit.json entry '{file.Path}' has no sha256.");
            if (!index.TryAdd(file.Path, file))
                throw new InvalidDataException($"kit.json lists '{file.Path}' more than once.");
        }

        return index;
    }

    private static void EnsureInsideTarget(string root, string relativePath)
    {
        if (Path.IsPathRooted(relativePath))
            throw new InvalidDataException($"kit.json path '{relativePath}' is not inside the target folder.");

        var rootFull = Path.GetFullPath(root);
        string full;
        try
        {
            full = Path.GetFullPath(Path.Combine(rootFull, relativePath.Replace('/', Path.DirectorySeparatorChar)));
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException)
        {
            throw new InvalidDataException($"kit.json path '{relativePath}' is not inside the target folder.");
        }

        var relative = Path.GetRelativePath(rootFull, full);
        if (relative == "."
            || Path.IsPathRooted(relative)
            || relative == ".."
            || relative.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal))
        {
            throw new InvalidDataException($"kit.json path '{relativePath}' is not inside the target folder.");
        }
    }

    internal static bool TryExtract(string text, out string section, out int start, out int length)
    {
        start = text.IndexOf(Begin, StringComparison.Ordinal);
        if (start < 0)
        {
            section = "";
            length = 0;
            return false;
        }

        var end = text.IndexOf(End, start, StringComparison.Ordinal);
        if (end < 0)
        {
            section = "";
            length = 0;
            return false;
        }

        var stop = end + End.Length;
        if (stop < text.Length && text[stop] == '\r')
            stop++;
        if (stop < text.Length && text[stop] == '\n')
            stop++;

        section = text[start..stop];
        length = stop - start;
        return true;
    }

    internal static string Hash(string text)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(text));
        return Convert.ToHexString(bytes).ToLowerInvariant();
    }

    private static string Normalize(string text)
    {
        text = text.Replace("\r\n", "\n", StringComparison.Ordinal);
        if (!text.EndsWith('\n'))
            text += "\n";
        return text;
    }

    private static string SkillName(string resourceKey)
    {
        const string prefix = "kit/skills/";
        var rest = resourceKey[prefix.Length..];
        var slash = rest.IndexOf('/');
        return slash < 0 ? rest : rest[..slash];
    }

    private static string StripFrontmatter(string text)
    {
        if (!text.StartsWith("---\n", StringComparison.Ordinal))
            return text;

        var end = text.IndexOf("\n---\n", 4, StringComparison.Ordinal);
        return end < 0 ? text : text[(end + "\n---\n".Length)..];
    }

    private static string CursorRule() =>
        """
        ---
        description: LawnDart build kit. Read lawndart/skills/BUILD_KIT.md before implementing a slice.
        globs: "**/*.cs"
        alwaysApply: false
        ---

        # LawnDart

        Read `lawndart/skills/BUILD_KIT.md` first, then the skills in `lawndart/skills/` and `.cursor/skills/`.
        Do not invent types that are not in a skill.
        The slice spec is `lawndart/build-kit/SLICE_SPEC.md`.
        Schema setup is a deploy or admin step. The running app does not call it.
        `Tenancy.Shared` is the default and requires a tenant id on every write.

        """;

    private static KitManifest ReadManifest(string path)
    {
        var manifest = JsonSerializer.Deserialize<KitManifest>(File.ReadAllText(path), JsonOptions)
            ?? throw new InvalidDataException("kit.json was empty.");
        manifest.Targets ??= [];
        manifest.Files ??= [];
        return manifest;
    }

    private sealed record PlannedFile(string RelativePath, string Kind, string OwnedText);

    private sealed record WriteOutcome(string Action, string? Reason, string StoredText);
}

/// <summary>The <c>.lawndart/kit.json</c> record.</summary>
internal sealed class KitManifest
{
    /// <summary>Tool id. Always <c>LawnDart.Cli</c>.</summary>
    public string Tool { get; set; } = "LawnDart.Cli";

    /// <summary>Tool version that wrote this file.</summary>
    public string Version { get; set; } = "";

    /// <summary>Targets this repository was initialized for.</summary>
    public List<string> Targets { get; set; } = [];

    /// <summary>Files the tool owns, with the hash of the text it wrote.</summary>
    public List<KitFileRecord> Files { get; set; } = [];
}

/// <summary>One file or marked section the tool owns.</summary>
internal sealed class KitFileRecord
{
    /// <summary>Path relative to the repository root, with <c>/</c> separators.</summary>
    public string Path { get; set; } = "";

    /// <summary>SHA-256 hex of the owned text.</summary>
    public string Sha256 { get; set; } = "";

    /// <summary><c>file</c> for a whole file, <c>section</c> for a marked region, <c>retired</c> for an edited file that left the kit.</summary>
    public string Kind { get; set; } = "file";
}
