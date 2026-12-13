using System.Security.Cryptography;
using System.Text.Json;

namespace LawnDart.Cli.Tests;

public sealed class KitCommandTests
{
    [Fact]
    public void Help_and_version_succeed()
    {
        Assert.Equal(0, Run(["--help"], out var help, out _));
        Assert.Contains("kit init", help, StringComparison.Ordinal);
        Assert.Contains("Exit codes", help, StringComparison.Ordinal);

        Assert.Equal(0, Run(["kit", "--help"], out var kitHelp, out _));
        Assert.Contains("--claude", kitHelp, StringComparison.Ordinal);
        Assert.Contains("--force", kitHelp, StringComparison.Ordinal);

        Assert.Equal(0, Run(["--version"], out var version, out _));
        Assert.Matches(@"\d+\.\d+", version.Trim());
    }

    [Fact]
    public void Unknown_command_exits_1()
    {
        Assert.Equal(1, Run(["nope"], out _, out var error));
        Assert.Contains("Unknown command", error, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("--claude")]
    [InlineData("--cursor")]
    [InlineData("--copilot")]
    [InlineData("--agents-md")]
    public void Init_writes_each_target(string flag)
    {
        using var dir = new TempRepo();
        Assert.Equal(0, Run(["kit", "init", flag, "--path", dir.Path], out _, out var error));
        Assert.Equal("", error);

        Assert.True(File.Exists(Path.Combine(dir.Path, "lawndart", "skills", "BUILD_KIT.md")));
        Assert.True(File.Exists(Path.Combine(dir.Path, "lawndart", "build-kit", "SLICE_SPEC.md")));
        Assert.True(File.Exists(Path.Combine(dir.Path, "lawndart", "build-kit", "slice.schema.json")));
        Assert.True(File.Exists(Path.Combine(dir.Path, "lawndart", "build-kit", "library-slice.json")));
        Assert.True(File.Exists(Path.Combine(dir.Path, "lawndart", "build-kit", "library-dcb-slice.json")));
        Assert.True(File.Exists(Path.Combine(dir.Path, "lawndart", "skills", "lawndart-tenancy", "SKILL.md")));
        Assert.True(File.Exists(Path.Combine(dir.Path, "lawndart", "skills", "lawndart-schema-setup", "SKILL.md")));

        var manifest = ReadManifest(dir.Path);
        Assert.Equal("LawnDart.Cli", manifest.Tool);
        Assert.False(string.IsNullOrWhiteSpace(manifest.Version));
        Assert.NotEmpty(manifest.Files);
        Assert.All(manifest.Files, file => Assert.Equal(64, file.Sha256.Length));

        if (flag == "--claude")
        {
            Assert.Contains("claude", manifest.Targets);
            Assert.True(File.Exists(Path.Combine(dir.Path, ".claude", "skills", "lawndart-tenancy", "SKILL.md")));
            AssertMarked(Path.Combine(dir.Path, "CLAUDE.md"));
            Assert.False(File.Exists(Path.Combine(dir.Path, "AGENTS.md")));
        }
        else if (flag == "--cursor")
        {
            Assert.Contains("cursor", manifest.Targets);
            Assert.True(File.Exists(Path.Combine(dir.Path, ".cursor", "skills", "lawndart-host-setup", "SKILL.md")));
            var rule = File.ReadAllText(Path.Combine(dir.Path, ".cursor", "rules", "lawndart.mdc"));
            Assert.Contains("globs:", rule, StringComparison.Ordinal);
            AssertMarked(Path.Combine(dir.Path, "AGENTS.md"));
        }
        else if (flag == "--copilot")
        {
            Assert.Contains("copilot", manifest.Targets);
            var instructions = Directory.GetFiles(Path.Combine(dir.Path, ".github", "instructions"), "lawndart-*.instructions.md");
            Assert.Contains(instructions, path => Path.GetFileName(path) == "lawndart-host-setup.instructions.md");
            var text = File.ReadAllText(instructions[0]);
            Assert.Contains("applyTo:", text, StringComparison.Ordinal);
            Assert.Contains("**/*.cs", text, StringComparison.Ordinal);
            AssertMarked(Path.Combine(dir.Path, ".github", "copilot-instructions.md"));
        }
        else
        {
            Assert.Contains("agents-md", manifest.Targets);
            AssertMarked(Path.Combine(dir.Path, "AGENTS.md"));
            Assert.False(Directory.Exists(Path.Combine(dir.Path, ".cursor")));
            Assert.False(Directory.Exists(Path.Combine(dir.Path, ".claude")));
        }
    }

    [Fact]
    public void Init_combines_flags()
    {
        using var dir = new TempRepo();
        var code = Run(
            ["kit", "init", "--claude", "--cursor", "--copilot", "--agents-md", "--path", dir.Path],
            out _,
            out var error);
        Assert.Equal(0, code);
        Assert.Equal("", error);
        Assert.True(File.Exists(Path.Combine(dir.Path, ".claude", "skills", "lawndart-testing", "SKILL.md")));
        Assert.True(File.Exists(Path.Combine(dir.Path, ".cursor", "rules", "lawndart.mdc")));
        Assert.True(Directory.Exists(Path.Combine(dir.Path, ".github", "instructions")));
        AssertMarked(Path.Combine(dir.Path, "AGENTS.md"));
        AssertMarked(Path.Combine(dir.Path, "CLAUDE.md"));
    }

    [Fact]
    public void Init_detects_existing_folders_and_falls_back_to_agents_md()
    {
        using var detected = new TempRepo();
        Directory.CreateDirectory(Path.Combine(detected.Path, ".cursor"));
        Directory.CreateDirectory(Path.Combine(detected.Path, ".github"));
        Assert.Equal(0, Run(["kit", "init", "--path", detected.Path], out _, out _));
        var manifest = ReadManifest(detected.Path);
        Assert.Contains("cursor", manifest.Targets);
        Assert.Contains("copilot", manifest.Targets);
        Assert.DoesNotContain("claude", manifest.Targets);
        Assert.True(File.Exists(Path.Combine(detected.Path, ".cursor", "skills", "lawndart-event-store", "SKILL.md")));

        using var empty = new TempRepo();
        Assert.Equal(0, Run(["kit", "init", "--path", empty.Path], out _, out _));
        Assert.Contains("agents-md", ReadManifest(empty.Path).Targets);
        AssertMarked(Path.Combine(empty.Path, "AGENTS.md"));
    }

    [Fact]
    public void Init_twice_changes_nothing()
    {
        using var dir = new TempRepo();
        Assert.Equal(0, Run(["kit", "init", "--cursor", "--path", dir.Path], out _, out _));
        var before = Snapshot(dir.Path);
        Assert.Equal(0, Run(["kit", "init", "--cursor", "--path", dir.Path], out var stdout, out _));
        var after = Snapshot(dir.Path);
        Assert.Equal(before, after);
        Assert.Contains("unchanged ", stdout, StringComparison.Ordinal);
        Assert.DoesNotContain("wrote ", stdout, StringComparison.Ordinal);
    }

    [Fact]
    public void Update_keeps_a_user_edit_until_force()
    {
        using var dir = new TempRepo();
        Assert.Equal(0, Run(["kit", "init", "--agents-md", "--path", dir.Path], out _, out _));
        var skill = Path.Combine(dir.Path, "lawndart", "skills", "lawndart-tenancy", "SKILL.md");
        File.WriteAllText(skill, File.ReadAllText(skill) + "\nUser edit.\n");
        var edited = File.ReadAllText(skill);

        var code = Run(["kit", "update", "--path", dir.Path], out var stdout, out _);
        Assert.Equal(2, code);
        Assert.Contains("skipped lawndart/skills/lawndart-tenancy/SKILL.md", stdout, StringComparison.Ordinal);
        Assert.Equal(edited, File.ReadAllText(skill));

        Assert.Equal(0, Run(["kit", "update", "--force", "--path", dir.Path], out _, out _));
        Assert.DoesNotContain("User edit.", File.ReadAllText(skill), StringComparison.Ordinal);
    }

    [Fact]
    public void Update_preserves_text_outside_the_marked_section()
    {
        using var dir = new TempRepo();
        var agents = Path.Combine(dir.Path, "AGENTS.md");
        File.WriteAllText(agents, "# My notes\n\nKeep this.\n");
        Assert.Equal(0, Run(["kit", "init", "--agents-md", "--path", dir.Path], out _, out _));
        var text = File.ReadAllText(agents);
        Assert.StartsWith("# My notes\n\nKeep this.\n", text, StringComparison.Ordinal);
        Assert.Contains("<!-- lawndart-kit:begin -->", text, StringComparison.Ordinal);
        Assert.Contains("<!-- lawndart-kit:end -->", text, StringComparison.Ordinal);

        var begin = text.IndexOf("<!-- lawndart-kit:begin -->", StringComparison.Ordinal);
        var end = text.IndexOf("<!-- lawndart-kit:end -->", StringComparison.Ordinal);
        var edited = string.Concat(text.AsSpan(0, begin), "<!-- lawndart-kit:begin -->\nUser section.\n<!-- lawndart-kit:end -->\n", text.AsSpan(end + "<!-- lawndart-kit:end -->\n".Length));
        File.WriteAllText(agents, edited);

        Assert.Equal(2, Run(["kit", "update", "--path", dir.Path], out var stdout, out _));
        Assert.Contains("skipped AGENTS.md", stdout, StringComparison.Ordinal);
        Assert.Contains("User section.", File.ReadAllText(agents), StringComparison.Ordinal);
        Assert.Contains("Keep this.", File.ReadAllText(agents), StringComparison.Ordinal);

        Assert.Equal(0, Run(["kit", "update", "--force", "--path", dir.Path], out _, out _));
        var forced = File.ReadAllText(agents);
        Assert.Contains("Keep this.", forced, StringComparison.Ordinal);
        Assert.DoesNotContain("User section.", forced, StringComparison.Ordinal);
        Assert.Contains("lawndart/skills/BUILD_KIT.md", forced, StringComparison.Ordinal);
    }

    [Fact]
    public void Update_without_kit_json_exits_1()
    {
        using var dir = new TempRepo();
        Assert.Equal(1, Run(["kit", "update", "--path", dir.Path], out _, out var error));
        Assert.Contains("kit.json", error, StringComparison.Ordinal);
    }

    [Fact]
    public void Embedded_skills_match_the_repository()
    {
        using var dir = new TempRepo();
        Assert.Equal(0, Run(["kit", "init", "--agents-md", "--path", dir.Path], out _, out _));
        var repo = FindRepoRoot();
        var expected = Directory.GetDirectories(Path.Combine(repo, "skills"))
            .Select(Path.GetFileName)
            .OrderBy(name => name, StringComparer.Ordinal)
            .ToArray();
        var actual = Directory.GetDirectories(Path.Combine(dir.Path, "lawndart", "skills"))
            .Select(Path.GetFileName)
            .OrderBy(name => name, StringComparer.Ordinal)
            .ToArray();
        Assert.Equal(expected, actual);

        var spec = File.ReadAllText(Path.Combine(repo, "build-kit", "SLICE_SPEC.md"));
        Assert.Equal(spec, File.ReadAllText(Path.Combine(dir.Path, "lawndart", "build-kit", "SLICE_SPEC.md")));
    }

    private static void AssertMarked(string path)
    {
        var text = File.ReadAllText(path);
        Assert.Contains("<!-- lawndart-kit:begin -->", text, StringComparison.Ordinal);
        Assert.Contains("<!-- lawndart-kit:end -->", text, StringComparison.Ordinal);
    }

    private static Manifest ReadManifest(string root)
    {
        var json = File.ReadAllText(Path.Combine(root, ".lawndart", "kit.json"));
        return JsonSerializer.Deserialize<Manifest>(json, new JsonSerializerOptions { PropertyNameCaseInsensitive = true })
            ?? throw new InvalidOperationException("kit.json was empty.");
    }

    private static Dictionary<string, string> Snapshot(string root)
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var file in Directory.GetFiles(root, "*", SearchOption.AllDirectories))
        {
            var relative = Path.GetRelativePath(root, file).Replace('\\', '/');
            var hash = Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(file)));
            map[relative] = hash;
        }

        return map;
    }

    private static int Run(string[] args, out string stdout, out string stderr)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = KitCommand.Execute(args, output, error);
        stdout = output.ToString();
        stderr = error.ToString();
        return code;
    }

    private static string FindRepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            if (File.Exists(Path.Combine(dir.FullName, "skills", "BUILD_KIT.md")))
                return dir.FullName;
            dir = dir.Parent;
        }

        throw new InvalidOperationException("Could not find the LawnDart repo from " + AppContext.BaseDirectory);
    }

    private sealed class Manifest
    {
        public string Tool { get; set; } = "";
        public string Version { get; set; } = "";
        public List<string> Targets { get; set; } = [];
        public List<ManifestFile> Files { get; set; } = [];
    }

    private sealed class ManifestFile
    {
        public string Path { get; set; } = "";
        public string Sha256 { get; set; } = "";
        public string Kind { get; set; } = "";
    }

    private sealed class TempRepo : IDisposable
    {
        public TempRepo()
        {
            Path = Directory.CreateTempSubdirectory("lawndart-kit-").FullName;
        }

        public string Path { get; }

        public void Dispose() => Directory.Delete(Path, recursive: true);
    }
}
