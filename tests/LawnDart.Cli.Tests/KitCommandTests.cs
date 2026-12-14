using System.Security.Cryptography;
using System.Text.Json;
using LawnDart.Cli;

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

        var code = Run(["kit", "update", "--path", dir.Path], out var stdout, out var stderr);
        Assert.Equal(2, code);
        Assert.Contains("skipped lawndart/skills/lawndart-tenancy/SKILL.md", stdout, StringComparison.Ordinal);
        Assert.Contains("edited since the last write", stderr, StringComparison.Ordinal);
        Assert.Contains("--force", stderr, StringComparison.Ordinal);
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

        Assert.Contains("specVersion", File.ReadAllText(Path.Combine(dir.Path, "lawndart", "build-kit", "SLICE_SPEC.md")), StringComparison.Ordinal);
    }

    [Fact]
    public void Help_flag_with_extra_arguments_prints_help()
    {
        Assert.Equal(0, Run(["--help", "extra"], out var stdout, out var stderr));
        Assert.Contains("kit init", stdout, StringComparison.Ordinal);
        Assert.DoesNotContain("Unknown command", stderr, StringComparison.Ordinal);
    }

    [Fact]
    public void Path_equals_form_and_recorded_hash_match_the_file()
    {
        using var dir = new TempRepo();
        Assert.Equal(0, Run(["kit", "init", "--agents-md", "--path=" + dir.Path], out _, out _));
        var skill = Path.Combine(dir.Path, "lawndart", "skills", "lawndart-host-setup", "SKILL.md");
        var hash = Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(skill))).ToLowerInvariant();
        var record = ReadManifest(dir.Path).Files.Single(file => file.Path == "lawndart/skills/lawndart-host-setup/SKILL.md");
        Assert.Equal(hash, record.Sha256);
        var gitRef = KitLinks.GitRef(EmbeddedKit.Version);
        Assert.Contains(
            "https://github.com/sellistixorg/LawnDart/blob/" + gitRef + "/docs/",
            File.ReadAllText(Path.Combine(dir.Path, "lawndart", "skills", "BUILD_KIT.md")),
            StringComparison.Ordinal);
    }

    [Fact]
    public void Installed_relative_links_resolve()
    {
        using var dir = new TempRepo();
        Assert.Equal(0, Run(["kit", "init", "--claude", "--cursor", "--copilot", "--agents-md", "--path", dir.Path], out _, out _));
        var link = new System.Text.RegularExpressions.Regex(@"\[[^\]]*\]\(([^)]+)\)");
        foreach (var file in Directory.GetFiles(dir.Path, "*.md", SearchOption.AllDirectories))
        {
            var text = File.ReadAllText(file);
            foreach (System.Text.RegularExpressions.Match match in link.Matches(text))
            {
                var target = match.Groups[1].Value.Split('#')[0];
                if (target.Length == 0 || target.StartsWith("http://", StringComparison.Ordinal) || target.StartsWith("https://", StringComparison.Ordinal) || target.StartsWith("mailto:", StringComparison.Ordinal))
                    continue;

                var resolved = Path.GetFullPath(Path.Combine(Path.GetDirectoryName(file)!, target));
                Assert.True(File.Exists(resolved) || Directory.Exists(resolved), $"{file} -> {target}");
            }
        }
    }

    [Fact]
    public void Init_preserves_crlf_in_an_existing_shared_file()
    {
        using var dir = new TempRepo();
        var agents = Path.Combine(dir.Path, "AGENTS.md");
        File.WriteAllText(agents, "# Notes\r\n\r\nKeep this.\r\n");
        Assert.Equal(0, Run(["kit", "init", "--agents-md", "--path", dir.Path], out _, out _));
        var bytes = File.ReadAllBytes(agents);
        var text = System.Text.Encoding.UTF8.GetString(bytes);
        Assert.Contains("\r\n", text, StringComparison.Ordinal);
        Assert.StartsWith("# Notes\r\n\r\nKeep this.\r\n", text, StringComparison.Ordinal);
        Assert.Contains("<!-- lawndart-kit:begin -->", text, StringComparison.Ordinal);
        Assert.Equal(0, Run(["kit", "init", "--agents-md", "--path", dir.Path], out var stdout, out _));
        Assert.Contains("unchanged AGENTS.md", stdout, StringComparison.Ordinal);
        Assert.Equal(bytes, File.ReadAllBytes(agents));
    }

    [Fact]
    public void Bad_manifest_exits_1()
    {
        using var dir = new TempRepo();
        Directory.CreateDirectory(Path.Combine(dir.Path, ".lawndart"));
        File.WriteAllText(Path.Combine(dir.Path, ".lawndart", "kit.json"), """{"files":[{"path":null}]}""");
        Assert.Equal(1, Run(["kit", "update", "--path", dir.Path], out _, out var stderr));
        Assert.Contains("no path", stderr, StringComparison.Ordinal);
    }

    [Fact]
    public void Null_manifest_entry_exits_1()
    {
        using var dir = new TempRepo();
        Directory.CreateDirectory(Path.Combine(dir.Path, ".lawndart"));
        File.WriteAllText(Path.Combine(dir.Path, ".lawndart", "kit.json"), """{"files":[null]}""");
        Assert.Equal(1, Run(["kit", "update", "--path", dir.Path], out _, out var stderr));
        Assert.Contains("null file entry", stderr, StringComparison.Ordinal);
        Assert.False(Directory.Exists(Path.Combine(dir.Path, "lawndart")));
    }

    [Fact]
    public void Manifest_path_outside_the_target_exits_1_and_changes_nothing()
    {
        using var dir = new TempRepo();
        Assert.Equal(0, Run(["kit", "init", "--agents-md", "--path", dir.Path], out _, out _));
        var outsideName = "lawndart-outside-" + Guid.NewGuid().ToString("N") + ".md";
        var outside = Path.Combine(Directory.GetParent(dir.Path)!.FullName, outsideName);
        File.WriteAllText(outside, "keep\n");
        try
        {
            AssertOutsidePathRejected(dir.Path, "../" + outsideName, outside);
            AssertOutsidePathRejected(dir.Path, outside.Replace('\\', '/'), outside);
        }
        finally
        {
            File.Delete(outside);
        }
    }

    [Fact]
    public void Init_skips_an_existing_user_file_and_a_deleted_section()
    {
        using var dir = new TempRepo();
        var skill = Path.Combine(dir.Path, "lawndart", "skills", "lawndart-tenancy", "SKILL.md");
        Directory.CreateDirectory(Path.GetDirectoryName(skill)!);
        File.WriteAllText(skill, "user skill\n");
        Assert.Equal(2, Run(["kit", "init", "--agents-md", "--path", dir.Path], out _, out var stderr));
        Assert.Contains("a file you wrote is already at that path", stderr, StringComparison.Ordinal);
        Assert.Equal("user skill\n", File.ReadAllText(skill));

        using var shared = new TempRepo();
        Assert.Equal(0, Run(["kit", "init", "--agents-md", "--path", shared.Path], out _, out _));
        File.WriteAllText(Path.Combine(shared.Path, "AGENTS.md"), "# Mine\n");
        Assert.Equal(2, Run(["kit", "update", "--path", shared.Path], out _, out var updateError));
        Assert.Contains("the marked section is missing", updateError, StringComparison.Ordinal);
        Assert.Equal("# Mine\n", File.ReadAllText(Path.Combine(shared.Path, "AGENTS.md")));
    }

    [Fact]
    public void Update_deletes_an_unchanged_file_that_left_the_kit_and_keeps_an_edit()
    {
        using var dir = new TempRepo();
        Assert.Equal(0, Run(["kit", "init", "--agents-md", "--path", dir.Path], out _, out _));
        var stale = Path.Combine(dir.Path, "lawndart", "retired.md");
        File.WriteAllText(stale, "retired\n");
        var hash = Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(stale))).ToLowerInvariant();
        var edited = Path.Combine(dir.Path, "lawndart", "retired-edited.md");
        File.WriteAllText(edited, "original\n");
        var editedHash = Convert.ToHexString(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes("original\n"))).ToLowerInvariant();
        File.WriteAllText(edited, "user changed\n");
        var manifestPath = Path.Combine(dir.Path, ".lawndart", "kit.json");
        var json = File.ReadAllText(manifestPath);
        json = json.Replace(
            """
            "files": [
            """,
            $$"""
            "files": [
                {
                  "path": "lawndart/retired.md",
                  "sha256": "{{hash}}",
                  "kind": "file"
                },
                {
                  "path": "lawndart/retired-edited.md",
                  "sha256": "{{editedHash}}",
                  "kind": "file"
                },
            """,
            StringComparison.Ordinal);
        File.WriteAllText(manifestPath, json);

        Assert.Equal(2, Run(["kit", "update", "--path", dir.Path], out var stdout, out var stderr));
        Assert.False(File.Exists(stale));
        Assert.Contains("removed lawndart/retired.md", stdout, StringComparison.Ordinal);
        Assert.Equal("user changed\n", File.ReadAllText(edited));
        Assert.Contains("no longer in the kit", stderr, StringComparison.Ordinal);
        Assert.DoesNotContain(ReadManifest(dir.Path).Files, file => file.Path == "lawndart/retired.md");

        var kept = ReadManifest(dir.Path).Files.Single(file => file.Path == "lawndart/retired-edited.md");
        Assert.Equal("retired", kept.Kind);
        Assert.Equal(editedHash, kept.Sha256);

        Assert.Equal(2, Run(["kit", "update", "--path", dir.Path], out _, out var again));
        Assert.Contains("lawndart/retired-edited.md", again, StringComparison.Ordinal);
        Assert.Equal("user changed\n", File.ReadAllText(edited));
        Assert.Equal("retired", ReadManifest(dir.Path).Files.Single(file => file.Path == "lawndart/retired-edited.md").Kind);

        File.Delete(edited);
        Assert.Equal(0, Run(["kit", "update", "--path", dir.Path], out _, out var afterDelete));
        Assert.DoesNotContain("retired-edited", afterDelete, StringComparison.Ordinal);
        Assert.DoesNotContain(ReadManifest(dir.Path).Files, file => file.Path == "lawndart/retired-edited.md");
    }

    [Fact]
    public void Update_force_removes_an_edited_file_that_left_the_kit()
    {
        using var dir = new TempRepo();
        SeedDroppedEdit(dir.Path, out var edited);
        Assert.Equal(0, Run(["kit", "update", "--force", "--path", dir.Path], out var stdout, out var stderr));
        Assert.False(File.Exists(edited));
        Assert.Contains("removed lawndart/retired-edited.md", stdout, StringComparison.Ordinal);
        Assert.DoesNotContain("retired-edited", stderr, StringComparison.Ordinal);
        Assert.DoesNotContain(ReadManifest(dir.Path).Files, file => file.Path == "lawndart/retired-edited.md");
    }

    private static void AssertOutsidePathRejected(string root, string relativePath, string outside)
    {
        var manifestPath = Path.Combine(root, ".lawndart", "kit.json");
        var original = File.ReadAllText(manifestPath);
        var injected = original.Replace(
            """
            "files": [
            """,
            $$"""
            "files": [
                {
                  "path": "{{relativePath}}",
                  "sha256": "abc",
                  "kind": "file"
                },
            """,
            StringComparison.Ordinal);
        File.WriteAllText(manifestPath, injected);
        var before = Snapshot(root);
        Assert.Equal(1, Run(["kit", "update", "--path", root], out _, out var stderr));
        Assert.Contains("not inside the target folder", stderr, StringComparison.Ordinal);
        Assert.Equal("keep\n", File.ReadAllText(outside));
        var after = Snapshot(root);
        Assert.Equal(before.Count, after.Count);
        foreach (var pair in before)
            Assert.Equal(pair.Value, after[pair.Key]);
        File.WriteAllText(manifestPath, original);
    }

    private static void SeedDroppedEdit(string root, out string edited)
    {
        Assert.Equal(0, Run(["kit", "init", "--agents-md", "--path", root], out _, out _));
        edited = Path.Combine(root, "lawndart", "retired-edited.md");
        File.WriteAllText(edited, "original\n");
        var editedHash = Convert.ToHexString(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes("original\n"))).ToLowerInvariant();
        File.WriteAllText(edited, "user changed\n");
        var manifestPath = Path.Combine(root, ".lawndart", "kit.json");
        var json = File.ReadAllText(manifestPath);
        json = json.Replace(
            """
            "files": [
            """,
            $$"""
            "files": [
                {
                  "path": "lawndart/retired-edited.md",
                  "sha256": "{{editedHash}}",
                  "kind": "file"
                },
            """,
            StringComparison.Ordinal);
        File.WriteAllText(manifestPath, json);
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
