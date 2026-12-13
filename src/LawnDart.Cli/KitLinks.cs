using System.Text.RegularExpressions;

namespace LawnDart.Cli;

/// <summary>
/// Rewrites markdown links when the kit is copied into an application repository.
/// </summary>
internal static partial class KitLinks
{
    internal const string Repository = "https://github.com/sellistixorg/LawnDart";

    /// <summary>
    /// Release tags use the <c>v</c> prefix from the release workflow (<c>v0.7.0-alpha.8</c>).
    /// A height build such as <c>0.7.0-alpha.8.32</c> is not a tag, so links use <c>main</c>.
    /// </summary>
    internal static string GitRef(string version)
    {
        if (StableVersion().IsMatch(version) || TaggedPreRelease().IsMatch(version))
            return "v" + version;

        return "main";
    }

    /// <summary>
    /// Points links at kit files that were installed, and other repo paths at GitHub.
    /// </summary>
    internal static string Rewrite(string markdown, string repoDirectory, string installDirectory, string gitRef)
    {
        var parts = Fence().Split(markdown);
        for (var i = 0; i < parts.Length; i++)
        {
            if (parts[i].StartsWith("```", StringComparison.Ordinal))
                continue;

            parts[i] = Link().Replace(parts[i], match => RewriteOne(match, repoDirectory, installDirectory, gitRef));
        }

        return string.Concat(parts);
    }

    private static string RewriteOne(Match match, string repoDirectory, string installDirectory, string gitRef)
    {
        var target = match.Groups[2].Value;
        if (target.StartsWith("http://", StringComparison.Ordinal)
            || target.StartsWith("https://", StringComparison.Ordinal)
            || target.StartsWith("mailto:", StringComparison.Ordinal)
            || target.StartsWith('#'))
        {
            return match.Value;
        }

        var hash = "";
        var path = target;
        var hashAt = target.IndexOf('#');
        if (hashAt >= 0)
        {
            path = target[..hashAt];
            hash = target[hashAt..];
        }

        if (path.Length == 0)
            return match.Value;

        var repoPath = Resolve(repoDirectory, path);
        if (repoPath is null)
            return match.Value;

        var installed = InstalledPath(repoPath, installDirectory);
        var url = installed ?? GitHubUrl(repoPath, gitRef);
        return "[" + match.Groups[1].Value + "](" + url + hash + ")";
    }

    private static string? InstalledPath(string repoPath, string installDirectory)
    {
        if (repoPath == "skills/BUILD_KIT.md" || (repoPath.StartsWith("skills/", StringComparison.Ordinal) && repoPath.EndsWith("/SKILL.md", StringComparison.Ordinal)))
        {
            var rest = repoPath["skills/".Length..];
            var skillsRoot = SkillsRoot(installDirectory);
            var target = skillsRoot is null ? "lawndart/skills/" + rest : skillsRoot + "/" + rest;
            return RelativeLink(installDirectory, target);
        }

        if (ShippedBuildKit().IsMatch(repoPath))
            return RelativeLink(installDirectory, "lawndart/" + repoPath);

        return null;
    }

    private static string? SkillsRoot(string installDirectory)
    {
        foreach (var root in new[] { "lawndart/skills", ".claude/skills", ".cursor/skills" })
        {
            if (installDirectory == root || installDirectory.StartsWith(root + "/", StringComparison.Ordinal))
                return root;
        }

        return null;
    }

    private static string GitHubUrl(string repoPath, string gitRef)
    {
        var kind = LooksLikeFile(repoPath) ? "blob" : "tree";
        return Repository + "/" + kind + "/" + gitRef + "/" + repoPath;
    }

    private static bool LooksLikeFile(string repoPath)
    {
        var name = repoPath.Split('/')[^1];
        return name.EndsWith(".md", StringComparison.Ordinal)
            || name.EndsWith(".json", StringComparison.Ordinal)
            || name.EndsWith(".cs", StringComparison.Ordinal)
            || name.EndsWith(".yml", StringComparison.Ordinal)
            || name.EndsWith(".py", StringComparison.Ordinal)
            || name.EndsWith(".csproj", StringComparison.Ordinal);
    }

    internal static string? Resolve(string baseDirectory, string relative)
    {
        var stack = new List<string>();
        if (baseDirectory.Length > 0)
            stack.AddRange(baseDirectory.Split('/', StringSplitOptions.RemoveEmptyEntries));

        foreach (var part in relative.Split('/'))
        {
            if (part is "" or ".")
                continue;
            if (part == "..")
            {
                if (stack.Count == 0)
                    return null;
                stack.RemoveAt(stack.Count - 1);
                continue;
            }

            stack.Add(part);
        }

        return string.Join('/', stack);
    }

    internal static string RelativeLink(string fromDirectory, string toFile)
    {
        var from = fromDirectory.Length == 0
            ? []
            : fromDirectory.Split('/', StringSplitOptions.RemoveEmptyEntries);
        var to = toFile.Split('/', StringSplitOptions.RemoveEmptyEntries);
        var toDirs = to[..^1];
        var common = 0;
        while (common < from.Length && common < toDirs.Length && from[common] == toDirs[common])
            common++;

        var ups = from.Length - common;
        var down = toDirs[common..].Concat([to[^1]]);
        var parts = Enumerable.Repeat("..", ups).Concat(down);
        var relative = string.Join('/', parts);
        return relative.Length == 0 ? to[^1] : relative;
    }

    [GeneratedRegex(@"^\d+\.\d+\.\d+$")]
    private static partial Regex StableVersion();

    /// <summary>Matches <c>0.7.0-alpha.8</c> and not a height build <c>0.7.0-alpha.8.32</c>.</summary>
    [GeneratedRegex(@"^\d+\.\d+\.\d+-[A-Za-z0-9]+(\.\d+)?$")]
    private static partial Regex TaggedPreRelease();

    [GeneratedRegex(@"^build-kit/(SLICE_SPEC\.md|slice\.schema\.json|library-slice\.json|library-dcb-slice\.json|GETTING_STARTED\.md|AGENT_CONTRACT\.md|CONSUMER_AGENTS\.md)$")]
    private static partial Regex ShippedBuildKit();

    [GeneratedRegex("(```.*?```)", RegexOptions.Singleline)]
    private static partial Regex Fence();

    [GeneratedRegex(@"\[([^\]]*)\]\(([^)\s]+)\)")]
    private static partial Regex Link();
}
