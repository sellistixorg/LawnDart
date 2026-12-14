using System.Reflection;
using System.Text;

namespace LawnDart.Cli;

/// <summary>Reads the build kit embedded from the repository files.</summary>
internal static class EmbeddedKit
{
    internal const string ResourcePrefix = "kit/";

    internal static IReadOnlyDictionary<string, string> Load()
    {
        var assembly = typeof(EmbeddedKit).Assembly;
        var files = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var name in assembly.GetManifestResourceNames())
        {
            var key = ToKitPath(name);
            if (key is null)
                continue;

            using var stream = assembly.GetManifestResourceStream(name)
                ?? throw new InvalidOperationException($"Embedded kit resource '{name}' could not be opened.");
            using var reader = new StreamReader(stream, Encoding.UTF8);
            files[key] = reader.ReadToEnd().Replace("\r\n", "\n", StringComparison.Ordinal);
        }

        if (!files.ContainsKey("kit/skills/BUILD_KIT.md"))
        {
            var found = string.Join(", ", assembly.GetManifestResourceNames());
            throw new InvalidOperationException(
                "The embedded kit is missing kit/skills/BUILD_KIT.md. Resources: " + found);
        }

        return files;
    }

    internal static string Version
    {
        get
        {
            var info = typeof(EmbeddedKit).Assembly
                .GetCustomAttribute<AssemblyInformationalVersionAttribute>()
                ?.InformationalVersion;
            if (string.IsNullOrWhiteSpace(info))
                return "0.0.0";

            var plus = info.IndexOf('+', StringComparison.Ordinal);
            return plus < 0 ? info : info[..plus];
        }
    }

    private static string? ToKitPath(string resourceName)
    {
        var normalized = resourceName.Replace('\\', '/');
        var index = normalized.IndexOf(ResourcePrefix, StringComparison.Ordinal);
        if (index < 0)
            return null;

        return normalized[index..];
    }
}
