using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace LawnDart.Projections.Lightweight.SqlServer;

/// <summary>
/// Application lock resource for one projection on one node number in one schema.
/// <c>sp_getapplock</c> resource names are at most 255 characters and are case sensitive.
/// </summary>
internal static class SqlProjectionLockResource
{
    internal static string For(string schema, string projectionType, int nodeId)
    {
        var full = "lawndart.projection:"
            + schema
            + ":"
            + projectionType
            + ":"
            + nodeId.ToString(CultureInfo.InvariantCulture);
        if (full.Length <= 255)
            return full;

        var hash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(full))).ToLowerInvariant();
        return full[..190] + ":" + hash;
    }
}
