using System.Text.Json;

namespace Neptune.Windows;

/// <summary>Explicit, signed product handoff; branding is never used as authority.</summary>
internal sealed record WindowsUpdateIdentity(string Product, string Executable, string BundleName, string BundleSchema)
{
    internal static readonly WindowsUpdateIdentity Neptune = new("neptune-windows", "Neptune.Windows.exe", "neptune-windows-bundle.json", "exocortex.neptune.windows-bundle.v1");
    internal static readonly WindowsUpdateIdentity Hyperion = new("hyperion-windows", "Hyperion.Windows.exe", "hyperion-windows-bundle.json", "exocortex.hyperion.windows-bundle.v1");
    internal static WindowsUpdateIdentity? FromTag(string tag, out string text, out Version? version)
    {
        WindowsUpdateIdentity? identity = tag.StartsWith("neptune-v", StringComparison.Ordinal) ? Neptune
            : tag.StartsWith("hyperion-v", StringComparison.Ordinal) ? Hyperion : null;
        text = identity is null ? "" : tag[(identity == Neptune ? "neptune-v".Length : "hyperion-v".Length)..];
        version = null;
        if (identity is null || !Version.TryParse(text, out var parsed) || parsed.Build < 0 || parsed.Revision >= 0
            || parsed.ToString(3) != text || identity == Hyperion && parsed < new Version(0, 3, 0)) return null;
        version = parsed;
        return identity;
    }

    internal void ValidateBundle(JsonElement root, string version, Version current)
    {
        if (root.GetProperty("schema").GetString() != BundleSchema || root.GetProperty("product").GetString() != Product
            || root.GetProperty("runtime").GetString() != "win-x64" || root.GetProperty("version").GetString() != version)
            throw new InvalidDataException("Windows bundle product/tag identity mismatch.");
        if (this != Hyperion) return;
        if (!root.TryGetProperty("transition", out var transition)
            || transition.GetProperty("schema").GetString() != "exocortex.neptune-hyperion.transition.v1"
            || transition.GetProperty("from_product").GetString() != Neptune.Product
            || transition.GetProperty("minimum_neptune_version").GetString() != "0.2.5" || current < new Version(0, 2, 5)
            || transition.GetProperty("executable").GetString() != Executable
            || transition.GetProperty("health").GetString() != "legacy-profiles-readonly-v1"
            || transition.GetProperty("profile_layout").GetString() != "neptune-v1"
            || transition.GetProperty("target_layout").GetString() != "retain-install-directory")
            throw new InvalidDataException("The signed Hyperion handoff requires the qualified Neptune 0.2.5 bridge and read-only legacy-profile health.");
    }

    internal static void RequirePair(string product, string executable)
    {
        if (product == Neptune.Product && executable == Neptune.Executable || product == Hyperion.Product && executable == Hyperion.Executable) return;
        throw new InvalidDataException("Unknown update product/executable pair.");
    }
}
