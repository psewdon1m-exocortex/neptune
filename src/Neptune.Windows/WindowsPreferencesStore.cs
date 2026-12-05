using System.Text.Json;
using Neptune.Core;

namespace Neptune.Windows;

public sealed record WindowsPreferences(string Theme, bool SynchronizationEnabled, bool SynchronizeSaturnPalette)
{
    // Explicit per-mapping opt-in; automatic benefit qualification remains OFF.
    public string[] SmallBatchMappings { get; init; } = [];
    public bool AutomaticVerification { get; init; } = true;
    public int VerificationIntervalMinutes { get; init; } = 30;
    // New enrollment is opt-in. The store preserves the implicit opt-in of
    // older profiles which already own protected recovery state.
    public bool ProtectedSynchronizationEnabled { get; init; }
    // Local, per-profile admission policy; server transport ceilings stay intact.
    public long MinimumFreeDiskBytes { get; init; } = 40L * 1024 * 1024 * 1024;
    public static WindowsPreferences Default { get; } = new("dark", true, true);

    internal WindowsCycleBudget ApplyLocalResourcePolicy(WindowsCycleBudget negotiated)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(MinimumFreeDiskBytes);
        return negotiated with { MinimumFreeDiskBytes = MinimumFreeDiskBytes };
    }
}

public sealed class WindowsPreferencesStore(string stateDirectory)
{
    private readonly string _path = Path.Combine(stateDirectory, "preferences.json");

    internal bool HasRetainedProtectedState()
    {
        var root = Path.Combine(stateDirectory, "guarded-sync");
        if (!Directory.Exists(root)) return false;
        WindowsGuardedCapabilities.RequirePlainAncestors(root);
        return Directory.EnumerateFileSystemEntries(root).Any();
    }

    private WindowsPreferences ExistingProfileDefaults() => WindowsPreferences.Default with
    { ProtectedSynchronizationEnabled = HasRetainedProtectedState() };

    public WindowsPreferences Read()
    {
        try
        {
            if (!File.Exists(_path)) return ExistingProfileDefaults();
            var json = File.ReadAllText(_path);
            var value = JsonSerializer.Deserialize<WindowsPreferences>(json);
            if (value is null || value.Theme is not ("dark" or "light")) return ExistingProfileDefaults();
            if(value.SmallBatchMappings is null||value.SmallBatchMappings.Length>16||value.SmallBatchMappings.Any(x=>string.IsNullOrWhiteSpace(x)||x.Length>128))value=value with{SmallBatchMappings=[]};
            if (value.VerificationIntervalMinutes is not (5 or 15 or 30)) value = value with { VerificationIntervalMinutes = 30 };
            if (value.MinimumFreeDiskBytes < 0)
                value = value with { MinimumFreeDiskBytes = WindowsPreferences.Default.MinimumFreeDiskBytes };
            using var document = JsonDocument.Parse(json);
            if (!document.RootElement.TryGetProperty(nameof(WindowsPreferences.ProtectedSynchronizationEnabled), out _))
                value = value with { ProtectedSynchronizationEnabled = HasRetainedProtectedState() };
            if (!document.RootElement.TryGetProperty(nameof(WindowsPreferences.SynchronizeSaturnPalette), out _))
                value = value with { SynchronizeSaturnPalette = true };
            return value;
        }
        catch (JsonException) { return ExistingProfileDefaults(); }
        catch (IOException) { return ExistingProfileDefaults(); }
        catch (UnauthorizedAccessException) { return ExistingProfileDefaults(); }
    }

    public void Write(WindowsPreferences value)
    {
        if (value.Theme is not ("dark" or "light")) throw new ArgumentOutOfRangeException(nameof(value));
        if (value.VerificationIntervalMinutes is not (5 or 15 or 30)) throw new ArgumentOutOfRangeException(nameof(value));
        ArgumentOutOfRangeException.ThrowIfNegative(value.MinimumFreeDiskBytes);
        Directory.CreateDirectory(stateDirectory);
        var temporary = _path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            var updated = JsonSerializer.SerializeToNode(value)!.AsObject();
            if (File.Exists(_path))
            {
                var existing = System.Text.Json.Nodes.JsonNode.Parse(File.ReadAllText(_path))?.AsObject()
                    ?? throw new InvalidDataException("Preferences must be reviewed before replacement.");
                foreach (var property in existing)
                    if (!updated.ContainsKey(property.Key)) updated.Add(property.Key, property.Value?.DeepClone());
            }
            File.WriteAllText(temporary, updated.ToJsonString(new JsonSerializerOptions { WriteIndented = true }));
            File.Move(temporary, _path, overwrite: true);
        }
        finally
        {
            if (File.Exists(temporary)) File.Delete(temporary);
        }
    }

    internal WindowsPreferences ReadForUpdate()
    {
        if (!File.Exists(_path)) return ExistingProfileDefaults();
        var parsed = JsonSerializer.Deserialize<WindowsPreferences>(File.ReadAllBytes(_path));
        if (parsed is null || parsed.Theme is not ("dark" or "light") || parsed.MinimumFreeDiskBytes < 0
            || parsed.VerificationIntervalMinutes is not (5 or 15 or 30) || parsed.SmallBatchMappings is null
            || parsed.SmallBatchMappings.Length > 16 || parsed.SmallBatchMappings.Any(id => string.IsNullOrWhiteSpace(id) || id.Length > 128))
            throw new InvalidDataException("Saved preferences need review before changing them; the original file is retained.");
        return Read();
    }
}
