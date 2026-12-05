using System.Text.Json;
using System.Text.Json.Serialization;

namespace Neptune.Windows.Desktop;

[JsonConverter(typeof(JsonStringEnumConverter<Look>))]
internal enum Look { Dark, Light, System }
internal enum Outcome { Ready, Running, Waiting, Completed, Stopped, Failed }
[JsonConverter(typeof(JsonStringEnumConverter<LogLevel>))]
internal enum LogLevel { Info, Warning, Error }
internal sealed record Entry(DateTimeOffset At, string Action, string Detail, LogLevel Level = LogLevel.Info);

internal sealed class Mirror
{
    public required string Id { get; init; }
    public required string Path { get; set; }
    public bool Enabled { get; set; }
    public bool Configuring { get; set; }
    public int ConfirmedFiles { get; set; }
    public long ConfirmedBytes { get; set; }
    public DateTimeOffset? ConfirmedAt { get; set; }
    public List<string> Excluded { get; set; } = [];

    internal static string? NormalizePath(string path)
    {
        try
        {
            path = path.Trim();
            if (!System.IO.Path.IsPathFullyQualified(path) || path.StartsWith(@"\\.\", StringComparison.Ordinal)
                || path.StartsWith(@"\\?\", StringComparison.Ordinal)) return null;
            return System.IO.Path.TrimEndingDirectorySeparator(System.IO.Path.GetFullPath(path));
        }
        catch (Exception error) when (error is ArgumentException or NotSupportedException or PathTooLongException) { return null; }
    }
}

internal sealed class DesktopState
{
    internal Look Theme { get; set; }
    internal bool LinkedPalette { get; set; }
    internal bool Enabled { get; set; }
    internal bool Automatic { get; set; }
    internal int IntervalMinutes { get; set; } = 30;
    internal bool ProtectedSynchronizationEnabled { get; set; }
    internal bool RetainedProtectedState { get; set; }
    internal long ProtectedMinimumFreeDiskBytes { get; set; }
    internal bool StartAtLogin { get; set; }
    internal bool StayInTray { get; set; } = true;
    internal bool Connected { get; set; }
    internal bool ConnectionPaused { get; set; }
    internal bool Configuring { get; set; }
    internal string Alias { get; set; } = "Saturn";
    internal string ClientVersion => DesktopVersion.Label.TrimStart('v');
    internal string? AccentColor { get; set; }
    internal DateTimeOffset? LastRun { get; set; }
    internal List<Mirror> Mirrors { get; } = [];
    internal List<Entry> Log { get; set; } = [];
    internal void AddLog(string action, string detail, DateTimeOffset? at = null, LogLevel level = LogLevel.Info)
    {
        Log.Insert(0, new(at ?? DateTimeOffset.Now, action[..Math.Min(action.Length, 120)], detail[..Math.Min(detail.Length, 2048)], level));
        if (Log.Count > 100) Log.RemoveRange(100, Log.Count - 100);
    }
}

internal static class DesktopVersion
{
    internal static string Label => "v" + typeof(DesktopVersion).Assembly.GetName().Version!.ToString(3);
}

// Only view preferences and bounded activity are stored here. Device secrets,
// identities, mappings, exclusions and receipts retain their existing stores.
internal sealed record DesktopViewPreferences
{
    public string Schema { get; init; } = "neptune.desktop-view.v1";
    public Look Theme { get; init; }
    public string Alias { get; init; } = "Saturn";
    public bool StayInTray { get; init; } = true;
    public bool ConnectionPaused { get; init; }
    public DateTimeOffset? LastRun { get; init; }
    public List<Entry> Log { get; init; } = [];
}

internal sealed class DesktopViewStore(string directory)
{
    private readonly string _path = Path.Combine(directory, "desktop-view.json");
    internal DesktopViewPreferences? Read()
    {
        if (!File.Exists(_path)) return null;
        if (new FileInfo(_path).Length > 1024 * 1024) throw new InvalidDataException("Desktop activity/settings exceed their bounded format; original file retained.");
        var value = JsonSerializer.Deserialize<DesktopViewPreferences>(File.ReadAllBytes(_path))
            ?? throw new InvalidDataException("Desktop settings need review; original file retained.");
        Validate(value); return value;
    }
    private static void Validate(DesktopViewPreferences value)
    {
        if (value.Schema != "neptune.desktop-view.v1" || !Enum.IsDefined(value.Theme) || value.Alias is null || value.Alias.Length is < 1 or > 70
            || value.Log is null || value.Log.Count > 100 || value.Log.Any(entry => entry is null || !Enum.IsDefined(entry.Level)
                || entry.Action is null || entry.Action.Length > 120 || entry.Detail is null || entry.Detail.Length > 2048))
            throw new InvalidDataException("Desktop settings have an unsupported or invalid format; original file retained.");
    }
    internal void Write(DesktopState state)
    {
        var value = new DesktopViewPreferences { Theme = state.Theme, Alias = state.Alias, StayInTray = state.StayInTray, ConnectionPaused = state.ConnectionPaused, LastRun = state.LastRun, Log = state.Log };
        Validate(value);
        var updated = JsonSerializer.SerializeToNode(value)!.AsObject();
        if (File.Exists(_path))
        {
            _ = Read();
            var previous = System.Text.Json.Nodes.JsonNode.Parse(File.ReadAllBytes(_path))!.AsObject();
            foreach (var property in previous)
                if (!updated.ContainsKey(property.Key)) updated.Add(property.Key, property.Value?.DeepClone());
        }
        Directory.CreateDirectory(directory);
        var draft = _path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try { File.WriteAllText(draft, updated.ToJsonString(new() { WriteIndented = true })); File.Move(draft, _path, true); }
        finally { if (File.Exists(draft)) File.Delete(draft); }
    }
}
