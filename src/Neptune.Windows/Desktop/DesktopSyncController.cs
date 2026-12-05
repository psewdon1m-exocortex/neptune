using System.Collections.Generic;
using System.Net.NetworkInformation;
using Microsoft.Win32;
using Neptune.Core;

namespace Neptune.Windows.Desktop;

// Owns the existing profile/service. The view never creates a simulated engine,
// writes mapping rows directly or treats a cancelled HTTP call as rollback.
internal sealed class DesktopSyncController : IAsyncDisposable
{
    internal WindowsProfileContext Profile { get; }
    internal WindowsSyncService Service { get; }
    internal DesktopState State { get; } = new();
    internal WindowsConnection? Connection { get; private set; }
    internal string ClientId { get; private set; } = "";
    internal Outcome Status { get; private set; }
    internal string? Notice { get; private set; }
    internal bool Active => _running || _stopping;
    internal bool Stopping => _stopping;
    internal bool ProtectedModePaused => !State.ProtectedSynchronizationEnabled && State.RetainedProtectedState;
    internal SyncProgressDisplay Display => _display.Update(_progress ?? new(null, 0, 0, new(SyncProgressStage.Preparing)));
    internal Mirror? Current => _progress?.MappingId is { } id ? State.Mirrors.SingleOrDefault(mirror => mirror.Id == id) : null;
    internal string Headline => _stopping ? "Stopping synchronization…" : Active ? Display.Title : ProtectedModePaused ? "Protected synchronization paused" : Status switch
    {
        Outcome.Completed => "Changes processed", Outcome.Stopped => "Sync stopped", Outcome.Waiting => "Waiting to retry",
        Outcome.Failed => "Needs attention", _ => "Ready to sync"
    };
    internal event Action<bool>? Changed;
    private readonly NeptuneStateStore _store;
    private readonly WindowsPreferencesStore _preferencesStore;
    private readonly WindowsConnectionStore _connections;
    private readonly DesktopViewStore _views;
    private readonly WindowsAutostartService _autostart;
    private readonly SemaphoreSlim _configuration = new(1, 1);
    private readonly WindowsMappingWorkCoordinator _commands = new();
    private readonly CancellationTokenSource _lifetime = new();
    private readonly WindowsSyncProgressDisplay _display = new();
    private readonly Dictionary<string, SyncMapping> _mappings = new(StringComparer.Ordinal);
    private WindowsPreferences _preferences = WindowsPreferences.Default;
    private Action<Action> _dispatch = action => action();
    private WindowsSyncProgress? _progress;
    private CancellationTokenSource? _runStop;
    private Task? _runTask;
    private long _epoch;
    private bool _running, _pending, _force, _stopping, _admissionHold, _disposed;

    private DesktopSyncController(WindowsProfileContext profile, WindowsSyncService service)
    {
        Profile = profile; Service = service;
        _store = new(Path.Combine(profile.StateDirectory, "neptune.db"));
        _preferencesStore = new(profile.StateDirectory); _connections = new(profile.StateDirectory);
        _views = new(profile.StateDirectory); _autostart = new(profile);
    }
    internal static async Task<DesktopSyncController> OpenAsync(WindowsProfileContext profile, Func<WindowsSyncService>? factory = null)
    {
        var controller = new DesktopSyncController(profile, factory?.Invoke() ?? new(profile));
        try
        {
            await controller._store.InitializeAsync();
            controller.ClientId = await new ClientIdentityStore(profile.StateDirectory).GetOrCreateAsync();
            controller._preferences = controller._preferencesStore.ReadForUpdate();
            var state = controller.State; var preferences = controller._preferences;
            state.Theme = preferences.Theme == "light" ? Look.Light : Look.Dark;
            state.Enabled = preferences.SynchronizationEnabled; state.LinkedPalette = preferences.SynchronizeSaturnPalette;
            state.Automatic = preferences.AutomaticVerification; state.IntervalMinutes = preferences.VerificationIntervalMinutes;
            state.ProtectedSynchronizationEnabled = preferences.ProtectedSynchronizationEnabled;
            state.ProtectedMinimumFreeDiskBytes = preferences.MinimumFreeDiskBytes;
            state.RetainedProtectedState = controller._preferencesStore.HasRetainedProtectedState();
            controller.Connection = controller._connections.Read();
            state.Connected = controller.Connection is not null; state.StartAtLogin = controller._autostart.IsEnabled();
            if (controller._views.Read() is { } view)
            {
                state.Theme = view.Theme; state.Alias = view.Alias; state.StayInTray = view.StayInTray;
                state.LastRun = view.LastRun; state.Log = view.Log; state.ConnectionPaused = view.ConnectionPaused;
                state.Connected &= !view.ConnectionPaused;
            }
            await controller.ReloadMappingsAsync();
            controller.Service.MappingWorkAvailable += controller.OnWork;
            NetworkChange.NetworkAddressChanged += controller.NetworkChanged;
            NetworkChange.NetworkAvailabilityChanged += controller.AvailabilityChanged;
            SystemEvents.PowerModeChanged += controller.PowerChanged;
            return controller;
        }
        catch { await controller.Service.DisposeAsync(); controller._lifetime.Dispose(); throw; }
    }
    internal void BindDispatcher(Action<Action> dispatch) => _dispatch = dispatch;
    private WindowsMappingWorkCoordinator.Lease EnterCommand()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return _commands.TryEnter("desktop-configuration", _lifetime.Token)
            ?? throw new InvalidOperationException("This profile is closing.");
    }
    private void Announce(bool rebuild = true)
    {
        try { Changed?.Invoke(rebuild); }
        catch (Exception error) { System.Diagnostics.Debug.WriteLine("Desktop observer failed: " + error.GetType().Name); }
    }
    private void OnWork(string mappingId) => _dispatch(() =>
    {
        if (_disposed || _stopping || !CanRun) return;
        _pending = true;
        if (!Active) _ = StartAsync(false);
    });
    private void NetworkChanged(object? sender, EventArgs args) { Service.NotifyNetworkChanged(); OnWork(""); }
    private void AvailabilityChanged(object? sender, NetworkAvailabilityEventArgs args) => NetworkChanged(sender, args);
    private void PowerChanged(object sender, PowerModeChangedEventArgs args)
    { if (args.Mode == PowerModes.Resume) NetworkChanged(sender, args); }
    private bool CanRun => !_disposed && !_stopping && !_admissionHold && !ProtectedModePaused && !State.Configuring && State.Enabled && State.Connected && State.Mirrors.Any(mirror => mirror.Enabled);
    internal Task StartAsync(bool forceAudit)
    {
        if (!CanRun) { Notice = ProtectedModePaused ? "Enable Protected mode in Settings to resume this profile. Recovery data is kept; ordinary synchronization cannot replace it." : "Enable synchronization and configure the connection and a folder first."; Announce(); return Task.CompletedTask; }
        _pending = true; _force |= forceAudit;
        if (_running) return _runTask ?? Task.CompletedTask;
        _running = true; _runTask = RunAsync(); return _runTask;
    }
    private async Task RunAsync()
    {
        _runStop = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token);
        var ct = _runStop.Token;
        var epoch = ++_epoch;
        _display.Begin(); Status = Outcome.Running; Notice = null; Announce();
        try
        {
            while (_pending && CanRun && !_stopping)
            {
                _pending = false; var force = _force; _force = false;
                var progress = new SyncProgressCallback<WindowsSyncProgress>(value => _dispatch(() =>
                {
                    if (_disposed || epoch != _epoch || !_running) return;
                    if (value.MappingId is { } id && (!State.Mirrors.Any(mirror => mirror.Id == id && mirror.Enabled && !mirror.Configuring)
                        || value.MappingGeneration != Service.MappingGeneration(id))) return;
                    _progress = value; Status = value.Work.Stage == SyncProgressStage.Waiting ? Outcome.Waiting : Outcome.Running;
                    Announce(false);
                }));
                var result = await Service.SyncIncrementalAsync(ClientId, _mappings.Values.ToArray(), Connection!, ct: ct, detailed: progress, forceAudit: force);
                ct.ThrowIfCancellationRequested();
                ApplyStatistics(result.Mirrors); State.AccentColor = result.Palette.AccentColor; State.LastRun = DateTimeOffset.Now;
                Status = result.RecoveryRequiredMappings.Count > 0 ? Outcome.Failed : result.DeferredFiles == 0 ? Outcome.Completed : Outcome.Waiting;
                Notice = result.Notices.Count > 0 ? Sanitize(string.Join(Environment.NewLine, result.Notices))
                    : result.DeferredFiles > 0 ? $"{result.DeferredFiles} file(s) or folder(s) await retry." : null;
                if (force || result.UploadedFiles > 0 || result.DeferredFiles > 0 || Status == Outcome.Failed)
                    State.AddLog(Status == Outcome.Failed ? "Needs attention" : Status == Outcome.Completed ? "Changes processed" : "Waiting to retry",
                        $"{result.UploadedFiles} processed · {result.DeferredFiles} deferred" + (Status == Outcome.Failed ? " · " + Notice : ""),
                        level: Status == Outcome.Failed ? LogLevel.Error : result.DeferredFiles > 0 ? LogLevel.Warning : LogLevel.Info);
                _views.Write(State);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            Status = Outcome.Stopped; State.AddLog("Sync stopped", "Confirmed results and unresolved original uploads were kept.");
        }
        catch (Exception error) { RecordFailure(error); }
        finally
        {
            try { State.RetainedProtectedState = _preferencesStore.HasRetainedProtectedState(); }
            catch (Exception error) when (error is IOException or UnauthorizedAccessException or InvalidDataException)
            { State.RetainedProtectedState = true; _admissionHold = true; RecordFailure(error); }
            ++_epoch; _running = false; _progress = null; _display.Stop();
            _runStop.Dispose(); _runStop = null; Announce();
        }
    }
    internal void RecordFailure(Exception error)
    {
        Notice = Sanitize(error.Message); Status = Outcome.Failed;
        State.AddLog("Needs attention", Notice, level: LogLevel.Error); Announce();
    }
    private string Sanitize(string value)
    {
        foreach (var secret in new[] { Connection?.KernelToken, Connection?.SaturnToken })
            if (secret is { Length: > 8 }) value = value.Replace(secret, "[redacted]", StringComparison.Ordinal);
        return value[..Math.Min(value.Length, 4096)];
    }
    internal async Task StopAsync()
    {
        _pending = false; _force = false; _stopping = true; Announce();
        try
        {
            if (_runStop is not null) await _runStop.CancelAsync();
            if (_runTask is not null) await _runTask;
            await Service.PauseAndCheckpointAsync(); _admissionHold = true;
            Status = Outcome.Stopped; _progress = null;
            try { _views.Write(State); }
            catch (Exception error) when (error is IOException or UnauthorizedAccessException or InvalidDataException or System.Text.Json.JsonException)
            { RecordFailure(error); }
        }
        finally { _stopping = false; Announce(); }
    }
    internal void Resume()
    {
        Service.ResumeAdmission(); _admissionHold = false;
    }
    internal async Task SetEnabledAsync(bool enabled)
    {
        using var command = EnterCommand();
        await _configuration.WaitAsync(command.Token); State.Configuring = true; Announce();
        try
        {
            if (!enabled) await StopAsync();
            var desired = _preferencesStore.ReadForUpdate() with { SynchronizationEnabled = enabled };
            _preferencesStore.Write(desired); _preferences = desired; State.Enabled = enabled;
            if (enabled) Resume();
            State.AddLog(enabled ? "Sync enabled" : "Sync disabled", "Profile setting"); _views.Write(State);
        }
        finally { State.Configuring = false; _configuration.Release(); Announce(); }
        if (enabled) OnWork("");
    }

    internal async Task SetProtectedSynchronizationAsync(bool enabled)
    {
        using var command = EnterCommand();
        await _configuration.WaitAsync(command.Token); State.Configuring = true; Announce();
        var resume = false;
        try
        {
            resume = !_admissionHold || ProtectedModePaused;
            await StopAsync();
            var desired = _preferencesStore.ReadForUpdate() with { ProtectedSynchronizationEnabled = enabled };
            _preferencesStore.Write(desired); _preferences = desired;
            State.ProtectedSynchronizationEnabled = enabled;
            State.ProtectedMinimumFreeDiskBytes = desired.MinimumFreeDiskBytes;
            State.RetainedProtectedState = _preferencesStore.HasRetainedProtectedState();
            State.AddLog(enabled ? "Protected mode enabled" : "Protected mode disabled",
                State.RetainedProtectedState
                    ? enabled ? "Protected work can resume; existing recovery data is kept." : "Protected work paused; recovery data retained."
                    : enabled ? "Protected synchronization requested when supported by Saturn." : "Ordinary synchronization remains available.");
            _views.Write(State);
            if (resume && !ProtectedModePaused) Resume();
        }
        finally { State.Configuring = false; _configuration.Release(); Announce(); }
        if (resume && CanRun) OnWork("");
    }
    internal async Task SetMappingEnabledAsync(Mirror mirror, bool enabled)
    {
        using var command = EnterCommand();
        if (mirror.Configuring) return;
        mirror.Configuring = true; Announce();
        try
        {
            await Service.SetMappingEnabledAsync(mirror.Id, ClientId, enabled, command.Token);
            if (_mappings.TryGetValue(mirror.Id, out var mapping)) _mappings[mirror.Id] = mapping with { Enabled = enabled };
            mirror.Enabled = enabled; _progress = null;
            State.AddLog(enabled ? "Folder enabled" : "Folder paused", mirror.Path); _views.Write(State);
        }
        finally { mirror.Configuring = false; Announce(); }
        if (enabled && CanRun) OnWork("");
    }
    internal async Task RemoveMappingAsync(Mirror mirror)
    {
        using var command = EnterCommand();
        if (mirror.Configuring) return;
        mirror.Configuring = true; Announce();
        try
        {
            await Service.RemoveMappingAsync(mirror.Id, ClientId, command.Token);
            _mappings.Remove(mirror.Id); State.Mirrors.Remove(mirror); _progress = null;
            State.AddLog("Folder removed", mirror.Path); _views.Write(State);
        }
        finally { mirror.Configuring = false; Announce(); }
    }
    internal async Task AddMappingAsync(string path)
    {
        using var command = EnterCommand();
        await _configuration.WaitAsync(command.Token);
        try
        {
        var source = Mirror.NormalizePath(path) ?? throw new ArgumentException("Enter a full folder path.");
        if (!Directory.Exists(source)) throw new DirectoryNotFoundException("The selected folder does not exist.");
        var profile = Path.GetFullPath(Profile.StateDirectory);
        if (source.Equals(profile, StringComparison.OrdinalIgnoreCase) || profile.StartsWith(source + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("The watched folder must not contain Neptune's profile.");
        var name = Path.GetFileName(source);
        if (string.IsNullOrWhiteSpace(name)) name = "root";
        if (_mappings.Values.Any(mapping => string.Equals(mapping.LocalPath, source, StringComparison.OrdinalIgnoreCase)
            || WebDavSyncClient.CanonicalPathKey(Path.GetFileName(Path.TrimEndingDirectorySeparator(mapping.LocalPath)) is { Length: > 0 } leaf ? leaf : "root") == WebDavSyncClient.CanonicalPathKey(name)))
            throw new InvalidOperationException("Another selected folder already uses this path or Saturn folder name.");
        if (_mappings.Count >= 256) throw new InvalidOperationException("The profile has reached its supported folder capacity.");
        var mapping = new SyncMapping("mapping-" + Guid.NewGuid().ToString("N"), ClientId, source, true, DateTimeOffset.UtcNow);
        await _store.AddMappingAsync(mapping, command.Token); await ReloadMappingsAsync(); await Service.NotifyMappingsChangedAsync(command.Token);
        State.AddLog("Folder added", source); _views.Write(State); Announce();
        if (CanRun) OnWork("");
        }
        finally { _configuration.Release(); }
    }
    internal async Task SaveExclusionsAsync(Mirror mirror, IReadOnlyList<string> expected, IEnumerable<string> desired)
    {
        using var command = EnterCommand();
        var result = await Service.SetExcludedFoldersAsync(_mappings[mirror.Id], desired, expected, command.Token);
        mirror.Excluded = (await Service.ReadExcludedFoldersAsync(_mappings[mirror.Id])).ToList();
        if (!result.Applied) Notice = result.PendingReason;
        State.AddLog("Exclusions saved", mirror.Path + " · " + mirror.Excluded.Count); _views.Write(State);
        await Service.NotifyMappingsChangedAsync(command.Token); Announce();
    }
    internal void SaveViewPreferences()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var desired = _preferencesStore.ReadForUpdate() with { Theme = State.Theme == Look.Light ? "light" : "dark", SynchronizeSaturnPalette = State.LinkedPalette,
            AutomaticVerification = State.Automatic, VerificationIntervalMinutes = State.IntervalMinutes };
        _preferencesStore.Write(desired); _views.Write(State); _preferences = desired;
    }
    internal async Task RefreshPolicyAsync()
    { using var command = EnterCommand(); await Service.NotifyMappingsChangedAsync(command.Token); OnWork(""); }
    internal void SetAutostart(bool enabled)
    {
        _autostart.SetEnabled(enabled); State.StartAtLogin = _autostart.IsEnabled();
        State.AddLog(enabled ? "Start at sign-in enabled" : "Start at sign-in disabled", Profile.ProfileId); _views.Write(State);
    }
    internal bool SmallBatchesEnabled(string mapping) => _preferences.SmallBatchMappings.Contains(mapping, StringComparer.Ordinal);
    internal void SetSmallBatches(string mapping, bool enabled)
    {
        if (!_mappings.ContainsKey(mapping)) throw new InvalidOperationException("This folder is no longer attached.");
        var current = _preferencesStore.ReadForUpdate();
        var ids = current.SmallBatchMappings.Where(id => id != mapping).ToList();
        if (enabled) ids.Add(mapping);
        if (ids.Count > 16) throw new InvalidOperationException("Negotiated batches support up to 16 selected folders.");
        var desired = current with { SmallBatchMappings = ids.ToArray() };
        _preferencesStore.Write(desired); _preferences = desired;
        State.AddLog("Batch preference saved", _mappings[mapping].LocalPath); _views.Write(State);
    }
    internal async Task ConnectAsync(WindowsConnection desired, string alias)
    {
        using var command = EnterCommand();
        if (alias.Trim().Length is < 1 or > 70) throw new ArgumentException("Enter a storage name of up to 70 characters.");
        await _configuration.WaitAsync(command.Token); State.Configuring = true; Announce();
        try
        {
            await StopAsync(); Resume();
            var connected = await Service.ConnectAsync(ClientId, desired, command.Token);
            _connections.Write(connected.Connection); Connection = connected.Connection;
            State.Connected = true; State.ConnectionPaused = false; State.Alias = alias.Trim(); State.AccentColor = connected.Palette.AccentColor;
            State.AddLog("Connection saved", State.Alias); _views.Write(State); await Service.NotifyMappingsChangedAsync();
        }
        catch { await Service.PauseAndCheckpointAsync(); _admissionHold = true; throw; }
        finally { State.Configuring = false; _configuration.Release(); Announce(); }
        if (CanRun) { _force = true; OnWork(""); }
    }
    internal async Task DisconnectAsync()
    {
        using var command = EnterCommand();
        await StopAsync(); State.Connected = false; State.ConnectionPaused = true;
        State.AddLog("Storage disconnected", State.Alias); _views.Write(State); Announce();
    }
    private async Task ReloadMappingsAsync()
    {
        var mappings = (await _store.ListMappingsAsync()).Where(mapping => mapping.ClientInstanceId == ClientId).ToArray();
        var existing = State.Mirrors.ToDictionary(mirror => mirror.Id, StringComparer.Ordinal);
        _mappings.Clear(); State.Mirrors.Clear();
        foreach (var mapping in mappings)
        {
            _mappings.Add(mapping.MappingId, mapping);
            var mirror = existing.GetValueOrDefault(mapping.MappingId) ?? new Mirror { Id = mapping.MappingId, Path = mapping.LocalPath };
            mirror.Path = mapping.LocalPath; mirror.Enabled = mapping.Enabled;
            mirror.Excluded = (await Service.ReadExcludedFoldersAsync(mapping)).ToList(); State.Mirrors.Add(mirror);
        }
        ApplyStatistics(await _store.ListSyncMappingStatsAsync(ClientId));
    }
    private void ApplyStatistics(IReadOnlyList<SyncMappingMirrorState> statistics)
    {
        foreach (var statistic in statistics)
            if (State.Mirrors.SingleOrDefault(mirror => mirror.Id == statistic.MappingId) is { } mirror)
            { mirror.ConfirmedAt = statistic.LastSuccessfulSyncAt; mirror.ConfirmedBytes = statistic.MirroredBytes; mirror.ConfirmedFiles = statistic.MirroredFiles; }
    }
    internal static string? Subfolder(string path)
    {
        try { return WindowsFolderExclusions.Normalize([path]).SingleOrDefault(); }
        catch (Exception error) when (error is ArgumentException or InvalidDataException) { return null; }
    }
    internal static bool IsUnder(string path, string prefix) => MappingSyncPolicy.IsWithin(path, prefix);
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true; Service.MappingWorkAvailable -= OnWork;
        NetworkChange.NetworkAddressChanged -= NetworkChanged; NetworkChange.NetworkAvailabilityChanged -= AvailabilityChanged;
        SystemEvents.PowerModeChanged -= PowerChanged;
        await _lifetime.CancelAsync();
        try { if (_runTask is not null) await _runTask; }
        finally
        {
            await _commands.ReconfigureAsync("desktop-configuration", false, async _ => await Service.DisposeAsync(), CancellationToken.None);
            _lifetime.Dispose();
        }
    }
}
