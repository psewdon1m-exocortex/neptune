using System.IO;
using System.Net;
using System.Net.Http;
using System.Collections.Concurrent;
using System.Windows;
using System.Windows.Media;
using System.Windows.Threading;
using Neptune.Core;
using Neptune.Windows;
using Neptune.Windows.Desktop;
using Xunit;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace Neptune.Windows.Tests;

// In-memory WPF and real profile/service contracts. These tests never show a
// window, send input, or claim interactive desktop/installer acceptance.
public sealed class DesktopTests
{
    [Fact]
    public Task ApprovedShellLoadsEveryPageAndEmbeddedFontsWithoutStartingSync() => Sta.Run(async () =>
    {
        var profile = Profile();
        await using var controller = await DesktopSyncController.OpenAsync(profile);
        using var window = new DesktopWindow(controller, withTray: false, startAutomatically: false);
        Assert.Equal(900, window.Width); Assert.Equal(675, window.Height);
        var icon = Assert.IsAssignableFrom<System.Windows.Media.Imaging.BitmapSource>(window.Icon);
        Assert.Equal(1024, icon.PixelWidth); // taskbar source must not be a decoded 16px ICO frame
        Assert.False(controller.Active); Assert.Empty(controller.State.Mirrors);
        foreach (var font in new[] { Typography.Interface, Typography.Display, Typography.Editorial, Typography.Technical })
            Assert.Contains(font.GetTypefaces(), face => face.TryGetGlyphTypeface(out var glyph) && glyph.FontUri.Scheme == "pack");
        foreach (var page in Enum.GetValues<View>())
        {
            window.Navigate(page);
            window.Surface.Measure(new Size(900, 675)); window.Surface.Arrange(new Rect(0, 0, 900, 675)); window.Surface.UpdateLayout();
            Assert.True(double.IsFinite(window.Surface.ActualWidth));
            Assert.InRange(window.Surface.ActualHeight, 1, 675);
        }
        Assert.False(controller.Active);
    });

    [Fact]
    public Task RealProfileAndDpapiConnectionSurviveFolderLifecycleAndRestart() => Sta.Run(async () =>
    {
        var profile = Profile();
        var source = Path.Combine(Path.GetDirectoryName(profile.StateDirectory)!, "source"); Directory.CreateDirectory(source);
        var original = Path.Combine(source, "keep.txt"); await File.WriteAllTextAsync(original, "local original");
        var identity = await new ClientIdentityStore(profile.StateDirectory).GetOrCreateAsync();
        var connections = new WindowsConnectionStore(profile.StateDirectory);
        connections.Write(new(new("https://kernel.test"), new string('a', 43), new string('b', 43), "Assigned"));
        var protectedFile = Directory.GetFiles(profile.StateDirectory).Single(file => Path.GetFileName(file).Contains("connection", StringComparison.OrdinalIgnoreCase));
        var protectedBytes = await File.ReadAllBytesAsync(protectedFile);
        var preferences = new WindowsPreferencesStore(profile.StateDirectory);
        preferences.Write(new("light", false, false) { MinimumFreeDiskBytes = 123456, SmallBatchMappings = ["retained"] });
        await using (var controller = await DesktopSyncController.OpenAsync(profile))
        {
            Assert.Equal(identity, controller.ClientId); Assert.True(controller.State.Connected);
            Assert.False(controller.State.Enabled); Assert.Equal(Look.Light, controller.State.Theme);
            await controller.AddMappingAsync(source);
            var mirror = Assert.Single(controller.State.Mirrors);
            Assert.Null(mirror.ConfirmedAt); Assert.Equal(0, mirror.ConfirmedBytes);
            await controller.SetMappingEnabledAsync(mirror, false); Assert.False(mirror.Enabled);
            await controller.SetMappingEnabledAsync(mirror, true); Assert.True(mirror.Enabled);
            await controller.SaveExclusionsAsync(mirror, mirror.Excluded.ToArray(), mirror.Excluded.Append("cache").ToArray());
            Assert.Contains("cache", mirror.Excluded);
            controller.State.Automatic = false; controller.SaveViewPreferences();
            await controller.RemoveMappingAsync(mirror); Assert.Empty(controller.State.Mirrors);
        }
        await using var reopened = await DesktopSyncController.OpenAsync(profile);
        Assert.Equal(identity, reopened.ClientId); Assert.Empty(reopened.State.Mirrors);
        Assert.False(reopened.State.Automatic);
        Assert.Equal("local original", await File.ReadAllTextAsync(original));
        Assert.Equal(protectedBytes, await File.ReadAllBytesAsync(protectedFile));
        Assert.Equal(123456, preferences.Read().MinimumFreeDiskBytes);
        Assert.Equal(new[] { "retained" }, preferences.Read().SmallBatchMappings);
    });

    [Fact]
    public Task ControllerStopJoinsRealServiceAndRejectsStaleProgressOnRestart() => Sta.Run(async () =>
    {
        var ct = TestContext.Current.CancellationToken;
        var profile = Profile();
        var source = Path.Combine(Path.GetDirectoryName(profile.StateDirectory)!, "source"); Directory.CreateDirectory(source);
        await File.WriteAllTextAsync(Path.Combine(source, "keep.txt"), "original", ct);
        var id = await new ClientIdentityStore(profile.StateDirectory).GetOrCreateAsync();
        var store = new NeptuneStateStore(Path.Combine(profile.StateDirectory, "neptune.db")); await store.InitializeAsync(ct);
        await store.AddMappingAsync(new("source", id, source, true, DateTimeOffset.UtcNow), ct);
        new WindowsConnectionStore(profile.StateDirectory).Write(new(new("https://kernel.test"), new string('a', 43), new string('b', 43), "Assigned"));
        using var transport = new HeldTransport(); using var http = new HttpClient(transport);
        await using var controller = await DesktopSyncController.OpenAsync(profile, () => new(profile, http));
        var callbacks = new ConcurrentQueue<Action>(); controller.BindDispatcher(callbacks.Enqueue);
        var running = controller.StartAsync(false);
        await transport.Entered.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
        Assert.True(controller.Active);
        var activeTray = TrayPresentation.Read(controller);
        Assert.Equal("Stop synchronization", activeTray.SyncLabel);
        Assert.Equal(TrayTone.Working, activeTray.Tone);
        Assert.True(activeTray.CanSync);
        await controller.StopAsync().WaitAsync(TimeSpan.FromSeconds(15), ct); await running;
        foreach (var callback in callbacks.ToArray()) callback();
        Assert.False(controller.Active); Assert.Equal(Outcome.Stopped, controller.Status);
        var stoppedTray = TrayPresentation.Read(controller);
        Assert.Equal("Synchronization stopped", stoppedTray.Title);
        Assert.Equal(TrayTone.Warning, stoppedTray.Tone);
        Assert.Equal("Sync now", stoppedTray.SyncLabel);
        Assert.True(transport.Cancelled); Assert.Equal(0, transport.Mutations);
        Assert.Equal("original", await File.ReadAllTextAsync(Path.Combine(source, "keep.txt"), ct));
        controller.RecordFailure(new IOException("rejected " + new string('b', 43)));
        var failedTray = TrayPresentation.Read(controller);
        Assert.Equal(TrayTone.Error, failedTray.Tone);
        Assert.DoesNotContain(new string('b', 43), failedTray.Detail);
        await controller.SetEnabledAsync(false);
        var pausedTray = TrayPresentation.Read(controller);
        Assert.Equal("Synchronization paused", pausedTray.Title);
        Assert.False(pausedTray.CanSync);
    });

    private sealed class HeldTransport : HttpMessageHandler
    {
        internal readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal bool Cancelled;
        internal int Mutations;
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            if (request.Method != HttpMethod.Get) Mutations++;
            Entered.TrySetResult();
            try { await Task.Delay(Timeout.InfiniteTimeSpan, ct); return new(HttpStatusCode.OK); }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { Cancelled = true; throw; }
        }
    }

    [Fact]
    public Task DamagedPreferencesRefuseAutomaticStartupWithoutResettingTheOriginal() => Sta.Run(async () =>
    {
        var profile = Profile(); Directory.CreateDirectory(profile.StateDirectory);
        var file = Path.Combine(profile.StateDirectory, "preferences.json");
        const string invalid = "{\"Theme\":\"future-policy\",\"SynchronizationEnabled\":false}";
        await File.WriteAllTextAsync(file, invalid);
        await Assert.ThrowsAsync<InvalidDataException>(() => DesktopSyncController.OpenAsync(profile));
        Assert.Equal(invalid, await File.ReadAllTextAsync(file));
    });

    [Fact]
    public Task ProtectedSettingIsOffByDefaultAndActualCheckboxPersistsWithoutChangingReserve() => Sta.Run(async () =>
    {
        var profile = Profile();
        var preferences = new WindowsPreferencesStore(profile.StateDirectory);
        preferences.Write(WindowsPreferences.Default with { MinimumFreeDiskBytes = 123456 });
        await using (var controller = await DesktopSyncController.OpenAsync(profile))
        {
            Assert.False(controller.State.ProtectedSynchronizationEnabled);
            using var window = new DesktopWindow(controller, withTray: false, startAutomatically: false);
            await ToggleProtectedAsync(window, controller, true);
            Assert.True(preferences.ReadForUpdate().ProtectedSynchronizationEnabled);
            Assert.Equal(123456, preferences.Read().MinimumFreeDiskBytes);
            await ToggleProtectedAsync(window, controller, false);
            Assert.False(preferences.ReadForUpdate().ProtectedSynchronizationEnabled);
            Assert.False(controller.ProtectedModePaused);
        }
        await using var reopened = await DesktopSyncController.OpenAsync(profile);
        Assert.False(reopened.State.ProtectedSynchronizationEnabled);
        Assert.Equal(123456, reopened.State.ProtectedMinimumFreeDiskBytes);
    });

    [Fact]
    public Task DisablingProtectedSettingJoinsWorkKeepsEnrollmentAndDoesNotRestartAnOrdinaryWriter() => Sta.Run(async () =>
    {
        var ct = TestContext.Current.CancellationToken; var profile = Profile();
        var source = Path.Combine(Path.GetDirectoryName(profile.StateDirectory)!, "source"); Directory.CreateDirectory(source);
        await File.WriteAllTextAsync(Path.Combine(source, "keep.txt"), "original", ct);
        var guarded = Path.Combine(profile.StateDirectory, "guarded-sync"); Directory.CreateDirectory(guarded);
        var marker = Path.Combine(guarded, new string('a', 64) + ".json");
        const string evidence = "retained protected evidence"; await File.WriteAllTextAsync(marker, evidence, ct);
        var identity = await new ClientIdentityStore(profile.StateDirectory).GetOrCreateAsync();
        var store = new NeptuneStateStore(Path.Combine(profile.StateDirectory, "neptune.db")); await store.InitializeAsync(ct);
        await store.AddMappingAsync(new("source", identity, source, true, DateTimeOffset.UtcNow), ct);
        new WindowsConnectionStore(profile.StateDirectory).Write(new(new("https://kernel.test"), new string('a', 43), new string('b', 43), "Assigned"));
        using var transport = new HeldTransport(); using var http = new HttpClient(transport);
        await using var controller = await DesktopSyncController.OpenAsync(profile, () => new(profile, http));
        Assert.True(controller.State.ProtectedSynchronizationEnabled); // existing enrollment migration
        var running = controller.StartAsync(false); await transport.Entered.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
        await controller.SetProtectedSynchronizationAsync(false).WaitAsync(TimeSpan.FromSeconds(15), ct); await running;
        Assert.True(transport.Cancelled); Assert.False(controller.Active); Assert.True(controller.ProtectedModePaused);
        Assert.False(new WindowsPreferencesStore(profile.StateDirectory).ReadForUpdate().ProtectedSynchronizationEnabled);
        Assert.Equal(evidence, await File.ReadAllTextAsync(marker, ct));
        Assert.Equal("original", await File.ReadAllTextAsync(Path.Combine(source, "keep.txt"), ct));
        var tray = TrayPresentation.Read(controller); Assert.False(tray.CanSync); Assert.Contains("Protected", tray.Title);
        await controller.StartAsync(true); Assert.False(controller.Active); Assert.Contains("Protected mode", controller.Notice);
        Assert.Equal(0, transport.Mutations);
    });

    private static async Task ToggleProtectedAsync(DesktopWindow window, DesktopSyncController controller, bool desired)
    {
        window.Navigate(View.Settings);
        window.Surface.Measure(new Size(900, 675)); window.Surface.Arrange(new Rect(0, 0, 900, 675)); window.Surface.UpdateLayout();
        var control = FindProtected(window.Surface) ?? throw new InvalidOperationException("Protected setting control missing");
        Assert.Equal(controller.State.ProtectedSynchronizationEnabled, control.IsChecked);
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void Changed(bool _) { if (!controller.State.Configuring && controller.State.ProtectedSynchronizationEnabled == desired) done.TrySetResult(); }
        controller.Changed += Changed;
        try
        {
            control.IsChecked = desired;
            control.RaiseEvent(new RoutedEventArgs(System.Windows.Controls.Primitives.ButtonBase.ClickEvent));
            await done.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        }
        finally { controller.Changed -= Changed; }
    }

    private static System.Windows.Controls.CheckBox? FindProtected(DependencyObject node)
    {
        if (node is System.Windows.Controls.CheckBox check && System.Windows.Automation.AutomationProperties.GetAutomationId(check) == "ProtectedSynchronization") return check;
        foreach (var child in LogicalTreeHelper.GetChildren(node).OfType<DependencyObject>())
            if (FindProtected(child) is { } found) return found;
        return null;
    }

    [Fact]
    public Task ExternallyDamagedViewSettingsDoNotPreventSafeStopAndDispose() => Sta.Run(async () =>
    {
        var profile = Profile();
        await using var controller = await DesktopSyncController.OpenAsync(profile);
        using var window = new DesktopWindow(controller, withTray: false, startAutomatically: false);
        var file = Path.Combine(profile.StateDirectory, "desktop-view.json");
        const string invalid = "{damaged externally";
        await File.WriteAllTextAsync(file, invalid);
        Assert.False(window.Persist());
        Assert.Equal(Outcome.Failed, controller.Status);
        await controller.StopAsync();
        Assert.False(controller.Active);
        Assert.Equal(invalid, await File.ReadAllTextAsync(file));
    });

    [Fact]
    public Task InvalidViewStateIsRetainedAndNeverReplacedWithDemoState() => Sta.Run(async () =>
    {
        var profile = Profile(); Directory.CreateDirectory(profile.StateDirectory);
        var file = Path.Combine(profile.StateDirectory, "desktop-view.json");
        const string invalid = "{\"Schema\":\"unknown-future-version\"}";
        await File.WriteAllTextAsync(file, invalid);
        await Assert.ThrowsAsync<InvalidDataException>(() => DesktopSyncController.OpenAsync(profile));
        Assert.Equal(invalid, await File.ReadAllTextAsync(file));
    });

    private static WindowsProfileContext Profile() => new("desktop-test-" + Guid.NewGuid().ToString("N"),
        Path.Combine(Path.GetTempPath(), "neptune-desktop-tests-" + Guid.NewGuid().ToString("N"), "profile"), false);

    private static class Sta
    {
        private static readonly Task<Dispatcher> Ready = Start();
        private static Task<Dispatcher> Start()
        {
            var ready = new TaskCompletionSource<Dispatcher>(TaskCreationOptions.RunContinuationsAsynchronously);
            var thread = new Thread(() =>
            {
                try
                {
                    var app = new Neptune.Windows.App { ShutdownMode = ShutdownMode.OnExplicitShutdown };
                    SynchronizationContext.SetSynchronizationContext(new DispatcherSynchronizationContext(app.Dispatcher));
                    ready.SetResult(app.Dispatcher); Dispatcher.Run();
                }
                catch (Exception error) { ready.TrySetException(error); }
            }) { IsBackground = true, Name = "Neptune in-memory WPF tests" };
            thread.SetApartmentState(ApartmentState.STA); thread.Start(); return ready.Task;
        }
        internal static async Task Run(Func<Task> work) => await (await Ready).InvokeAsync(work).Task.Unwrap();
    }
}
