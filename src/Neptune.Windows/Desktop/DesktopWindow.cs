using ButtonBase = System.Windows.Controls.Primitives.ButtonBase;
using Clipboard = System.Windows.Clipboard;
using Button = System.Windows.Controls.Button;
using CheckBox = System.Windows.Controls.CheckBox;
using Control = System.Windows.Controls.Control;
using Label = System.Windows.Controls.Label;
using ListBox = System.Windows.Controls.ListBox;
using Panel = System.Windows.Controls.Panel;
using TextBox = System.Windows.Controls.TextBox;
using RichTextBox = System.Windows.Controls.RichTextBox;
using ProgressBar = System.Windows.Controls.ProgressBar;
using HorizontalAlignment = System.Windows.HorizontalAlignment;
using Orientation = System.Windows.Controls.Orientation;
using FontFamily = System.Windows.Media.FontFamily;
using Path = System.Windows.Shapes.Path;
using Point = System.Windows.Point;
using Size = System.Windows.Size;
using Image = System.Windows.Controls.Image;
using Brushes = System.Windows.Media.Brushes;
using Binding = System.Windows.Data.Binding;
using KeyEventArgs = System.Windows.Input.KeyEventArgs;
using MouseEventArgs = System.Windows.Input.MouseEventArgs;
using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Documents;
using System.Windows.Input;
using System.Windows.Interop;
using System.Windows.Media;
using System.Windows.Shapes;
using System.Windows.Threading;
using Forms = System.Windows.Forms;

namespace Neptune.Windows.Desktop;

internal enum View { Overview, Mirrors, Activity, Settings }

internal sealed partial class DesktopWindow : Window, IDisposable
{
    internal const double ContentInset = 26;
    private const double CardGap = 2;
    private readonly DesktopState state;
    private readonly DesktopSyncController engine;
    private readonly Action<DesktopState> save;
    private readonly Action<string> copyText;
    private readonly DispatcherTimer timer;
    private readonly Forms.NotifyIcon? tray;
    private TrayPanel? trayPanel;
    private readonly DockPanel navigation = new();
    private readonly Dictionary<View, Button> tabs = [];
    private readonly ScrollViewer viewport = VerticalViewport();
    private readonly StackPanel footerContent = new();
    private readonly TextBlock sectionTitle = Text("", 12, "Muted", mono: true);
    private readonly Border footerBand;
    private View view;
    private View? chromeView;
    private DateTimeOffset nextAutomatic;
    private string? notice;
    private string? folderPathDraft;
    private bool exit;
    private bool trayHint;
    private bool large;
    private Rect previousWindow;
    private bool updateChecking;
    private bool updateAvailable;
    private Button? syncAction;
    private Path? syncGlyph;
    private Path? enableGlyph;
    private ToggleButton? enableAction;
    private bool refreshingToggle;
    private TextBlock? overviewStatus;
    private TextBlock? footerTitle, footerDetail;
    private ProgressBar? footerTrack;
    private bool closeReady, closing;
    private WindowsRelease? availableRelease;
    private readonly WindowsUpdateService updates;
    private System.Drawing.Icon? ownedTrayIcon;
    public DockPanel Surface { get; } = new();

    public DesktopWindow(DesktopSyncController engine, bool withTray = true, Action<string>? copyText = null, bool startAutomatically = true)
    {
        this.state = engine.State;
        this.save = _ => engine.SaveViewPreferences();
        this.copyText = copyText ?? Clipboard.SetText;
        this.engine = engine;
        updates = new(engine.Profile);
        engine.BindDispatcher(action => Dispatcher.BeginInvoke(action));
        Palette.Install(Application.Current.Resources);
        Title = "Neptune · " + engine.Profile.ProfileId;
        Icon = new System.Windows.Media.Imaging.BitmapImage(new Uri("pack://application:,,,/Neptune.Windows;component/neptune.png"));
        Width = 900;
        Height = 675;
        WindowStyle = WindowStyle.None;
        ResizeMode = ResizeMode.NoResize;
        WindowStartupLocation = WindowStartupLocation.CenterScreen;
        FontFamily = Typography.Interface;
        FontSize = 14;
        UseLayoutRounding = true;
        SetResourceReference(BackgroundProperty, "Canvas");
        SetResourceReference(ForegroundProperty, "Ink");
        Paint(Surface, Panel.BackgroundProperty, "Paper");
        Content = Surface;

        Dock(Surface, BuildChrome(), System.Windows.Controls.Dock.Top);
        Dock(Surface, navigation, System.Windows.Controls.Dock.Bottom);
        BuildCardDock();
        footerBand = Frame(footerContent, null, null, new Thickness(0), new Thickness(ContentInset, 8, ContentInset, 8));
        Dock(Surface, footerBand, System.Windows.Controls.Dock.Bottom);
        Surface.Children.Add(viewport);
        ApplyTheme();
        SizeToWorkArea();

        timer = new DispatcherTimer { Interval = TimeSpan.FromMilliseconds(180) };
        timer.Tick += OnTick;
        ResetSchedule();

        if (withTray)
        {
            tray = new Forms.NotifyIcon
            {
                Text = ("Neptune · " + engine.Profile.ProfileId)[..Math.Min(63, ("Neptune · " + engine.Profile.ProfileId).Length)],
                Icon = ownedTrayIcon = LoadTrayIcon(),
                Visible = true
            };
            tray.MouseUp += (_, args) =>
            {
                if (args.Button is Forms.MouseButtons.Left or Forms.MouseButtons.Right)
                    Dispatcher.BeginInvoke(ShowTrayPanel);
            };
            tray.DoubleClick += (_, _) => Dispatcher.BeginInvoke(Restore);
        }

        SourceInitialized += (_, _) => SquareWindow(this);
        Closing += OnClosing;
        engine.Changed += ControllerChanged;
        Loaded += (_, _) =>
        {
            timer.Start();
            if (startAutomatically) _ = CommandAsync(() => engine.StartAsync(false));
            if (engine.Profile.StartMinimized && tray is not null) MinimizeToTray();
        };
        Navigate(View.Overview);
    }

    private static System.Drawing.Icon LoadTrayIcon()
    {
        using var stream = Application.GetResourceStream(new Uri("pack://application:,,,/Neptune.Windows;component/neptune.ico"))!.Stream;
        using var icon = new System.Drawing.Icon(stream, Forms.SystemInformation.SmallIconSize);
        return (System.Drawing.Icon)icon.Clone();
    }
    private void ControllerChanged(bool rebuild)
    {
        notice = engine.Notice;
        if (rebuild) { ApplyTheme(); Render(); } else RefreshFooter();
        RefreshTray();
    }
    private async Task CommandAsync(Func<Task> action)
    {
        try { await action(); }
        catch (Exception error) { engine.RecordFailure(error); }
    }

    private void SizeToWorkArea()
    {
        var area = SystemParameters.WorkArea;
        Width = Math.Max(1, Math.Min(900, Math.Min(area.Width, area.Height * 4 / 3)));
        Height = Width * 3 / 4;
    }

    private static ScrollViewer VerticalViewport(UIElement? content = null) => new()
    {
        Content = content,
        Background = Brushes.Transparent,
        HorizontalScrollBarVisibility = ScrollBarVisibility.Disabled,
        VerticalScrollBarVisibility = ScrollBarVisibility.Hidden,
        HorizontalContentAlignment = HorizontalAlignment.Stretch,
        PanningMode = PanningMode.VerticalOnly,
        Focusable = true
    };

    public void Navigate(View next)
    {
        view = next;
        Render();
        viewport.ScrollToTop();
    }

    private void Render()
    {
        UpdateSectionTitle();
        navigation.Visibility = view == View.Overview ? Visibility.Visible : Visibility.Collapsed;
        foreach (var (page, tab) in tabs)
        {
            bool selected = page == view;
            tab.SetResourceReference(BackgroundProperty, selected ? "Accent" : "NavPaper");
            tab.SetResourceReference(ForegroundProperty, selected ? "OnAccent" : "NavInk");
            AutomationProperties.SetItemStatus(tab, selected ? "Selected" : "");
        }
        overviewStatus = null;
        var scroll = viewport.VerticalOffset;
        viewport.Content = view switch
        {
            View.Mirrors => MirrorsPage(),
            View.Activity => ActivityPage(),
            View.Settings => SettingsPage(),
            _ => OverviewPage()
        };
        viewport.ScrollToVerticalOffset(scroll);
        RefreshFooter();
    }

    private void UpdateSectionTitle()
    {
        if (chromeView == view) return;
        chromeView = view;
        if (view == View.Overview)
        {
            sectionTitle.Text = "NEPTUNE / OVERVIEW";
            return;
        }

        sectionTitle.Inlines.Clear();
        var home = new Hyperlink(new Run("NEPTUNE"));
        home.SetResourceReference(TextElement.ForegroundProperty, "Ink");
        AutomationProperties.SetName(home, "Back to Overview");
        home.Click += (_, _) => Navigate(View.Overview);
        sectionTitle.Inlines.Add(home);
        sectionTitle.Inlines.Add(new Run(" / " + (view == View.Mirrors ? "FOLDERS" : view.ToString().ToUpperInvariant())));
    }

    private void BuildCardDock()
    {
        Button[] pages = [
            Nav("Overview", View.Overview), Nav("Folders", View.Mirrors),
            Nav("Activity", View.Activity), Nav("Settings", View.Settings)
        ];
        var dock = new Grid();
        dock.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(144 * 2 + CardGap, GridUnitType.Star) });
        dock.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(12) });
        dock.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(96 * pages.Length + CardGap * (pages.Length - 1), GridUnitType.Star) });
        var left = FitCards(SyncCards(), HorizontalAlignment.Left);
        var right = FitCards(pages, HorizontalAlignment.Right);
        Grid.SetColumn(right, 2);
        dock.Children.Add(left);
        dock.Children.Add(right);
        navigation.Children.Add(Frame(dock, null, null, new Thickness(0),
            new Thickness(ContentInset, 7, ContentInset, ContentInset)));
    }

    private static Viewbox FitCards(ButtonBase[] cards, HorizontalAlignment alignment)
    {
        return new Viewbox
        {
            Child = new CardRail(cards, CardGap), Stretch = Stretch.Uniform, StretchDirection = StretchDirection.DownOnly,
            HorizontalAlignment = alignment, VerticalAlignment = VerticalAlignment.Bottom
        };
    }

    private ButtonBase[] SyncCards()
    {
        enableGlyph = ActionGlyph(state.Enabled ? EnableSyncGlyph : DisableSyncGlyph);
        var enable = new ToggleButton
        {
            Content = "Enable sync", IsChecked = state.Enabled,
            Tag = enableGlyph
        };
        enableAction = enable;
        enable.SetResourceReference(StyleProperty, "EnableSyncCard");
        enable.Checked += (_, _) => GlobalEnabled(true);
        enable.Unchecked += (_, _) => GlobalEnabled(false);
        syncAction = Button("Sync now", ToggleRun, "StartSyncCard");
        syncGlyph = ActionGlyph(RunSyncGlyph);
        syncAction.Tag = syncGlyph;
        return [enable, syncAction];
    }

    private Button Nav(string label, View page)
    {
        var tab = Button(label, () => Navigate(page), "NavButton");
        tab.Tag = NavigationIcon(page);
        AutomationProperties.SetName(tab, label);
        tabs.Add(page, tab);
        return tab;
    }

    private Border BuildChrome()
    {
        var bar = new DockPanel { LastChildFill = true, Background = Brushes.Transparent };
        // Align the close glyph while keeping the wider window-control hit area.
        var controls = new StackPanel
        {
            Orientation = Orientation.Horizontal,
            Margin = new Thickness(0, 0, ContentInset - 16, 0)
        };
        controls.Children.Add(WindowButton("M 2,6.5 H 10", "Minimize",
            () => WindowState = WindowState.Minimized));
        controls.Children.Add(CloseButton(Close));
        Dock(bar, controls, System.Windows.Controls.Dock.Right);
        sectionTitle.Margin = new Thickness(ContentInset, 8, 0, 8);
        bar.Children.Add(sectionTitle);
        bar.MouseLeftButtonDown += (_, args) =>
        {
            if (args.Handled || args.ButtonState != MouseButtonState.Pressed) return;
            if (args.ClickCount == 2) ToggleLarge(); else DragMove();
        };
        return Frame(bar, null, null, new Thickness(0), new Thickness(0));
    }

    private static Button CloseButton(Action close) => WindowButton("M 3,3.5 L 9,9.5 M 9,3.5 L 3,9.5", "Close", close);

    private static Button WindowButton(string geometry, string label, Action action)
    {
        var icon = new Path
        {
            Data = Geometry.Parse(geometry),
            Width = 12,
            Height = 12,
            StrokeThickness = 1
        };
        Paint(icon, Shape.StrokeProperty, "Ink");
        var control = Button(label, action, "ChromeButton");
        control.Content = icon;
        AutomationProperties.SetName(control, label);
        return control;
    }

    private void ToggleLarge()
    {
        if (large)
        {
            Left = previousWindow.Left;
            Top = previousWindow.Top;
            Width = previousWindow.Width;
            Height = Width * 3 / 4;
        }
        else
        {
            previousWindow = new Rect(Left, Top, Width, Height);
            var area = SystemParameters.WorkArea;
            Width = Math.Min(area.Width, area.Height * 4 / 3);
            Height = Width * 3 / 4;
            Left = area.Left + (area.Width - Width) / 2;
            Top = area.Top + (area.Height - Height) / 2;
        }
        large = !large;
    }

    [DllImport("dwmapi.dll")]
    private static extern int DwmSetWindowAttribute(IntPtr window, int attribute, ref int value, int size);

    internal static void SquareWindow(Window window)
    {
        var handle = new WindowInteropHelper(window).Handle;
        int doNotRound = 1;
        int noBorderColor = unchecked((int)0xFFFFFFFE);
        _ = DwmSetWindowAttribute(handle, 33, ref doNotRound, sizeof(int));
        _ = DwmSetWindowAttribute(handle, 34, ref noBorderColor, sizeof(int));
    }

    public void Restore()
    {
        trayPanel?.Hide();
        Show();
        WindowState = WindowState.Normal;
        Activate();
    }

    internal void ShowTrayPanel()
    {
        trayPanel ??= new TrayPanel(this, engine, Restore, ToggleRun,
            () => { Restore(); Navigate(View.Settings); _ = CheckUpdates(); }, Exit);
        trayPanel.ToggleAtCursor();
    }

    private void RefreshTray()
    {
        trayPanel?.Refresh();
        if (tray is null) return;
        var label = $"Neptune · {engine.Profile.ProfileId} · {TrayPresentation.Read(engine).Title}";
        label = label[..Math.Min(63, label.Length)];
        if (tray.Text != label) tray.Text = label;
    }

    private void MinimizeToTray()
    {
        if (tray is null) return;
        Hide();
        if (trayHint) return;
        trayHint = true;
        tray.ShowBalloonTip(2200, "Neptune is running in the background", "Open the app from the notification area.", Forms.ToolTipIcon.Info);
    }

    private async void OnClosing(object? sender, CancelEventArgs e)
    {
        if (closeReady) return;
        if (!exit && state.StayInTray && tray is not null)
        {
            e.Cancel = true;
            MinimizeToTray();
            return;
        }
        e.Cancel = true;
        if (closing) return;
        closing = true; IsEnabled = false;
        try
        {
            await engine.StopAsync(); await engine.DisposeAsync();
            closeReady = true; Dispose(); Close();
        }
        catch (Exception error) { closing = false; IsEnabled = true; engine.RecordFailure(error); }
    }

    private void Exit()
    {
        exit = true;
        Close();
    }

    public void Dispose()
    {
        timer.Stop();
        engine.Changed -= ControllerChanged;
        if (tray is not null) { tray.Visible = false; tray.Dispose(); }
        trayPanel?.Dispose(); trayPanel = null;
        ownedTrayIcon?.Dispose(); ownedTrayIcon = null;
    }

    internal bool Persist()
    {
        try
        {
            save(state);
            return true;
        }
        catch (Exception e) when (e is System.IO.IOException or UnauthorizedAccessException or System.IO.InvalidDataException or System.Text.Json.JsonException)
        {
            notice = "Could not save settings; the original file was retained.";
            engine.RecordFailure(e);
            return false;
        }
    }

    private void ApplyTheme() => Palette.Apply(Application.Current.Resources, state.Theme, state.LinkedPalette, state.AccentColor);
    private void ResetSchedule() => nextAutomatic = DateTimeOffset.Now.AddMinutes(state.IntervalMinutes);
    private bool AutoArmed => state.Automatic && state.Enabled && state.Connected && state.Mirrors.Any(m => m.Enabled);

    private void OnTick(object? sender, EventArgs e)
    {
        var now = DateTimeOffset.Now;
        RefreshTray();
        if (engine.Active) { ResetSchedule(); RefreshFooter(); }
        else if (AutoArmed && now >= nextAutomatic &&
            !Application.Current.Windows.OfType<Window>().Any(window => window.Owner is not null && window.IsVisible))
        {
            ResetSchedule(); engine.Resume(); _ = CommandAsync(() => engine.StartAsync(false));
        }
    }

    private void ToggleRun()
    {
        if (!engine.Active) { StartRun(); return; }
        _ = CommandAsync(engine.StopAsync);
        ResetSchedule();
    }

    private void StartRun()
    {
        engine.Resume(); _ = CommandAsync(() => engine.StartAsync(true));
        ResetSchedule();
    }

    private void GlobalEnabled(bool enabled)
    {
        if (refreshingToggle || enabled == state.Enabled || state.Configuring) return;
        _ = CommandAsync(() => engine.SetEnabledAsync(enabled));
    }

    private void RefreshFooter()
    {
        if (engine.Active)
        {
            var display = engine.Display;
            if (footerTrack is null)
            {
                footerContent.Children.Clear();
                footerContent.Children.Add(footerTitle = Text("", 14, "Ink", true));
                footerContent.Children.Add(footerDetail = Text("", 12, "Muted", mono: true));
                footerContent.Children.Add(footerTrack = new ProgressBar { Height = 4, Margin = new Thickness(0, 7, 0, 0), BorderThickness = new Thickness(0), Minimum = 0, Maximum = 100 });
            }
            footerTitle!.Text = engine.Headline;
            footerDetail!.Text = string.Join("   ·   ", new[] { display.Detail, display.Elapsed, display.Eta }.Where(value => value.Length > 0));
            var track = footerTrack;
            track.IsIndeterminate = display.Indeterminate; track.Value = display.Percent ?? 0;
            Paint(track, Control.ForegroundProperty, engine.Status == Outcome.Waiting ? "Warning" : "Info");
            Paint(track, Control.BackgroundProperty, "Hover");
            AutomationProperties.SetName(track, "Synchronization progress");
            AutomationProperties.SetHelpText(track, display.Title + ". " + display.Detail + ". " + display.Eta);
        }
        else
        {
            footerContent.Children.Clear(); footerTrack = null; footerTitle = footerDetail = null;
            if (notice is not null || engine.Status == Outcome.Failed)
                footerContent.Children.Add(Text(notice ?? engine.Headline, 12, engine.Status == Outcome.Failed ? "Danger" : "Muted", mono: true));
        }
        footerBand.Visibility = footerContent.Children.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
        if (overviewStatus is not null) overviewStatus.Text = OverviewHeadline();
        if (enableAction is not null)
        {
            refreshingToggle = true;
            try { enableAction.IsChecked = state.Enabled; enableAction.IsEnabled = !state.Configuring; }
            finally { refreshingToggle = false; }
            if (enableGlyph is not null) enableGlyph.Data = state.Enabled ? EnableSyncGlyph : DisableSyncGlyph;
        }
        if (syncAction is not null && syncGlyph is not null)
        {
            syncAction.IsEnabled = !state.Configuring && !engine.Stopping && (engine.Active || CanSync);
            syncAction.Content = engine.Active ? "Stop" : "Sync now";
            syncGlyph.Data = engine.Active ? StopSyncGlyph : RunSyncGlyph;
        }
    }

    private bool CanSync => state.Enabled && state.Connected && !engine.ProtectedModePaused && state.Mirrors.Any(m => m.Enabled);

    private string OverviewHeadline() => engine.ProtectedModePaused || engine.Status != Outcome.Ready ? engine.Headline :
        !state.Connected ? "Connection not configured" : !state.Enabled ? "Sync disabled" :
        state.Mirrors.Any(m => m.Enabled && m.ConfirmedAt is null) ? "Folders ready to check" : "Ready to sync";

    private async Task CheckUpdates()
    {
        if (updateChecking) return;
        if (engine.Connection is null) { Connection(); if (engine.Connection is null) return; }
        updateChecking = true; updateAvailable = false; notice = "Checking for updates…"; Render();
        try
        {
            availableRelease = await updates.CheckAsync(engine.Connection);
            updateAvailable = availableRelease is not null;
            notice = availableRelease is { } release ? "Version " + release.VersionText + " is available." : "You’re up to date.";
            state.AddLog("Checked for updates", notice); Persist();
        }
        catch (Exception error) { engine.RecordFailure(error); }
        finally { updateChecking = false; Render(); }
    }

    private void ApplyUpdate() => _ = CommandAsync(ApplyUpdateAsync);
    private async Task ApplyUpdateAsync()
    {
        if (availableRelease is not { } release || updateChecking) return;
        if (WindowsUpdateService.HasOtherInstances()) throw new InvalidOperationException("Close other Neptune profiles before installing the update.");
        var prompt = MakeDialog("Install update", "Install Neptune " + release.VersionText + "? A profile backup is created first.", appChrome: true);
        Confirm(prompt, "Install", () => true);
        if (prompt.Window.ShowDialog() != true) return;
        updateChecking = true;
        try
        {
            notice = "Downloading update…"; Render();
            var staging = await updates.DownloadAsync(release, new Progress<int>(value => { notice = "Downloading update · " + value + "%"; RefreshFooter(); }));
            IsEnabled = false; await engine.StopAsync();
            await WindowsProfileCommands.BackupAsync(engine.Profile, System.IO.Path.Combine(System.IO.Path.GetDirectoryName(engine.Profile.StateDirectory)!,
                ".update-backups", engine.Profile.ProfileId + "-" + Guid.NewGuid().ToString("N")));
            updates.BeginApply(staging); exit = true; Close();
        }
        catch { engine.Resume(); IsEnabled = true; throw; }
        finally { updateChecking = false; }
    }
}
