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
using System.Globalization;
using System.Linq;
using System.Runtime.InteropServices;
using System.Windows;
using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Documents;
using System.Windows.Input;
using System.Windows.Media;

namespace Neptune.Windows.Desktop;

internal sealed partial class DesktopWindow
{
    private static readonly CultureInfo English = CultureInfo.GetCultureInfo("en-GB");
    private static readonly Thickness PageInset = new(ContentInset, 16, ContentInset, 8);

    private UIElement OverviewPage()
    {
        var dashboard = new Grid { Margin = PageInset };
        dashboard.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(2.08, GridUnitType.Star) });
        dashboard.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(28) });
        dashboard.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(1, GridUnitType.Star) });

        var left = Stack();
        left.Children.Add(Display("SYNCHRONIZATION", 60));
        Add(left, SolarSystemArtwork(), 12, 9);
        dashboard.Children.Add(left);

        var summary = Stack();
        var version = Display(DesktopVersion.Label, 66, "Accent");
        // Align the visible cap height with the fitted display title on the left.
        version.RenderTransform = new TranslateTransform(0, -4);
        summary.Children.Add(version);
        var enabled = state.Mirrors.Count(mirror => mirror.Enabled);
        Add(summary, MeasureRow("Enabled", $"{enabled} / {state.Mirrors.Count}"), 8);
        summary.Children.Add(MeasureRow("Verified files", $"{state.Mirrors.Sum(m => m.ConfirmedFiles)} files"));
        summary.Children.Add(MeasureRow("Total size", Amount(state.Mirrors.Sum(m => m.ConfirmedBytes))));

        var status = new DockPanel();
        var mark = new Border { Width = 8, Height = 8, Margin = new Thickness(0, 0, 9, 0), VerticalAlignment = VerticalAlignment.Center };
        Paint(mark, Border.BackgroundProperty, engine.Active ? "Info" : engine.Status == Outcome.Failed ? "Danger" :
            state.Enabled && state.Connected ? "Success" : "Warning");
        Dock(status, mark, System.Windows.Controls.Dock.Left);
        overviewStatus = Text(OverviewHeadline(), 15, "Ink", true);
        status.Children.Add(overviewStatus);
        Add(summary, status, 18);
        Add(summary, Text(state.LastRun is { } last ? "Last run " + Moment(last) : "No sync runs yet", 12, "Muted", mono: true), 5);
        Grid.SetColumn(summary, 2);
        dashboard.Children.Add(summary);
        return dashboard;

        static Border MeasureRow(string key, string value) =>
            Frame(Split(Text(key, 13), Text(value, 12, "Muted", mono: true)),
                null, "Line", new Thickness(0, 1, 0, 0), new Thickness(0, 5, 0, 5));
    }

    private UIElement MirrorsPage()
    {
        var page = Page("Folders");
        Add(page, AddFolderControl(), 12);

        if (state.Mirrors.Count == 0)
            Add(page, Text("Add a folder to start syncing.", 14, "Muted"), 16);
        foreach (var mirror in state.Mirrors)
        {
            var group = new DockPanel();
            Dock(group, FolderSyncCard(mirror), System.Windows.Controls.Dock.Right);
            var details = Stack();
            details.Children.Add(Text(mirror.Path, 15, "Ink", true, mono: true));
            var confirmed = mirror.ConfirmedAt is { } checkedAt
                ? $"{mirror.ConfirmedFiles} files · {Amount(mirror.ConfirmedBytes)} · checked {Moment(checkedAt)}"
                : "Not checked yet";
            Add(details, Text($"{confirmed}   /   Exclusions {mirror.Excluded.Count}", 12, "Muted", mono: true), 6);
            var exclusions = Button("Exclusions", () => EditExclusions(mirror));
            var remove = Button("Remove", () => RemoveMirror(mirror), "DangerButton");
            var review = Button("Review", () => ReviewMapping(mirror));
            exclusions.IsEnabled = remove.IsEnabled = review.IsEnabled = !mirror.Configuring && !state.Configuring;
            var actions = Actions([exclusions, review, remove]);
            actions.Margin = new Thickness(0, 9, 0, 0);
            Dock(group, actions, System.Windows.Controls.Dock.Bottom);
            group.Children.Add(details);
            Add(page, Frame(group, "Surface", "Line", new Thickness(1), new Thickness(14)), 10);
        }
        return page;
    }

    private ToggleButton FolderSyncCard(Mirror mirror)
    {
        var icon = ActionGlyph(mirror.Enabled ? FolderEnabledGlyph : FolderPausedGlyph);
        var toggle = new ToggleButton
        {
            Content = "Sync this folder", Tag = icon, IsChecked = mirror.Enabled, IsEnabled = !mirror.Configuring && !state.Configuring,
            Width = 116, Height = 116, FontSize = 13, Margin = new Thickness(12, 0, 0, 0),
            VerticalAlignment = VerticalAlignment.Bottom
        };
        toggle.SetResourceReference(StyleProperty, "EnableSyncCard");
        AutomationProperties.SetHelpText(toggle, mirror.Path);
        toggle.Checked += (_, _) => Update(true);
        toggle.Unchecked += (_, _) => Update(false);
        return toggle;

        void Update(bool enabled)
        {
            if (enabled == mirror.Enabled || mirror.Configuring) return;
            _ = CommandAsync(() => engine.SetMappingEnabledAsync(mirror, enabled));
        }
    }

    private FrameworkElement AddFolderControl()
    {
        var control = Stack();
        var form = Stack();
        var path = Field(form, "Folder path", folderPathDraft ?? "");
        path.FontFamily = Typography.Technical;
        path.MaxLength = 0;
        path.TextChanged += (_, _) => folderPathDraft = path.Text;
        var error = Text("", 13, "Danger");
        error.Visibility = Visibility.Collapsed;
        Add(form, error, 6);
        var editor = Frame(form, "Surface", "Line", new Thickness(1), new Thickness(14));
        var action = Stack();

        var open = Button("Add folder", () =>
        {
            folderPathDraft = "";
            ShowForm(true);
            path.Focus();
        }, "PrimaryButton");
        var submit = new Button { Content = "Add folder" };
        submit.SetResourceReference(StyleProperty, "PrimaryButton");
        submit.Click += (_, _) => TryAdd();
        var cancel = Button("Cancel", Cancel);
        Add(form, Actions([submit, cancel]), 8);
        open.HorizontalAlignment = HorizontalAlignment.Left;
        open.Margin = new Thickness(0, 0, 0, 4);
        action.Children.Add(open);
        control.Children.Add(action);
        control.Children.Add(editor);
        open.IsEnabled = !state.Configuring;
        path.IsEnabled = submit.IsEnabled = !state.Configuring;
        editor.PreviewKeyDown += (_, args) =>
        {
            if (args.Key == Key.Enter && path.IsKeyboardFocusWithin) TryAdd();
            else if (args.Key == Key.Escape) Cancel();
            else return;
            args.Handled = true;
        };
        ShowForm(folderPathDraft is not null);
        return control;

        void ShowForm(bool show)
        {
            editor.Visibility = show ? Visibility.Visible : Visibility.Collapsed;
            action.Visibility = show ? Visibility.Collapsed : Visibility.Visible;
        }

        void Cancel()
        {
            path.Clear();
            folderPathDraft = null;
            error.Visibility = Visibility.Collapsed;
            ShowForm(false);
            open.Focus();
        }

        void TryAdd()
        {
            if (state.Configuring) return;
            var location = Mirror.NormalizePath(path.Text);
            if (location is null)
            {
                ShowError(@"Enter a full folder path, such as D:\Files\Folder.");
                return;
            }
            if (state.Mirrors.Any(mirror => StringComparer.OrdinalIgnoreCase.Equals(
                    Mirror.NormalizePath(mirror.Path) ?? mirror.Path, location)))
            {
                ShowError("This folder is already in the sync list.");
                return;
            }

            submit.IsEnabled = false;
            _ = AddAsync();
            async Task AddAsync()
            {
                try { await engine.AddMappingAsync(location); folderPathDraft = null; Render(); }
                catch (Exception failure) { submit.IsEnabled = true; ShowError(failure.Message); }
            }
        }

        void ShowError(string message)
        {
            error.Text = message;
            error.Visibility = Visibility.Visible;
            path.Focus();
        }
    }

    private UIElement ActivityPage()
    {
        var page = Page();
        var document = new FlowDocument
        {
            FontFamily = Typography.Technical,
            FontSize = 13,
            LineHeight = 21,
            LineStackingStrategy = LineStackingStrategy.BlockLineHeight
        };
        foreach (var entry in state.Log)
        {
            var row = new Paragraph { Margin = new Thickness(0) };
            var time = entry.At.ToLocalTime().ToString("yyyy-MM-dd HH:mm:ss.fff zzz", CultureInfo.InvariantCulture);
            var timestamp = new Run(time + "  ");
            timestamp.SetResourceReference(TextElement.ForegroundProperty, "TerminalTime");
            var (label, color) = entry.Level switch
            {
                LogLevel.Error => ("[ERROR]", "TerminalError"),
                LogLevel.Warning => ("[WARNING]", "TerminalWarning"),
                _ => ("[INFO]", "TerminalInfo")
            };
            var level = new Run(label.PadRight(11)) { FontWeight = FontWeights.SemiBold };
            level.SetResourceReference(TextElement.ForegroundProperty, color);
            var message = new Run(string.IsNullOrWhiteSpace(entry.Detail) ? entry.Action : $"{entry.Action}  ·  {entry.Detail}");
            row.Inlines.Add(timestamp);
            row.Inlines.Add(level);
            row.Inlines.Add(message);
            document.Blocks.Add(row);
        }

        if (state.Log.Count == 0)
        {
            var empty = new Paragraph(new Run("No activity yet.")) { Margin = new Thickness(0) };
            empty.SetResourceReference(TextElement.ForegroundProperty, "TerminalTime");
            document.Blocks.Add(empty);
        }

        var terminal = new RichTextBox(document)
        {
            IsReadOnly = true, IsUndoEnabled = false, MinHeight = 320, BorderThickness = new Thickness(0),
            Padding = new Thickness(16, 12, 16, 14),
            VerticalScrollBarVisibility = ScrollBarVisibility.Disabled,
            HorizontalScrollBarVisibility = ScrollBarVisibility.Disabled
        };
        AutomationProperties.SetName(terminal, "Activity log");
        Paint(terminal, Control.BackgroundProperty, "TerminalBackground");
        Paint(terminal, Control.ForegroundProperty, "TerminalInk");
        // Let the page scroll when the pointer is over the selectable log.
        terminal.PreviewMouseWheel += (_, args) =>
        {
            args.Handled = true;
            viewport.RaiseEvent(new MouseWheelEventArgs(args.MouseDevice, args.Timestamp, args.Delta)
                { RoutedEvent = Mouse.MouseWheelEvent });
        };
        var feedback = Text("", 12, "Muted", mono: true);
        feedback.HorizontalAlignment = HorizontalAlignment.Right;
        feedback.Visibility = Visibility.Collapsed;
        var copy = Button("Copy logs", () =>
        {
            var logText = new TextRange(document.ContentStart, document.ContentEnd).Text;
            try
            {
                copyText(logText);
                feedback.Text = "Logs copied.";
                Paint(feedback, TextBlock.ForegroundProperty, "Success");
            }
            catch (ExternalException)
            {
                feedback.Text = "Clipboard unavailable. Try again.";
                Paint(feedback, TextBlock.ForegroundProperty, "Danger");
            }
            feedback.Visibility = Visibility.Visible;
        });
        var clear = Button("Clear logs", ClearActivity, "DangerButton");
        copy.IsEnabled = clear.IsEnabled = state.Log.Count > 0;
        var toolbar = Stack();
        toolbar.VerticalAlignment = VerticalAlignment.Center;
        toolbar.Children.Add(Actions([copy, clear], bottom: 0));
        clear.Margin = new Thickness(0);
        Add(toolbar, feedback, 4);
        page.Children.Add(Split(Display("ACTIVITY", 52), toolbar));
        Add(page, terminal, 12);
        return page;
    }

    private UIElement SettingsPage()
    {
        var page = Page();
        page.Children.Add(Setting("Appearance",
            Actions([ThemeButton("Dark", Look.Dark), ThemeButton("Light", Look.Light), ThemeButton("System", Look.System)], bottom: 0),
            Check("Use the accent color from the connection profile", state.LinkedPalette, enabled =>
            {
                state.LinkedPalette = enabled;
                Persist();
                ApplyTheme();
            })));

        var auto = Check("Periodic verification", state.Automatic, enabled =>
        {
            state.Automatic = enabled;
            ResetSchedule();
            if (Persist()) _ = CommandAsync(engine.RefreshPolicyAsync);
            Render();
        });
        var times = Actions([Interval(5), Interval(15), Interval(30)], bottom: 0);
        var intervalLabel = Text("Verification interval", 12, "Muted");
        intervalLabel.Margin = new Thickness(0, 0, 12, 0);
        times.Children.Insert(0, intervalLabel);
        times.IsEnabled = state.Automatic;
        page.Children.Add(Setting("Synchronization", auto, times));

        var protectedMode = Check("Enable when available", state.ProtectedSynchronizationEnabled,
            enabled => _ = CommandAsync(() => engine.SetProtectedSynchronizationAsync(enabled)));
        AutomationProperties.SetAutomationId(protectedMode, "ProtectedSynchronization");
        protectedMode.IsEnabled = !state.Configuring;
        var protectedDetail = engine.ProtectedModePaused
            ? "This profile's protected work is paused. Re-enable to resume; recovery data is kept."
            : state.ProtectedSynchronizationEnabled
                ? "Uses protected sync when Saturn supports it. Before first activation, ordinary sync remains available otherwise."
                : "Off by default. This reserve does not restrict ordinary synchronization.";
        page.Children.Add(Setting("Protected mode", protectedMode, Text(protectedDetail, 12, "Muted"),
            (Text("Local free-space reserve", 12, "Muted"),
             Text(Amount(state.ProtectedMinimumFreeDiskBytes) + (state.ProtectedSynchronizationEnabled ? " · protected sync only" : " · inactive"), 12, "Muted", mono: true))));

        page.Children.Add(Setting("Connection",
            Text(state.Connected ? state.Alias : "Disconnected", 14, state.Connected ? "Success" : "Muted"),
            Actions([Button("Configure connection", Connection)], bottom: 0)));
        var update = Button(updateChecking ? "Checking…" : "Check for updates", () => _ = CheckUpdates());
        update.IsEnabled = !updateChecking;
        var updates = Actions(updateAvailable ? [update, Button("Install " + availableRelease!.VersionText, ApplyUpdate, "PrimaryButton")]
            : [update], bottom: 0);
        page.Children.Add(Setting("Updates", Text("Installed version " + state.ClientVersion, 13, "Muted", mono: true), updates));

        var startAtSignIn = Check("Start at sign-in", state.StartAtLogin, enabled =>
        {
            try { engine.SetAutostart(enabled); } catch (Exception failure) { engine.RecordFailure(failure); Render(); return; }
            notice = enabled ? "Start at sign-in enabled for this profile." : "Start at sign-in disabled for this profile.";
            RefreshFooter();
        });
        var keepRunning = Check("Keep running after closing the window", state.StayInTray, enabled =>
        {
            state.StayInTray = enabled;
            Persist();
        });
        page.Children.Add(Setting("Background", startAtSignIn, keepRunning,
            (Actions([Button("Exit", Exit)], bottom: 0),
             Text("Reopen Neptune from the notification area when enabled.", 12, "Muted"))));

        page.Children.Add(Setting("Diagnostics", Text("Profile / " + engine.Profile.ProfileId, 13, "Muted", mono: true),
            Actions([Button("Open diagnostics", ShowDiagnostics)], bottom: 0)));
        return page;
    }

    private Button ThemeButton(string caption, Look choice) => Button(caption, () =>
    {
        state.Theme = choice;
        Persist();
        ApplyTheme();
        Render();
    }, choice == state.Theme ? "SelectedButton" : null);

    private Button Interval(int minutes) => Button($"{minutes} min", () =>
    {
        state.IntervalMinutes = minutes;
        ResetSchedule();
        if (Persist()) _ = CommandAsync(engine.RefreshPolicyAsync);
        Render();
    }, minutes == state.IntervalMinutes ? "SelectedButton" : null);

    private static StackPanel Page(string? title = null)
    {
        var page = Stack();
        page.Margin = PageInset;
        if (title is not null) page.Children.Add(Display(title.ToUpperInvariant(), 52));
        return page;
    }

    private static Border Setting(string title, FrameworkElement primary, FrameworkElement secondary,
        (FrameworkElement Primary, FrameworkElement Secondary)? additional = null)
    {
        var grid = new Grid();
        grid.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(23, GridUnitType.Star) });
        grid.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(29, GridUnitType.Star) });
        grid.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(48, GridUnitType.Star) });
        grid.RowDefinitions.Add(new RowDefinition { Height = GridLength.Auto, MinHeight = 40 });
        Place(Text(title, 17, "Ink", true), 0);
        Place(primary, 1);
        Place(secondary, 2);
        if (additional is { } row)
        {
            grid.RowDefinitions.Add(new RowDefinition { Height = GridLength.Auto });
            Place(row.Primary, 1, 1);
            Place(row.Secondary, 2, 1);
        }
        return Frame(grid, null, "Line", new Thickness(0, 1, 0, 0), new Thickness(0, 12, 0, 12));

        void Place(FrameworkElement control, int column, int row = 0)
        {
            control.Margin = new Thickness(0, row == 0 ? 0 : 8, column == 2 ? 0 : 16, 0);
            control.VerticalAlignment = VerticalAlignment.Center;
            Grid.SetColumn(control, column);
            Grid.SetRow(control, row);
            grid.Children.Add(control);
        }
    }

    private static string Moment(DateTimeOffset at) => at.ToLocalTime().ToString("dd MMM HH:mm", English);
    private static string Amount(long bytes) => bytes >= 1024L * 1024 * 1024 ? (bytes / (1024d * 1024 * 1024)).ToString("0.00", English) + " GiB"
        : bytes >= 1024L * 1024 ? (bytes / (1024d * 1024)).ToString("0.00", English) + " MiB"
        : bytes >= 1024 ? (bytes / 1024d).ToString("0.00", English) + " KiB" : bytes.ToString("N0", English) + " B";

    private static StackPanel Stack() => new();

    private static void Add(StackPanel parent, FrameworkElement item, double top, double bottom = 0)
    {
        var margin = item.Margin;
        item.Margin = new Thickness(margin.Left, margin.Top + top, margin.Right, margin.Bottom + bottom);
        parent.Children.Add(item);
    }

    private static TextBlock Text(string caption, double size = 14, string color = "Ink", bool bold = false, bool mono = false)
    {
        var text = new TextBlock
        {
            Text = caption,
            FontFamily = mono ? Typography.Technical : Typography.Interface,
            FontSize = size,
            FontWeight = bold ? FontWeights.SemiBold : FontWeights.Normal,
            TextWrapping = TextWrapping.Wrap,
            VerticalAlignment = VerticalAlignment.Center
        };
        Paint(text, TextBlock.ForegroundProperty, color);
        return text;
    }

    private static Button Button(string caption, Action action, string? style = null)
    {
        var control = new Button { Content = caption };
        if (style is not null) control.SetResourceReference(StyleProperty, style);
        control.Click += (_, _) => action();
        return control;
    }

    private static CheckBox Check(string caption, bool initial, Action<bool> change)
    {
        var check = new CheckBox { Content = caption, IsChecked = initial };
        check.Click += (_, _) => change(check.IsChecked == true);
        return check;
    }

    private static WrapPanel Actions(Button[] buttons, double bottom = 4)
    {
        var row = new WrapPanel();
        foreach (var control in buttons)
        {
            control.Margin = new Thickness(0, 0, 8, bottom);
            row.Children.Add(control);
        }
        return row;
    }

    private static DockPanel Split(FrameworkElement left, FrameworkElement right)
    {
        var row = new DockPanel { LastChildFill = true };
        Dock(row, right, System.Windows.Controls.Dock.Right);
        row.Children.Add(left);
        return row;
    }

    private static void Dock(DockPanel parent, UIElement child, Dock side)
    {
        DockPanel.SetDock(child, side);
        parent.Children.Add(child);
    }

    private static Border Frame(UIElement child, string? fill, string? line, Thickness thickness, Thickness padding)
    {
        var border = new Border { Child = child, Padding = padding, BorderThickness = thickness, SnapsToDevicePixels = true };
        if (fill is not null) Paint(border, Border.BackgroundProperty, fill);
        if (line is not null) Paint(border, Border.BorderBrushProperty, line);
        return border;
    }

    private static void Paint(FrameworkElement element, DependencyProperty property, string key) =>
        element.SetResourceReference(property, key);
}
