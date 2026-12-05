using System.Runtime.InteropServices;
using System.Windows;
using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Interop;
using System.Windows.Media;
using System.Windows.Shapes;
using Button = System.Windows.Controls.Button;
using Control = System.Windows.Controls.Control;
using FontFamily = System.Windows.Media.FontFamily;
using Brushes = System.Windows.Media.Brushes;
using HorizontalAlignment = System.Windows.HorizontalAlignment;
using Orientation = System.Windows.Controls.Orientation;
using Forms = System.Windows.Forms;

namespace Neptune.Windows.Desktop;

internal enum TrayTone { Neutral, Working, Warning, Error, Healthy }

// A projection of existing service state. Opening the panel never starts an
// audit, performs a network request or invents a percentage/connection status.
internal sealed record TrayPresentation(string Title, string Detail, TrayTone Tone, string SyncLabel, bool CanSync)
{
    internal static TrayPresentation Read(DesktopSyncController engine)
    {
        var state = engine.State;
        var canSync = state.Enabled && state.Connected && state.Mirrors.Any(m => m.Enabled)
            && !state.Configuring && !engine.Stopping && !engine.ProtectedModePaused;
        var label = engine.Active ? "Stop synchronization" : "Sync now";
        TrayPresentation Status(string title, string detail, TrayTone tone) => new(title, detail, tone, label, canSync);
        var profile = "Profile / " + engine.Profile.ProfileId;
        if (engine.Stopping) return Status("Stopping synchronization…", "Waiting for active work to finish safely", TrayTone.Warning);
        if (state.Configuring) return Status("Applying settings…", profile, TrayTone.Working);
        if (!state.Enabled) return Status("Synchronization paused", profile, TrayTone.Warning);
        if (engine.ProtectedModePaused) return Status("Protected synchronization paused", "Enable Protected mode in Settings to resume; recovery data is kept", TrayTone.Warning);
        if (!state.Connected) return Status("Connection not configured", profile, TrayTone.Warning);
        if (engine.Status == Outcome.Failed) return Status("Needs attention", engine.Notice ?? profile, TrayTone.Error);
        if (engine.Service.NetworkState != "Online") return Status(engine.Service.NetworkState, profile, TrayTone.Warning);
        if (engine.Active)
        {
            var display = engine.Display;
            return Status(display.Title, display.Detail, TrayTone.Working);
        }
        if (!state.Mirrors.Any(m => m.Enabled)) return Status("No folders enabled", profile, TrayTone.Neutral);
        if (engine.Status == Outcome.Waiting) return Status("Waiting to retry", engine.Notice ?? profile, TrayTone.Warning);
        if (engine.Status == Outcome.Stopped) return Status("Synchronization stopped", profile, TrayTone.Warning);
        return Status(engine.Status == Outcome.Completed ? "Watching for changes" : "Ready to sync", profile,
            engine.Status == Outcome.Completed ? TrayTone.Healthy : TrayTone.Neutral);
    }
}

internal sealed class TrayPanel : Window, IDisposable
{
    private readonly DesktopSyncController engine;
    private readonly TextBlock status = new() { FontSize = 13, FontWeight = FontWeights.SemiBold,
        Foreground = Brushes.White, TextWrapping = TextWrapping.Wrap, VerticalAlignment = VerticalAlignment.Center };
    private readonly TextBlock detail = new() { FontSize = 11, Foreground = new SolidColorBrush(Color.FromRgb(187, 187, 187)),
        TextWrapping = TextWrapping.Wrap, MaxHeight = 48, TextTrimming = TextTrimming.CharacterEllipsis, Margin = new Thickness(0, 4, 0, 0) };
    private readonly Ellipse dot = new() { Width = 8, Height = 8, Margin = new Thickness(0, 5, 9, 0),
        VerticalAlignment = VerticalAlignment.Top };
    private readonly Button sync;
    private bool disposed;
    private TrayPresentation? previous;
    internal StackPanel Surface { get; } = new();

    internal TrayPanel(Window owner, DesktopSyncController engine, Action open, Action synchronize, Action updates, Action quit)
    {
        this.engine = engine;
        Owner = owner;
        Title = "Neptune status";
        Width = 272; SizeToContent = SizeToContent.Height;
        WindowStyle = WindowStyle.None; ResizeMode = ResizeMode.NoResize;
        ShowInTaskbar = false; Topmost = true;
        AllowsTransparency = true; Background = Brushes.Transparent;
        FontFamily = new FontFamily("Segoe UI"); UseLayoutRounding = true;
        var header = new DockPanel { Background = new SolidColorBrush(Color.FromRgb(22, 22, 22)), LastChildFill = true };
        DockPanel.SetDock(dot, Dock.Left); header.Children.Add(dot);
        var text = new StackPanel(); text.Children.Add(status); text.Children.Add(detail); header.Children.Add(text);
        Surface.Children.Add(new Border { Background = header.Background, Padding = new Thickness(13, 11, 13, 10), Child = header });
        var body = new StackPanel { Background = new SolidColorBrush(Color.FromRgb(250, 249, 246)) };
        body.Children.Add(ActionButton("↗", "Open Neptune", open));
        sync = ActionButton("↻", "Sync now", synchronize); body.Children.Add(sync);
        body.Children.Add(ActionButton("↓", "Check for updates", updates));
        body.Children.Add(ActionButton("⏻", "Quit Neptune", quit));
        Surface.Children.Add(body); Content = Surface;
        AutomationProperties.SetName(status, "Neptune live status");
        SourceInitialized += (_, _) => DesktopWindow.SquareWindow(this);
        Deactivated += (_, _) => Hide();
        PreviewKeyDown += (_, args) => { if (args.Key == Key.Escape) { Hide(); args.Handled = true; } };
        Closing += (_, args) => { if (!disposed) { args.Cancel = true; Hide(); } };
        Refresh();
    }

    private Button ActionButton(string glyph, string label, Action action)
    {
        var button = new Button { Content = Row(glyph, label), HorizontalContentAlignment = HorizontalAlignment.Stretch,
            Padding = new Thickness(13, 7, 13, 7), BorderThickness = new Thickness(0), Background = Brushes.Transparent,
            Foreground = Brushes.Black, FontSize = 13, FocusVisualStyle = null };
        AutomationProperties.SetName(button, label);
        var frame = new FrameworkElementFactory(typeof(Border));
        frame.SetValue(Border.PaddingProperty, new TemplateBindingExtension(Control.PaddingProperty));
        frame.SetValue(Border.BackgroundProperty, new TemplateBindingExtension(Control.BackgroundProperty));
        frame.AppendChild(new FrameworkElementFactory(typeof(ContentPresenter)));
        var template = new ControlTemplate(typeof(Button)) { VisualTree = frame };
        foreach (var property in new[] { IsMouseOverProperty, IsKeyboardFocusWithinProperty })
        {
            var trigger = new Trigger { Property = property, Value = true };
            trigger.Setters.Add(new Setter(BackgroundProperty, new SolidColorBrush(Color.FromRgb(223, 225, 224))));
            template.Triggers.Add(trigger);
        }
        var disabled = new Trigger { Property = IsEnabledProperty, Value = false };
        disabled.Setters.Add(new Setter(OpacityProperty, 0.45)); template.Triggers.Add(disabled);
        button.Template = template;
        button.Click += (_, _) => { Hide(); action(); };
        return button;
    }

    private static StackPanel Row(string glyph, string label)
    {
        var row = new StackPanel { Orientation = Orientation.Horizontal };
        if (glyph == "⏻")
            row.Children.Add(new System.Windows.Shapes.Path
            {
                Data = Geometry.Parse("M8,1 L8,8 M4,3 A6,6 0 1 0 12,3"),
                Stroke = Brushes.Black, StrokeThickness = 1.4, Width = 16, Height = 16,
                Margin = new Thickness(0, 0, 8, 0), VerticalAlignment = VerticalAlignment.Center
            });
        else row.Children.Add(new TextBlock { Text = glyph, Width = 24, FontSize = 15, VerticalAlignment = VerticalAlignment.Center });
        row.Children.Add(new TextBlock { Text = label, VerticalAlignment = VerticalAlignment.Center });
        return row;
    }

    internal void Refresh()
    {
        if (disposed) return;
        var current = TrayPresentation.Read(engine);
        if (current == previous) return;
        previous = current;
        status.Text = "Neptune · " + current.Title; detail.Text = current.Detail;
        dot.Fill = new SolidColorBrush(current.Tone switch
        {
            TrayTone.Working => Color.FromRgb(0, 168, 255), TrayTone.Healthy => Color.FromRgb(52, 201, 113),
            TrayTone.Warning => Color.FromRgb(244, 184, 67), TrayTone.Error => Color.FromRgb(242, 99, 99),
            _ => Color.FromRgb(166, 173, 180)
        });
        sync.Content = Row("↻", current.SyncLabel); sync.IsEnabled = current.CanSync;
        AutomationProperties.SetName(sync, current.SyncLabel);
    }

    internal void ToggleAtCursor()
    {
        if (IsVisible) { Hide(); return; }
        Refresh(); Show(); UpdateLayout();
        // Screen and cursor coordinates are physical pixels. SetWindowPos
        // avoids applying a primary-monitor DIP scale to a secondary monitor.
        var cursor = Forms.Cursor.Position;
        var area = Forms.Screen.FromPoint(cursor).WorkingArea;
        var hwnd = new WindowInteropHelper(this).Handle;
        if (GetWindowRect(hwnd, out var rectangle))
        {
            var width = rectangle.Right - rectangle.Left; var height = rectangle.Bottom - rectangle.Top;
            int x = Math.Clamp(cursor.X - width, area.Left, Math.Max(area.Left, area.Right - width));
            int y = Math.Clamp(cursor.Y - height - 8, area.Top, Math.Max(area.Top, area.Bottom - height));
            _ = SetWindowPos(hwnd, IntPtr.Zero, x, y, 0, 0, 0x0001 | 0x0004);
        }
        Activate(); MoveFocus(new TraversalRequest(FocusNavigationDirection.First));
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct NativeRect { public int Left, Top, Right, Bottom; }
    [DllImport("user32.dll")] [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool GetWindowRect(IntPtr hwnd, out NativeRect rectangle);
    [DllImport("user32.dll")] [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool SetWindowPos(IntPtr hwnd, IntPtr after, int x, int y, int width, int height, uint flags);

    public void Dispose() { if (disposed) return; disposed = true; Close(); }
}
