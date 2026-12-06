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
using System.Linq;
using System.Windows;
using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Media;

namespace Neptune.Windows.Desktop;

internal sealed partial class DesktopWindow
{
    private void ClearActivity()
    {
        if (state.Log.Count == 0) return;
        if (ClearActivityDialog().ShowDialog() == true) Render();
    }

    internal Window ClearActivityDialog()
    {
        var dialog = MakeDialog("Clear logs", "Clear all entries from the activity log?", appChrome: true);
        var error = Text("", 13, "Danger");
        error.Visibility = Visibility.Collapsed;
        dialog.Panel.Children.Add(error);
        Confirm(dialog, "Clear logs", () =>
        {
            var previous = state.Log;
            state.Log = [];
            if (!Persist())
            {
                state.Log = previous;
                error.Text = "Could not clear the saved logs. Try again.";
                error.Visibility = Visibility.Visible;
                return false;
            }
            notice = null;
            return true;
        }, destructive: true);
        return dialog.Window;
    }

    private void RemoveMirror(Mirror mirror)
    {
        if (mirror.Configuring) return;
        var dialog = MakeDialog("Remove folder", $"Detach “{mirror.Path}”? Local and Saturn files are kept.", appChrome: true);
        ConfirmAsync(dialog, "Remove folder", async () => { await engine.RemoveMappingAsync(mirror); return true; }, destructive: true);
        if (dialog.Window.ShowDialog() == true) Render();
    }

    private void EditExclusions(Mirror mirror)
    {
        if (mirror.Configuring) return;
        var dialog = ExclusionsDialog(mirror);
        if (dialog.ShowDialog() == true) Render();
    }

    internal Window ExclusionsDialog(Mirror mirror)
    {
        var dialog = MakeDialog("Exclusions", mirror.Path, appChrome: true);
        Add(dialog.Panel, Text("Exclude a file or subfolder. Full paths inside this folder are accepted.", 13, "Muted"), 0, 5);
        var expected = mirror.Excluded.ToArray();
        var draft = new List<string>(expected);
        var list = new ListBox { Height = 116, FontFamily = Typography.Technical };
        AutomationProperties.SetName(list, "Excluded files and folders");
        void Refresh() => list.ItemsSource = draft.ToArray();
        Refresh();
        Add(dialog.Panel, list, 4);
        var field = Field(dialog.Panel, "New exclusion", "");
        field.MaxLength = 4096;
        field.FontFamily = Typography.Technical;
        var error = Text("", 13, "Danger");
        Add(dialog.Panel, Actions([
            Button("Choose file…", () =>
            {
                var picker = new Microsoft.Win32.OpenFileDialog { InitialDirectory = mirror.Path, CheckFileExists = true, Multiselect = false, Title = "Choose a file to exclude" };
                if (picker.ShowDialog(dialog.Window) == true) { field.Text = picker.FileName; AddExclusion(); }
            }),
            Button("Choose folder…", () =>
            {
                var picker = new Microsoft.Win32.OpenFolderDialog { InitialDirectory = mirror.Path, Multiselect = false, Title = "Choose a subfolder to exclude" };
                if (picker.ShowDialog(dialog.Window) == true) { field.Text = picker.FolderName; AddExclusion(); }
            })]), 8);
        var remove = Button("Remove selected", () =>
        {
            if (list.SelectedItem is string selected) draft.Remove(selected);
            Refresh();
            error.Text = "";
        });
        remove.IsEnabled = false;
        list.SelectionChanged += (_, _) => remove.IsEnabled = list.SelectedItem is not null;
        var add = Button("Add exclusion", AddExclusion);
        field.PreviewKeyDown += (_, args) =>
        {
            if (args.Key != Key.Enter) return;
            args.Handled = true;
            AddExclusion();
        };
        Add(dialog.Panel, Actions([add, remove]), 8);
        dialog.Panel.Children.Add(error);
        ConfirmAsync(dialog, "Save", async () =>
        {
            await engine.SaveExclusionsAsync(mirror, expected, draft);
            return true;
        });
        return dialog.Window;

        void AddExclusion()
        {
            var relative = DesktopSyncController.ExclusionPath(mirror.Path, field.Text);
            if (relative is null) { error.Text = "Choose a file or subfolder inside this folder, or enter a relative path."; return; }
            if (draft.Any(value => DesktopSyncController.IsUnder(relative, value)))
            {
                error.Text = "This path is already excluded.";
                return;
            }
            draft.RemoveAll(value => DesktopSyncController.IsUnder(value, relative));
            draft.Add(relative);
            Refresh();
            field.Clear();
            error.Text = "";
        }
    }

    private void Connection()
    {
        var dialog = MakeDialog("Connection", "Connect this profile through Kernel. Secrets are protected for the current Windows user.", appChrome: true);
        var existing = engine.Connection;
        var label = Field(dialog.Panel, "Storage name", state.Alias);
        var origin = Field(dialog.Panel, "Kernel HTTPS origin", existing?.KernelOrigin.AbsoluteUri ?? "");
        var kernel = SecretField(dialog.Panel, "Neptune / Hyperion outdoor token", existing?.KernelCredentialKind is WindowsKernelCredentialKind.NeptuneOutdoorToken or WindowsKernelCredentialKind.HyperionOutdoorToken ? existing.KernelToken : "");
        var saturn = SecretField(dialog.Panel, "Saturn setup code or device credential", existing?.SaturnToken ?? "");
        if (existing?.KernelCredentialKind == WindowsKernelCredentialKind.LegacyServiceToken)
            Add(dialog.Panel, Text("The saved legacy Kernel credential is preserved. Supply a Neptune outdoor token to change the connection.", 12, "Warning"), 8);
        if (state.Connected)
            Add(dialog.Panel, Actions([Button("Disconnect", () => _ = CommandAsync(async () => { await engine.DisconnectAsync(); dialog.Window.DialogResult = true; }))]), 8);
        ConfirmAsync(dialog, "Connect", async () =>
        {
            if (!Uri.TryCreate(origin.Text.Trim(), UriKind.Absolute, out var url) || url.Scheme != Uri.UriSchemeHttps || url.UserInfo.Length != 0)
                throw new ArgumentException("Enter a valid HTTPS Kernel origin.");
            if (string.IsNullOrWhiteSpace(kernel.Password) || string.IsNullOrWhiteSpace(saturn.Password))
                throw new ArgumentException("Both the outdoor token and Saturn setup code or credential are required.");
            var kind = existing?.KernelCredentialKind == WindowsKernelCredentialKind.HyperionOutdoorToken
                ? WindowsKernelCredentialKind.HyperionOutdoorToken : WindowsKernelCredentialKind.NeptuneOutdoorToken;
            await engine.ConnectAsync(new(url, kernel.Password.Trim(), saturn.Password.Trim(), existing?.RemoteFolder ?? "", kind), label.Text);
            return true;
        });
        dialog.Window.ShowDialog(); Render();
    }

    private static PasswordBox SecretField(StackPanel panel, string caption, string value)
    {
        var field = new PasswordBox { Password = value, MaxLength = 4096, Padding = new Thickness(8) };
        AutomationProperties.SetName(field, caption);
        Add(panel, Text(caption, 13), 7); panel.Children.Add(field); return field;
    }

    private void ConfirmAsync((Window Window, StackPanel Panel) dialog, string label, Func<Task<bool>> commit, bool destructive = false)
    {
        var busy = false;
        var error = Text("", 12, "Danger"); error.Visibility = Visibility.Collapsed;
        dialog.Panel.Children.Add(error);
        var yes = Button(label, () => _ = Commit(), destructive ? "DangerButton" : "PrimaryButton");
        yes.IsDefault = true;
        var no = Button("Cancel", dialog.Window.Close); no.IsCancel = true;
        dialog.Window.Closing += (_, args) => { if (busy) args.Cancel = true; };
        Add(dialog.Panel, Actions([yes, no]), 12);
        async Task Commit()
        {
            if (busy) return;
            busy = true; dialog.Panel.IsEnabled = false; error.Visibility = Visibility.Collapsed;
            try { var accepted = await commit(); busy = false; if (accepted) dialog.Window.DialogResult = true; }
            catch (Exception failure) { busy = false; error.Text = failure.Message; error.Visibility = Visibility.Visible; }
            finally { dialog.Panel.IsEnabled = true; }
        }
    }

    private (Window Window, StackPanel Panel) MakeDialog(string title, string description, bool appChrome = false)
    {
        var content = Stack();
        content.Margin = appChrome ? PageInset : new Thickness(24);
        content.Children.Add(Display(title.ToUpperInvariant(), 28));
        Add(content, appChrome ? Text(description, 13, "Ink", mono: true) : EditorialText(description, 20), 4, 12);
        var visual = VerticalViewport(content);
        var dialog = new Window
        {
            Title = title, Owner = this, Width = Math.Min(560, SystemParameters.WorkArea.Width),
            MaxHeight = SystemParameters.WorkArea.Height * .9,
            SizeToContent = SizeToContent.Height, ResizeMode = ResizeMode.NoResize,
            WindowStartupLocation = WindowStartupLocation.CenterOwner, ShowInTaskbar = false,
            FontFamily = FontFamily, FontSize = FontSize, UseLayoutRounding = true
        };
        Paint(dialog, BackgroundProperty, "Canvas");
        Paint(dialog, ForegroundProperty, "Ink");
        UIElement dialogRoot = visual;
        if (appChrome)
        {
            dialog.WindowStyle = WindowStyle.None;
            dialog.SourceInitialized += (_, _) => SquareWindow(dialog);
            var shell = new DockPanel();
            Paint(shell, Panel.BackgroundProperty, "Paper");
            var header = new DockPanel { Background = Brushes.Transparent };
            var caption = Text("NEPTUNE / " + title.ToUpperInvariant(), 12, "Muted", mono: true);
            caption.Margin = new Thickness(ContentInset, 8, 0, 8);
            var close = CloseButton(dialog.Close);
            close.Margin = new Thickness(0, 0, ContentInset - 16, 0);
            Dock(header, close, System.Windows.Controls.Dock.Right);
            header.Children.Add(caption);
            header.MouseLeftButtonDown += (_, args) =>
            {
                if (!args.Handled && args.ButtonState == MouseButtonState.Pressed) dialog.DragMove();
            };
            Dock(shell, header, System.Windows.Controls.Dock.Top);
            shell.Children.Add(visual);
            dialogRoot = shell;
        }
        dialog.Content = OutlineOverlay(dialogRoot);
        return (dialog, content);
    }

    private static TextBox Field(StackPanel panel, string label, string value)
    {
        var text = new TextBox { Text = value, MaxLength = 220 };
        var caption = new Label { Content = label, Target = text, Padding = new Thickness(0, 0, 0, 4) };
        Paint(caption, ForegroundProperty, "Ink");
        AutomationProperties.SetLabeledBy(text, caption);
        Add(panel, caption, 7);
        panel.Children.Add(text);
        return text;
    }

    private static void Confirm((Window Window, StackPanel Panel) dialog, string label, Func<bool> commit, bool destructive = false)
    {
        var yes = Button(label, () => { if (commit()) dialog.Window.DialogResult = true; },
            destructive ? "DangerFeedbackButton" : "PrimaryButton");
        yes.IsDefault = true;
        var no = Button("Cancel", dialog.Window.Close);
        no.IsCancel = true;
        Add(dialog.Panel, Actions([yes, no]), 12);
    }
}
