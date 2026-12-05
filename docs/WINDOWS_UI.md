# Neptune Windows UI contract — 0.2.0

The approved Dev File Sync design replaces the previous portrait interface.
Its frozen source/font provenance is recorded in `desktop-ui-source.json`.
The application starts `DesktopWindow` with `DesktopSyncController`; prototype
DemoEngine, sample profiles, fake counters and timer-based transfers are absent.

The main window is a frameless square-corner 900 × 675 (4:3) shell, bounded by
the working area. It has English Overview, Folders, Activity and Settings pages,
bottom navigation cards, a live synchronization action, embedded OFL fonts,
dark grain/light themes, connection accent, visible keyboard focus and named
icon controls. Connection dialogs use password masking and ordinary TLS checks.

Every control calls the actual profile/service API. Folders can be added,
paused and removed during background verification. Confirmed counts come from
stored successful mapping statistics; no initial sample counts are displayed.
A removed folder keeps local and server files. Exclusions retain their existing
whole-segment policy and concurrent-edit guard. Review exposes guarded conflicts,
quarantine recovery and the existing per-mapping negotiated-batch preference.

Foreground changes and low-priority verification have distinct progress. Unknown
totals stay indeterminate. Whole-audit counters do not restart at each batch;
callbacks are fenced by run and mapping generation. Read-only final traversal
also permits foreground work; cleanup mutations serialize against same-root
uploads and yield their old plan when newer work arrives.

Periodic verification is optional (5/15/30 minutes after completion); mandatory
startup/recovery audits remain required. Stop joins work and keeps unresolved
originals. Closing can keep the profile in the tray; Exit drains it. Sign-in
startup is per profile. Signed update/checkpoint/backup paths remain in use.
Existing SQLite, DPAPI connection, identity and exclusions remain authoritative.
Settings includes **Protected mode**, an explicit per-profile opt-in. Fresh and
unenrolled profiles default to off; their ordinary synchronization does not use
the protected writer's local free-space reserve (40 GiB by default). The switch
is labelled **Enable when available**: before first activation an unsupported
server retains ordinary synchronization; after enrollment no downgrade is
allowed. Existing
profiles with retained protected state migrate to on when the new field is
absent, without rewriting their original preferences. Switching joins active
work before persisting the option. Turning it off after activation pauses the
profile's protected work, keeps its recovery data and refuses a legacy-protocol
downgrade. Re-enabling resumes admission; the configured reserve is preserved.
`desktop-view.json` stores only view options and bounded activity; unknown future
fields are retained and invalid state is refused without resetting the profile.

Acceptance requires real profile/lifecycle and in-memory WPF layout tests in
Windows CI, then interactive inspection of the **new** shell and a signed
isolated-account upgrade. In-memory tests do not replace desktop acceptance.
The historical portrait assertions below are superseded, not new UI PASS.

## Historical interface before 0.2.0

# Neptune Windows UI contract

The workspace-wide Part 00 and Part 01 documents remain normative. This file records the Neptune-specific composition requested by the operator on 2026-10-05.

## Window geometry

The previous main client area was `800 × 500`, or `8:5` (`1.6:1`). The requested inverse is `500 × 800`, or `5:8` (`0.625:1`). `MainWindow` applies that exact client size after native chrome is created and keeps a `500px` minimum width so controls never collapse into horizontal scrolling.

The connection dialog is a portrait `500 × 640` form. It keeps the native Windows title bar, close behavior, password masking and owner-modal lifecycle.

## Visual mapping

- Dark working surfaces use Saturn's black and the light theme uses Saturn's
  white when palette synchronization is enabled. With it disabled, the local
  fallback keeps true black and the warm `#F3F1EA` light canvas.
- Top-level outlines use the active foreground; nested outlines and
  explanatory text use the active secondary foreground.
- Appearance has independent theme and **Synchronize colors with Saturn**
  switches. The latter applies Saturn's accent, white and black tokens while
  preserving the selected Light/Dark theme. The local accent defaults to
  `#00A8FF`; healthy and destructive states use `#62FF8C` and `#F83D3D` with text labels.
- Service and workspace names use `Space Grotesk` with the documented Segoe UI fallback. All operational text uses Consolas with the documented monospace fallbacks.
- Controls are square, at least `40px` high and expose rest, hover, keyboard-focus, pressed and disabled states.
- Hover and keyboard-focus states change color inside the arranged control
  bounds. They never scale beyond a ScrollViewer, card, footer or window edge,
  so their one-pixel outlines remain visible on every screen.
- Buttons and checkbox labels use a one-pixel text underline for hover and
  keyboard focus. Interactive states never replace the resting background;
  fields and compound list items use their accent outline instead.
- The main menu opens dedicated Mirrors, Activity and Settings screens. Each
  secondary screen has an explicit return action, following the same
  screen-oriented control model as the local Cake Proxy VPN application.
- The mapping collection owns vertical scrolling; the window has no horizontal scrollbar.
- Scrollbars are visually hidden throughout the native client. Mouse-wheel,
  touchpad, touch panning and keyboard scrolling remain available on every
  scrollable surface, including Mirrors, Activity and Settings.
- All interface copy is English-only.
- The main menu owns the profile-wide synchronization switch and confirmed
  aggregate mirror size. Every mirror entity owns an independent switch and
  its last successfully confirmed byte/file count.

## Compact native adaptation

Part 01's `250px` browser sidebar and `80px` page heading describe a full desktop web shell and do not fit a `500px` native agent window. Neptune therefore has no browser sidebar and uses a `38px` display heading. This is a deliberate compact-platform adaptation authorized by the requested portrait window, not a second web-shell standard. Information order, palette, two-level outlines, typography roles, spacing rhythm, status semantics and interaction states remain aligned with Part 01.

## Acceptance

- The Win32 client rectangle must report exactly `500 × 800` after startup.
- Main actions and connection fields must remain keyboard reachable with visible focus.
- Long profile IDs, client IDs and folder names must trim or wrap without horizontal overflow.
- Empty, configured, paused, synchronizing, cancelled and failed states retain explicit text; color is never the only state signal.
- Switching theme, Saturn palette synchronization, global synchronization or an entity switch persists across restart for the selected profile.
- `dotnet build Neptune.slnx` and the complete Core test suite must pass.

## Synchronization progress (2026-10-16)

The synchronization window shows stage, mirror name and ordinal, completed/total operations, progress bar, ETA and elapsed time. Preparing, scanning and verification use an indeterminate bar when the total is unknown. ETA estimates the current mirror only; it resets when the mirror changes. It is not a prediction for all configured mirrors.

`Waiting to retry` shows `ETA ∞`: no finite completion estimate is possible while the transfer is interrupted or awaits retry. The elapsed clock continues for the current run. `Synchronized`, `Stopped` and `Needs attention` stop the clock and clear the active estimate; a new run resets elapsed time and estimates. `Synchronized` for the overall run identifies all enabled mirrors. Accessibility help text includes the stage, counts, elapsed time and ETA. Taskbar progress/error overlays are not part of this implementation.

Implementation: `MainWindow.Progress.cs`, `WindowsSyncProgressDisplay.cs`, Core `SyncProgressEstimator`. Display contracts are covered by tests; interactive UI and OS-trusted MSI upgrade are separate acceptance gates.

### Legacy DAV verification and recovery (2026-12-03)

Legacy mirrors still run periodic reconciliation and react to filesystem hints.
Checking an already confirmed file reads its local SHA-256 and remote ETag; it
does not upload the file body again when those values agree. Such work displays
**Verifying changes**, with the checked operation count, rather than presenting
it as a new upload. Remote folder preparation has its own status text. An empty
retained-originals directory, including its permanent ownership lock, does not
display **Recovering upload**; that status requires an actual pending original.

After an interrupted pass, mirrors without a confirmed pass run before mirrors
already confirmed. Otherwise the oldest confirmation goes first. This ordering
survives application restart through existing per-mirror statistics; it does not
skip content checks or turn an incomplete pass into a successful one.

Completing a legacy resumable upload allows up to five minutes for the server's
stored-file verification and publication response. Other control requests retain
their 30-second deadline. Caller cancellation remains effective, and a lost or
timed-out completion retains the original bytes and checkpoint for recovery.

## Excluded folders (2026-10-28)

Each mirror has an **Exclude…** button. **Add folder…** selects one or more
subfolders of that mirror; **Remove exclusion** includes a folder again, and
**Save** persists the list in the current profile. This is available before the
first synchronization. Paths are relative to the selected mirror, recursive,
and matched by whole segments without Windows case distinctions: excluding
`project-2` does not exclude `project-20`. There are no implicit exclusions.

Exclusions take priority over selection of their parent. Existing local and
server data is preserved, including when an excluded folder disappears locally.
Deleting or moving an ancestor cannot delete an excluded remote subtree.
Removing an exclusion queues ordinary reconciliation; it does not discard
conflicts or overwrite foreign server content. Native journal/namespace metadata
is still observed for continuity, but excluded content is not captured or sent.

Settings are root/client/mapping-bound, atomically replaced and included in the
ordinary profile backup. Previously configured Review policies are imported
read-only. Invalid settings stop synchronization before recovery/data requests;
they never default to synchronizing everything. Guarded policy changes use the
existing reviewed transition and preserve all original operations. A still-active
original can delay application: the dialog says **Saved, but synchronization is
paused**. Restore the previous list, finish recovery, then change it again.
Saving waits for a currently running sync cycle; it does not cancel an in-flight
request or change its immutable intent. No server migration is required.
