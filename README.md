# Neptune implementation contract

Neptune **0.2.5** is the first Hyperion migration stage: a compatible update
bridge that keeps current profiles, credentials, settings and installation
paths. See [the signed handoff and owner deployment contract](docs/HYPERION_STAGE1.md).

> Documentation authority: the workspace-wide [Part 00](https://github.com/psewdon1m-exocortex/general/blob/main/PART_00_SYSTEM_UNIFICATION_SPECIFICATION.md)
> and its applicable Parts are normative. This repository documents
> Neptune-specific details only; a conflict is corrected here and a material
> implementation difference follows the Part 00 divergence protocol.

## Required pre-push gate

After native checks and before every push, complete the checks required by
[Part 06 — Unified acceptance checklist](https://github.com/psewdon1m-exocortex/general/blob/main/PART_06_UNIFIED_ACCEPTANCE_CHECKLIST.md) and run the versioned policy in
`.github/pre-push-gate.json` through `scripts/pre-push-gate.py`. CI repeats the
gate on `main`. Security is always reviewed; backup/restore, updater, embedded
Documentation and affected technical docs are reviewed when relevant. Apply
SEO/GEO checks to intentionally public/indexable surfaces and concealment,
crawler and probe-resistance checks to private or authenticated surfaces.
Every area requires `PASS` evidence or a reasoned `N/A`.

## Required pre-release known-problem gate

Before a service-qualified release is finalized, evaluate every active ID in
[Part 12](https://github.com/psewdon1m-exocortex/general/blob/main/PART_12_KNOWN_DEPLOYMENT_AND_OPERATIONS_PROBLEMS.md) against the exact candidate. Retain
`known-problems-report.json` bound to the service revision, qualified tag,
immutable central-documentation revision and catalog digest. Missing, stale,
failed, unknown or unsupported `N/A` evidence blocks publication. This is a
normative release requirement. The release workflow records current-revision
unit and platform-package receipts before signing, verifies the unified signed
assets before publication, and includes the final report with the release.

Status: executable cross-project implementation completed; production deployment
and end-to-end qualification against a real Saturn instance remain.

From **0.2.4**, Neptune releases the Windows synchronization client. Linux host
backup has moved to [Servitor](https://github.com/psewdon1m-exocortex/servitor).
Historical Neptune Linux code, installers and signed releases through 0.2.3 are
retained for compatibility and migration. See the exact scope and dependency
decision in [0.2.4 integration](docs/RELEASE_024_INTEGRATION.md).

The historical platform products are:

- **Neptune Linux** — one host-wide agent that creates automatic backups for
  multiple registered projects and uploads them to Saturn;
- **Neptune Windows** — a complete desktop application that copies selected
  local directories to Saturn's logical `sync` root. Version 1 is one-way and
  never restores remote changes to the local computer.

Neptune is a client of Kernel and Saturn. It never receives Storage Box/SFTP
credentials and never exposes a web interface.

## Implemented repository layout

- `src/Neptune.Core` contains Kernel Register verification, the SQLite journal,
  exact-byte backup spooling, resumable Saturn upload and one-way WebDAV sync;
- `src/Neptune.Linux` is the host-wide daemon and authenticated Unix-socket API;
- `src/Neptune.Windows` is the responsive landscape WPF application with isolated profiles,
  native folder selection, DPAPI-protected tokens, watcher hints and periodic
  reconciliation, tray operation, per-profile current-user autostart and a
  checksummed portable updater;
- `packaging/linux` contains the hardened systemd unit and installer;
- `packaging/windows` contains the MSI authoring and complete Windows icon family;
  `scripts/build-windows-packages.ps1` builds MSI and portable ZIP from one published payload;
- `.github/workflows` publishes platform-specific artifacts from one
  service-qualified release stream.

Build and test with the pinned .NET SDK:

```text
dotnet build Neptune.slnx
dotnet test tests/Neptune.Core.Tests/Neptune.Core.Tests.csproj -c Release --filter "Lane!=Live"
```

Multiple clients on one Windows account use separate profiles and therefore
separate protected configuration, SQLite journals and stable client IDs:

```text
Neptune.Windows.exe --profile work
Neptune.Windows.exe --profile personal
```

Neptune Windows is enrolled with a **Neptune outdoor token** created in Kernel
Settings → Security and the one-time setup code created by Saturn's
Synchronization page. The desktop client resolves only its five allowed,
non-secret discovery values through Kernel's outdoor-only endpoint, exchanges
the Saturn code for a scoped device credential, protects both credentials with
DPAPI and sends a heartbeat on every connection or sync. The permanent Saturn
credential is never shown in Saturn. Reissuing a setup code and redeeming it
rotates that individual connection without affecting other agents.

Existing production Windows profiles that predate outdoor tokens are loaded as
`legacy-service` and continue using the old Register snapshot flow so an update
does not interrupt synchronization. The UI marks them **Legacy Kernel
credential**. Opening Configure connection requires a new `neptune-v1` outdoor
token and saves the migrated profile as `neptune-outdoor-v1`; its existing
Saturn device credential remains valid. After all Windows profiles are migrated,
rotate the formerly shared Kernel service token. Linux Neptune remains an
internal server agent and continues to use its scoped internal Kernel token.

## 1. Repository and release contract

The repository publishes one `neptune-vMAJOR.MINOR.PATCH` release containing
the platform-specific manifests and artifacts below. The version sequence
starts at `0.0.1`. A plain `v0.0.1`-style tag runs verification-only CI and
cannot publish or mutate a release.

The CI workflow accepts plain `v*` tags for verification-only evidence. Only
the exact `neptune-v*` namespace invokes the platform-qualified release
workflow. Existing `neptune-linux-v*` and `neptune-windows-v*` tags remain
immutable historical records and no longer trigger publication.

| Product | Tag | Manifest | Primary artifact |
| --- | --- | --- | --- |
| Historical Linux, through 0.2.3 | `neptune-vMAJOR.MINOR.PATCH` | `neptune-linux-release-linux-x64.json` / `neptune-linux-release-linux-arm64.json` | architecture-specific `.tar.gz` |
| Windows | `neptune-vMAJOR.MINOR.PATCH` | `neptune-windows-release.json` / `neptune-windows-bundle.json` | per-user MSI and portable ZIP |

Historical Linux/Windows triplets share the qualified tag's version. From 0.2.4
the inventory is explicitly Windows-only, with no new Linux bootstrap or payload.
The manifests
declare the Neptune protocol version, artifact SHA-256, size, architecture,
minimum supported OS and immutable release URL. Release signing and verification
follow the common Exocortex trust model. One Neptune private signing key is
held only in this repository's GitHub Secrets and exposed only to the protected
release-signing jobs. CI signs every platform manifest and publishes the same
public counterpart; for Linux, the pinned public key is carried by the
already verified Updater installer, while the Windows installer carries the
same Neptune public trust. Private key bytes never enter artifacts, caches or
logs.

Kernel Register contains `volt://` references for the shared coordinates:

```text
repositories.neptune.url
services.saturn.sni
services.saturn.port
services.saturn.paths.backup_ingest
services.saturn.paths.sync
services.saturn.paths.sync_preferences
services.<project>.backup.saturn_slug
intervals.neptune.register_refresh_sec
```

The referenced Volt values for the paths are normally `/api/v1/backups` and
`/dav/sync`. They are logical
Gateway paths, not physical Storage Box paths. Kernel URL, Kernel service token,
Saturn producer/device tokens, local project endpoints and local control tokens
remain installation secrets/configuration and must not be stored in Register.
Neptune uses conditional Register reads, validates and caches the reference
snapshot, and resolves the required keys through Kernel. Resolved values remain
in memory only, so a fresh process requires available Kernel and Volt. A changed
Register snapshot affects new work; it must not redirect an upload already in
progress.

## 2. Linux topology

Normal operators do not edit the registry or token files. Neptune Linux can be
installed without a registered service using its signed release `bootstrap.sh`
or `sudo updater tui` → Neptune → Install Neptune. Its bootstrap installs or
reuses the one host Updater. A service installer also ensures one healthy
Neptune before completing its own installation. The local daemon can run with
zero projects. In Saturn Synchronization, the operator later creates a
15-minute one-time setup code. Settings → Backup → **Initialize Neptune**
enrolls that service's project without installing a second daemon.
On first host preparation, the exact-version Updater bootstrap verifies its
signed installer and obtains Neptune's pinned public key from inside that
installer. It writes `/etc/exocortex/release-trust/neptune.pem` and fails on an
existing mismatching trust key. Host checks and updates read
`repositories.neptune.url` through Updater's own scoped Kernel connection, or
use the Neptune URL saved in root TUI when the connection is unavailable.
Later typed installation verifies Neptune's
signed manifest before downloading the daemon. It never uses `scp`, a manual
release-key fingerprint or a public key downloaded beside the helper manifest.
The service backup command provides
the CLI equivalent. `neptunectl doctor`
remains available for diagnostics.

There is exactly one `neptuned` process per Linux host, even when the host runs
several Exocortex projects. Saturn does not connect back to those hosts: every
agent polls the control plane over outbound HTTPS, so no inbound Neptune port is
required:

```text
Saturn Synchronization -> desired state + command queue in Saturn
                                      ^
                                      | outbound authenticated check-in
                                      |
                                  neptuned
                                      |-> Kernel Register
                                      |-> Saturn Backup API
                                      `-> Saturn WebDAV mirror root

neptuned archive worker -> private backup endpoint -> shared recovery ZIP builder
neptuned mirror worker  -> private mirror endpoint -> raw file or bounded ZIP tree
```

`neptuned` runs as a dedicated unprivileged user. Its daemon-owned project
registry maps a stable project ID to:

- the private local backup-export endpoint;
- a per-project local authentication token;
- the Saturn producer token reference;
- the Register key containing the Saturn service slug;
- the automatic-backup enabled flag and interval in whole hours.

Each project has its own Saturn producer identity and token. One compromised
project must not consume another project's quota or write to its namespace.
The Unix socket authorizes every request by project ID and a distinct control
token. No project may inspect or modify another project's schedule, credentials
or runs.

The installer registers or updates a project without starting a second daemon:

```text
sudo neptunectl register-project <project-id> <project-env-file>
```

The same logical project may run on several servers. Give every deployment its
own Saturn identity and Register slug key, for example
`services.kernel.backup.clients.vps_a.saturn_slug`; its local registration
selects that key. Never copy one producer token to every server merely to share
a slug. Stable client IDs make retries idempotent even when several deployments
start at the same time. Saturn's per-identity `maxConcurrentRuns` still protects
against accidental overlap and may be raised when an identity is intentionally
shared during migration.

Archive and mirror workers have independent schedules, run concurrently and use
separate Saturn credentials. The registry and durable SQLite journal live under `/var/lib/neptune`; secret
references live under `/etc/neptune` with restrictive ownership. Temporary ZIP
files use a bounded private spool. Logs go to journald and must redact tokens,
headers, local sensitive paths and archive content.

## 3. Project integration contract

Every project continues to own its logical backup format and restore semantics.
Neptune does not read project databases or construct project-specific archive
members.

Each project must expose one internal, non-browser backup endpoint reachable
only from the local host and protected by its Neptune token. The endpoint calls
the **same backup builder** as the existing manual action and streams the result
as `application/zip` with a safe filename, source version, schema identifier,
byte length and SHA-256 metadata.

The two flows are therefore:

```text
Manual:    shared backup builder -> unchanged ZIP -> browser download
Automatic: shared backup builder -> unchanged ZIP -> Neptune spool -> Saturn
Restore:   either ZIP -> existing inspect/restore workflow
```

Neptune must not add members, remove members, re-compress, encrypt, rename the
archive format or otherwise transform the ZIP. The SHA-256 stored in Saturn is
calculated over the exact bytes accepted by the existing manual restore path.
Automatic backups downloaded from Saturn must restore through that path without
conversion.

This exact-byte requirement means that current plaintext ZIP profiles use a
Saturn producer identity configured with `requireEncryption=false`. Neptune must
send `encrypted=false`; falsely declaring encryption is forbidden. If encrypted
archives are introduced later, the project must change its shared manual and
automatic builder together and retain versioned restore compatibility.

The automatic run state machine is durable:

```text
scheduled -> exporting -> spooled -> run-created -> uploading
          -> verifying -> complete
          -> retry-wait / failed / cancelled
```

Before creating a Saturn run, Neptune has a complete spool file, its exact size
and SHA-256. It uses a stable idempotency key, resumes from Saturn's reported
offset after restart and removes the spool only after receiving a complete
receipt. Disabling a schedule prevents new runs but does not corrupt or silently
discard an active upload.

### Saturn Synchronization UI

The existing project **Backup** section keeps:

1. **Manual backup** — the existing `Create and download snapshot` behavior,
   unchanged;
2. **Manual restore** — the existing inspect, confirm, restore and rollback
   behavior, unchanged;
3. **Local Neptune status and initialization/repair** — status is read through
   the module adapter and a one-time Saturn code is handed only to Updater.

Saturn's top-level **Synchronization** tab manages identities, enrollment and
observation. After enrollment, the application Settings page edits its own
archive and mirror policy. Automatic runs follow that policy; the service GUI
does not expose a manual remote-run action. Neptune release checks and updates
are available in `sudo updater tui` on the host. See
[service-owned policy](docs/service-owned-policy.md).

Saturn's desired state is authoritative. Neptune retains the last applied
revision locally, so a temporary Saturn outage does not stop an already enabled
schedule. Recommended default is disabled with a 24-hour interval; minimum
supported interval is one hour. Changing the interval does not interrupt an
active run. Enabling schedules the next run; it does not silently start one.

The legacy project-local facade remains for diagnostics and compatibility;
new policy clients use `/v1/projects/{deployment}/policy` for schedules and
`GET /v1/projects/{deployment}/policy/runs` for history. The versioned
`POST /v1/projects/{deployment}/policy/runs` route forwards requests to Saturn.
The current authenticated Saturn endpoint returns 410: manual remote runs are
unsupported through this relay. Current service GUIs do not expose a manual-run
action. Legacy unversioned schedule/run writers return 426; service-facing
manual policy-run and Neptune update routes reject new requests:

```text
GET  /api/neptune/status
PUT  /api/neptune/schedule       legacy writer; rejected (426)
POST /api/neptune/runs           legacy writer; rejected
POST /api/neptune/update/check  rejected; use sudo updater tui
POST /api/neptune/update/install rejected; use sudo updater tui
```

The browser never receives a Neptune control token or Saturn producer token.
Saturn stores the versioned desired policy; the target agent receives it at
its next check-in and executes due automatic work locally.

Neptune must not replace its root-owned executable from an unprivileged daemon.
The privileged host Updater installs the verified `neptune-linux-*` release
selected from `repositories.neptune.url`. It verifies the per-architecture
manifest signature against the already provisioned Neptune trust key and then
checks the archive SHA-256, replaces the executable and systemd unit as one
rollback boundary, restarts the daemon, checks its Unix-socket health endpoint
and restores both previous files if the new daemon does not become healthy.
The unit preserves `/run/neptune` across restarts so existing container bind
mounts continue to observe the current socket. Remote update commands cross a
separate local Unix-socket bridge protected by `/etc/neptune/updater-agent.token`;
that credential authorizes only Neptune Linux replacement and cannot update
arbitrary services.

## 4. Saturn Synchronization

Saturn exposes a top-level **Synchronization** workspace instead of placing
Neptune controls in Settings. It separates Linux recovery archives, Linux
dedicated mirrors and Windows directory synchronization. The workspace lists
identities, state, usage and last successful runs; creates one-time enrollment
codes and Windows passwords; and revokes/rotates credentials. Neptune updates
are installed through `sudo updater tui` on the host. Application-owned policy controls are in each
service's Settings page.

Settings also keeps manual project snapshot download and restore. Current
interchangeable ZIP profiles remain explicitly configured with
`requireEncryption=false`.

Making the card directly visible does not weaken authorization. Creating,
rotating or revoking an identity still requires recent owner proof; list/status
remains available to the authenticated owner. One-time tokens remain visible
only in page memory and are never returned later.

## 5. Windows application

Neptune Windows is a per-user desktop application, not a Windows Service. The
current release is a self-contained portable ZIP and keeps secrets in the
current-user Windows credential protection scope. MSIX packaging and automatic
installation remain deferred until publisher signing is enabled. The user can
enable autostart for each profile independently; Neptune writes the current
portable executable path to the current user's Windows Run key and starts that
profile minimized at sign-in without requiring administrator rights.

While running, Neptune remains available in the Windows notification area. The
window close button hides it instead of stopping synchronization; the tray menu
can reopen the window, synchronize immediately, check for updates or explicitly
exit the process.

The primary window has a tested client size of **500 x 800 logical pixels** and
uses the common Exocortex visual language: square one-pixel borders and
Space Grotesk/monospace typography. Appearance independently stores the selected
dark/light theme and whether Saturn palette synchronization is enabled. When it
is enabled, Neptune obtains Saturn's accent, white and black tokens and assigns
their foreground/background roles for the selected theme. `#00A8FF`, `#FFFFFF`
and `#000000` remain the offline/local fallbacks. Every application surface is
updated through dynamic resources.

The English-only client follows Cake Proxy VPN's screen-oriented navigation
model while retaining Neptune's own visual language:

```text
+--------------------------------------------+
| Neptune                         SYNC ENABLED|
|--------------------------------------------|
| synchronization                            |
| [x] Synchronization enabled                |
| 104.2 GiB confirmed mirror size            |
|                                            |
| 1. Mirrors                                 |
| 2. Activity                                |
| 3. Settings                                |
|                                  Sync now →|
+--------------------------------------------+
```

Each secondary screen returns to the main menu. **Mirrors** owns entity
selection, per-entity enable/disable controls, confirmed byte/file counts and
manual synchronization. **Activity** summarizes the most recent confirmed
snapshot for every configured entity. **Settings** owns appearance, autostart,
Saturn enrollment and updates. The global synchronization switch pauses both
periodic reconciliation and filesystem watcher hints without deleting remote
data. Per-entity switches do the same for only that mapping.

Mirror size is not an optimistic local directory scan. Neptune records the
file count and exact local snapshot bytes only after uploads and remote cleanup
for that entity both succeed. Disabled entities retain their last confirmed
size until they are enabled and synchronized again.

Directory selection uses the native Windows folder picker. The Saturn origin
and base sync path come only from values resolved through the verified Kernel
Register snapshot and are
not editable text fields. The selected directory's final name determines its
subdirectory below the server-assigned device namespace; Neptune rejects local
name collisions before synchronization.

Each Windows profile must use its own scoped Saturn device token and a unique,
operator-selected destination such as `User PC`. Remote paths are
`sync/<destination>/<local-directory-name>/<relative-path>`. Neptune atomically
claims the destination with its stable client ID and rejects a folder already
owned by another client. Directories with the same final name cannot be added to
one profile.

Version 1 behavior is deliberately one-way:

- local creates and changes upload to Saturn;
- overwrites use Saturn versions and ETag preconditions;
- local deletion deletes the corresponding object inside the claimed Saturn
  destination, making each configured directory a one-way mirror;
- remote deletion/change never mutates local files;
- filesystem notifications are hints; periodic reconciliation and remote
  enumeration are the source of
  truth;
- locked or changing files retry after a stability check;
- junctions, symlinks and reparse points are not followed by default;
- the local SQLite journal survives restart and records upload offsets,
  checksums, mappings, retries and terminal failures.

The application, Start menu, taskbar, Task Manager, system tray, installer,
notifications and file associations use one Neptune portrait emblem rendered at
all required Windows sizes. The executable embeds a multi-resolution icon so
small notification-area glyphs do not depend on a scaled taskbar bitmap. Progress, elapsed time and ETA are displayed in the synchronization window.
Taskbar progress/error overlays are not implemented in this version. The emblem uses a full-bleed square composition without a decorative
outline, while runtime controls continue to share Saturn's current accent token.

The palette is not compiled into runtime controls. When enabled in Appearance,
Neptune reads the current device-authenticated Saturn accent, white and black
preferences from the path published in Kernel Register at connection time and
during reconciliation, then updates WPF dynamic resources.

The Windows application reads `repositories.neptune.url` and follows only the
`neptune-v*` release stream. Current portable releases are immutable
GitHub assets verified by the SHA-256 declared in the release manifest; automatic
portable updates can be started from the **Check updates** button or tray menu.
Neptune downloads the Windows release selected from the repository URL in Kernel
Register, verifies its manifest and SHA-256, replaces the application only after
the current process exits and then relaunches the same profile. Other profiles
using the same executable must be closed before replacement.

## 6. Required Saturn protocol work

Linux can use the existing Backup Ingest flow after these contract fixes:

- rename the semantic path parameter from `serviceId` to `serviceSlug`;
- advertise protocol version and maximum chunk size;
- resolve the `backups` role by its stable root ID rather than a literal path;
- allow the operator to configure `requireEncryption=false` for unchanged ZIPs.

Windows version 1 uses scoped, device-authenticated WebDAV over the existing
FileService. A future large-file optimization may add a resumable upload facade:

- capability/version discovery;
- paginated directory listing;
- create, HEAD, PATCH and complete upload operations;
- stable client idempotency key and ETag precondition;
- device-token rotation with bounded overlap;
- no Storage Box path or credential exposure.

All Saturn mutations continue through FileService, audit, versioning and
reconciliation. Neptune never talks directly to SFTP.

## 7. Implementation order and acceptance

1. Freeze Kernel Register keys and versioned Neptune/Saturn/project contracts.
2. Add the top-level Saturn Synchronization workspace and scoped identities for all three pipelines.
3. Add the shared internal backup endpoint and Neptune facade to one pilot
   project without changing its manual backup/restore behavior.
4. Implement the Linux daemon, multi-project registry, scheduler, SQLite journal
   and resumable Saturn client.
5. Extend the host Updater for the Neptune Linux release stream; expose
   install/check/update in the root TUI and read-only fleet observation in
   Saturn Synchronization.
6. Prove that a manually downloaded ZIP and an automatically uploaded/downloaded
   ZIP have the same format and both restore into a clean compatible instance.
7. Roll the integration contract through the remaining projects.
8. Implement and package the 800 x 500 Windows application, planet icon family,
   Register client, directory mappings and one-way sync engine.
9. Add Saturn's resumable device upload API before qualifying large-file Windows
   synchronization for production.

Release acceptance includes multi-project isolation, missed schedules, daemon
and machine restarts at every state, network interruption and resume, Saturn
pause/cancel, quota failures, token rotation/revocation, Register reference-cache
and broker-unavailable behavior, exact archive interchangeability, real clean restore, Windows locked
files and reparse points, long paths/case collisions, installer rollback,
accessibility at 800 x 500 and secret scans of logs, backups and release assets.

The current six-service deployment, trust, recovery and acceptance contract is documented in [Deployment readiness](DEPLOYMENT_READINESS.md).

## Unified release publication

The `neptune-v*` workflow pins third-party Actions to commit SHAs. From 0.2.4 its explicit Windows-only inventory includes MSI/ZIP, checksums, two signed manifests, payload/evidence metadata and the public key. Legacy tags retain the required Linux/Windows inventory. `scripts/verify-published-release.py` anonymously checks that the tag resolves to the tested commit, validates the complete version-specific asset inventory and compares downloaded bytes with the locally verified candidate. It verifies every required signature and Windows's embedded trust key again. A local check alone cannot satisfy the `published-assets` receipt.

Only after anonymous verification and the final Part 12 gate pass does CI attach the qualification report, verify it anonymously and promote the candidate. Hidden receipts and the final report are also retained as CI artifacts. A failed candidate remains a prerelease. Runs for one tag are serialized, and assets are never overwritten; a candidate can be reused only when its bytes match exactly. An existing final report is retained only if source/tag, policy identity and all qualification results match the current successful gate. Artifact names/downloads are scoped to the run and attempt. Each retry must rerun prerequisites and produce its own fresh receipts; rerunning only publication cannot borrow qualification artifacts from an earlier attempt. Rebuilding different bytes (including randomized signatures) or finding conflicting reports blocks promotion and requires a new qualified candidate. The real Kernel Register contract receipt remains mandatory before signing; ordinary CI success does not establish release qualification.

## Windows folder assignment and selected service pipelines

Saturn creates `sync/<Connection name>` and returns `syncRootId` and `syncFolderName` during enrollment and heartbeat. Windows has no destination-folder input; its protected profile stores the server assignment. A missing or unsafe assignment stops the client before DAV requests. The server enforces both endpoints of MOVE/COPY, prevents removal or relocation of the assigned root and denies other clients’ folders. Reissue setup for legacy unbound devices; if the name collides with an existing folder, create a new isolated connection name instead of adopting that folder. File data is retained.

Volt and Mastermind setup codes provision the selected archive/mirror capabilities. `NEPTUNE_BACKUP_AVAILABLE` defaults to true for older profiles. Mirror-only projects retain their control credential for policy and check-in but cannot run archives. See [service-owned policy](docs/service-owned-policy.md).

## Test lanes and current qualification

See [test lanes](docs/TEST_LANES.md) for baseline, native Windows, live and historical prerequisites. MSI signatures and Windows OS trust must be checked separately from portable payload integrity. A successful local build does not qualify a production install/update/rollback.

### Windows profile disk reserve

`preferences.json` supports `MinimumFreeDiskBytes` (a nonnegative 64-bit byte count). Existing profiles keep the default 40 GiB (`42949672960`). A lower explicit value changes only the local disk admission floor; negotiated data/large-job, spool and file-size ceilings remain unchanged. The selected value is captured at capability negotiation and applied through the normal owned-session resume path, preserving original work and source identities. Invalid negative stored values fall back to 40 GiB without re-enabling a paused profile or rewriting its settings.
