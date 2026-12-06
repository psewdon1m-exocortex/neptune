# neptune deployment and recovery contract

Stage 1 in Neptune 0.2.5 preserves installation/profile paths and credentials.
Known Neptune/Hyperion release families share the existing publisher trust;
Hyperion additionally requires a signed read-only legacy-profile handoff. The
old helper retains MSI/ZIP recovery ownership, verifies the real MSI upgrade
family and refuses health/rollback if profile bytes changed. Existing 0.4.0
discovery remains usable; the new release contract pins Kernel 0.4.1. Production
Register and actual stage 2 migration are separate owner checkpoints. See the
[transition contract](docs/HYPERION_STAGE1.md).

This service-local record is subordinate to the coordinated
[Part 11 deployment profile](https://github.com/psewdon1m-exocortex/general/blob/main/PART_11_INITIAL_MULTI_SERVICE_DEPLOYMENT.md)
and the shared-agent contracts in
[Part 09](https://github.com/psewdon1m-exocortex/general/blob/main/PART_09_SERVICE_AGENTS_DEPLOYMENT_AND_LIFECYCLE.md) and
[Part 10](https://github.com/psewdon1m-exocortex/general/blob/main/PART_10_SERVICE_AGENTS_UI_AND_OPERATOR_WORKFLOWS.md).

Neptune 0.2.4 integrates the final Windows UI on the accepted 0.2.3 native
recovery/ETA implementation. New folders start paused so file/subfolder
exclusions can be configured before enabling synchronization. Existing mapping
states and profile settings are preserved. Current Windows-only release and
Kernel 0.4.0/Servitor 0.6.19 integration boundaries are recorded in
[0.2.4 integration](docs/RELEASE_024_INTEGRATION.md). Linux host functionality is
released through Servitor; the older Linux sections below describe retained
compatibility and historical deployments, not new Neptune Linux publication.

Neptune 0.1.18 pins the published Updater 0.6.17 bootstrap and install archive.
The Windows Saturn enrollment dialog now keeps its fixed title and action row
while allowing the credential form to scroll vertically on constrained displays.
The scrollbar remains visually hidden without disabling mouse-wheel or touch
panning, matching the existing Windows UI contract.

Neptune 0.1.17 pins the published Updater 0.6.17 bootstrap and install archive.
Windows profiles can now enroll through Kernel 0.3.12's dedicated
`neptune-v1` Outdoor token and `/api/v1/outdoor/resolve` endpoint. The client
requests only Saturn coordinates, synchronization paths and the Neptune release
source, rejects secrets or unexpected response keys, and binds its bounded
metadata cache to the exact Kernel origin, credential and key set. Profiles
created by older versions retain the legacy path until the operator supplies a
Neptune Outdoor token, so an update does not interrupt an active sync.

Neptune 0.1.16 pins the published Updater 0.6.17 bootstrap and install archive.
Windows sync normalizes Saturn WebDAV path segments to Unicode NFC, rejects
canonical path collisions before remote cleanup and migrates legacy upload
checkpoints without changing their idempotency identity. In-place Windows
updates preserve the selected profile, protected connection, client identity
and mappings; an existing valid connection is reused without enrollment.

Neptune 0.1.13 introduced anonymous verification of the unified Linux
x64/arm64 and Windows release inventory before promotion and recorded the exact
published Kernel 0.3.9 machine-principal contract for INT-16 before signing.

Linux archive export, dedicated Volt and Mastermind mirrors, and Windows folder synchronization are separate pipelines. The owning service edits its automatic schedule in Settings; Saturn stores the authoritative revision and Neptune applies it after check-in. Previously accepted remote commands may complete, but new manual remote runs are unavailable. A run succeeds only after the matching pipeline and receipt complete. Interrupted upload resumes the same spool and nonzero Saturn offset. Windows stores credentials with per-user DPAPI, isolates profiles, preserves Unicode names and mirrors renames/deletions; an incomplete or inaccessible local tree aborts before remote cleanup. Only Register references are cached. A new Windows identity must re-enroll protected credentials.

The 0.1.7 update preserves the Linux agent runtime directory across restarts so existing service-container bind mounts keep observing the active Neptune socket. Updater 0.4.7 installs the verified executable and systemd unit within one rollback boundary and repairs stale legacy mounts. The update retains the 0.1.6 Chronos/Laboratory pipeline and state contracts. Each pipeline resolves only its required Register metadata; unrelated head credentials remain unresolved. The Linux control loop resolves Saturn coordinates once per cycle for all projects, keeping request volume independent of the number of enrolled producers. Optional Windows sync-preferences keys may be absent in an older Register; required coordinates still fail closed. Validate actual installed versions before applying an upgrade; the local compatibility fixtures cover the previous Linux 0.1.0/0.1.1 and unified 0.1.5 state formats, including partial transfer offsets, spool files, mirror settings and completed command deduplication.

## Trust and operator prerequisites

The selected deployment profile contains Kernel, Volt, Saturn, Updater, Neptune and Gryphon. Per-host agents are reused when healthy; attaching a service does not silently downgrade or reinstall them. Root `sudo updater tui` owns shared-agent release checks and updates. Each service's Settings owns its own Neptune policy and scoped agent bindings. Jobs retain their identifiers across page reloads and must reach a verified terminal result.

Release manifests use detached RSA-PSS-SHA256 signatures with per-product private keys kept only in GitHub Secrets and exposed only to protected release-signing jobs. CI derives the public counterparts. Neptune Linux trust is pinned from inside the installer verified by Updater's exact-version bootstrap; Windows carries its own native trust. Updater creates `/etc/exocortex/release-trust/neptune.pem` before any Linux helper download and never replaces an existing mismatching key automatically. No `scp`, manual release-key fingerprint or public key downloaded beside a helper manifest is part of this trust path. Saturn also retains its Ed25519 installer signature. The six-service head bundles require Updater 0.4.3 or newer.

Populate actual Kernel/Volt coordinates and service tokens. Neptune Linux keeps its own mode-`0600` `/etc/neptune/neptune.env`; no head service may absorb it. Neptune exposes no browser login and requires no inbound public port, so `OPERATOR_CIDR` is not an authentication mechanism here. Secrets must not appear in links, responses, browser persistence or logs. Crawler directives supplement authenticated access; they do not hide public data from an uncooperative crawler. Resolve service data and generated link origins through Kernel; bootstrap trust and local loopback helper endpoints are explicit exceptions.

## Recovery boundaries

Keep the Access Key and helper-recovery passphrase separately from their archives. Main-service recovery retains user settings and application data while preserving or requiring re-enrollment of external host trust. The encrypted helper profile is controlled by Updater and contains Neptune/Gryphon state and credentials plus Updater job/rollback history. It excludes executable files, release trust keys, systemd units and head deployment environments. Install trusted software and register target heads before restoring. The bounded helper archive fails explicitly at 128 MiB expanded or 10000 files; it never silently omits data.

## Acceptance evidence

Core contract tests verify the Outdoor endpoint, exact returned-key set,
secret-value rejection, credential-bound fallback cache and cache removal after
authorization failure. Windows enrollment tests verify that new profiles never
download the full Register snapshot, while legacy profile loading remains
compatible. Release qualification checks the exact published Kernel 0.3.12
source revision before signing the unified Linux and Windows artifacts.

The seven-area policy in .github/pre-push-gate.json is required after native CI verification. Public indexing is intentionally not applicable. For an uncommitted local review run the gate with --worktree after the native checks. Gate PASS checks policy/evidence/verification linkage; it is not a substitute for executing the integration scenarios.

Qualify the connected system with real HTTP Kernel→Volt authentication, clean archives/restores, PostgreSQL and pinned SFTP, independent Volt mirror, Windows folder synchronization, network interruption/replay, signed artifact rejection, private-edge negative cases and helper installation/reuse. Record PASS, FAIL and NOT_RUN separately. Production credentials, signed publication and actual deployment remain operator provisioning operations.

See [README](README.md) for service commands.
