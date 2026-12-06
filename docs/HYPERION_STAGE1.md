# Neptune 0.2.5: Hyperion transition bridge

This is stage 1. The repository, tags, MSI/ZIP family, application name, default
install directory, profile paths, DPAPI scope, identities and settings remain
Neptune. Existing profiles need no conversion, re-enrollment or token regeneration.
Historical reports and signed releases are not renamed.

## Discovery and trust

Retained Neptune Outdoor credentials still resolve `repositories.neptune.url`
through the deployed Kernel contract. Stored `hyperion-outdoor-v1` credentials
use `repositories.hyperion.url`; both use the scoped Outdoor API. Editing such
a connection preserves its credential kind. Authentication 401/403 never causes
a fallback to the other key, an unrestricted snapshot or another repository.

The updater recognizes only canonical three-part `neptune-vX.Y.Z` and
`hyperion-vX.Y.Z` tags. Hyperion starts at 0.3.0. Tags, manifest names, schema,
product and executable must form a known pair under the existing publisher key.
Drafts, prereleases, downgrades and unknown product families are excluded.
Installed updates require the retained genuine previous signed MSI. Both
installers pass default Windows Authenticode verification; their actual MSI
ProductName, ProductVersion and stable UpgradeCode are inspected read-only.
The bridge installs no new root certificate.

## Required stage 2 package contract

A future `hyperion-windows-bundle.json` uses
`exocortex.hyperion.windows-bundle.v1`, product `hyperion-windows`, runtime
`win-x64`, the ordinary strict compatibility/variant bounds and this signed field:

```json
"transition": {
  "schema": "exocortex.neptune-hyperion.transition.v1",
  "from_product": "neptune-windows",
  "minimum_neptune_version": "0.2.5",
  "executable": "Hyperion.Windows.exe",
  "health": "legacy-profiles-readonly-v1",
  "profile_layout": "neptune-v1",
  "target_layout": "retain-install-directory"
}
```

The upgrade retains the original INSTALLDIR, including custom paths. Fresh
Hyperion installations may later use a new default; the bridge does not move an
MSI-owned directory. The future MSI uses ProductName `Hyperion Windows`, the
existing UpgradeCode `{D75C847C-C5AA-5E77-BC1F-24495C372245}` and the existing
component/upgrade compatibility contract. Stage 2 must verify real MSI ownership
and rollback against its actual package.

The retained Neptune helper owns apply/recovery for both formats. A portable
candidate is extracted again from the digest-verified archive at apply, so the
temporary extracted copy is not authority. Product/executable identity is stored
in the journal; old journals retain Neptune defaults. The helper launches the
declared executable with `--profile`, `--update-health <token>` and, for Hyperion,
`--update-origin <original-install-directory>`. Before acknowledging, the future
runtime validates **all legacy profiles read-only**, creates only the matching
journal health receipt and exits zero without starting sync or migrating profiles.
The helper rechecks the complete profile fingerprint before accepting health.
A changed/unknown baseline blocks automatic rollback and retains recovery data.
Failed health restores the genuine prior payload/MSI; a successful terminal
receipt permits normal launch. Actual migration must also fence a subsequent
manual attempt to put an old writer over the new profile layout.

The new profile directory, settings/credential migration, canonical process names,
repository rename and new Register values belong to stage 2 and need qualification
against authentic bytes. A synthetic future-product fixture only tests the
handoff contract, not the future runtime.

## Owner deployment checkpoint

Deploy compatible Kernel 0.4.1 and Saturn 0.2.20 before the repository switch.
Keep `repositories.neptune.url` and `repositories.hyperion.url` during migration;
both point at the owner-approved canonical repository after its rename. Do not
delete the legacy key until retained clients have been accounted for. Existing
Saturn device/root registrations remain. Publication does not change production
Kernel Register.
