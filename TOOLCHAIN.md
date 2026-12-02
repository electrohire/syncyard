# Toolchain pins (spec-kit + AEE)

Owner ruling, 2026-12-02 (Syncyard chat, approving the slop
audit's enforcement plan): Syncyard pins the currently verified
toolchain set. This supersedes, for this repo, both the
2026-11-26 fleet pin hold (specify-cli 1.2.6) and the track-latest
line — the defect the audit found was two coexisting records with
none stating which governs Syncyard. This file is that record.

| Component | Pinned version |
|---|---|
| specify-cli | 1.4.1 |
| AEE engine (`aee`) | 1.6.0 |
| spec-kit-aee extension | 1.7.0 |
| spec-kit-evaluator extension | 1.1.2 |

The extensions are vendored under `.specify/extensions/` at the
pinned versions; `.specify/init-options.json` and
`.specify/integration.json` carry the specify-cli pin. CI installs
the pinned specify-cli and engine before running the enforcement
gates (see `.github/workflows/ci.yml`, job `aee-enforcement`).

Changing a pin is a deliberate act: update this file, the two
`.specify/*.json` pins, and the CI install step in the same
change, and record the change in CHANGELOG.md.
