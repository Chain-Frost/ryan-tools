# Logical TUFLOW check GeoPackage comparison #309

## Current delivery status — 2026-12-20

**Status:** Merged report-only software; project/UNC gate open.

**Next review:** 2027-01-03 or when the specified evidence or owner decision becomes available.

[#358](https://github.com/Chain-Frost/ryan-tools/pull/358) formally merged via #387 at `3c97400c`; [main CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/50569686631) passed. #309 remains open for genuine project and UNC qualification; no deletion/restoration of logical matches or production equivalence is claimed.

The record below preserves the original implementation, testing and review history. Earlier statements such as “draft”, “no main merge”, planned review dates and then-current tasks are historical and superseded by this reconciliation; no new native test or release is asserted.

## Historical evidence (prior checkpoints)

| Field | Value |
| --- | --- |
| Status | Active |
| Owner | ChatGPT / maintainer |
| Created | 2026-11-29 |
| Updated | 2026-11-29 |
| Next review | 2026-12-06 |
| Baseline | `codex/issue-309-gpkg-logical-equivalence` from `500feb7eca4389b3a32cbfda1cf90a1029b70a5c`; draft PR #358 |

## Outcome and scope

Implement the first safe stage of [ryan-tools issue #309](https://github.com/Chain-Frost/ryan-tools/issues/309): read-only logical comparison for TUFLOW check GeoPackages, distinct reporting from byte-identical duplicates, and anonymised focused regression fixtures. Logical matches must remain outside deletion proposals and byte-identical recovery.

## Current state

The standalone checker now has a read-only comparator using a single filename-derived `TPnn` token, a trailing `_Check` filename suffix rule, and one-to-one layer-prefix mapping. It validates GeoPackage identity and timestamps, requires supported content types and extensions, compares normalized SQLite schema and metadata, and performs a typed disk-backed multiset comparison that preserves NULLs and duplicate rows. GeoPackage geometry headers/SRS/envelopes are validated and geometry payloads are normalized through Shapely WKB.

Fresh scans report logical matches and unproven pairs separately. Existing byte-identical hashing, deletion proposal, apply and restore paths remain the only mutation paths. Documentation identifies the explicit exclusions and report-only boundary.

No trigger-file contents were available or compared; the issue explicitly records that their equivalence is unproven. This implementation does not infer anything about those files.

## Next action

Obtain hosted checks and independent review on [draft PR #358](https://github.com/Chain-Frost/ryan-tools/pull/358). Windows/UNC acceptance and any future recovery design remain separate follow-up gates.

## Completion criteria

- [x] Focused anonymised tests cover equivalent content with differing TP names/timestamps and physical sizes, geometry/attribute/schema/CRS differences, NULLs, duplicate rows, missing/extra or ambiguous names, unsupported metadata, Unicode/space paths and batches beyond one read chunk.
- [x] Comparator failures cannot be reported as equivalent; files are opened read-only and mutation remains byte-duplicate-only.
- [x] Focused pytest, Ruff, strict Pyright on the modified script and documentation checks pass in the available Python 3.12 environment.
- [x] Changes are published in draft [PR #358](https://github.com/Chain-Frost/ryan-tools/pull/358); the PR states validation and platform limitations.
- [ ] No logical-match deletion/restoration is enabled.

## Validation and delivery

Validation on the available Python 3.12 runtime: 57 focused script tests passed (one unrelated pytest deprecation warning); Ruff format/check passed; strict Pyright on the modified script passed with zero errors; Python compilation and the documentation checker passed. Synthetic fixtures were used. Python 3.14, Windows, actual UNC/SMB GeoPackages and the issue's project files have not been exercised. Draft PR #358 is published and updated through the final report and sidecar fixes; hosted checks and independent review are pending.

## Progress

### 2026-11-29

Rebuilt from the current `main` because the previous local branch/commit no longer existed and GitHub had no matching branch. Added the comparator, report-only integration, anonymised fixtures and user documentation. The previous issue-specific sample files remain unavailable; no equivalence claim is made about them.

Committed validated changes as `c91e2e1`; push and draft PR are next.

Published the feature through the authenticated GitHub connection after `git push` failed because this checkout has no credential provider. Draft PR #358 is open; no merge was performed.

A final report-only correction omits the logical-comparison section in saved-proposal apply reports, where no logical scan runs. Added a regression; the focused suite now passes 56 tests.

The comparator also rejects SQLite `-shm` files alongside WAL and journal sidecars; its anonymised regression passes. The focused suite now passes 57 tests.

## 2026-12-04 combined review correction

A scratch SQLite control reproduced WAL and SHM creation beside a cleanly
closed WAL database even when opened with mode=ro. The comparator now checks
the raw SQLite header and sidecars before connecting and again after comparison;
only quiescent rollback-journal inputs are supported. Do not compare active
writers or assume metadata checks constitute a lock against external edits.
Geometry normalisation uses the installed Shapely/GEOS default supported
serialization dimension with ISO WKB and verifies the original and serialized
geometry type/dimension sequence (including collection children). Unsupported
measured dimensions fail closed, not as equal after dropping ordinates. Added
clean-WAL source preservation, XYZ byte-order/elevation and lost-M controls.
Native project and actual UNC qualification remain outstanding.
