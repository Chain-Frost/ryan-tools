# Logical TUFLOW check GeoPackage comparison #309

| Field | Value |
| --- | --- |
| Status | Active |
| Owner | ChatGPT / maintainer |
| Created | 2026-11-29 |
| Updated | 2026-11-29 |
| Next review | 2026-12-06 |
| Baseline | `codex/issue-309-gpkg-logical-equivalence` from `500feb7eca4389b3a32cbfda1cf90a1029b70a5c`; implementation commit `c91e2e1` |

## Outcome and scope

Implement the first safe stage of [ryan-tools issue #309](https://github.com/Chain-Frost/ryan-tools/issues/309): read-only logical comparison for TUFLOW check GeoPackages, distinct reporting from byte-identical duplicates, and anonymised focused regression fixtures. Logical matches must remain outside deletion proposals and byte-identical recovery.

## Current state

The standalone checker now has a read-only comparator using a single filename-derived `TPnn` token, a trailing `_Check` filename suffix rule, and one-to-one layer-prefix mapping. It validates GeoPackage identity and timestamps, requires supported content types and extensions, compares normalized SQLite schema and metadata, and performs a typed disk-backed multiset comparison that preserves NULLs and duplicate rows. GeoPackage geometry headers/SRS/envelopes are validated and geometry payloads are normalized through Shapely WKB.

Fresh scans report logical matches and unproven pairs separately. Existing byte-identical hashing, deletion proposal, apply and restore paths remain the only mutation paths. Documentation identifies the explicit exclusions and report-only boundary.

No trigger-file contents were available or compared; the issue explicitly records that their equivalence is unproven. This implementation does not infer anything about those files.

## Next action

Push the validated commit and open a draft PR linked to #309. Obtain independent review before any consideration of a logical recovery design.

## Completion criteria

- [ ] Focused anonymised tests cover equivalent content with differing TP names/timestamps and physical sizes, geometry/attribute/schema/CRS differences, NULLs, duplicate rows, missing/extra or ambiguous names, unsupported metadata, Unicode/space paths and batches beyond one read chunk.
- [ ] Comparator failures cannot be reported as equivalent; files are opened read-only and mutation remains byte-duplicate-only.
- [ ] Focused pytest, Ruff, strict Pyright on modified Python files and documentation checks pass.
- [ ] Changes are committed and pushed on the feature branch; a draft PR is open and accurately states limitations.
- [ ] No logical-match deletion/restoration is enabled.

## Validation and delivery

Validation on the available Python 3.12 runtime: 55 focused script tests passed (one unrelated pytest deprecation warning); Ruff format/check passed; strict Pyright on the modified script passed with zero errors; Python compilation and the documentation checker passed. Synthetic fixtures were used. Python 3.14, Windows, actual UNC/SMB GeoPackages and the issue's project files have not been exercised. Implementation commit `c91e2e1` is local and not yet pushed.

## Progress

### 2026-11-29

Rebuilt from the current `main` because the previous local branch/commit no longer existed and GitHub had no matching branch. Added the comparator, report-only integration, anonymised fixtures and user documentation. The previous issue-specific sample files remain unavailable; no equivalence claim is made about them.

Committed validated changes as `c91e2e1`; push and draft PR are next.
