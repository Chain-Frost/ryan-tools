# Culvert provenance and audit reporting

| Field | Value |
| --- | --- |
| Status | Active |
| Owner | ChatGPT |
| Created | 2026-12-18 |
| Updated | 2026-12-18 |
| Next review | 2026-12-25 |
| Baseline | main `922927a26bad1272d7a008109c289f2b6e471f2f` |

## Outcome and scope

Use the existing Ryan Culverts resolver; explicit roughness is always authoritative.
Match the engineering auditability of
[regional methods PR #29](https://github.com/phantom-branch/improvement-opportunities/pull/29)
and [PR #40](https://github.com/phantom-branch/improvement-opportunities/pull/40)
without duplicating hydraulic calculations or material tables.

## Current state

Implemented in [PR #401](https://github.com/Chain-Frost/ryan-tools/pull/401): optional circular roughness with
source/corrugation/fallback settings, per-candidate resolution, source references for explicit values in every
supported shape, tailwater field sources, group-level roughness notices, crossing definitions in result JSON,
and an opt-in audit workbook using the shared Excel exporter. Dedicated inputs, adopted parameters, warnings and
applicability, trace, reference and metadata sheets are included. Solve/analyse/compare publish a manifest last
with effective configuration and output digests; the workbook rejects mismatched results. Existing explicit values
and report formats remain supported.

[Ryan Culverts #47](https://github.com/Chain-Frost/ryan-culverts/pull/47) generates the engineering parameter
manual from public records in MkDocs; no copied parameter constants.

Remaining work: add field-level source reference inputs for project geometry, design criteria, blockage and event
input datasets with original file checksums; extend the scenario manifest/report contract to design, rating and
uncertainty output families. The present digest binds the effective project record, not the original input bytes.
Dedicated numeric design acceptance criteria checks remain distinct from solver notices.
No numerical solver changes, source-table changes or automatic engineering acceptance.

## Validation and delivery

Selected files fetched at baseline and validated on Linux Python 3.12.16 over the installed
Ryan Tools and Ryan Culverts 26.12.8.1 distributions. Full source clone failed with an SSL
certificate-chain error; the authenticated GitHub connector remains available. The focused
configuration, integration, workbook and wrapper smoke tests passed (24). Ruff 0.16.6 and strict Pyright using
the actual repository configuration (Python 3.11 target) passed for changed Python files. The initial hosted
Policy check identified two strict typing findings, now fixed and verified locally. Full repository build, Windows,
and full installed-wrapper acceptance remain outstanding.

## Next action

Review both PRs and their final CI; obtain normal-checkout validation and review remaining project-input custody
and non-scenario outputs as the next increment.
