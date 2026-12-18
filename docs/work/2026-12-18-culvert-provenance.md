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

First milestone: optional circular roughness with source/corrugation/fallback settings,
per-candidate resolution, tailwater field sources, group-level roughness notices,
and an opt-in audit workbook from saved scenario JSON using the shared Excel exporter.
Existing explicit values and existing report formats remain supported.

Remaining work: extend parameter provenance to other shapes and project geometry, design
criteria, blockage, event inputs and all output families; provide dedicated user-readable
parameter/warning/applicability sheets, full run software/input/output manifests and
automatically generated engineering reference/manual from authoritative core definitions.
The workbook checksum currently identifies the saved JSON, not the full original run.
No numerical solver changes, source-table changes or automatic engineering acceptance.

## Validation and delivery

Selected files fetched at baseline and validated on Linux Python 3.12.16 over the installed
Ryan Tools and Ryan Culverts 26.12.8.1 distributions. Full source clone failed with an SSL
certificate-chain error; the authenticated GitHub connector remains available. The focused
configuration, integration and workbook tests passed (14). Full repository build, Windows,
and full installed-wrapper acceptance remain outstanding.

## Next action

Review the first integration PR and its CI, obtain normal-checkout validation and continue
the tracked reporting and run-manifest work on a separate coherent increment.
