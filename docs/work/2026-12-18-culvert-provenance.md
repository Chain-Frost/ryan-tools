# Culvert provenance and audit reporting

| Field | Value |
| --- | --- |
| Status | Active |
| Owner | ChatGPT |
| Created | 2026-12-18 |
| Updated | 2026-12-19 |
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
applicability, trace, reference and metadata sheets are included. All six execution commands publish a manifest
last with effective configuration, execution selections, software versions, original project/event file SHA-256
and byte counts, and output digests; the scenario workbook rejects mismatched results and exposes input receipts.
Existing explicit values
and report formats remain supported.

[Ryan Culverts #47](https://github.com/Chain-Frost/ryan-culverts/pull/47) generates the engineering parameter
manual from public records in MkDocs; no copied parameter constants.

The follow-up scope in [#402](https://github.com/Chain-Frost/ryan-tools/issues/402) is deliberately limited to
existing optional input source descriptions and adopted parameter evidence. No field testing, survey verification
or mandatory per-field source schema is required. The user clarified that no field testing will occur.
[#403](https://github.com/Chain-Frost/ryan-tools/issues/403) adds audit workbooks for design, rating and
uncertainty, verifies complete saved output sets, and stages publication with rollback and a fail-closed
pending marker. Rating retains the actual adopted roughness selections from the solver crossing;
the reduced rating point contract does not provide detailed per-point loss/convergence traces.
Dedicated numeric design acceptance criteria checks remain distinct from solver notices.
No numerical solver changes, source-table changes or automatic engineering acceptance.

## Validation and delivery

Selected files fetched at baseline and validated on Linux Python 3.12.16 over the installed
Ryan Tools and Ryan Culverts 26.12.8.1 distributions. Full source clone failed with an SSL
certificate-chain error; the authenticated GitHub connector remains available. The focused
configuration, integration, workbook and wrapper smoke tests passed (24). Ruff 0.16.6 and strict Pyright using
the actual repository configuration (Python 3.11 target) passed for changed Python files. The initial hosted Policy check identified two strict typing findings, fixed and verified.
Hosted Windows 3.11 then identified a legacy crossing definition serialization mismatch; absent optional roughness
source records are now omitted while supplied sources are retained. The expanded Linux overlay suite passed 47 tests
including ellipse, design, event import and all manifest output families. Ruff and strict Pyright passed for
changed runtime files. The subsequent hosted run passed Ruff, Policy, Package and POSIX checks, but a legacy
internal uncertainty helper call lacked the new optional input-artifact parameter. Restored that calling
convention; the expanded culvert suite (all 15 test modules observed at the hosted boundary and wrapper)
passed 115 tests on the Linux overlay. Hosted CI run 50285288144 passed every job on exact head
`0b59e03ffe581d011687ef63790cdc7d4f3818d5`; #401 is ready for review (#404).
Core #47 passed hosted CI at `16d520da1041b4e4abc6940512eadb0123978347` and is ready for review.

The follow-up changes passed 124 focused culvert tests on the Linux overlay, including all four report
families, optional source notes, changed output refusal, staging failure, successful replacement, rollback,
and retained-marker refusal when rollback fails. Ruff and strict Pyright passed. Hosted CI and the normal
package build remain the authoritative acceptance gates. Existing MCP catalogue already exposes the
maintained culvert wrapper; no new MCP endpoint is needed.

## Next action

Verify the follow-up PR's hosted CI; review #401, core #47 and the follow-up in dependency order.
