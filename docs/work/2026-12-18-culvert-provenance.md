# Culvert provenance and audit reporting

<!-- check-work-register -->

| Field | Value |
| --- | --- |
| Status | Complete — scoped audit software merged |
| Owner | ChatGPT |
| Created | 2026-12-18 |
| Updated | 2026-12-26 |
| Next review | — |
| Baseline | main `922927a26bad1272d7a008109c289f2b6e471f2f` |

## Outcome and scope

Use the existing Ryan Culverts resolver; explicit roughness is always authoritative.
Match the engineering auditability of
[regional methods PR #29](https://github.com/phantom-branch/improvement-opportunities/pull/29)
and [PR #40](https://github.com/phantom-branch/improvement-opportunities/pull/40)
without duplicating hydraulic calculations or material tables.

## 2026-12-26 — RT27-G reconciliation

[#414](https://github.com/Chain-Frost/ryan-tools/pull/414) merged at
`64a7c9355692ba085b791f2c41d5ebc5d287b137`. GitHub confirms successful
[final-head CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/50627725859)
at `b22d1be441c2c851633d7994c9ee6a705c75a3c4` and
[main CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/50632742929).
#402 and #403 are closed completed; #405 and #418 are delivered in the stack.
The original implementation and validation history below is retained. Further
consumer evidence belongs to #406/#518, and representative Excel/share and
physical hydraulic qualification remain separate. No desktop, share or solver
acceptance was repeated here.

## Historical implementation state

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

Remaining work is tracked by [#402](https://github.com/Chain-Frost/ryan-tools/issues/402) (optional user-supplied source notes and adopted parameter trace; no mandatory field-level provenance) and
[#403](https://github.com/Chain-Frost/ryan-tools/issues/403) (non-scenario audit workbooks and transactional
publication/recovery).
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
passed 115 tests on the Linux overlay. Hosted Windows acceptance must be confirmed at the new head.
Core #47 passed hosted CI at `16d520da1041b4e4abc6940512eadb0123978347` and is ready for review.

## Historical next action

#401 merged at `00b304bdbabb645e8ce0143e5d5b7302374054ff` with seven passing hosted jobs.
#413 is reconciled against main at `1026d96da52ad3d5ac1ab7d859877defae4f9062` and awaits fresh CI/review.
The stacked follow-up adopts the existing WorkbookOptions literal and verification path; three focused audit tests
pass on Python 3.12.16 over Ryan Tools 26.12.20.2, with the exact shared exporter blob preserved. Ruff and
focused strict Pyright pass. Confirm hosted package and Windows tests. Continue #403 with design, rating,
uncertainty and interrupted-publication recovery; native Excel and SMB checks are separate.

### 2026-12-20 – #403 implementation candidate

#413 merged at `a2a6c39e`, #402 closed. #414 was reconciled at `d24cb948` and awaits fresh CI. The stacked #403 candidate adds sealed-design, rating and uncertainty audit workbooks and non-overwriting staged run publication. Actual wrapper report tests passed individually on Python 3.12.16; the four focused publication cases ran before the combined process was terminated. Subsequent executor disconnection prevented final formatting, strict typing, full build and complete suite verification. Candidate was reconstructed through GitHub and requires exact-head hosted verification; no native Excel/SMB acceptance claim. Retain #403 until all gates pass.

### 2026-12-20 – #405 reconciliation with #418

Exact-head hosted CI passed for #414 (`2d3e6746`) and #418 (`f9d60699`).
Reconcile #405 with #418's shared workbook and exclusive publication implementation, preserving both
PR histories and avoiding duplicate reporting/publication code. Retain the four #405 rating
result/serializer/orchestrator/test blobs: actual solver group roughness, selection basis, references
and notices, without extra solves. Use #418's no-overwrite policy rather than #405's replacement
protocol; add interrupted-cleanup regression and correct the old overwrite documentation.
Optional upstream detailed point-level evidence is Ryan Culverts #48, independently tracked.

Linux Python 3.12.16 installed-source overlay (Ryan Tools 26.12.20.2, Ryan Culverts 26.12.20.1):
21 focused audit, rating, publication and wrapper tests passed; the expanded publication module
passed five tests, adding one failed-cleanup case (22 distinct tests). Ruff lint and formatting
passed. Fresh hosted package, strict typing, Windows and review gates are still required for
the reconciled #405 head; native Excel/SMB acceptance remains separate. Retain #403 until the
stack passes and merges; preserve Git history by merging #405 into #418 before the latter lands.

### 2026-12-20 – stack integration

#405 exact-head independent review passed, and its 22 focused Linux tests and Ruff checks passed in the preceding session. No separate hosted run appeared on the stacked PR. Squash-merged into #418 at `0b849f28` (repository prohibits merge commits through the PR merge endpoint). Regional workbook #419 has merged. Reconcile the entire culvert stack against main `89b27cf224d0b07a70bd01d87ac4550701312031` with only the fourteen intended paths changed; retain all main-only files and both programme register rows. Final integrated main-target CI and review are required before merging #414 to main. Native Excel/SMB remains separate; #48 is not a gate.

### Final integration review corrections

At `f7992bcc`, local 124 culvert tests passed; hosted policy flagged workbook row tuple typing, and independent review identified interruption immediately after hard-link creation but before tracking the published name. Track attempted links before creation; only clean up owned links and retain the pending marker if ownership or cleanup cannot be confirmed. Add scenario-first-link interruption fault injection and type-safe workbook row maps. Local exact-source overlay: 125 culvert tests passed, Ruff 0.16.6 and scoped strict Pyright (including tests) passed. Await fresh hosted checks and independent review before main merge.
