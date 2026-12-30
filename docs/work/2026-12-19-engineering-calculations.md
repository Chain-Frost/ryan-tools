# Engineering calculations and reporting adoption

| Field | Value |
| --- | --- |
| Status | Active |
| Owner | Unassigned |
| Created | 2026-12-19 |
| Updated | 2026-12-29 |
| Next review | 2027-01-02 |
| Baseline | Ryan Tools main 46cf27f5, improvement-opportunities fd5678b9, hydrology-datapack 9a2e2f97 |
| Tracking | [#406](https://github.com/Chain-Frost/ryan-tools/issues/406) |

## Pint-backed regional units, 2026-12-27

- The regional units API now delegates scale conversion to Pint while retaining an engineering unit-family
  check. The decision supersedes the earlier dependency-free conversion table below. Keep annual rainfall,
  storm intensity and velocity distinct. Keep probability and coordinate transformations outside this helper.
- Accept equivalent spellings automatically at regional screening and reporting boundaries. Retain explicit
  conversion for values requiring rescaling, preserving the original declaration. No result-class redesign.
- Require Pint 0.25.2 or newer. Pip resolves a compatible version on Python 3.11 and newer interpreters.
  The Windows 3.15 dependency workflow now checks the installed units API and focused regressions.
  #542 continues to track other unit import boundaries.

## Regional units review, 2026-12-26

- RT-U1 to RT-U3. Three screening modules duplicated quantity records. Pilbara and Leinster used numeric fields.
  Retain strict screening and share explicit conversions in `functions/hydrology/units.py`. Keep annual rainfall
  distinct from intensity even though both represent length per time.
- RT-U2 benchmark on Linux Python 3.12. Median of five loops of 10,000 conversions of 10,000 ha to km²,
  with units prepared outside the loop, was 53 ms for the local converter, 73 ms for Pint 0.26.2
  `registry.convert` and 180 ms for Pint quantity construction and conversion. Registry setup took 243 ms.
  These are historical scalar timings. The original implementation used a local table. See the subsequent
  Pint adoption above.
- RT-U4 to RT-U6. See [regional input and output conventions](../REGIONAL_HYDROLOGY.md). The reference case
  converts 10,000 ha and 0.3 m/year and checks 326.30079895603944 m³/s at 20 years. Preserve held rows.
- RT-U7. BoM grid and ARR87 adapters already check receipt units. Culvert project keys and uncertainty
  bounds use the solver's own unit contract. Floodway calculations distinguish unit discharge in m²/s and
  slope in m/m. TUFLOW peak reports retain source columns such as Q and V. Keep conversions at reviewed
  imports. [#542](https://github.com/Chain-Frost/ryan-tools/issues/542) tracks further qualification.

## RT18-D evidence review, 2026-12-26

[PR #533](https://github.com/Chain-Frost/ryan-tools/pull/533) merged at `26172a46` and addresses the regional workbook part of [#518](https://github.com/Chain-Frost/ryan-tools/issues/518).

- The existing TUFLOW processors retain source identity, run information and input health. Peak selection retains its policy and duration tables. No processor or persistence changes are needed for this report.
- The batch workbook now carries `Comparison.source_locator` into References by catchment, method and native ARI. The regression reads the saved workbook for calculated and blocked rows. The compact CSV and comparison-only status are unchanged.
- Under #406, [culvert audit workbooks](../CULVERT_WORKFLOW.md) now expose verified scenario inputs and saved uncertainty percentiles with separate population counts. Design assessments retain check values and ranking keys at the point of use. Reports preserve legacy runs without reconstructing missing evidence. Desktop Excel and SMB qualification remain separate.

## Regional inputs and batch comparisons, 2026-12-23

- RT25-A. Interpret legacy engineering holds consistently for catchment, slope,
  method, comparison and project inputs. A populated held row remains held.
  Check valid shared geometry for conflicts. Invalid length blocks Pilbara
  2000 and retains the direct Pilbara 2006 warning and result.
- RT26-B. Reuse Pilbara series within a single site, method and geographic
  context. The 100-site synthetic regression compares every row with the
  single-event API. It expects 200 series calls, 1,194 results and six local
  failures. Keep event-specific Kimberley rainfall separate.
- Continue independent method evidence under #406. The consolidated project
  workbook in #456 has a separate review.

## Outcome and scope

Apply the [engineering calculation standard](../ENGINEERING_CALCULATION_STANDARD.md) in bounded passes. Keep this file as the single handoff. At each pass record the PR, exact revision, evidence, remaining limitations and next action. Mark a pass complete only after its acceptance checks. Other issues own domain decisions.

## Current state

| Existing owner | Already available | What needs connecting |
| --- | --- | --- |
| [WA Datapack reader](../../ryan_library/functions/hydrology/datapack_ifd.py), #394 | The v1.2 inventory identifies the resource, schema, path and digest. The reader checks the file digest, acquisition status, 522 event-duration bands, fill and scale. The curve carries site, source ID, digest, native token, durations, depths and cautions. | `native_window` already returns row and column slices and cell area weights. Carry the selected window, geometry basis, contributing cells, weighting and packing details into an optional receipt. These depend on the request. |
| [ARR and BoM adapters](../../ryan_library/functions/hydrology/nested_storm_sources.py), #391 | Saved and live ARR Data Hub responses use PyTUFLOW. BoM files use PyRORB. Curves retain baseline, scenario, ARF and rainfall factors. | Carry available response identity, location, selected layers, loss/preburst source and overrides through exports. Keep offline replay offline. |
| [RFFE](../RFFE.md), #398 and [regional review #6](https://github.com/phantom-branch/improvement-opportunities/issues/6) | #399 exposes HTTPS retrieval, native response parsing, raw successful response bytes, batch CSVs and failure records. The regional reviewer already maps the six reciprocal labels and checks bounds. | Bind the reviewer to the maintained client with captured request, model, timestamp, warnings and interval evidence. Its previous pin was the historical standalone parser. |
| [Excel exporter](../../ryan_library/functions/excel_export.md) | Multiple sheets, column widths, dictionary, staging and safe publication. Culvert PR #401 already uses the exporter for audit workbooks. | Regional reports reuse the dictionary but write custom workbooks. Adopt the shared options once report-specific parity is established. #403 owns culvert manifest verification and publication of the entire workflow. |

## Next action

Review the reconciled [consolidated regional workbook candidate #456](https://github.com/Chain-Frost/ryan-tools/pull/456)
against #406. Verify the default consolidated project workbook and the explicit legacy report
in the installed distribution. Native Excel and SMB checks and independent engineering acceptance
remain open.

Use the [native handoff](https://github.com/Chain-Frost/ryan-tools/issues/240#issuecomment-7882066919) for workbook and filesystem checks. Compare floodway zone selections to independent project references. Keep live provider, routing and spatial qualification separate.

## Completion criteria and passes

### 1. Shared rules and event conversions

- [x] Publish the standard, register it in the development guide and link the work record.
- [x] Share AEP percent, 1 in X AEP, ARI and EY conversions. Reuse reciprocal arithmetic in ARR lookups. Provide an explicit RFFE 2016 v1 conversion while preserving the native parser and CSV schema.
- [x] Check frequent and rare event references, inverse conversions, ambiguous labels, invalid values and raw parser compatibility. Keep the standalone calculator available to copied-script users.

### 2. Extend Excel once

- [x] Compare the existing [regional reports](https://github.com/phantom-branch/improvement-opportunities/pull/42), batch workbook and #401. Identify which capabilities can already be supplied through frames and the dictionary registry.
- [x] Add only missing features to the shared writer. Evaluate optional workbook customisation before save and verification of staged bytes before publication. Cover literal text, numeric precision, grouped columns, charts and safe cleanup. Keep existing callers, CSV and Parquet behaviour unchanged.
- [x] Test identifier preservation, blank versus zero, formulas in user strings, chart series, multi-file failure and existing outputs.
- [ ] Check native Excel rendering. Coordinate workflow adoption and manifest validation with #403.

### 3. Transfer regional comparisons

- [x] Use [the comparison manual](https://github.com/phantom-branch/improvement-opportunities/blob/fd5678b9/docs/methods/regional-reference.md) and [transfer tracker #38](https://github.com/phantom-branch/improvement-opportunities/issues/38). Reconcile against current main. Move the tested functions, tests, fixtures, generated manual and drift check together (merged in #409). Import the shared frequency functions instead of copying the incubation frequency module.
- [ ] Retain the maintained RFFE and rainfall adapters. Adapt package paths and wrapper configuration. Join the project workflow to the multi-method batch and shared report without conflating source ARI with annual AEP. Keep comparison status and user selection explicit.
- [ ] Repeat the 100-site failure-isolation exercise and check installed-wheel imports without the incubation package, both supported Windows endpoints and original benchmarks. The earlier rehearsal had 777 passes and skipped GRASS and the full WA profile. Keep [source and engineering decisions](https://github.com/phantom-branch/improvement-opportunities/issues/41) visible.

### 4. Surface existing provider evidence

- [ ] #398. Replay the six RFFE labels and twelve interval limits, retain raw labels and validate missing, duplicate and unsupported events. Compare the merged client with an authorised public UI case. The earlier Four Mile Brook check covered the UI and transcribed parser output only. No private submissions in CI.
- [ ] #394 and #391. Add a compact opt-in extraction receipt using existing windows and area weights. Verify against direct native samples and polygon means, zero/missing cells and the intended 15 catchments when available. Keep #369 for live provider conventions.
- [ ] Review nested storms and loss screening with #317, #322 and #389. Trace selected scenario, duration, pattern, interpolation, nesting order, ARF, climate, preburst and effective losses. Test baseline versus adjusted rainfall and prevent double application. Preserve the distinction between contemporary IFD and calibration-era inputs.

### 5. Apply to hydraulics

- [ ] Coordinate #401, #402, #403 and #404. Reuse Ryan Culverts parameter resolution. Carry user inputs, adopted defaults, overrides, source notes when supplied, governing case and warnings into scenario, design, rating and uncertainty reports. No mandatory field surveys or source notes.
- [ ] Floodways and outlet rock protection. Reuse existing MRWA, HEC-23 and workbook table logic. Expose the applicable source, velocity band, diameter, governing zone, selected size and special-design status. Test shared edges, unsupported sizes and the single-pipe exclusion.

### 6. Extend to spatial and statistical workflows

- [ ] Catchment characterisation and spatial IFD. Carry DEM priority, CRS, outlet snapping, coverage, profile choice, slope calculation and holds. Recheck independent profiles and native routing.
- [ ] RORB ensemble and TUFLOW event summaries. Preserve original event IDs, exclusions, ties, statistic, critical duration and representative storm. Compare with existing reference runs and review chart labels against the frequency standard.
- [ ] Inventory remaining calculation entry points. Link accepted methods and open exceptions. Retire duplicate code only after compatibility tests and consumers have moved.

## Implementation checkpoints

| Pass | Delivery | Next check |
| --- | --- | --- |
| 1–2 | #407 and #408 merged. Shared frequency arithmetic and opt-in workbook verification are available. | Inspect chart rendering on native Excel. |
| 3 | #409 transfers the comparison catalogue. #419 adopts the reviewed regional workbook through the shared exporter. | Check native Excel presentation and retain held methods. |
| 4 | #410 adds optional WA native extraction evidence, ARR snapshot metadata, TUFLOW manifest evidence and a private RFFE batch record. | Confirm the published WA release and authorised project sample. Keep the live RFFE transport gate separate from offline replay. |
| 5 | #414 merged the culvert audit and publication changes. #403 closed. #443 carries the MRWA band into zone reports. | Verify desktop workbooks, actual SMB publication and representative floodway cases. |
| 6 | The [closure review helper](../../ryan_library/functions/RORB/README.md#review-critical-closure-events) preserves existing grouping, ties, source identities and exclusions. | Compare on project runs and review spatial profiles, routing, and the remaining entry points. |

Check each PR for current hosted results before merging. Avoid duplicating the project, receipt and calculation interfaces. Keep native checks separate from portable software tests.

## Validation and delivery

For each pass use focused tests and the [change matrix](../DEVELOPMENT_GUIDE.md#validation-by-change-type). Keep the manual generated from source. Verify package and smoke checks on the submitted commit. Track any external checks separately from portable test results.

## Progress

### 2026-12-19

Prepared the first pass for review. The shared functions adapt the existing regional frequency API, preserving the explicit series convention and using the same stable Poisson arithmetic as the Ryan standalone calculator. A distinct module name avoids a path collision when the incubation wheel is installed. Switch regional imports during pass 3.

Local Python 3.12.16 checks cover the frequency, RFFE, WA Datapack, nested storm source and nested storm generation test modules. 62 passed. The published WA profile replay requires the extracted v1.2 release and was skipped. The three new or extended subject guides passed link checks. The local source subset lacks the complete tracked documentation index and vendored wheel members. Verify those on the full hosted checkout.

Delivery branch `feat/engineering-calculation-standard`. No new provider requests, solver replacement, automatic design adoption or new MCP endpoint. Conversion helpers belong in the Python API. The next pass owns Excel extension and parity checks.

### 2026-12-20

Pass 1 merged in [#407](https://github.com/Chain-Frost/ryan-tools/pull/407) at
`050d9eee57fb7255c9744a4597e7ec0b992179a3`. All seven hosted jobs passed.

Pass 2 on `feat/verified-excel-workbooks` adds [WorkbookOptions](../../ryan_library/functions/excel_export.md#engineering-workbooks)
to the existing exporter. The #401 writer protects selected strings locally.
The regional batch and draft #42 use custom formatting and verification.
Use literal frame text and an optional registry, customise the openpyxl
workbook before save and verify staged bytes against saved records before
publication. Retain domain logic in the reporting modules. Remove local
escaping only after checking that literal identifiers survive unchanged.
Legacy direct creation on restricted SMB shares remains available without
options. The staged path requires hard links.

Local checks cover 55 tests including chart references for two methods,
grouping, custom definitions, literal headers and metadata, precise AEP,
failure cleanup, companion files and concurrent output. The saved file
matched the verified bytes. Recheck hosted evidence on the PR. Native Excel
rendering and live share behaviour remain unverified. No consumer migrated.

### Regional transfer

Pass 2 merged in [#408](https://github.com/Chain-Frost/ryan-tools/pull/408) at
`73c0d1a29cb3072ae8628395aa929248d904bd44`. All seven jobs passed.

Pass 3 on `feat/regional-hydrology-transfer` transfers the merged regional
library, wrappers, tests and fixtures at fd5678b9. See the [batch guide](../REGIONAL_HYDROLOGY.md).
Use the shared frequency module and verified Excel exporter for comparison batches.
The separate project report retains its existing writer. Import reviewed RFFE
points through the project manifest. Raw replay calls the installed RFFE parser
and never executes an external script. The original historical transport gate remains.
The draft workbook in improvement-opportunities#42 and native terrain bridge
remain upstream. Reconcile them separately. Preserve the source qualification
items under improvement-opportunities#41.

Local Python 3.12 source checks passed 759 tests with GRASS skipped. The
100-site case gave 1,194 flows and six local errors. A verification wheel
using the available packaged QML resources passed 756 tests outside the checkout
without the incubation package. Three historical interop cases ran in the
source check only. Use the hosted checkout for canonical packaging. Verify
Windows 3.15, native Excel and GRASS separately. Retain reviewed equation order
during migration and revisit scoped complexity exceptions with benchmark parity.

### Merged delivery and follow-up reconciliation

Passes 3–6 are merged: #409 at `93e67bc083679f907ca894ce3ef72b209550373a`,
#410 at `8e2daaf803e3bca047a87bedfc5c25326087b0b0`, #411 at
`563a6f6e1042a5397f04e4edf64fe58f200d7de1`, and #412 at
`3ad900c469cec13cc892e9a4b7ad13bb48d91dcf`. Each records seven passing hosted
jobs on its submitted head. #401 is also merged at `00b304bdbabb645e8ce0143e5d5b7302374054ff`.
The regional transfer tracker (improvement-opportunities#38) now distinguishes delivery
from native, source and engineering acceptance. The 100-site comparison and wheel
checks remain bounded; do not replace historic calibration rainfall with modern IFD.

#413 was reconciled with main at `1026d96da52ad3d5ac1ab7d859877defae4f9062`;
all eight intended delta files matched the #401 baseline before applying the reviewed
updates. Fresh hosted CI and review are required. The stacked scenario workbook change
uses shared literal text, staged publication and source-table verification instead of
local escaping. Three focused workbook tests passed on Python 3.12.16 with the installed
Ryan Tools 26.12.20.2 overlay, including no-overwrite, exact formula-like and error-like
text, numeric zero/blank, manifest verification and rejection of truncated text. Ruff
0.16.6 and focused strict Python 3.11-target Pyright passed. Full checkout/build and
native Excel/share checks still require separate verification. #403 continues to own
non-scenario reports and multi-file workflow recovery.

### Floodway zone reporting ([#443](https://github.com/Chain-Frost/ryan-tools/pull/443))

The Table 5.1 selection now carries its velocity band into the zone assessment.
The existing Markdown rock-class row shows the interval in m/s and JSON records
the bounds and endpoint inclusivity under `mrwa_protection_result.velocity_band`.
The band for specialist design is open above 6.4 m/s. Exactly 6.4 m/s retains the
tabulated 4 tonne class. Source, zone, class, thickness and applicability still
come from the existing result. Historical results without a retained interval
omit the JSON field.

In the source overlay, 86 floodway tests passed on Python 3.12, including zone
assessment, JSON and Markdown reporting, shared Table 5.1 edges and HEC-23.
Ruff and strict Pyright targeting Python 3.11 passed on the changed files.
The combined #440–#444 wheel passed verification. See the
[workstation handoff](https://github.com/Chain-Frost/ryan-tools/issues/240#issuecomment-7888075592)
for representative floodway checks.


### 2026-12-21 — Consolidated regional workbook candidate

Based on main `84ecae806c918df1e508919c5ceef48c9a27fbbf`, the new `export_consolidated` API in `regional_consolidated.py` joins the sealed project report with the existing comparison tables. It retains the project review, RFFP diagnostic, symbolic Pilbara details, rainfall sources and RFFE intervals; combines the flow results, inventory/catalogue, applicability/bounds, references, traces and dictionary; and reuses native probability charts referencing the merged event table. Matching project and batch event identities must agree in peak and probability (relative Excel tolerance 1e-14); otherwise export stops. No numerical algorithm, live provider, default workflow, design selection or MCP listing changes. See [regional guide](../REGIONAL_HYDROLOGY.md#consolidated-project-workbook).

Local reconstructed Python 3.12 regional scope: 818 tests passed, four skipped (pinned historical PR #5 source/interoperation and extracted WA IFD dataset). Includes a new synthetic RFFE/Flavell parity test and an additional Goldfields comparison test. Ruff and strict Pyright on modified Python files passed. The synthetic workbook combines 26 original tabs into 17, preserving 48/48 native summary values, 36/36 native flow rows, 30/30 comparison flow rows, 231 native trace entries, 464 comparison trace values, 184 catalogue limits and 224 applicability checks. All 17 worksheet preview ranges rendered; native Excel chart rendering remains unverified. The no-bump wheel build and canonical wheel verifier passed (SHA-256 `36aab2eef6b409ff63ee0aa5b23cf06eff0d9e124fb8dec956e4ff33d840ed44`) using reconstructed source and previously verified installed resource assets. Hosted full-checkout build, native Excel/Windows/share checks and independent engineering verification remain open. No project data or generated spreadsheet committed. Deliver as a review PR, not a merge or release.

### 2026-12-21 — PR #456 follow-up: equations and default project report

The earlier candidate head `9ccc5bc3bd9cd675c5f970abb3a5a02261cca55f` passed hosted Python CI (run 50714242696). No independent reviewer has approved it yet. The follow-up makes the consolidated format the default in the project API and wrappers, stages the report before publication, retains the original evidence manifest separately, binds the report in the final completion manifest, and retains explicit legacy mode. Additional reviewed BatchSite inputs can be supplied through the Python project API; shared valid geometry must match the original project. No inferred regions, provider requests or design-flow adoption.

Method notes now explains Leinster, Kimberley, Wheatbelt and every available ARR1987 IFM/PRM branch. Shared branches and common symbolic terms are documented once; source constants/factor nodes are listed against their events, including interpolation rules and held source limitations. No calculation kernel was changed. Scope: 805 passed, five skipped in the local reconstructed regional/wrapper suite (historical source interop, extracted WA IFD and GRASS bridge not present); strict Pyright and Ruff passed on changed Python files. Test the hosted full checkout on the submitted head. Synthetic matched-selection workbook retains all 16 other sheets' exact cell values and has 227 Method notes rows (17 tabs total).

Published catchment replay: Flavell (2012), [Design flood estimation in Western Australia](https://doi.org/10.7158/13241583.2012.11465400), Table 11 p.13, eq.35. Using rounded published geometry and no assumed coordinates, rainfall or RFFE data, default workflow gives 2.192, 6.190 and 16.162 m³/s for Leinster study catchments 3, 9 and 10 at source ARI 20. Paper RORB estimates 2.13, 6.43 and 15.64 m³/s; differences +2.90%, -3.73%, +3.34%. These are calibration-study model estimates, not independent observed flow validation or acceptance thresholds. Results remain comparison-only. Native Microsoft Excel/Windows and share checks, independent observed-flow validation in other regions, engineering source qualification and independent review remain open. No real project data transmitted. Keep PR unmerged until reviewed and approved.

### 2026-12-21 — Step 3: reviewed regional method selection

The consolidated project accepts a pinned, versioned `regional_selection` file
with per-catchment reviewed coverage and boundary distances, project radius and
independent method-specific physical reviews. Shared geometry and MAR come from
the sealed handoff. Historical rainfall reuses the original pinned ARR1987
receipt and curve qualification at exact method durations; no provider requests,
automatic coordinate-to-region assumptions or fabricated input substitutes.
Existing independent screening traces are not promoted to numerical results.
Every catchment has a decision for all 32 implemented local method variants in
the existing Method Applicability sheet. Nearby results remain comparison only
in Flow Results; they do not enter the summary or charts. An explicit nearby
Pilbara result may supplement a native geographic refusal without overwriting
its original status, and disagreements with other holds still fail closed.

Synthetic workflow test covers Pilbara, ARR1987 IFM/PRM, Leinster, Kimberley,
Wheatbelt, held geometry and unknown regions: 192 selection decisions for six
catchments. A separate zero-distance crossing case checks that the original
native Pilbara refusal is retained, nearby results are omitted from charts,
and a held catchment cannot be enriched. Tampered selection evidence is refused.
The reconstructed regional suite passed 806 tests with five skips before the
additional fringe regression; both new end-to-end tests passed together.
See the [regional guide](../REGIONAL_HYDROLOGY.md#reviewed-regional-selection-step-3).
Actual reviewed region polygons, representative real catchment evidence,
native Excel/Windows, current-head hosted CI and independent review remain open.
Do not infer engineering approval or merge without review.

### 2026-12-23 — PR #456 candidate boundary review and main reconciliation

The candidate-boundary implementation at
`6624345395bf5a35d65977dd5bdc254e96256080` reads pinned GeoPackages without
modifying geometry or original attributes, records full-polygon overlap and
approximate projected proximity, and reports candidate decisions separately from
approved method selection. See the [candidate boundary review guide](../methods/regional-boundary-review.md).
The first hosted run (50998244330) failed the documentation-index preflight
because that guide was not indexed; subsequent hosted suites did not run.

The earlier reconciliation used main
`ad5e597a2f34e51efa0b8010733675aabc3af431`, preserving both parents and all
upstream changes. The sole directly overlapping path was this work register's
index; retain the main register entries and the regional review row. Register
the candidate guide in the central documentation index and link it from the
regional guide. No calculation code, test fixtures, configuration schema,
candidate approval status or raw GIS data changed in this reconciliation.

Local reconstructed checkout (exact PR files and fetched main regional/shared
dependency changes) on Linux Python 3.12: 657 regional tests passed, four
skipped; a further 165 source, frequency, RFFE and handoff tests passed, one
skipped. The unrelated global test-data submodule gate was omitted
(`--noconftest`); no full-checkout or installed Windows acceptance is claimed.
Ruff lint/format and strict Pyright on the changed production files passed.
Scoped documentation links and the new index entry were checked using the
repository checker. Require full hosted CI on the reconciled head, maintainer
review, native Excel/Windows/share checks and independent approved geographic,
rainfall and catchment evidence. Release and design adoption require separate authorisation.

### 2026-12-23 — PR #456 strict typing follow-up

[Hosted run 51205289188](https://github.com/Chain-Frost/ryan-tools/actions/runs/51205289188)
passed eight jobs (including preflight, packaging and runtime suites); the
Windows Python 3.14 Policy job reported 25 errors in the candidate boundary
orchestrator and its tests. Remove wheel-dependent Fiona ignore comments by
using the existing read-only vector protocol at the external API boundary.
Give the fixture writer, polygon fixtures, audit assertions and mocked
geometry replay explicit types. Do not weaken Pyright policy, remove tests,
change calculation logic or activate candidate geography.

Linux Python 3.12 source-only validation: Pyright 1.1.414 reports zero errors
and warnings on both changed Python files; Ruff lint and format pass.
All 38 regional integration tests pass with the unrelated global test-data
submodule gate omitted (`--noconftest`); retain the existing Shapely
deprecation warnings. No-bump wheel build and canonical verification pass
on the reconstructed checkout. This is not native Windows or Excel acceptance.

Incorporate main `47196ce5e72f3d2d4663d2212405484d6f913ea4` without
force-pushing; preserve the independent PO cache changes and both work-register
entries. Require the exact new head's hosted Policy and runtime results before
declaring CI resolved. Engineering and workstation acceptance gates remain open.


### 2026-12-29 — Reconciliation after the package split

[PR #456](https://github.com/Chain-Frost/ryan-tools/pull/456) at
`e23c562bdcf5710e569178ca6ce9dc75f2e6376a` was reconciled against Ryan Tools main
`82cbb856ca1a0df6833c34d082c1af2ddff748f4`. The project checks hash the
installed hydrology implementation consistently before calculation and after
reporting, including when a compatibility import resolves to its owner after
first use. The manifest retains its existing component keys and also binds the
specialist methods, rainfall adapters and units used by partially forwarded
packages. The integration retains the current supplied and effective units,
source locators, dictionary and both project-report formats. Legacy RFFP
comparisons retain their original event bases and comparison-only status.

Linux Python 3.11 passed 177 targeted tests with two optional skips. The
Python 3.15 project and wrapper suite passed 55 tests with one optional GRASS
skip. Strict Pyright and the pinned Ruff checks passed on the changed files.
The no-bump consumer wheel built and passed the package verifier.

Hosted checks of the reconciled head, native Windows with Excel, SMB output
publication and independent review of authorised geographic, rainfall and
catchment evidence remain open.
