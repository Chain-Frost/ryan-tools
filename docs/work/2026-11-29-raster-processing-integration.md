# Raster processing integration (WP-A)

| Field | Value |
| --- | --- |
| Status | Implementation candidate; acceptance pending |
| Owner | WP-A / integration coordinator |
| Created | 2026-11-29 |
| Updated | 2026-12-26 |
| Next review | 2027-01-09 |
| Baseline | main `500feb7eca4389b3a32cbfda1cf90a1029b70a5c` |
| Integration branch | `integration/raster-processing-wp-a` |

## Delivery

- PR #325 exact original head `3d1d3858b07ec35593510c4026ca6af9440204eb` is retained as a merge parent of `8c0f6f4f2dcb81de2dbb003b8e3ab4126812a1e1`. Preserve performance, source output, current metadata and Python 3.11 type aliases.
- PR #207 exact original head `c7d063502e43391560fdd877e117cc6bcd064faf` is retained as a merge parent of `21bf0383b5fbd86626542dc9943e10af9cab8846`. Integrate raster-only changes. Do not revert POMM from WP03/#267/#251, official Rasterio typing or current NoData semantics.
- #333: opt-in canonical north-up view via bounded row-reversed value and mask reads; preserve exact affine matching, TP and duration provenance. Implementation commit `3da25ed4b27068300cdc750b376e6bd89f1efd27`.
- #343: separate roots, explicit policy, five-result-type original-run preset, shared raster engine, read-only dry-run and selection manifest, catalogue discovery. Implementation commit `f1970735b25b3259196405ec24dba75b0a6af9a4`.
- #328 stays deferred; no automatic input staging, copying, conversion or extensive new SMB optimisation.
- #119 remains separate: shared GDAL/helper/package reconciliation on its own branch after WP-A integration; existing contributor/RTIO project gates remain mandatory.

## Validation

Historical evidence: #325 143 focused tests, installed wheel, independent review and successful hosted CI at its original head; #207 successful hosted CI, source/legend and real-raster evidence at its original head. These are not tests of the integrated candidate. New synthetic fixture regressions are supplied for mixed orientation, masks, COG, multiwindow TP/duration provenance, direct zero policy, all five result types, discovery and dry-run. Full final-head Python 3.11 tests, Ruff, strict Pyright, build and installed-wrapper tests require a repository checkout or hosted runner. Python 3.14 is required before release.

The execution container could not resolve github.com for git access. The authenticated GitHub connector was used to create commits and advance the integration branch; no main merge or release is authorised. A standalone south-up COG fixture check using available Rasterio is not integrated numerical acceptance.

## Integrated CI progress

### RT27-C reconciliation

The reconciliation for [integration PR #356](https://github.com/Chain-Frost/ryan-tools/pull/356) retains
prior head `3606dd6ad6551e6cf374a480f618e883106b86ef` and main
`3f8f574519539f2ef0739888219de112d50d8abe` as parents. It combines main's explicit
statistic, representative and duration-ranking policies with bounded windows, optional
row normalization, incomplete-bin controls and the original-run maximum preset. When
ranking by representative, the maximum uses the companion raster values and still
resolves source IDs through the statistic's source raster to the original TP grids.
The new cross-feature regression compares both intermediate rasters and the final
values, masks, source IDs and legend counts on asymmetric mixed-orientation inputs.

The Float64 review reproduced an explicit-mean difference at a one-cell tile
edge. Explicit mean now uses the established reduction order for the original
window geometry, preserving the mean and selected representative across tiles.

Linux Python 3.13 with Rasterio 1.5.2 and OSGeo GDAL 3.10.3 passed 429 focused
tests. The no-bump wheel passed the copied mean, median and original-run
maximum wrappers on synthetic GeoTIFFs, with read-only dry runs and unchanged
input hashes. Ruff and the repository's strict Pyright profile with pinned
NumPy 2.3.5 passed for all 23 changed Python files.

Track fresh exact-head Windows CI and installed-wheel evidence in #356. Keep the
[Windows project replay assignment](https://github.com/Chain-Frost/ryan-tools/issues/333#issuecomment-7908231425)
open for the original #333 and #343 datasets and the #207 incomplete population.

At `b4ce18b0`, [run 46275523772](https://github.com/Chain-Frost/ryan-tools/actions/runs/46275523772) passed
Ruff, whitespace, POSIX wrapper security and the Windows package/isolated-wheel lane. Strict Pyright reported nine
findings in the affine coefficient validation and NumPy sum overload typing. The hosted Python 3.11 suite stopped
at the first stale MCP count assertion after 1,407 passes; remaining tests did not run. The following corrective
batch explicitly constructs the same north-up affine, narrows the sum types without changing the reductions, and
updates the catalogue-count and direct-wrapper identity contracts. This batch requires fresh exact-head checks.

## Package split reconciliation

The split ports the raster kernels, native runner, resource planner and their
focused tests from `489a703b` to [ryan-tuflow](https://github.com/Chain-Frost/ryan-tuflow/issues/9).
Ryan Tools retains the scripts, dashboards, MCP discovery, benchmark command
and workflow acceptance. Existing ASC module imports still resolve to the
specialist implementation through the compatibility map.

The project replay and coordinator approval in the acceptance section still
apply. The original #207 and #325 merges remain in the source PR history.

## Acceptance and integration

1. Qualify the combined candidate at exact SHA (Python 3.11 CI, focused real-GDAL tests, Ruff, strict typing, isolated wheel and copied-wrapper checks); resolve review findings. Retain original evidence.
2. Local Windows project acceptance: #333 mixed 120-input ensemble, independently compare values, masks, canonical transforms, exact source IDs and counts, including 12 TP groups and six maxima. Replace the project-local reader override with the maintained flag only in a separate test wrapper. #207 real incomplete-bin control and opt-in results; #343 15 runs / 75 grids, five maximum rasters in a NEW destination, masks and cellwise references. No writes to reference outputs or inputs.
3. Obtain integration-coordinator approval; use a history-preserving merge commit for the parent rather than squash/rebase if repository settings permit. Original contributing PRs must be formally merged into this integration PR, not independently into main or administratively closed. Keep #328 and #119 outside the candidate. Python 3.14 and release acceptance follow repository policy.

## Formal source PR merge receipts (2026-12-01)

### PR #207

The owner requires actual GitHub merges for contributing PRs. [#207](https://github.com/Chain-Frost/ryan-tools/pull/207) at original head `c7d063502e43391560fdd877e117cc6bcd064faf` is an ancestor of qualified [#356](https://github.com/Chain-Frost/ryan-tools/pull/356) at `152ce4902f1ab356ab737b856afcdc590f1cd3b2` (behind=0). Its raster-only incomplete-bin and source-provenance changes are retained; newer main POMM changes are not reverted. Original CI run [42178811961](https://github.com/Chain-Frost/ryan-tools/actions/runs/42178811961) and combined [46276115355](https://github.com/Chain-Frost/ryan-tools/actions/runs/46276115355) / [46287322125](https://github.com/Chain-Frost/ryan-tools/actions/runs/46287322125) qualification remain applicable to unchanged runtime and test blobs. This receipt permits a formal squash merge to `integration/raster-processing-wp-a`; it does not satisfy the original project-data replay or approve main merge/release. Keep #328 and #119 separate.

### PR #325

Owner-directed formal GitHub merge of [#325](https://github.com/Chain-Frost/ryan-tools/pull/325) into [#356](https://github.com/Chain-Frost/ryan-tools/pull/356). Original qualified source `3d1d3858b07ec35593510c4026ca6af9440204eb` is already an actual ancestor of the integration head `7c9f5c3c631b611eb288bfa44de8ad11971835c0` (behind=0). The original performance implementation, bounded resource planning, exact provenance and source-enabled defaults are retained in #356. Original [CI 44146688822](https://github.com/Chain-Frost/ryan-tools/actions/runs/44146688822), 143 focused tests and [combined CI 46276115355](https://github.com/Chain-Frost/ryan-tools/actions/runs/46276115355) / [3.14 qualification 46287322125](https://github.com/Chain-Frost/ryan-tools/actions/runs/46287322125) remain recorded; #328 remains deferred. Project data acceptance and main reconciliation are separate. This documentation-only lineage receipt enables the formal squash merge; it is not a waiver of acceptance or authorization for main merge or release.

## Current main reconciliation (2026-12-21)

Reconciled the qualified integration branch with main `d0c1e3ddaff409b17d08e2a25303f577fe246100`. The prior branch head `fb88335f350a9aa41ad65f9233009e790bc9748e` and current main are merge parents. The configurable maximum wrapper retains #392 source output and prevents an earlier value or provenance raster from becoming an input. The median wrapper retains optional QGIS duration styles, including existing-file refusal, and the incomplete-bin controls.

The maximum and paired-difference operations now read explicit masks through the window reader that maps the source row direction. Maximums exclude the affected contributor. Differences and wet/dry classifications keep cells with unknown coverage as NoData. Numeric NoData retains its existing conventions. Tests cover both orientations, internal and sidecar masks, input order, numeric NoData, the difference modes and preservation of existing outputs on alignment refusal.

Fresh hosted CI, independent review and matching installed-wrapper checks remain due. Project acceptance still needs the 120 original mixed-orientation TIFFs and settings for #333, the 75 original inputs and five reference maxima for #343, and a real incomplete TP-bin population for #207. The integration coordinator owns approval. #119 and #328 remain separate.

The integration now also includes main `e854787154cbe02941320ee9fa3de41ae308fa8d` with #428. Its installed TUFLOW CLI, JSON responses and catalogue entries are retained alongside the direct raster maximum. The paired reconciliation restores current main's logging behaviour so running raster operations does not suppress diagnostics in later workflows.

Review coverage found a finite-sentinel collision in direct maximums using the
exclude policy and a styling omission when incomplete TP bins withhold maxima.
The explicit policy now writes NaN NoData. Styling runs only for the current
successfully processed products, including complete statistics when no maximum
can run. Tests reproduce both cases and check an existing withheld style remains
untouched.

The final sentinel correction also covers the original-run default policy,
`require_all`. It keeps a valid zero when another input declares zero as
NoData, and retains the legacy configured-search default tracked in
[#483](https://github.com/Chain-Frost/ryan-tools/issues/483). Each planned job
records its output NoData sentinel.
