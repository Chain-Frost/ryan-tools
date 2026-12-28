# TUFLOW maximum raster pipeline (PR #119)

**Status:** Split reconciliation in review; native Windows and project acceptance pending.
**Owner:** ChatGPT / maintainer review
**Updated:** 2026-12-29
**Next review:** 2027-01-03
**Delivery:** [PR #119](https://github.com/Chain-Frost/ryan-tools/pull/119); original [PR #112](https://github.com/Chain-Frost/ryan-tools/pull/112) closed without merging as superseded.

## Scope and decisions

- Preserve the original no-argument, project-specific RTIO defaults as a drop-in replacement: directory layout, versions, AEPs, grid types, output filename template, GeoPackages, FG01+FG02 and FG03 rules, overview and report defaults.
- Exactly one vector layer per GeoPackage. No QGIS 3 compatibility, no GDAL executable invocation; GDAL 3.12+ through Python `osgeo` in the QGIS 4 environment.
- Generalise output zone groupings, source roots, output templates and filters without silently changing raster values.
- Use `Path.absolute()` for normal filesystem paths, but pass GDAL `/vsi...` identifiers unchanged.
- Known conflicting raster CRSs must fail; legacy `LOCAL_CS["GDA94_MG"]` uses explicit default `EPSG:28350` and can be overridden.

## Implemented on #119

- Extracted reusable discovery, numerical GDAL functions, per-job execution and report generation into `ryan_library/orchestrators/tuflow/maximum_rasters.py`.
- Retained a small project wrapper at `ryan-scripts/TUFLOW-python/raster_processing/tuflow_maximum_pipeline.py`.
- Reused existing `build_vrt`, GeoTIFF compression options, overviews and TUFLOW naming utilities.
- Added configurable groups, GeoPackages, zone attribute, roots, versions, AEPs, grid types and filename template.
- Corrected GDAL VSI path handling on Windows; reject output filename collisions before processing.
- Replaced implicit zone-CRS inheritance for local raster labels with explicit EPSG:28350 default; changed `ALGORITHM_ID` to invalidate prior unsafe incremental signatures.
- Added rollback for ordinary GeoTIFF/overview rename failures (power-loss atomicity is not guaranteed).
- Added synthetic tests for default naming, generic groups, missing FG inputs, GDAL pixel maxima, CRS errors, output collisions, VSI handling and rollback.
- Reconciled branch with `main`, kept the `main` source package baseline 26.10.17.1 for the auto-release system, added CRS/zone-field incremental invalidation, and brought the copied wrapper's version banners and `--no-pause` into compliance. Fixed literal Markdown newline escapes.
- Added `docs/GDAL_SUPPORT.md` and `docs/TUFLOW_MAXIMUM_PIPELINE.md` and indexed them.

## Remaining merge gates

1. **CI:** Ruff, strict Pyright, focused tests and package checks at the latest head. Confirm the hosted GDAL tests are actually executed; tests skipped for absent `osgeo` do not establish numerical correctness.
2. **Installed-wheel compatibility:** build and verify the Ryan Spatial wheel containing the enhanced `build_vrt` API. Verify the Ryan Tools wheel against that declared dependency and smoke-test the copied repository wrapper in the installed environment.
3. **Real-project validation:** run the script under QGIS 4 Python GDAL 3.12+ against representative v06/v07 RTIO results and both GeoPackages. Compare cell values, validity masks, affine transforms, CRS, output paths, overview levels and report sheets with independent expected outputs.
4. **Alignment policy:** an opt-in `--strict-grid-alignment` setting now rejects differing pixel size/phase; the original nearest-neighbour default remains for drop-in behaviour. Confirm whether this default is appropriate on representative composite RTIO sources.
5. **Incremental metadata:** existing source signature uses path/size/mtime, not a content hash. Check unchanged-source and changed-source reruns on the actual results.
6. **Publication:** test interruption/recovery on the target Windows/network filesystem. The two-file TIFF/overview replacement has compensating rollback, but cannot guarantee power-loss atomicity.
7. **Documentation:** verify all links, CLI help and logging/wrapper standard compliance, then update the PR notes.

## Validation evidence

- Initial CI runs highlighted imported/format and architecture issues; subsequent commits addressed those and extracted the orchestrator.
- The Python GDAL environment and proprietary RTIO project data are unavailable in this connected session. No claim of production pixel parity or packaged-wheel readiness is made.

**Next action:** Verify final hosted CI and review for the mask/PAM corrections. Obtain authorized original inputs and reference outputs for production qualification.

## Phase 2 coordination — 2026-12-02

Reconciled the original #119 head `198f04f93bf8397ab343c30e1840e8620f43b8a3` onto main `575409ad2a3f0be69ebdd052b54b8fd4aeec2480`. Eight non-documentation implementation/test/typing blobs are preserved exactly; only shared documentation/policy and inventory were reconciled, including current package name and Python 3.11 policy. The wrapper remains repository-only rather than silently extending the installed manifest. No native evidence inferred from historical green CI. See #119 and #240 for exact integrated qualification and contributor project-data gates.

## Phase 2 review follow-up — 2026-12-05

The previously submitted settings/NaN NoData fixes remain intact. Hosted run 47489437943 passed six jobs, including lint, tests and package, but failed Policy on 45 strict-typing diagnostics. Replace dynamic SWIG option typing and test module assignments without changing raster processing intent. Protect summary workbooks with same-directory staged, exclusive publication, refuse existing report destinations before discovery (including dry-run/overwrite), and report failures with a nonzero exit code. Add collision, late-arrival and partial-write regression tests. No report replacement option is introduced. Fresh exact-head hosted review and CI are required; native GDAL 3.12+/RTIO and installed copied-wrapper acceptance remain open.

## Windows native acceptance — 2026-12-05

- Checkpoint `0b84656f4673c5598d777a447e7957c02f14ac02` passed [hosted CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/47498243152) and 21 native focused tests with zero skips. A copied-wrapper run exposed a stale banner warning. Explicit source masks independently reproduced a numerical defect: three masked values of 999 won the maximum. The correction applies masks before the maximum, uses the result's NoData for its validity, fingerprints external mask/PAM sidecars, invalidates prior output signatures, and corrects the banner.
- Windows 10 build 19045, QGIS 4.4.0-Auckland, OSGeo4W CPython 3.12.16, GDAL 3.13.3, NumPy 2.5.4 and openpyxl 3.1.5. The corrected focused suite passed 25/25 with zero skips on NTFS and actual SMB UNC, including TIFF/overview rollback and finite, NaN and byte NoData with explicit masks. Strict Pyright, Ruff, Loguru and Markdown checks passed.
- The no-bump build verified wheel `ryan_tools-26.12.4.1-py3-none-any.whl`, SHA-256 `42bcc7fe5d60a4ea565dad6f01f7d9937431c1a486e7c8b1a8c823feff60b505`. The copied wrapper ran from a directory outside the repository and imported the wheel from an isolated installation under QGIS Python.
- Four 60×60 outputs per filesystem matched independent NumPy maxima and polygon-hole/NoData expectations (14,400 cells, 0 mask differences, maximum absolute error 0; 3,499 valid per WEST raster and 3,599 per FG raster). EPSG:28350, affine `(400008, 4, 0, 6499992, 0, -4)` and five external overview widths of 30/15/8/4/2 matched. Explicit overlap read back as `[5, 3, -9999]` with validity `[255, 255, 0]`.
- On both filesystems, unchanged inputs skipped, missing overviews triggered one overview-only rebuild, a source fingerprint change rebuilt its two outputs and an FG zone fingerprint change rebuilt only the two FG outputs. Dry-run created a new four-sheet report and no rasters. Existing report bytes survived a dry-run/overwrite collision. A separate process won a late-destination race. Injected staging-write and publication failures left no partial workbook or staging file.

| Synthetic inputs before explicit-mask modification | SHA-256 |
| --- | --- |
| A finite NoData TIFF | `8ca3b41367736326b6d3f22e63b588e3aaaea22653cdd37e7cf33c5c98755f88` |
| A NaN NoData TIFF | `972f84b02c640f91709d0047fcf0334dc5fdc0e1e79ac94032567c6a4cf15f58` |
| B finite NoData TIFF | `e4207afeb12856b625e2eb5abba327b2fdd5a23bfc86faa0d0d057278ff2de52` |
| B NaN NoData TIFF | `4beb5a017208873d47f9aa3b9f99ebc1e8eb556041c478e261215e0205a04da4` |
| NTFS main and FG zones | `2dc4aa3ff29789c57d035ce62a548498b472eb19a8a5ac5176f3e5b1ed2aaa6f`, `1a9fdae025ef4bbd39713ccdb9b212c25412a9fddf03b2f0037cbcd004d48e48` |
| UNC main and FG zones | `4bb2915e90556e4afb46a1e8e55f9c3d65d20dceb97e69190783bb1d4b84df64`, `dbc1aabe34243f336cf409f9e9af72e1bc124621bdb2ad97b02fdc52b2b1d967` |

Authorized original v06/v07 inputs, both original zone GeoPackages and independent reference outputs were unavailable. Production acceptance and the representative legacy alignment policy remain open. See [PR #119](https://github.com/Chain-Frost/ryan-tools/pull/119) and [coordinator #240](https://github.com/Chain-Frost/ryan-tools/issues/240) for delivery and hosted review.

A subsequent review reproduced destination aliasing. The physical-path and file-ID preflight now refuses the input alias. The copied wrapper refused a real NTFS directory junction before writing, and focused tests refused a hard link to an unselected source on NTFS and UNC. Source bytes were unchanged.

## External output mask review — 2026-12-06

Final-head review reproduced stale `.msk` validity attached to a replacement TIFF. Refuse existing destination masks before any incremental decision or build and recheck both staged and destination masks before moving any output. Do not delete the existing mask or imply multi-file atomicity. Clean up owned temporary masks on failure. Added four focused refusal cases covering existing and staged masks, overwrite and normal incremental decisions, and unchanged bytes. Native source-mask acceptance and RTIO production-data limits are unchanged; fresh hosted review and CI required.

## External output PAM review — 2026-12-20

The review on `b6e04de980a5e401816dd0f1a47b6ac3a89af5ea` reproduced an old PAM `.aux.xml` geotransform overriding a replacement TIFF. Extend the existing external-mask guard to refuse all unverified output PAM sidecars, including orphaned sidecars, before incremental reuse, overview refresh or rebuild, and recheck staged and destination rasters before publication. Do not detach, delete or parse-and-trust existing sidecars. Clean up owned temporary PAM files on failed builds. Source PAM support and source fingerprints remain unchanged.

- Native Linux Python 3.13 / GDAL 3.10.3: 13 focused tests passed, including eight new destination/staged PAM, existing/orphaned and overwrite/non-overwrite cases. Actual GDAL readback confirmed the PAM geotransform override; refusal preserved all test-file bytes. The rollback and original mask refusal checks also passed. The 24 other tests were deselected; native pixel-function maxima need GDAL 3.12+.
- Ruff lint and format, and Python compilation passed on both modified Python files. Strict Pyright unavailable in the connected environment. No-bump package build attempted but blocked by the missing build frontend; the source overlay is not a full checkout. Hosted CI and final compatible Windows/native installed-wheel checks remain required.
- Continue the existing PR without merging until its documented project-data and final qualification gates are satisfied. Obtain original RTIO v06/v07 inputs, zone GeoPackages and independent references; no production or Windows parity is claimed for this correction.

## Package ownership reconciliation — 2026-12-29

The split carries forward source head `c8c7da263a2bca6cbc1a5e0c5ba355f26320916f`.
Ryan Spatial owns the enhanced `build_vrt` API and its focused VRT tests. Ryan Tools
owns the RTIO wrapper, workflow, and publication and source-mask regressions. The
compatibility module continues to forward to Ryan Spatial. The RTIO workflow is
independent of PR #356.

Earlier Windows NTFS and SMB synthetic evidence applies to its recorded source
revision. Final qualification still requires GDAL 3.12+ against the installed
candidate packages on Windows, authorised RTIO inputs and independent expected
outputs, and publication and rerun checks on the target Windows share.

Linux Python 3.13 / GDAL 3.10.3 source verification passed 55 Ryan Tools tests (including inventory and compatibility checks) and four Ryan Spatial tests. Four GDAL 3.12+ pixel-function cases were skipped. Both no-bump candidate wheels built, and an outside-checkout replay against the installed wheels passed 35 focused tests with the same four skips. The copied wrapper's help and the shared helper's import identity were verified in that installation.
