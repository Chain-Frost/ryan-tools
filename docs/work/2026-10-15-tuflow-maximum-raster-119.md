# TUFLOW maximum raster pipeline (PR #119)

**Status:** Implementation in progress; not ready to merge or deploy.
**Owner:** ChatGPT / maintainer review
**Updated:** 2026-10-18
**Next review:** After hosted CI and GDAL testing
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
2. **Installed-wheel compatibility:** the copied wrapper requires a matching `ryan-tools` package containing the new `build_vrt` API and orchestrator. The repository's updated release automation no longer tracks a wheel in Git: build and verify a matching source wheel in CI; the automatic release allocator will select an unused version newer than v26.10.18.2 in the supported CI/Windows packaging flow, and smoke-test the copied wrapper against that installed wheel. Do not distribute the copied wrapper with an older package.
3. **Real-project validation:** run the script under QGIS 4 Python GDAL 3.12+ against representative v06/v07 RTIO results and both GeoPackages. Compare cell values, validity masks, affine transforms, CRS, output paths, overview levels and report sheets with independent expected outputs.
4. **Alignment policy:** an opt-in `--strict-grid-alignment` setting now rejects differing pixel size/phase; the original nearest-neighbour default remains for drop-in behaviour. Confirm whether this default is appropriate on representative composite RTIO sources.
5. **Incremental metadata:** existing source signature uses path/size/mtime, not a content hash. Check unchanged-source and changed-source reruns on the actual results.
6. **Publication:** test interruption/recovery on the target Windows/network filesystem. The two-file TIFF/overview replacement has compensating rollback, but cannot guarantee power-loss atomicity.
7. **Documentation:** verify all links, CLI help and logging/wrapper standard compliance, then update the PR notes.

## Validation evidence

- Initial CI runs highlighted imported/format and architecture issues; subsequent commits addressed those and extracted the orchestrator.
- The Python GDAL environment and proprietary RTIO project data are unavailable in this connected session. No claim of production pixel parity or packaged-wheel readiness is made.

**Next action:** Verify CI on the reconciled branch; inspect focused test execution (not just skip counts), build/install the wheel, and complete independent RTIO raster validation before merge.

## Phase 2 coordination — 2026-12-02

Reconciled the original #119 head `198f04f93bf8397ab343c30e1840e8620f43b8a3` onto main `575409ad2a3f0be69ebdd052b54b8fd4aeec2480`. Eight non-documentation implementation/test/typing blobs are preserved exactly; only shared documentation/policy and inventory were reconciled, including current package name and Python 3.11 policy. The wrapper remains repository-only rather than silently extending the installed manifest. No native evidence inferred from historical green CI. See #119 and #240 for exact integrated qualification and contributor project-data gates.

## Phase 2 review follow-up — 2026-12-05

The previously submitted settings/NaN NoData fixes remain intact. Hosted run 47489437943 passed six jobs, including lint, tests and package, but failed Policy on 45 strict-typing diagnostics. Replace dynamic SWIG option typing and test module assignments without changing raster processing intent. Protect summary workbooks with same-directory staged, exclusive publication, refuse existing report destinations before discovery (including dry-run/overwrite), and report failures with a nonzero exit code. Add collision, late-arrival and partial-write regression tests. No report replacement option is introduced. Fresh exact-head hosted review and CI are required; native GDAL 3.12+/RTIO and installed copied-wrapper acceptance remain open.
