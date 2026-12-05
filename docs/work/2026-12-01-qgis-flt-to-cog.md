# QGIS selected FLT-to-COG conversion

| Field | Value |
| --- | --- |
| Status | Windows QGIS 4 local and SMB acceptance passed; owning resource integration pending |
| Owner | Unassigned |
| Created | 2026-12-01 |
| Updated | 2026-12-05 |
| Next review | 2026-12-08 |
| Baseline | main 03b50c6f; source-only checkout |

## Scope and current state

The [interactive standalone QGIS tool](../../ryan-scripts/gdal-python/README.md#convert-selected-qgis-flt-layers-to-cog-tiff)
adapts the supplied script to the maintained standalone standard. It uses QGIS
selection and native raster bindings directly, rather than inventing an
orchestrator, package CLI or MCP target. Relative paths are based on the
saved project; no project file is saved. Existing data is never replaced.

The implementation adds a read-only preview, explicit missing-CRS and
missing-source opt-ins, strict COG/base-resolution raster parity checks,
no-clobber publication, owned staging, and verified QGIS live/serialized
source relinking with rollback diagnostics. A native test revealed that QGIS
may generate an auxiliary statistics file while reading the new TIFF; strictly
bounded statistics-only PAM XML is allowed, while georeference/other external
raster dependencies are refused.

The related directory-wide FLT/TIFF freshness/report safety defect is tracked
separately in [issue #367](https://github.com/Chain-Frost/ryan-tools/issues/367).
It is not a dependency of this interactive tool or part of the implementation PR.

## Validation and delivery

- Linux native QGIS 3.40.6, GDAL 3.10.3, Python 3.13, Qt offscreen:
  `QT_QPA_PLATFORM=offscreen /usr/bin/python3 -m unittest discover -s tests/scripts -p test_qgis_convert_selected_flt_to_tif.py`.
  Ten tests passed, using actual GDAL EHdr/COG files and QGIS raster/project
  bindings with an interface selection/message-bar test double. Cases include
  preview, progress dialog, source bytes, renderer opacity, actual QGS save/reopen,
  missing-source/CRS handling, pixel mismatch, statistics cache, harmful sidecar
  rejection, independent failures, rollback, console namespace, and publication races.
- Linux Python 3.12: strict Pyright, Ruff format/lint and compilation passed for
  changed Python files. Focused script inventory and portability checks passed
  (26 passed, seven native cases skipped in ordinary Python and passed separately
  above): `python -m pytest --noconftest -q tests/scripts/test_qgis_convert_selected_flt_to_tif.py tests/test_script_inventory.py`.
  Six Markdown link checks and `git diff --cached --check` passed.
- Full desktop UI interaction and representative Windows QGIS, mapped-drive/UNC
  and network filesystem acceptance have not been run.
- Branch `feature/qgis-selected-flt-to-cog`: checked implementation and work
  record prepared for review in one PR against main. No main merge or release.

## Next action and completion criteria

Review the PR and hosted check outcomes, then run the selected-layer workflow in
representative Windows QGIS Desktop on disposable local and mapped/UNC datasets.
Confirm source hashes, actual renderer and saved project paths, COG integrity,
late-creator refusal, and unchanged original files. Keep the script source-only
and interactive; no wheel/MCP promotion is required.

## Windows native acceptance — 2026-12-05

Windows 10 build 19045, OSGeo4W QGIS 4.4.0-Auckland, GDAL 3.13.3 and
Python 3.12.16. Tested the implementation at
`4519817b89a8e49942485a4ba86a05c869a3bfe2` and its owning
[qgis-resources #9](https://github.com/Chain-Frost/qgis-resources/pull/9)
candidate `e432cd5647e19e30d24a70ffebb4b55c19c45b18`.
Focused suites passed 9/10 and 19/20 respectively, with one symlink privilege
skip each. Layer relink, rollback, preview and collision cases ran.

Independent 600×600 synthetic FLT comparisons passed on NTFS, a mapped SMB drive
and the same share via UNC using native QGIS/GDAL objects. Preview preserved
disk/project bytes and selected-layer state. The selected conversion retained
source FLT/HDR/PRJ bytes, left the unselected layer alone, and preserved source
EPSG:32750. The new LZW COG matched all 360,000 cells, including NoData and the
validity mask. Affine, renderer type and opacity, layer ID and tree position
matched after an explicit QGZ save/reopen. The FLT SHA-256 was
`f5466c79fea3ea2bc7f00064af60ccd6a7b89cd56cddfe14d2916492a01ca75c`.
Both selected versions passed preview, conversion and explicit QGS
save/reopen in isolated QGIS Desktop with its actual layer-tree interface on
NTFS and mapped SMB. Desktop ran with Qt offscreen.

Retain the selected workflow and its source-preservation contract in the owning
resource stack. Wait for authorized resource integration and an exact merged
pin before pinning in the parent. Keep this PR available for formal provenance
delivery. No code change was needed in this branch.
