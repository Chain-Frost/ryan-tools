# TUFLOW HPC hourly dt and XMDF control-number hotspots

**Status:** Native control checks pass at tutorial scale; temporal dt blocked — PR [#167](https://github.com/Chain-Frost/ryan-tools/pull/167). **Updated:** 2026-12-29.
**Next review:** Verify the split owner package and installed consumer. Coordinate the source-bound temporal dt reader fix through [PyTUFLOW #75](https://github.com/Chain-Frost/PyTuflow/issues/75).

## Package ownership after RM-24B

The reusable GeoTIFF algorithms and XMDF reader and vertex diagnostics live in
[ryan-tuflow](https://github.com/Chain-Frost/ryan-tuflow), with their unit tests.
Ryan Tools owns the workflow configuration, GeoPackage orchestration, copied wrapper,
and integration tests. Both workflows import the owner modules directly. The decoder
still rejects temporal dataset requests mapped to a final group. Keep the native
raster and tutorial-scale control-only receipts at their recorded heads. Native temporal
dt export, irregular-final coverage and project-scale replay remain open.

## WP-E checkpoint — 2026-11-30

Recorded main was `500feb7eca4389b3a32cbfda1cf90a1029b70a5c`. The initial
`9e4df3d6f14287d3d9ff5632ebed65c51aedfdea` failed the hosted inventory
test and did not auto-detect the real HPC labels. The correction fixes both
and refuses group substitution by the pinned PyTUFLOW driver. The candidate
wheel uses PyTUFLOW 1.3.1 from upstream `0121101650fd8e931af8d09cadb23bd43f6fefbd`.
The exact-head receipt, hashes, comparisons and delivery state are on [#167]
and [#240]. The review follow-up adds editable wrapper modes, rejects source
filename collisions and handles vector velocity magnitudes. The installed
checks were rerun on Python 3.11 and 3.14.

Native TUFLOW 2026.3 HPC licence-free EG10 outputs had five stored snapshots,
21,019 nodes and 20,611 elements per 2DM. Independent HDF5 and mesh comparison
and QGIS readback confirmed control and co-timestamp hydraulic values,
recurrence, coordinates, CRS and output cap on the no-dt file. The solver
closed both outputs and the wrapper preserved their hashes. Cache entries
were evicted per snapshot. The regular 120-second map schedule ended one
minute before the simulation ended. Neither file had an irregular final
stored interval. Previous raster acceptance remains attached to `d4876399`.

The dt file contains both Temporal/Minimum dt and Final/Minimum dt. The
pinned PyTUFLOW translates both names to the Final group. The corrected
wrapper refuses the substitution and preserves any existing destination.
Native dt export remains blocked pending maintainer coordination and a
qualified reader correction. Recover the previously reported closed project
outputs for large and multi-zone checks. See the [coordination comment]
for the concrete dependency reproduction.

[#167]: https://github.com/Chain-Frost/ryan-tools/pull/167
[#240]: https://github.com/Chain-Frost/ryan-tools/issues/240
[coordination comment]: https://github.com/Chain-Frost/ryan-tools/pull/167#issuecomment-7259383897

## Scope

- Hourly GeoTIFF processing: `ryan_tuflow.functions.tuflow.hourly_dt_hotspots` and
  `ryan_library/orchestrators/tuflow/hourly_dt_hotspots.py`.
- Optional XMDF vertex analysis: `ryan_tuflow.functions.tuflow.xmdf_hotspots` and
  `ryan_library/orchestrators/tuflow/xmdf_hotspots.py`.
- Versioned configurable wrapper: `ryan-scripts/TUFLOW-python/raster_processing/create_hourly_dt_hotspots.py`.
- Engineering interpretation: `ryan-scripts/TUFLOW-python/raster_processing/HOURLY_DT_HOTSPOTS.md`.
- Focused regression tests: `tests/orchestrators/tuflow/test_hourly_dt_hotspots.py` and
  `tests/orchestrators/tuflow/test_xmdf_hotspots.py`.

The original two standalone script changes and reviews remain in the branch ancestry at `e9e5484a`.
Main independently evolved both scripts. This reconciliation retains main's versions to avoid reverting newer
features. Archive publication was delivered separately in #310. Stage-discharge safety and measured-domain handling
remain in #357. See #167 and #240 for the historical reconciliation.

## Existing accepted evidence — raster-only head

Native Windows/QGIS numerical acceptance at commit `d4876399` passed: 15 pytest cases, strict Pyright,
GIS inspection of 7 real output times, file-safety checks, and representative memory/performance checks.
All five hosted CI checks passed for that exact SHA. The maintainer accepted the workstation local Ruff
execution limitation based on the exact-head hosted Ruff run.

The hourly raster algorithms remain unchanged, but the maintained wrapper now supports XMDF and requires
fresh CLI integration validation.

## Semantics

Timestamp-labelled dt maps can retain an earlier minimum while the current output's control-number values
change. Co-timestamp Nu/Nc/Nd cannot be asserted to be the conditions when a retained dt minimum arose.
Snapshot counts do not measure continuous restriction duration. Raster pixels, mesh nodes and solver cells
have different spatial support. See the user guide.

XMDF mode uses PyTUFLOW public `XMDF.data_types()` and `surface()` APIs, with guarded native Python mesh
`times(data_type)` and `clear_cache()` access. The accepted 1.3.1 source at `0121101` retains those methods.
Public `XMDF.times()` can synthesise a regular sequence and is not used to select snapshots. It requires
explicit CRS and temporal Nu/Nc/Nd datasets, honours vertex activity and validates coordinate alignment.
Optional temporal dt is used **only if present**; otherwise `dt_available=0` and the XMDF dt layer is empty.
XMDF reports node points and maxima across actual stored snapshots, **not** raster connected-component areas.

## Outstanding acceptance

1. Exact-head Ruff, Policy (strict Pyright), Hosted Python 3.11 tests, Package and applicable checks all green; Python 3.14 before release.
2. Independent native XMDF smoke on a complete **closed**, read-only input and matching 2DM: validate
   dataset names, actual stored time arrays, activity flags, coordinate alignment and correct CRS.
   Test project XMDFs with and without dt; confirm no fabricated dt values or mixed temporal/spatial units.
3. Check local copied wrapper `--source xmdf --dry-run --no-pause`; test a bounded real output and QGIS
   layers, with numerical comparison to direct mesh surfaces at selected vertices and snapshots.
4. Report peak working-set memory, sample counts, output cap/truncation, runtimes and any driver limitations.
5. Update the PR description with exact-head acceptance, resolve review comments, then obtain approval to merge.
   Do not treat prior raster-only acceptance as XMDF native acceptance.

Avoid committing private model data, log snapshots or internal network paths with the tests. Do not initialize,
inspect or validate the excluded `unsorted` Git submodule.
