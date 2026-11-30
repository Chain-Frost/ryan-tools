# DXF overlapping TIN cleanup

| Field | Value |
| --- | --- |
| Status | Needs review: synthetic portable checks pass; native Windows/CAD acceptance pending |
| Owner | Unassigned |
| Created | 2026-11-30 |
| Updated | 2026-11-30 |
| Next review | 2026-12-07 |
| Baseline | Upstream main at 500feb7eca4389b3a32cbfda1cf90a1029b70a5c; source-only checkout, no submodule updates |
| Branch | charliefinlay:feat/clean-dxf-overlapping-tin (upstream PR; no main merge) |

## Outcome and scope

Add the [maintained standalone cleanup script](../../ryan-scripts/cad-python/clean_dxf_overlapping_tin.py)
for complete overlapping triangular DXF polyface skins. Keep the original drawing untouched,
report preview decisions, and produce a validated new drawing/audit bundle only when explicitly
requested on Windows. See the [usage guide](../../ryan-scripts/README.md#overlapping-dxf-tin-upper-surface-cleanup).
No automatic repair of partial overlaps, re-triangulation, raster regeneration, or geometry
changes outside eligible model-space polyface records. No wheel, library, setup or MCP exposure
changes; this narrowly scoped tool requires operator judgment about intended stacked surfaces.

## Current state

The attached script was adapted to Python 3.11-compatible syntax and shared standalone
configuration, versioning and error conventions. Analysis uses the exact source byte snapshot.
Footprint, ordering, per-face overlap, finite values, signed index preservation, bounded pair
analysis, structural audit and retained handle-reference protections fail closed. Publication
retains the Windows-only atomic directory no-clobber contract. The synthetic tests use
disposable DXFs and independent readback. Existing CAD utilities are unchanged; [issue #361](https://github.com/Chain-Frost/ryan-tools/issues/361)
records the separate GeoPackage converter data-loss risk.

## Next action

Run the focused test on Windows with Python 3.14, including actual new-directory publication,
existing-destination refusal and source/outputs unchanged on failure. Use a representative
ASCII terrain DXF, inspect the preview and compare the reopened DXF and CSV/JSON audit
bundle with the expected upper surface. Confirm Windows network-path behavior where relevant,
then review the final PR and CI results.

## Completion criteria

- Portable geometry/refusal and CLI regression tests and policy checks pass.
- Windows publication and non-overwrite behavior pass.
- Representative native CAD readback confirms intended retained upper geometry and no
  unrelated changes.
- Upstream PR reviewed; no merge or package release without authorization.

## Validation and delivery

Linux/Python 3.12, Ruff 0.16.6 and strict Pyright configured for Python 3.11:

- `python -m ruff format --check` and `python -m ruff check` on the two new Python files: passed.
- `python -m pyright` on the two new Python files: zero errors or warnings.
- Python 3.11 grammar parsing, compilation, `--help` and `--version`: passed.
- `python -m pytest --noconftest tests/scripts/cad/test_clean_dxf_overlapping_tin.py tests/test_script_inventory.py`:
  **39 passed, 1 skipped** (Windows-only publication). These synthetic and static tests do not
  depend on the fixture submodule. The tests cover LF/CRLF, opposite-winding triangulations,
  signed indices, unrelated raw records, CLI refusal, and repository-only inventory parity.
- `python repo-scripts/check_documentation.py` and explicit link checks on the changed
  status/ledger documents: passed; Git whitespace check passed.

Native CAD, Windows, UNC and hosted acceptance remain outstanding. No unrelated full suite or
package build is required for this repository-only standalone script.

## Progress

### 2026-11-30

Prepared the new script, synthetic regression cases, usage guide and lifecycle inventory entry.
Branch based on current upstream main for one checked contribution to the upstream repository.
