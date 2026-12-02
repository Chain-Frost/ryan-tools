# DXF overlapping TIN cleanup

| Field | Value |
| --- | --- |
| Status | Needs review: CI remediation applied; final hosted/native Windows and CAD acceptance pending |
| Owner | Unassigned |
| Created | 2026-11-30 |
| Updated | 2026-11-30 |
| Next review | 2026-12-07 |
| Baseline | Upstream main at 500feb7eca4389b3a32cbfda1cf90a1029b70a5c; source-only checkout, no submodule updates |
| Branch | charliefinlay:feat/clean-dxf-overlapping-tin ([PR #362](https://github.com/Chain-Frost/ryan-tools/pull/362); no main merge) |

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

Confirm the corrected PR's hosted checks, then run the focused test on Windows with Python 3.14, including actual new-directory publication,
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

### 2026-11-30 — CI remediation

[PR #362's initial CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/46342998965)
identified two inherited failures before the CAD tests could complete: Windows Policy
resolved lxml 6.2.1 as a source distribution without libxml2 build headers, and Hosted
Python 3.11 stopped on a GPU polling test whose measured timeout was
60.00000000000006 seconds. The aggregate Hosted and MCP gates failed consequently;
Ruff, Package and POSIX passed.

The same CI fixes were independently qualified on [PR #360](https://github.com/Chain-Frost/ryan-tools/pull/360)
at 7c0c02c0de67f49189741ba7c8a4a6ee68bc3681 ([all seven jobs passed](https://github.com/Chain-Frost/ryan-tools/actions/runs/46343147148)).
Reuse its exact three corrected blobs: the Policy and hosted-test requirements specify
binary-only lxml selection, and two GPU scheduling tests use a deterministic
runner-local clock. No runtime dependency, scheduler, test exclusion or workflow gate
changes. Keep #362 based on main rather than import unrelated integration changes
from #360; these identical shared fixes can reconcile when either PR is integrated.

Local validation (Linux/Python 3.12):

- Focused runner, CAD and script inventory tests: **187 passed, 11 skipped**;
  the two corrected scheduling tests passed. Platform-specific Windows skips remain.
- Strict Pyright targeting Windows on all three changed/new Python files:
  zero errors and warnings; Ruff lint and format passed.
- A binary-only pip download for CPython 3.14/win_amd64 selected the available
  lxml 6.2.0 wheel. No production dependency metadata or package build changed.

Next: qualify the corrected #362 head in normal PR CI, including the Windows DXF
publication test. Representative CAD and mapped/UNC acceptance remain outstanding.
