# DXF overlapping TIN cleanup

<!-- check-work-register -->

| Field | Value |
| --- | --- |
| Status | Needs review — DXF cleanup merged; representative CAD and UNC acceptance open |
| Owner | Maintainer / contributor |
| Created | 2026-11-30 |
| Updated | 2026-12-23 |
| Next review | 2027-01-06 |
| Delivery | [PR #362](https://github.com/Chain-Frost/ryan-tools/pull/362) merged to main at `4ae2b9d94d8d7089b40ff2e832f8ed06f3096333`; maintained repository-only script |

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
disposable DXFs and independent readback. [Issue #361](https://github.com/Chain-Frost/ryan-tools/issues/361)
closed separately for the GeoPackage converter and does not establish DXF acceptance.

## Next action

Track the remaining checks in [#527](https://github.com/Chain-Frost/ryan-tools/issues/527).
Use a disposable copy of an approved representative ASCII terrain DXF on Windows. Inspect the
preview, publish to a new directory and reopen the DXF in the native CAD application. Compare the
retained upper surface and unaffected entities against the preview and CSV/JSON audit. Exercise
existing-destination refusal and source/output preservation on failure on an approved UNC scratch
path. Record the script revision, Windows and CAD versions, and observed outcomes.

## Completion criteria

- Portable geometry/refusal and CLI regression tests and policy checks pass.
- Representative Windows and UNC publication and non-overwrite behavior pass.
- Native CAD readback confirms the intended retained upper geometry and preserves unrelated entities.
- The implementation is merged and its hosted checks pass.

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

[Final PR CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/46347928656) passed on
`b989c5dc`, and [main CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/46349512771) passed
on `4ae2b9d9`, including hosted Windows Python 3.11 and 3.14. Representative native CAD and
Windows UNC checks remain open. The script is repository-only.

## Progress

### 2026-12-23

Verified #362's merge and the successful PR and main workflow receipts on GitHub. Retained the
accepted synthetic geometry and publication-safety evidence. No representative DXF, native CAD or
UNC validation was run during this review.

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
