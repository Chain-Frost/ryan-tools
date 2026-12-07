# Raster provenance and QGIS utilities

| Field | Value |
| --- | --- |
| Status | Needs review: checked single-PR branch |
| Owner | Unassigned |
| Created | 2026-12-07 |
| Updated | 2026-12-07 |
| Next review | 2026-12-14 |
| Baseline | main / origin/main `3090d040`; branch `feat/raster-provenance-qgis-tools` |

## Outcome and scope

Salvage the useful changes from `sync-backup-20261207-before-pull` into one PR:
optional source output for maximum searches, opt-in duration QML styling in the
maintained median wrapper, and a standalone whole-XML QGIS drive replacement
utility. Existing newer CAD safety and dependency changes on main are retained.
The original stash retains the superseded CAD files, tests, documentation and
project-specific styling prototype. The user subsequently requested submodule updates. QGIS resource changes are
kept in their independent repository and published before the parent pin is
committed. The nested QGIS plugin checkout is unchanged; `unsorted` remains
entirely excluded.

The reusable style helper belongs in `ryan_library/functions/tuflow`; the
existing statistic orchestrator owns the exact output list and stage outcomes.
There is no duplicate median wrapper. Whole-XML replacement stays standalone
and repository-only, with its distinct scope documented beside the scripts.
MCP discovery assessment is recorded in [MCP setup](../MCP_SETUP.md).

## Current state

Implementation and Windows source/installed checks are complete. Styles are opt-in and never overwrite existing
QML; only outputs planned in the current run are styled after raster success.
The QGIS utility previews by default and preserves original project/QGD bytes.

## Validation and delivery

Windows / normal Python 3.14.5, 2026-12-07:

- Focused provenance, replacement, CLI/path and existing raster/orchestrator
  tests: **47 passed**, no skips. The command uses explicit test files under
  `tests/functions/tuflow`, `tests/scripts` and `tests/orchestrators/tuflow`,
  `--rootdir=tests --import-mode=importlib -p no:cacheprovider` and
  `--ignore-glob=pytest-cache-files-*`. The normal root walk encountered an
  unrelated inaccessible old pytest-cache directory; no existing directory was
  removed. Disabling the cache plugin emits an unknown `cache_dir` warning.
- Static script inventory: **23 passed** after adding the new script and guide
  to its repository-only ledger and updating the 171/85/86 counts.
- Ruff 0.16.6 format/lint and strict Pyright on the changed Python files: pass.
- Central documentation/index and explicit links-only checks: pass.
- `python -B repo-scripts/build_library.py --skip-pip`: built and verified
  `dist/ryan_tools-26.12.7.1-py3-none-any.whl`, SHA-256
  `6b572d8450b83de0d8510706a4c33a8e0d48faad0120fbc3027461cce945e2bd`.
  The wheel is ignored by Git under the existing artifact policy; the package
  version bump is included. Runtime dependency declarations are unchanged.
- Installed that actual wheel with `--no-deps --no-compile --target` into
  disposable storage, leaving the normal environment unchanged. Copied maximum
  and median wrappers both passed `--help` and processed real synthetic
  GeoTIFFs outside the checkout: maximum 5/source ID 2; maximum of upper medians
  4/original source ID 4; exactly three adjacent QML files. No project data used.
- Windows mapped-drive/UNC path spelling and relative-base handling: covered
  in focused wrapper checks. Native QGIS visual readback remains separate.

Git delivery uses the single branch `feat/raster-provenance-qgis-tools`, with
checkpoint commit title `Add raster provenance and QGIS project utilities`.
The PR description records the publication receipt and hosted-check outcome;
review the [branch](https://github.com/Chain-Frost/ryan-tools/tree/feat/raster-provenance-qgis-tools).
The original `sync-backup-20261207-before-pull` stash is retained. Original local QGIS-resource changes are separately retained in its
`sync-backup-20261207-before-parent-pr` stash. The nested QGIS plugin checkout
remains untouched.

## Next action

Review the published PR and its final-head CI, then perform representative QGIS
visual readback if required before adoption. No merge is requested. The shared
parent worktree is returned to main after publishing; the nested QGIS checkout
is locally excluded from parent discovery, with no content moved or deleted.

## Completion criteria

- Focused safety/behaviour tests, Ruff and strict typing pass.
- Build and installed-wheel copied-wrapper smoke pass, or limitations recorded.
- Single PR published with validation evidence; original stash preserved.
- Shared parent worktree returned to main; independent repository state preserved.


## Progress

### 2026-12-07

Separated the useful stash features from superseded CAD/dependency edits,
replaced the duplicate styling prototype with an opt-in maintained workflow,
and added explicit output protection and focused regression coverage. The
original stash preserves all excluded work. The user-requested submodule update
is included as described below. No unrelated overdue work front
was resumed. Final PR publication and hosted evidence are recorded in the PR
so that CI-only status updates do not require another source push.


## Included submodule update

- `qgis-resources`: pin `5c2bee48b7863316333732a203ee306d889b1eef` on the published
  [resource branch](https://github.com/Chain-Frost/qgis-resources/tree/feat/provenance-qgis-layout-20261207).
  It builds on published `06694c4`, which already combines the safer maintained
  selected-layer converter and newer loaded/active FLT conversion fixes. The
  local older converters remain in the resource stash instead of overwriting
  those fixes. New commit `5c2bee4` adds the original MLGD print template and its
  project-specific path/asset limitations. No second PR was created; the parent
  PR reviews this published submodule commit by pin.
- Resource validation: five converter/test Python files pass the resource
  repository's Ruff lint/format configuration. Focused tests: **7 passed,
  8 skipped** because native PyQGIS/GDAL bindings are unavailable to ordinary
  Python. The 2,377-element QPT parses as XML; its seven original external path
  references are documented, and referenced model data is not bundled. A QGIS
  MCP readback attempt returned `Error executing tool execute_code`, so native
  layout and QML acceptance remains unverified.
- `tests/test_data`: clean fast-forward from `f3c49e8` to remote `b7fca69`.
  Main already records `b7fca69`, so this fixes the stale local checkout without
  adding a parent gitlink downgrade or a new test-data commit.
- On return to parent main, the resource checkout is returned to main's recorded
  `1f3bd8b`; the PR's updated pin stays on the published PR branch. Both saved
  stashes remain available. `unsorted` and `excel-resources` are not traversed.
