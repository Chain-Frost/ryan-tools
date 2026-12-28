# Raster source provenance and duration styles

## Current delivery status — 2026-12-20

**Status:** Merged raster-only software; representative adoption pending.

**Next review:** 2027-01-03 or when the specified evidence or owner decision becomes available.

[PR #392](https://github.com/Chain-Frost/ryan-tools/pull/392) merged at `70301221` after the raster-only split; [main CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/50593425008) passed. The resource pins, duplicate repather and package-version proposal were excluded. Keep #371 separate and retain representative project and native Windows desktop/UNC acceptance; do not rerun the accepted Linux synthetic evidence.

The record below preserves the original implementation, testing and review history. Earlier statements such as “draft”, “no main merge”, planned review dates and then-current tasks are historical and superseded by this reconciliation; no new native test or release is asserted.

## Historical evidence (prior checkpoints)

| Field | Value |
| --- | --- |
| Status | Needs review: raster-only split |
| Owner | Unassigned |
| Created | 2026-12-07 |
| Updated | 2026-12-20 |
| Next review | 2026-12-27 |
| Baseline | main `d12b160f`; branch `feat/raster-provenance-qgis-tools`; combined head `747ecfc8` retained in ancestry |

## Current scope and next action — 2026-12-20

[PR #392](https://github.com/Chain-Frost/ryan-tools/pull/392) is now deliberately
raster-only: optional maximum-raster source outputs, source-product exclusion
and collision detection, and opt-in duration QML styling for the maintained
median wrapper. The existing workflow parser accepts duration-first and
TP-first input names. Original-input legends drive style classes, and dry runs
and existing-output refusals retain their previous protections. No new
wheel/MCP script is introduced. The global logging behaviour and pandas
compatibility are already delivered by [#422](https://github.com/Chain-Frost/ryan-tools/pull/422)
at main `c09b67e7` with exact-head CI.

The later combined head `747ecfc8` retains the copied-wrapper and QGIS receipt and remains an actual ancestor for traceability.
The split is based on current main and keeps only selected raster changes.
The overlapping repository-only QGIS whole-project repather, its tests and
guide, and proposed QGIS/Excel resource gitlinks are **excluded** from this
delivery; existing [#371](https://github.com/Chain-Frost/ryan-tools/pull/371)
owns that repather/resource coordination and must retain its existing
acceptance/owner-approval gates. The original repather variant and proposed
pins remain in #392's original history and the local backup stashes. The
existing project/version/dependency and submodule state from main is preserved:
no version bump or submodule update. Resource approvals and external
application qualification are not part of the raster merge.

Validation of the retained code and test blobs before publishing: Linux
CPython 3.13.5 / GDAL 3.10.3 / Rasterio 1.5.2, pinned synthetic raster fixture
`b7fca6986abb870564452c6ed8f886461e2e8a10`, run against
an installed-source overlay with the exact #392 raster blobs. The nine changed
Python files passed Ruff lint/format and strict Pyright. The focused group
passed 29 tests, including #422's logging regression; four Windows-only
mapped-drive/UNC spelling cases were skipped. No fresh complete-tree package
build, Windows/application replay or exact-head hosted result is claimed.
The preceding `d36e33d2` combined-head receipt includes a tested local wheel,
copied wrappers and QGIS Linux style readback; those are historical results,
not proof for the new split SHA.

Next action: require successful exact-head hosted CI including Package and
an independent fresh review of the raster-only split. Keep remaining
representative project and Windows desktop/UNC acceptance explicit, and
handle the excluded work under #371. No related resource merge or pin
approval is inferred.

## Historical combined-scope evidence (retained; not the current delivery)

The following describes the original branch contents and evidence before this
split; all scope, pins and delivery statements below are historical.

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
  stashes remain available. `unsorted` is not traversed. Excel resources are included below.


### Excel resource receipt and final PR

[PR #392](https://github.com/Chain-Frost/ryan-tools/pull/392) includes the
published QGIS resource pin and the Excel resource pin `ca91c227d61c8fa93fd7318bf82fcc83e30df8b2`
([published workbook branch](https://github.com/Chain-Frost/excel-resources/tree/feat/ifd-datahub-2026-workbook)).
The final submodule check found the original untracked IFD/Data Hub workbook.
Its older bytes are saved in the Excel submodule's separate
`sync-backup-20261207-before-parent-pr` stash. The existing published branch
already contains the workbook and the newer no-adjustment unity-factor fix;
that version is retained instead of reintroducing the older local workbook.
Only this exact LFS asset was retrieved. Its 58,592 bytes match the published
LFS SHA-256 `bdf44cb7f377cc62a7df2d156ae40765e249e443a1a7432c14d21807e421e9d6`;
ZIP integrity and six-sheet readback pass. The `CCF!B8` no-adjustment formula
uses the factor headers to size its unity array. No formulas or cached values
were rewritten locally. Native Excel recalculation recorded by that branch is
historical evidence, not a newly performed acceptance check.

The complete parent focus set passes **70 tests** against the refreshed
`b7fca69` test-data checkout. All three original stashes are retained. On return
to main, Excel resources are returned to its recorded `6cb86e7` and QGIS
resources to `1f3bd8b`; both included updates remain available through the PR's
published pins. The separate QGIS plugin directory remains locally excluded.
Hosted checks are tracked on the final PR head in its description. No merge.


### 2026-12-20

Fixed both PR #392 review findings. Maximum discovery excludes planned provenance
rasters even when source generation is disabled or search globs overlap. Duration
styles use the workflow's filename parser and support both duration and TP orders.
The new cases reproduced three failures before the fixes. Afterward, 56 focused
Python 3.13/Linux tests passed with four Windows-only path cases skipped. Ruff
and strict Pyright passed on the changed Python files. The environment became
unavailable before the verification rebuild could finish.

The interrupted checks were completed on d36e33d2. Raster discovery had disabled
all Ryan Tools logging in the process. Running the EG02_013 reporting-line case
after discovery reproduced the empty log. Removing the global disable restored
the warning and kept the history export. The same fix reached main via #422.

The verified wheel (SHA-256 `7e0b69848d5098196ab6f5e7a171d175133b50db414c779a8105729308da18fe`)
was installed into a disposable directory. Copied wrappers on Linux with Python
3.13 retained maxima 0.3 and 0.4 and the NoData cell through three broad-glob
runs with source output on, off and on. Searches exclude every planned maximum,
source raster and legend. Conflicting value and source destinations fail before
processing. QGIS 3.40.6 loaded all three TP-first median and maximum styles,
with the expected 0030m and 0060m labels and transparent source ID zero.

Reconciliation with main at c09b67e7 preserves the raster changes and both
resource pins. Check the new CI results, resource approval and version before
merging. Linux checks do not establish Windows desktop or network acceptance.
