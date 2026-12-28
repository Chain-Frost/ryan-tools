# Installed scripts, MCP workflow distribution and package identity — requirements traceability

## Current delivery status — 2026-12-20

**Status:** Complete — scoped distribution delivery.

**Next review:** — (bounded work complete; separate follow-ups remain in their owning records).

#137 merged at `6e2d0f1d`; [main CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/41225565803) passed. Historical requirements and inventory snapshots remain. #149 retains deferred native engineering/network acceptance and #180 broader lifecycle audit; no blanket acceptance claim.

The record below preserves the original implementation, testing and review history. Earlier statements such as “draft”, “no main merge”, planned review dates and then-current tasks are historical and superseded by this reconciliation; no new native test or release is asserted.

## Historical evidence (prior checkpoints)

| Field | Value |
| --- | --- |
| Status | **Technical CI and consolidated review complete at `837184b`; maintainer acceptance/squash-merge decision outstanding** |
| Owner | ChatGPT (corrective PR author); maintainer retains acceptance |
| Created | 2026-10-17 |
| Updated | 2026-11-01 |
| Next review | Maintainer decision on outstanding A/F gates and later squash merge to main |
| Original requirements | [Complete 17 October baseline, preserved verbatim](../audits/2026-10-17-installed-scripts-original-requirements.md) |
| Previous implementation | [Prematurely merged PR #130](https://github.com/Chain-Frost/ryan-tools/pull/130), squash commit `1ac42c6` |
| Corrective branch | `fix/pr130-review-and-requirements-20261019` / [PR #137](https://github.com/Chain-Frost/ryan-tools/pull/137); **no automatic merge** |

## Controlling rule: no silent scope reductions

The linked **original requirements document** is part of the active requirements set. **Every original bullet remains in
scope** until it is verified against the implementation, or a later, explicit maintainer decision supersedes it.
Historical "no implementation/leave draft" sequencing instructions describe the 17 October planning phase,
not permanent restrictions on future authorized work.

**Merged PR #130 did not prove that the original scope was complete.** It implemented a manifest and a copy helper,
and several other requirements were already implemented in PR #120, but it prematurely converted incomplete
validation into optional follow-ups and declared 83 files "reviewed" without per-file assessments.
The reconciled manifest selects 85 files, including the separately packaged QGIS path-repair wrapper, and excludes 66 source-tree files; inclusion/exclusion is **provisional**.
Neither "not included in the wheel" nor "included in the wheel" proves a file's lifecycle or operational safety.

The requirement to finish/merge PRs #118 and #119 before PR #130 **was specifically removed by the maintainer**.
Those PRs remain independent work; their own technical correctness and data validation remain required.
**22 October 2026 decision supersedes earlier Python 3.13 support:** the maintainer explicitly directed removal of Python 3.13 support from this PR and repository. Python **>=3.14** is now required for `ryan-tools`; independent dependencies retain their own declared constraints.

## Status definitions

- **Implemented, verification incomplete**: code or packaging exists, but at least one original acceptance
  gate lacks evidence. Do not mark "complete" simply because hosted CI passed.
- **Partially implemented**: some behavior exists, but the original requirement has an unimplemented portion.
- **Not assessed**: evidence was not gathered; do not interpret this as working or defective.
- **Verified (bounded)**: named tests establish the specific limited behavior, not general engineering acceptance.
- **Superseded with decision**: a documented later maintainer decision explicitly changed the requirement.

## Current A/B inventory and integration — open PR #137

- Count reconciliation: **151 tracked source files**, **85 currently selected wheel files**,
  **66 repository-only files** and **34 distinct MCP script paths**. The last
  number is catalogue exposure, not all installed scripts.
- Discovered two mistakenly packaged scripts with **import-time Windows
  authentication and file-copy side effects**:
  `file-management-python/copy_file.py` and
  `file-management-python/copy_folder.py`. Their original editable versions
  remain in the repository, but both are removed from the wheel manifest and
  remain out of the MCP catalogue.
- The non-executing 151-file AST inventory now detects import-time mutation
  calls; its `--check` gate fails on any selected Python wrapper missing a
  protected entry point, failing parse, or containing detected dangerous
  import-time calls. The current selected-script audit runs in Linux CI as
  well as Python tests.
- A **static check is not equivalent to full behavior parity**. Workstream A
  needs accepted per-file lifecycle/ownership dispositions. Workstream B
  additionally needs tested CLI/default/no-pause/exit/output contracts,
  including representative no-checkout wheel runs, and explicit decisions for
  editable standalone scripts lacking a modern CLI. Do not mark those gates
  complete from an AST scan alone.
- Workstream D hydraulic package migration was implemented in earlier PRs.
  Independent hydraulic evidence is owned by `ryan-culverts` and `run-hy8`:
  `ryan-culverts` PR #29 is **merged** with reviewed HY-8 comparison evidence.
  The near-crown anomaly is documented and the wider shape issue #3 remains
  open. Do not reframe that accepted review as missing local tests in this PR.
- Workstream E already delivered the `ryan-tools` distribution, verified
  installed wheel, publishing workflows and upgrade documentation. Remaining
  optional client-specific desktop install verification does **not** require
  revisiting the distribution rename in this PR.

## October 2026 resumed validation (PR #137 latest main integration)

- Corrected the malformed wheel manifest after merging main: removed 34 duplicate entries, preserved both deliberately excluded unguarded network-copy scripts as repository-only, and retained the newly introduced protected file-inventory wrapper.
- Merged current main including the read-only TUFLOW user-activity wrapper and standalone shapefile converter. The 31 October post-main integration selected 84 wheel files and 150 tracked files; the dedicated QGIS path-repair script from now-integrated PR #154 increases the selection to **85 unique wheel files**, **66 repository-only files**, and **151 tracked files**. The 34 distinct MCP script paths remain a separate curated set.
- Added **copied-wrapper end-to-end tests** covering disposable file-inventory CSV output, read-only GeoTIFF audit, recursive file listing and missing RORB input handling; expanded --help coverage to 17 safe wrappers. The audit report remains static evidence, not blanket runtime certification.
- No hydraulic parity retesting is requested here: `ryan-culverts` owns HY-8 validation. PyPI naming/distribution rollout is previously implemented and does not need reimplementation.
- Project-specific Windows network drive, QGIS/TUFLOW execution and maintainer per-file lifecycle decisions remain explicit acceptance gates for A/B, not silently waived.

## 31 October 2026 — integrated #154 and final CI repair

- Supporting QGIS PR #154 is **merged into the #137 branch only**, via merge commit
  `c8d0743`. Its four inline review threads are resolved with documented
  output-relative path rewriting, cross-drive fallback, explicit mapped-drive
  to UNC equivalence, and auxiliary SQLite WAL/rollback-journal checks. Audit
  remains read-only by default; path repair is a separate new-file-only tool.
- Review at `c8d0743` found 11 strict Pyright attribute-access errors in
  the existing raster metadata helper because Rasterio's Cython-backed
  metadata interface was not fully visible to the checker. PR #137 now carries
  a narrow metadata protocol and focused response/read-only tests
  (`ad6122c`, `b338da9`), followed by Ruff spacing corrections. **Do not
  report this fix as CI accepted until the exact final head passes.**
- Current package selection is **151 tracked = 85 wheel + 66 repository-only**;
  **34** unique MCP script targets. The 47-entry backlog now contains
  **46 open/deferred/partially verified items and 1 accepted-closed item (AB-023)**;
  these are not 46 newly introduced merge-blocking defects.
- Original A/F engineering approval, **real TUFLOW and scoped Windows/UNC tests**,
  proportionate lifecycle decisions and output parity remain open where recorded,
  **excluding the accepted/closed HY-8 comparison gate**.
  This corrective code PR **does not declare those gates complete or approve
  a release**. Merge/release disposition requires an explicit maintainer
  decision. Later delivery to `main` will be a **squash merge**, not an
  intermediate merge of all historical branch commits.
- **Exact code acceptance at `837184b`: all six checks passed** — [Python CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/41215916979) and [Fast PR](https://github.com/Chain-Frost/ryan-tools/actions/runs/41215916999). Hosted Windows: **1,674 passed / 25 skipped / 7 deselected**, with 127 nonfatal warnings; strict Pyright: **0 errors, 0 warnings**; wheel, MCP/Python 3.14, POSIX security and Ruff all green. Historical job label referencing Python 3.13 is not its runtime.
- The consolidated Codex review of `350d41b` identified two new P2 QGIS issues: unmatched relative sources when output is relocated, and FileGDB directory sources wrongly failing metadata existence checks. Both were corrected with functional/unit tests (`e8fb5a4`, `07299e1`, `bc17b79`; formatting at `837184b`). Additional QGS/QGD companion collision fixed at `d181b15` with regression. All **22 PR #137 review threads resolved**, plus the four resolved on integrated #154.
- **Current next action:** maintainer must decide the explicitly retained lifecycle/engineering acceptance gates and authorize later **squash merge** of #137 to `main`. The PR remains open/unmerged, with no PyPI publication. Original A/F unverified application, network, interruption and numerical parity gates are **not** declared complete.

## 1 November 2026 — explicit maintainer acceptance disposition

**HY-8 (AB-023 / H6): closed by maintainer decision.** The user accepted
existing HY-8 / `ryan-culverts` comparison evidence from merged
[ryan-culverts PR #29](https://github.com/Chain-Frost/ryan-culverts/pull/29).
No further numerical-comparison campaign or HY-8-wrapper acceptance test
is required as a gate for #137. This is a scope/evidence acceptance decision,
**not** an assertion that the 22 October Windows #146 host ran HY-8.
Independent future hydraulic issues and code changes keep their own review
requirements; they do not reopen AB-023 automatically.

**TUFLOW remains open** for controlled real-executable/model-run acceptance:
simulation runner (AB-012), initialisation (AB-013) and native ASC_to_ASC
(AB-029); read-only model preflight and TLF run coverage are tracked
separately under AB-046/047. Test failures, exits, cancellation, output
preservation and expected results in authorised disposable models as relevant.

**Windows/UNC remains only per workflow.** Existing authorised mapped/UNC
copy, long-path and bounded native GDAL/QGIS results remain accepted. Do not
rerun them merely to satisfy older generic checklist wording; validate
additional network, lock and interrupted-operation scenarios only where a
specific AB row identifies an untested script/operation.

The [Markdown backlog](../audits/2026-10-22-script-remediation-backlog.md)
keeps all **47 historical IDs**, now **46 open/deferred/partially verified
and 1 accepted-closed**. It groups future work into active installed safety,
external engineering checks, historical repository-only lifecycle decisions,
and cross-cutting inventory/contracts. A non-executable, experimental or
historical source file does not need automatic full engineering sign-off
unless intentionally adopted as a supported tool.

The later delivery plan for #137 remains an authorised **squash merge to
`main`**; this documentation decision does not merge or publish anything.

## Original non-negotiable decisions (D1–D9)

| ID | Original requirement | Current assessment and supporting evidence |
| --- | --- | --- |
| D1 | Keep GitHub repository `Chain-Frost/ryan-tools` | Verified (bounded): repository identity unchanged |
| D2 | Comprehensive default engineering/scientific/GIS pip install | Partially verified: `pyproject.toml` retains broad default dependencies; full supported-environment installation matrix not independently accepted |
| D3 | Plan to stop Python 3.13 support in November | **Superseded 22 October:** maintainer directed immediate Python >=3.14. Package metadata, installer checks, CI execution and wheel validation adopt the new floor. |
| D4 | Install maintained scripts, preserve editable defaults and original CLI contracts | Partially implemented: sibling wheel layout exists; per-script behavioral and lifecycle audit incomplete |
| D5 | Curated MCP exposure and capability/mutation approval metadata | Implemented, verification incomplete: JSON catalogue and profile tests exist, check individual command flags and real mutation boundaries |
| D6 | Migrate hydraulic submodules only after tested pip parity | Dependencies and gitlink removal implemented. **HY-8 numerical comparison accepted under merged [ryan-culverts PR #29](https://github.com/Chain-Frost/ryan-culverts/pull/29); AB-023 closed by maintainer decision.** General dependency reproducibility remains tracked in H1/H4, not as another HY-8 numerical gate. |
| D7 | Treat PyPI rename as separate deliberate transition | Later implementation in #120: distribution now `ryan-tools`; maintain upgrade/release verification, trusted publication evidence and retired-name instructions |
| D8 | Windows/QGIS/TUFLOW/HY-8, UNC/mapped paths, `Path.absolute()` | Bounded Windows mapped/UNC copy and GDAL/QGIS checks passed; **native TUFLOW and workflow-specific network/locked-file checks remain open**. HY-8 comparison accepted separately (AB-023); the October Windows host did not run it. |
| D9 | Original PR was planning-only, not authorized to change runtime then | Historical phase restriction; later implementation was requested but original functional/validation scope **was not cancelled** |

## Workstream A — inventory, lifecycle and packaging policy

| ID | Requirement (full wording in preserved baseline) | Status and remaining acceptance |
| --- | --- | --- |
| A1 | Inventory every source script by domain, owner, lifecycle, dependencies, invocation, headless behavior, mutation and external application | **Partially implemented.** The [file-by-file audit ledger](../audits/2026-10-19-installed-scripts-inventory.md) enumerates current paths and the new `repo-scripts/audit_installed_scripts.py` safely generates syntax/import/headless/path signals without executing wrappers. Manual owner/lifecycle/invocation and acceptance remain outstanding |
| A2 | Independently classify packaged maintained, packaged not MCP, or repository-only | **Not completed.** Current manifest is provisional; individual disposition/evidence still required |
| A3 | Prioritize TUFLOW/GDAL/hydraulic/RORB/archive and other representative maintained workflows | Partially implemented; 34 catalogue script paths currently represented, not a guarantee that all useful maintained scripts were assessed |
| A4 | Exclude unverified/obsolete/project-specific and repo maintenance material | Partially implemented; verifier excludes repo maintenance files and an allowlist exists, but individual lifecycle decisions were not justified |
| A5 | Audit import-time side effects, hard-coded paths and checkout-relative resource behavior | **Not assessed for every included script**; cannot claim installed-runnable beyond bounded tested examples |
| A6 | Preserve copyable original file, editable defaults and wrapper + library version display | Copy helper added in #130; version display and default/CLI parity are not verified for every maintained wrapper |

## Workstream B — wheel layout and installed invocation

| ID | Requirement | Status and remaining acceptance |
| --- | --- | --- |
| B1 | Stable original-script wheel strategy and resource handling | Implemented, verification incomplete: sibling `ryan-scripts` staging exists; validate layout, package resource metadata and supported install platforms |
| B2 | **Only individually allowlisted maintained wrappers**, with companion resources | Partially implemented: 85-file allowlist and exact member checks are included in the current PR; exact-head verification is required; individual lifecycle/resource review incomplete |
| B3 | Location resolver independent of cwd, checkout and PYTHONPATH | Implemented, bounded no-checkout wheel smoke passes; cross-install/source selection cases need additional evidence |
| B4 | Checkout development precedence and explicit diagnostics without stale wheel execution | Partially implemented in MCP registry; test selected checkout, wheel version/source differences and diagnostics |
| B5 | CLI help/no-pause/defaults/error codes/no implicit destructive behavior | Not verified for every packaged script |
| B6 | Stable installed wrapper list/copy without uncontrolled PATH executables | Implemented in #130 but **P2 symlink race found in review**; corrective code/tests in new PR, pending CI and review |
| B7 | Update wheel build/verifier/smoke/tests/install/release docs in implementation | Partially implemented; exact member tests and smoke exist, but release/migration and external acceptance remain |

## Workstream C — MCP reconciliation

| ID | Requirement | Status and remaining acceptance |
| --- | --- | --- |
| C1 | Reuse existing MCP server, registry, models and JSONs | Implemented, bounded source inspection |
| C2 | Installed wheel selection for users, explicit checkout precedence for development | Implemented, verification incomplete on mixed environments |
| C3 | Explicit module/script/console execution targets | Implemented, catalogue validation still needed per target |
| C4 | Command/help/scenarios, wrapper and installed version, external prerequisites and approval diagnostics | **Partially implemented**: paths/help/scenarios/version/approval metadata exist; PR #137 now reports script provenance, installed distribution version and explicit `not_verified`/`not_declared` external prerequisite state. Runtime executable/version checks and comprehensive per-workflow assessments are outstanding |
| C5 | Small curated discovery/read-only surface; no indiscriminate command publication | Implemented, bounded hosted tests |
| C6 | Safe capability categorization for overwrites/deletes/external programs and flag escalation | Partially implemented; catalog metadata present, per-workflow destructive-flag review incomplete |
| C7 | Safe defaults, preview/dry run, confirmation and useful agent-facing failures | Partially implemented; test each exposed workflow and sensitive flag |
| C8 | Reconcile all actual workflow catalogue entries; classify dead/unavailable truthfully | Catalogue script target file presence is tested, **not** equivalent to runtime capability checks or full CLI validation |
| C9 | Distinguish installed/repository sources, absent external applications and distribution versions in `check_repo_health` | **Partially implemented**; PR #137 adds `workflow_availability_scope=entry_point_only`, `external_prerequisite_validation=not_performed`, and `active_script_source`. Verify actual external binaries and installed/checkout contexts separately |
| C10 | Direct `run_workflow` execution requires separate reviewed design | Retained as **separate future decision**, not quietly removed; no automatic execution authorized |

## Workstream D — hydraulic pip migration

| ID | Requirement | Status and remaining acceptance |
| --- | --- | --- |
| H1 | Check independent PyPI releases, ownership, trust and tested versions | Partially verified; publication/ownership provenance and cross-platform compatibility evidence incomplete |
| H2 | Replace embedded solver contents with package dependencies | Verified (bounded): dependency metadata and wheel exclusion tests |
| H3 | Remove obsolete solver gitlinks, package paths and utilities after parity | Removal implemented; accepted HY-8 numerical comparison is owned by the independent `ryan-culverts` evidence, with AB-023 closed by maintainer decision. No duplicate HY-8 run required for #137. |
| H4 | Reproducible tested dependency versions/bounds/constraints | Not fully verified; existing lower bounds alone do not guarantee future numerical reproducibility |
| H5 | Verify external solver dependency declarations and imports | Verified (bounded) by package and smoke jobs |
| H6 | Preserve engineering parity, numerical validation, Windows HY-8 acceptance | **Closed for #137 by maintainer decision (1 November 2026)**: accept existing numerical comparisons in merged [ryan-culverts PR #29](https://github.com/Chain-Frost/ryan-culverts/pull/29); see closed AB-023. This is acceptance of independent evidence, **not** a claim that the October #146 host ran HY-8. Changes to wrappers in the future still need proportionate tests. |

## Workstream E — package identity and Python support

| ID | Requirement | Status and remaining acceptance |
| --- | --- | --- |
| E1 | Preserve repo identity and `ryan-mcp` command | Implemented |
| E2 | Confirm new PyPI distribution name and ownership | Renamed in #120; check actual release credentials and published migration evidence |
| E3 | Migration, Trusted Publishing, wheel metadata, docs and old-name handling | Partially implemented; assess upgrade edge cases and release audit separately |
| E4 | Keep Python distribution/import namespace distinctions and compatibility | `ryan_library` remains stable; legacy `ryan_functions` removal was separately authorized; verify external upgrade instructions |
| E5 | Planned >=3.14 floor in November | **Implemented in PR #137 per 22 October maintainer decision:** Python >=3.14 is required. The legacy CI status-check label remains until GitHub branch protection is updated. |
| E6 | Retain broad default dependency environment | Implemented metadata; end-user installation validation remains separate |

## Workstream F — validation and rollout

| ID | Requirement | Status and remaining acceptance |
| --- | --- | --- |
| F1 | Exact included/excluded maintained-script inventory tests | Wheel member equality tests pass, but maintained/legacy designation **has not been proven individually** |
| F2 | Verified wheel in neutral no-checkout Windows Python, MCP and representative help | Verified (bounded) on #137 integrated head `060fc17`: 85-file wheel inventory, isolated-wheel package checks and representative wrapper smoke. Native engineering/output validation remains script-specific, not a new global wheel check. |
| F3 | Synthetic read-only/creating workflow and failure behavior tests | **Partial**; systematically cover declared catalog targets and missing inputs/tools |
| F4 | Application-specific GDAL/QGIS/TUFLOW/HY-8 acceptance | Bounded real GDAL/OGR and QGIS checks passed in October. **Native TUFLOW** model runner/project setup/ASC_to_ASC remain tracked (AB-012, AB-013, AB-029); network/locked-file checks are scoped to affected scripts. **HY-8 comparison is accepted and closed (AB-023)**, not an outstanding #137 gate. |
| F5 | Copy wrappers on UNC/mapped/long/whitespace paths; version/log/progress/exit parity | **Accepted bounded tests** passed on SSD, long paths and authorised mapped/UNC scratch; no global rerun. Only named workflow-specific network/lock/interruption/output contracts remain in the AB rows. |
| F6 | Profile approval filtering; no implicit MCP execution | Existing regression tests, but destructive-flag audit remains |
| F7 | Ruff/Pyright/pytest/docs/wheel/hosted validation on exact final head | Verified on #137 integrated code head `060fc17`: all six checks green, 1,674 hosted passed/25 skipped/7 deselected, strict Pyright 0 errors/0 warnings. Later acceptance-document-only changes need their own documentation/CI verification. |
| F8 | Migration order, constraints, publication cutover and old-name timelines | **Partially documented**, release evidence/acceptance still required |

## PR #130 review finding and correction

The automated review submitted after #130 merged identified
[P2 destination symlink-swap vulnerability](https://github.com/Chain-Frost/ryan-tools/pull/130#discussion_r4307875276)
in `ryan_library/mcp/installed_scripts.py`. It remained unresolved at merge.

The corrective PR changes copying to use exclusive creation when not overwriting, and to stage a temporary file in
the destination directory followed by `os.replace` when overwriting. The latter replaces the destination **entry**
without following a symlink swapped in after validation. Regression tests simulate symlink and hard-link swaps,
as well as a failed staging copy. Review on PR #137 additionally identified POSIX permissions loss from temporary-file mode `0600`; this is addressed by copying the source mode to the staged file before atomic replacement and testing both copy paths. Comment/thread closure must follow a verified code fix; do not dismiss feedback
or mark a thread resolved merely because a PR merged.

## Required review process

1. For every review comment, record the exact link, code impact, response, fixing commit, tests and resolution state.
2. Resolve threads **only after** evidence passes; a green CI run from before review is insufficient.
3. Review any newly posted comments at the final head, including comments arriving after checks/ready-for-review.
4. Complete and agree the original workstreams above or preserve each unresolved requirement as a tracked
   blocker/open item. **Do not merge an "all scope complete" PR while A/F engineering gates remain unresolved.**
5. Keep #118/#119 independent; do not use their open status to conceal other unfinished requirements.

## Delivery state

### 22 October 2026 — supporting PR #146 Windows acceptance

At supporting revision `20cf28a91a1bc59e76ce42da9366299f07a354b3`, Windows Python 3.14 MCP checks
with authorised mapped/UNC scratch, long-path and real GDAL/QGIS opt-ins:
**98 passed, 10 skipped** (Windows symlink privileges and POSIX-only cases).
Ruff, scoped strict Pyright, isolated current-version wheel discovery and scoped
documentation link checks passed. All six exact-head hosted checks passed.
Local Python 3.13 was excluded at the user's request. QGIS MCP retry and
copied-GeoPackage desktop probe passed after the user enabled MCP; diagnostics are degraded by server 0.15.2 / plugin 0.15.1 mismatch.
Licensed **TUFLOW** execution acceptance remains outstanding. Separately accepted HY-8 numerical comparisons were closed by maintainer decision on 1 November 2026 (AB-023); no repeated comparison is required for #137.
See the [Windows evidence](../mcp-handoff/2026-10-21-cf-windows-acceptance.md#windows-execution-evidence--22-october-2026)
for versions, commands, wheel hash, environment corrections and limitations.
Evidence documentation is committed on the supporting branch at the user's request;
no push, merge, publication or simulation. Next action: align QGIS MCP plugin/server versions
and select disposable licensed baselines for remaining application checks.
31 October integration carries forward that bounded evidence. The 151-row ledger now includes the separate, non-MCP QGIS path-repair script in #154 as well as the input-preflight script added on main, with 85 wheel-selected files. External licensed-tool acceptance and owner sign-off are separate follow-ups.

- **2026-10-17:** Original requirements drafted in PR #130.
- **2026-10-18:** Existing implementation in #100/#120 reviewed; partial script packaging added in #130.
- **2026-10-18:** #130 merged at `1ac42c6`, before automated review produced the P2 finding.
- **2026-10-19:** New corrective branch restores the complete original baseline and status matrix, introduces a
  file-by-file inventory ledger, and fixes the P2 target-swap issue; **CI/maintainer review and follow-up work remain**.

No release publication or merge is authorized merely by updating this record.


### 2026-11-01 PR #187 inventory and validation repair

PR #187 adds five repository-only sources. The current ledger contains 156 rows:
85 wheel-selected and 71 excluded, with 34 existing MCP script paths. Historical
151-file acceptance above remains evidence for its recorded commit only. The new
interactive Windows diagnostic and project-specific plotting scripts remain outside
MCP; the archive CLI remains repository-only pending broader acceptance.

Local validation on `feat/windows-restart-history`, based on `0c342e8` plus unstaged
repairs: Ruff lint/format and strict Pyright pass for all nine PR Python files;
33 focused archive/inventory tests pass. Documentation and Loguru policy checks,
compilation, all five Python CLI help checks and two synthetic plotting smoke
checks pass. Current uptime/no-events PowerShell smoke passes. The current-version
26.11.1.6 wheel rebuild and verification pass; both copied archive wrappers pass
help outside the checkout with the archive module imported from the wheel target.
The package version and retained wheel have no Git changes. Real project plotting,
mapped/UNC archive acceptance and restart-cause classification remain separate
validation boundaries.

Delivery: changes are unstaged, uncommitted and unpushed; no merge or release.
Next action: review and commit the bounded PR #187 repairs, push, then verify new-head
hosted CI. Prior hosted results (two inventory failures) describe the old head.
Next review: 2026-11-08 for this PR follow-up; the broader maintainer gate is unchanged.


PR #187 uptime follow-up: each startup group and exported CSV row now includes
uptime for the session beginning at that startup. OS shutdown event 13 supplies
the end time; event-log stop 6006 is explicitly approximate. Missing shutdowns
remain unknown, and CIM identifies the active session. Synthetic PowerShell
checks passed for all four cases, CSV export and MaxStartups selection. The live
script invocation since 2026-10-01 also passed: the two latest groups displayed
10d 6h 21m and 8d 20h 48m (current session). Changes remain unstaged.


### 2026-11-02 PR #187 review fixes

Addressed the three findings on pushed head `40a50ef` locally:

- [Relative executable base](https://github.com/Chain-Frost/ryan-tools/pull/187#discussion_r4436557826): make the configured 7-Zip path absolute before changing directories.
- [Literal volume matching](https://github.com/Chain-Frost/ryan-tools/pull/187#discussion_r4436557828): use directory enumeration and literal prefixes for collision checks, discovery and cleanup in both archive implementations.
- [Empty event query](https://github.com/Chain-Frost/ryan-tools/pull/187#discussion_r4436557829): treat only `NoMatchingEventsFound` as empty history and rethrow other query errors.

Validation: 15 focused archive tests pass, including native relative-executable regression and bracketed-name success, collision and cleanup checks. Ruff lint/format, strict Pyright on all five modified Python files, Loguru policy and diff whitespace checks pass. Synthetic PowerShell queries return exit 0 for no matching events and exit 1 for access/query failure. Package build and verification pass for 26.11.2.1; a copied wrapper outside the checkout creates a native split archive with a bracketed filename and relative executable using the rebuilt wheel. The first native regression attempt picked up the older installed package; source tests were rerun with the source environment, and the separate wheel check verifies the rebuilt package.

Delivery: maintainer authorises commit/push on 2026-11-02. The review-fix commit carries this record; new-head hosted CI must be verified after pushing. All six hosted checks pass for `40a50ef`, which predates these fixes. Next action: verify new-head CI, then respond to and resolve the three threads. No merge or release authorised. Next review: 2026-11-08.


### 2026-11-03 PR #190 raster-script lifecycle correction

The maintainer returned `run_grouped_asc_to_asc_statistics.py` and
`run_python_raster_calculations.py` to `ryan-scripts/unsorted-python`. They are no longer packaged or MCP-catalogued.
The maintained mean and median statistic-then-maximum wrappers intentionally remain separate project-editable entry
points over their shared generic orchestrator. The current 156-row inventory contains 83 wheel-selected files,
73 excluded files and 33 existing MCP script paths. Focused MCP, installed-script and packaging validation passes with
97 tests passed and 10 skipped. Documentation link validation and the 26.11.3.1 package build/verification pass. Ruff
could not launch under the workstation's application-control policy and remains an exact-head CI check. Git delivery
is recorded on PR #190.

### PR #190 CI repair - 3 November 2026

Reconciled current remote head `2dffddb4` before repair. The raster-script moves
left the promoted-script test import configuration pointing at the old folder,
causing three hosted collection errors. Added the repository-owned
`ryan-scripts/unsorted-python` import directory (not the excluded `unsorted`
submodule), formatted the changed MCP registry test, and corrected two stale
documentation references. Focused validation: 101 passed, 2 existing skips;
strict Pyright clean on the two changed test files; Ruff lint/format passes on
all 14 PR-changed Python files; seven-document and Loguru policy checks pass.
No package implementation or metadata changed; no wheel rebuild required.
Delivery: repair to PR #190; hosted final-head validation pending. Next action:
verify terminal CI on the pushed repair; next review 2026-11-03. No merge.

The first repair head `8c6f56a2` passed Fast PR checks, Policy, Package, MCP
smoke, POSIX security and all three TUFLOW jobs. Hosted tests completed with
1,957 passed, 14 skipped, 8 deselected and one stale documentation-inventory
count failure. Corrected the central index to 83 selected / 73 excluded and
restored the work-register lifecycle-audit wording required by its contract.
The 22 inventory tests now pass. The requested runner log-level enum also
passes the 68 focused runner tests (90 combined passes); Ruff, strict Pyright,
documentation and logging policy pass. Wheel 26.11.3.2 is built and verified,
including a non-editable installed-wheel enum and copied-wrapper help smoke.
Final pushed-head CI remains pending; no merge is authorised.
