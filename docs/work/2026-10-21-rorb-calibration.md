# Generalised RORB calibration

## Current delivery status — 2026-12-20

**Status:** Complete — scoped reader/calibration acceptance.

**Next review:** — (bounded work complete; separate follow-ups remain in their owning records).

[#365](https://github.com/Chain-Frost/ryan-tools/pull/365) merged and the #345/#348/#346 closeouts retain the actual archive and published-wheel acceptance. #349 native STM comparison and broader PyRORB trial-planning/physical applicability are separate; no further archive replay or native launch required.

The record below preserves the original implementation, testing and review history. Earlier statements such as “draft”, “no main merge”, planned review dates and then-current tasks are historical and superseded by this reconciliation; no new native test or release is asserted.

## Historical evidence (prior checkpoints)

| Field | Value |
| --- | --- |
| Status | #365 merged and released; bounded native and archive acceptance complete; wider calibration/physical applicability separate |
| Owner | ChatGPT / local maintainer agent |
| Created | 2026-10-21 |
| Updated | 2026-12-03 |
| Next review | 2026-12-05 |
| Baseline | Reviewed current main `575409ad2a3f0be69ebdd052b54b8fd4aeec2480` |

## 2026-12-03 delivery and remaining acceptance boundary

[#365](https://github.com/Chain-Frost/ryan-tools/pull/365) merged the canonical #364 consumer integration on
1 December; current [v26.12.2.1](https://github.com/Chain-Frost/ryan-tools/releases/tag/v26.12.2.1) tags the
reviewed main. [#345](https://github.com/Chain-Frost/ryan-tools/issues/345) and
[#348](https://github.com/Chain-Frost/ryan-tools/issues/348) are closed: retain the bounded single native
CMD 6.44 acceptance and exact published-wheel zero-launch archive replay (2,023 Q ordinates, 289 increments
and clocks, unchanged inputs). The reproduced negative NSE documents poor fit for that specific case;
reproducibility is not evidence of acceptable calibration. Do not repeat these closed tests or widen scope
without authorisation. #364's most recent installed probe used PyRORB 26.12.1.1; this review did not execute
a fresh 26.12.2.1 installed probe. [#346](https://github.com/Chain-Frost/ryan-tools/issues/346) retains any
remaining coordination; broader calibration and native FIT belongs to
[PyRORB #117](https://github.com/Chain-Frost/pyrorb/issues/117) when explicitly scheduled.
For a new GIS-to-RORB pilot, use the maintained [generation/validation handoff](2026-11-05-rorb-readers-mcp.md#2026-12-03-model-generation-and-validation-handoff).
No new calibration run, source changes or engineering acceptance performed.

## 2026-11-30 canonical consumer continuation

Owner instructed proceeding through review, integration/publication and downstream qualification. The upstream
coordinator owns the single #251 review/merge/normal-release sequence; RT-D retains this downstream branch.
The accepted upstream correction is `88cfe7b4a990a1c9bbfc6a967fcae1166e377fb4`; its candidate archive acceptance
and hosted quality passed, independently of the future published-wheel replay. Historical three-lane diagnostics
are retained without repetition. The GitHub review service initially returned an unknown error; independent
review subsequently completed with no major findings on both `88cfe7b` and reconciled `d70091e`; final
publication remains separate from those review receipts.

Reconciled existing calibration branch `786fdaccc1b02a2e5a9c14bd3a81eff7f520639e` with current main, preserving
all main changes. The maintained standalone script now imports canonical `pyrorb` exclusively, retaining the
bare dependency, selected columns, clocks, float-precision safeguard, scoring/plots, no-write defaults and
invalid-document rejection. It reuses canonical rows; no local numeric fallback or legacy import shim.
Focused consumer tests additionally admit the synthetic area-loss report and reject malformed loss metadata
even when its hydrograph rows are valid. Existing producer integration `7fc2050e` and #352/#353/#360 ownership
are preserved. This calibration branch is stacked on that existing integration for combined qualification;
no broader downstream main merge or replacement producer PR is inferred.

Preparation checks on Windows 11 / Python 3.14.5 against the isolated corrected candidate wheel:
**36 calibration tests passed**, strict Pyright on the script/tests passed with zero diagnostics, and
installed-script inventory documentation matched 167 tracked / 84 selected paths. Candidate wheel SHA-256:
`8cc9bb0e561a355e0ef0558be7afedf40ac4a495a417223591b90dab688bcb67`. This is not index-artifact acceptance.
Local Ruff execution remains blocked by Windows policy; hosted final-head checks remain required.

### Actual published-wheel and installed-consumer acceptance

Upstream #251 merged at `b9c9b57dfe15d756b5411f03d6a698157601136b`; independently reviewed reconciled head
`d70091e` passed final PR quality, followed by successful main quality and normal publication of
[PyRORB v26.11.30.2](https://github.com/Chain-Frost/pyrorb/releases/tag/v26.11.30.2).
Actual index downloads, sizes and metadata were authenticated:

- PyRORB wheel, 367,101 bytes: `3cf5de8d432f737d2033199c6058f3b7d696bf49283a13dd8c417aceaea097da`.
- PyRORB sdist, 562,979 bytes: `923c31b76a1e8d842632bb159cadf30e194e264048757a1745e3726542418cd9`.

All 86 installed PyRORB product files match the wheel and exact merged source; wheel/sdist name, version,
Python requirement and canonical namespace were checked. Sorted filename/SHA-256 product-manifest fingerprint:
`e7ff5c56c180a1a1bc4b191ef8fefa160ffe7e9dbf507e099c5c52f55304d445`.

The actual published wheel and copied standalone calibration script passed the original authenticated report
on RT345-CUSTODY-PC: full report `partial`, not invalid; correct distinct area losses; all **2,023 Q ordinates /
289 increments/times**, source/summary tokens, scores, peaks and current plots unchanged. RMSE
**95.1206399347255**, MSE **9047.936141591696**, NSE **-20.074156571084288**; calculated **467.856 at
5.75 h**, observed **101.09 at 11.5 h**. Original file pairs rehashed unchanged; **zero native launches**,
enforced by process audit hook. Explicit archive `--dry-run` writes nothing; selected archive scoring retains
its existing CSV/PNG exports. Calibration preflight/native opt-in defaults are unchanged.

Combined calibration, facade, direct-depth STM, storm conversion and rainfall exporter checks passed against
source and installed product targets: **80 passed / six Windows symlink-privilege skips** in each layout.
Installed module origins were checked to prevent source substitutions. Verification-only ryan-tools wheel
`26.11.30.1`, 1,320,250 bytes: `02ec78b03ee9146e737c45d8d62a25375ef5b9b03c98c63ab01c7fd565d0f3e3`;
all 437 installed product files match it. Product-manifest fingerprint:
`6049a1dff28d55bcbad0ccae42639a51ea2ff00773b1a33899eec63905b006cc`.
Bare `pyrorb` dependency verified in source and wheel metadata; neither PyRORB namespace is bundled.
The no-bump build and wheel verifier pass. This ryan-tools wheel is a local verification artifact, not a release.

Final branch revision, hosted quality and independent review are recorded in #346/#348 and the stacked PR.
The coordinator retains the existing producer integration and #352/#353/#360 histories; no downstream main
merge or publication is included in this qualification. #349 matched STM pairing/recession and scientific
acceptance remain separate. No repeated historical diagnostic lanes or native run.

## 2026-11-29 #347 reconciliation

The owner-approved #145 squash `ba738afffb42efb599e2aea0a9c1ca81ffe8c09c` exactly matches its reviewed
integrated Git tree (`d515192c8e362202ae4b5d3af237f113cb6a1df5`). This #347 reconciliation preserves the
reviewed PAR writer and focused test blobs from `de93400cca089f878922e3204777e72dc7f1b22c` verbatim;
only the documentation is reconciled with main. The earlier 72 byte-identical PAR comparisons and 27
focused Windows tests apply to the unchanged child code. Final integrated-head CI and review remain pending.
No native launch, package version change, publication or report reader adoption is included. The private
archive comparison remains in [#348](https://github.com/Chain-Frost/ryan-tools/issues/348); the published-reader
migration remains in [#346](https://github.com/Chain-Frost/ryan-tools/issues/346) after a qualified PyRORB release.

## 2026-11-28 PyRORB ownership follow-up

[PR #145](https://github.com/Chain-Frost/ryan-tools/pull/145) at `4578e223` has final-head hosted CI and independent
review. Its single-case native CMD receipt below applies to that parent. The child branch
`refactor/rorb-calibration-pyrorb` uses the published PyRORB CMD PAR serializer for both loss models.
It rejects mode-2 coefficients outside 0..1 before creating runs. Existing archive scoring and per-run staging remain
covered by the focused tests. On Windows 10 / Python 3.14.6 with installed PyRORB 26.11.24.1,
`python -m pytest -q tests/test_rorb_calibrate.py` passed 27 tests. A separate comparison wrote 72 PAR files per
revision and found byte-for-byte agreement between parent and child, including the 15/10/5 calibration case.
Ruff lint, format and strict Pyright passed on the two changed Python files. This child was checked without a native
launch. The child PR owns the pushed revision and hosted results.

[Consumer handoff #346](https://github.com/Chain-Frost/ryan-tools/issues/346) owns the report-reader migration.
The existing bare-table test accepts lowercase `end`; released PyRORB reports `table_boundary` for that input.
Verify the accepted archive on the custody host when switching readers. PyRORB owns the
[RORB-to-TUFLOW rainfall export](https://github.com/Chain-Frost/pyrorb/issues/249) and
[direct-depth STM format](https://github.com/Chain-Frost/pyrorb/issues/250) for the reverse converter in
[#118](https://github.com/Chain-Frost/ryan-tools/pull/118). Recheck both mains and the installed PyRORB API when
retargeting or integrating the children after #145.

## 2026-11-28 reconciliation after #118

The reconciliation commit joins reviewed #145 head `4578e22319ecca897c7ded27a9f7f57e321fa21b` and
the accepted #118 squash `5a237cb94841dfff250b30a376451c26680440c8` in an isolated worktree.
Calibration and converter code and tests match their respective parent trees. The combined guide and per-file
ledger cover 165 tracked paths, with 84 wheel selections and 81 exclusions. Both RORB scripts and their guide
are repository-only. The existing bare PyRORB dependency and the bounded CMD 6.44 native receipt carry forward.

Windows / Python 3.14.6 validation: 83 focused calibration, reader compatibility, conversion and inventory tests
passed. Six Windows symlink tests skipped for lack of symlink privilege. The Windows junction test passed.
Ruff lint and format passed on ten Python files. Strict Pyright on the same files passed with the repository CI
typing constraint NumPy 2.3.5 supplied from a scratch install. The normal runtime NumPy remained 2.5.3.
The inventory audit, documentation/links and whitespace checks passed. The no-bump
`python repo-scripts/build_library.py --no-bump --skip-pip` build and `verify_wheel.py` verified
26.11.17.3. The copied converter imported both conversion modules from the installed wheel and passed a
synthetic dry run, STM write and existing-output refusal. This reconciliation required no new local RORB_CMD run.

[PR #145](https://github.com/Chain-Frost/ryan-tools/pull/145) tracks hosted acceptance and independent review
for the integrated head. Owner approval is required before merge or release. Once #145 is on main, reconcile
and retarget [PR #347](https://github.com/Chain-Frost/ryan-tools/pull/347). Keep the private archive reader
qualification under [#348](https://github.com/Chain-Frost/ryan-tools/issues/348).

## 2026-11-28 other-PC native acceptance (#345)

This receipt supersedes the unavailable-input and pre-start execution blockers below for this machine and case.
Baseline software head `2a66697c3cc8e1f97becb1253d2fd3d843ee333e`; continue the existing PR #145 branch.
Private receipt **RT345-NATIVE-20261128** retains exact original/staged paths, SHA-256/size, executable identity,
generated PAR/report, complete comparisons and before/after source checks. No proprietary data or binary is committed.

Authenticated the original model, storm, 15/10/5 PAR/report, historical script and CSV from read-only custody.
Report site headings identify calculated versus actual discharge; all 289 observed ordinates agree with the storm
source at printed precision. Archive inspection/scoring reproduces RMSE **95.1206399347255**, MSE
**9047.936141591696**, NSE **-20.074156571084288**, calculated peak **467.856 m3/s at 5.75 h** and observed
peak **101.09 m3/s at 11.5 h**. These times use the original one-based printed table clock, 0.25 to 72.25 h;
the report summary clocks are one 0.25 h step earlier. Both conventions are retained without shifting series.
The archived CSV's rounded 9048 entry is MSE, not RMSE. This is workflow reproduction, not acceptable calibration fit.

Windows / normal **Python 3.14.5**, all Python commands/scripts executed from an isolated W-drive worktree;
generated evidence and model copies are local scratch. Original project files remained read-only. Used the installed
Program Files executable in place; its fresh output identifies **CMD 6.44 (12 March 2019)**, separately from the
older documentation's 6.31 basis and bundled release-note versions. Original settings verified: Kc 15, m 0.8,
IL/CL mode 1, one ISA/burst, IL 10 mm, CL 5 mm/h, verbosity 3 and 0.25 h / 288 calculation increments.

**Reproducible isolation defect and correction.** The first single-combination/one-worker process returned exit 0
and generated the correct report beside its absolute-path catchment input in local scratch, outside the per-run
folder. The CLI correctly refused to score an absent per-run report and returned 1. Nothing was written to original
custody or Program Files. Fix: stage byte-preserved catchment/storm copies in each fresh run directory, with short
relative PAR locators. A focused synthetic native-placement check now follows the catchment path, verifies staged
bytes and source preservation, and would expose the original defect.

The second and final native process repeated **only the same single case**, one worker, after correction:
native and CLI exits **0**, exactly one report inside its run directory, all **seven Q series / 2,023 ordinates**
plus **289 times and increments exactly equal** to the archive (zero absolute difference), identical metrics and
byte-identical comparison PNG to archive scoring. No sweep, parallel run or application-control workaround.
Input and executable hashes remained unchanged. The first diagnostic's unexpected scratch report is retained and
documented; the corrected report, logs, PAR, inputs and plot are isolated within its run directory.

**Local checks:** 23 focused calibration tests passed; strict Pyright on both changed Python files returned zero
errors. Three input-specific audited preflights (default; explicit execute plus dry-run; configured execute plus
dry-run) returned 0 with zero external launch events, no CLI-created output directory and unchanged inputs, both
before and after correction. Archive inspect and score CLI modes passed. Local Ruff lint/format were attempted but
the installed Ruff executable was denied before startup (`WinError 5`); neither is claimed passed locally. The prior
accepted software head's CI/review remains historical; final pushed-head hosted checks and independent review are
required for this correction. No package/library/dependency change; bare `pyrorb` retained.

**Limits / next:** direct mapped/UNC native inputs, parallel licensing and PyHMA scoring are not tested. Original
source authentication and local staged execution are distinct. Keep [#345](https://github.com/Chain-Frost/ryan-tools/issues/345)
open until this native receipt and final correction are reviewed. Refresh exact-head CI and independent review,
then obtain owner integration approval; no merge, release or proprietary publication is authorised.

Earlier current-state and next-action sections below describe their dated stages, not a reason to repeat the run.

## 2026-11-28 integration and dependency follow-up

The owner selected this existing PR for removal of the PyRORB exact version pin.
Reconcile current main with the prior calibration head `f404642bddf3b7bf8f5d71988cfa0d247d8a0e19`, preserving the
calibration source/tests and all current main changes. Runtime dependency is now
`pyrorb` with no minimum, maximum or exact constraint in the proposed metadata.
Routine validation resolves a compatible public wheel and checks its identity,
provenance and reader behaviour, without changing the numerical method.

The original integrated head `eb5486728c5f6280d56778bd09652e380073647b` passed
[reader acceptance](https://github.com/Chain-Frost/ryan-tools/actions/runs/46039211889)
(10 tests, no skips), with the unconstrained dependency resolving the authenticated
26.11.24.1 wheel. [General CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/46039211929)
stopped on a single formatting difference; that difference is corrected.

The follow-up addresses both P1 calibration review findings: editable top-level
settings for operational options, including explicit false/zero CLI overrides;
read-only preflight by default, with explicit `--execute` or `EXECUTE = True` needed
for native launches. Dry-run takes precedence, and archive inspection/scoring
never invokes RORB. Added mocked/no-write regression checks and updated the
guide. No change to the calibration metrics, parameter rendering or parser.
Independent review of 974f03ec676f42766262260c722c52688b58594b found no major issues.
The permitted Windows single-run and archive acceptance remain required. The current
owner request authorises the bounded single run subject to input verification and
Windows application controls; merge and publication remain unauthorised.

## Outcome and scope

Provide a reusable, non-project-specific RORB_CMD parameter sweep for Kc, IL and CL/RoC. Retain optional PyHMA, correct the historic squared-error-as-RMSE defect, and require positively identified observed/modelled flow sources.

Use a maintained standalone script under ryan-scripts/RORB-python, without a premature library/API split or distribution change. Historic Pilgangoora project files and executable are intentionally excluded from source control.

## Current state

- Standalone calibration CLI and RORB parameter generation added.
- Dedicated per-run directories, isolated logs, ranked CSV, opt-in plots and PyHMA.
- Read-only output inspection, side-effect-free dry run, observed CSV alternative, input checks and run-count safeguards.
- Synthetic validation completed. The archived installed-format output parses successfully, and its hydrograph summary
  plus the storm-file source data establish `Hyd001` as calculated and `Hyd002` as actual Turner River flow.
- Real RORB_CMD execution remains blocked in the current Codex execution context (`WinError 5: Access is denied`)
  before the installed executable starts; no RORB output is produced by that attempt.
- Local RORB files, RORB_CMD manual/version and old outputs are available to the maintainer's local agent.
- An offline `--score-output` mode now evaluates archived RORB outputs without launching RORB_CMD, using
  the same parser/score logic as active runs. Supports output PNG/CSV, external measured data, `--dry-run`, and
  validation before any new output directory is created. The active run CSV also includes Kc, m, loss model,
  measured-flow source, calculated-flow column and exact discovered .out path.
- Five additional synthetic test cases were committed for archived-mode scoring, measured CSV inputs, no-write
  invalid input and dry-run. These newly committed changes **have not yet been rerun** under Python 3.14,
  Ruff or Pyright. Earlier local validation covered the prior head only.

## 2026-11-02 review correction

At PR review, an incomplete or nonnumeric hydrograph row could previously end table parsing and score only an apparently valid prefix. The parser now distinguishes textual report footers from numeric data rows and rejects incomplete, nonnumeric and non-finite flow data, with synthetic tests for archived scoring and isolated fresh-run failure reporting. The strict Pyright policy failure on standalone-script import and its test double was also addressed by a repository Pyright extra path and corrected mock typing.

**Awaiting exact-head CI results and permitted Windows RORB_CMD acceptance.** The previous archive provenance applies only to the verified Pilgangoora 15/10/5 report. No fresh licensed executable validation or hydrograph-format compatibility is claimed from these changes.

## Next action

Local maintainer: first use `--score-output` on the verified archived 15/10/5 `.out` to confirm
RMSE 95.12064, peaks and plot using the new shared scoring path; run the focused Python 3.14 tests, Ruff and Pyright
on the current PR head. Then launch the installed unsigned `C:\Program Files\RORBWin\RORB_CMD.exe` from a permitted
interactive context, rerun one actual 15/10/5 simulation with one worker using `--execute` only after preflight, and compare the new `.out` and metrics
with the archive before widening the parameter sweep.

## Completion criteria

- A known input pair runs on installed RORB_CMD with reproducible per-run outputs and a correct hydrograph table.
- Independently prove observed discharge versus simulated discharge mapping or supply a measured-flow CSV.
- Compare representative modelled/observed hydrographs, peak timing and error values with archived results.
- Run Python 3.14 Ruff, strict Pyright on changed files, focused tests and --help/--version/--dry-run.
- Obtain local maintainer approval before merging.

## Validation and delivery

2026-10-21: Six focused synthetic tests passed on Python 3.13.5. Compiled source; checked --help, --version and missing-executable preflight (nonzero). Python 3.14, Ruff, strict Pyright and **RORB_CMD execution were not available** in the current environment. Changes committed/pushed to feature/rorb-parameter-calibration-20261021. No PyPI release or merge authorised.

2026-10-21 local validation: Python 3.14.5 compilation, `--help`, `--version`, no-write dry run and archived-output
inspection passed. The archived 15/10/5 report parsed as 289 rows with `Inc`, `Time` and `Hyd001` through `Hyd007`.
Its hydrograph summary explicitly identifies `Hyd001` as calculated and `Hyd002` as actual at TurnerRvr-Flow; the
storm file contains the corresponding `TurnerRvr-Flow` hydrograph data. Inputs were copied byte-for-byte to
`C:\Temp\rorb-pr145-20261021`; nothing was written to the historic `P:` project. The generated local parameter file
matches the historic 15/10/5 values and uses absolute local input paths. Both normal subprocess launch and hidden
`Start-Process` launch of the installed unsigned RORB_CMD were denied before execution (`WinError 5`), so the real
output, plot and metric comparison remain blocked. Strict Pyright exposed typing defects in the draft and
they were corrected locally. Strict Pyright then passed with zero findings, Python 3.14 compilation passed, and all six
focused tests passed using a local pytest runtime directory (the repository-root cache folders remain inaccessible).
The archived case produces RMSE 95.12064, MSE 9047.93614, peaks 467.856 at 5.75 h calculated and 101.09 at 11.5 h
actual; this confirms the historic CSV's rounded `RMSE` value 9048 was MSE. A 35,888-byte local comparison PNG was
generated from the archived output. Ruff could not launch in the current application-control context. The existing
`qgis-resources` submodule worktree change was unrelated and preserved.
The installed bundle includes RORB v6.52 release notes and a 2025 RORB_CMD binary without embedded version metadata,
while its command-line documentation still states that it is based on v6.31; exact RORB_CMD version therefore remains
unconfirmed.

## Progress

### 2026-10-21

Generalised the original fixed-path Calibrate_v5.py approach, replaced fragile automatic Hyd001/Hyd002 assumptions, added a documented local test workflow and tests. Awaiting the local RORB_CMD implementation/output check.

### 2026-10-21 — follow-up coding

Extended the draft to support offline scoring of historic RORB outputs, sharing the exact scoring pipeline with
live runs so numerical comparisons can proceed even when Windows application controls block RORB_CMD. Added
synthetic regression tests and included RORB exponent, loss model, reference provenance and generated report path
in the sweep CSV for traceability. Changes committed to PR #145. No fresh executable-level run, Python 3.14,
Ruff, strict Pyright or focused pytest validation has been performed on these follow-up commits; this remains
a local-acceptance blocker rather than an assumed pass.

## 2026-11-28 acceptance refresh on a different Windows computer

Validated source revision 974f03ec676f42766262260c722c52688b58594b in an isolated
worktree, E:/Github/ryan-tools-pr145-acceptance, preserving the main checkout and
concurrent PyRORB work. Windows / normal Python 3.14.6: all 23 calibration tests
passed, requested Ruff lint/format and strict Pyright passed; help/version passed.
Only the required `tests/test_data` submodule was initialised.

Reused [original-reader acceptance](https://github.com/Chain-Frost/ryan-tools/actions/runs/46040244171)
and the [independent exact-head review](https://github.com/Chain-Frost/ryan-tools/pull/145#issuecomment-7224217939).
[General CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/46040244162)
passed Ruff/whitespace, POSIX security and Package; Policy failed on four typing
diagnostics at the reader dependency test's PackageMetadata.get call. Hosted
tests were still in progress at inspection. Replaced that call with the supported
indexed metadata lookup, preserving the optional-field check and bare pyrorb
dependency. After installing the bare public dependency (resolved 26.11.24.1) in
the normal user environment, all 25 calibration/reader compatibility tests passed;
Ruff lint/format and strict Pyright passed on all three Python files. This does
not replace the already successful authenticated original-reader workflow.

**Native acceptance is blocked by unavailable verified inputs.** The owner confirmed
that the historical model/report are on a different computer. The old local
staging folder and historical project drive are unavailable here. The installed
RORB_CMD exists, but no native process was launched and no project data was
modified or committed. Archive scoring, input-specific default no-write preflight,
new output location, complete native hydrograph, metrics and input integrity are
**not_run**, not passing. Synthetic no-launch/no-write tests passed. No broader
sweep, application-control workaround, merge or publication was performed.

The owner request says observed peak 101.09 at 1.5 h; the retained historical
record and script guide say **11.5 h**. Do not change the reference or claim either
time freshly verified without the original report/storm series. Calculated peak
467.856 at 5.75 h and RMSE 95.12064 likewise remain historical values only.

Next action: provide the verified archive on this computer or resume on its host;
authenticate source series and input hashes, score the archive, confirm default
preflight causes no launch/write, then run exactly one 15/10/5 case with one worker
and explicit --execute --no-pause. Reconcile the observed peak clock against the
original series. Final pushed-head CI/review and owner acceptance remain required.
The historical P1 threads have implementation fixes and a clean independent review;
no native or engineering acceptance follows from resolving software review.


## 2026-11-29 canonical reader consumer candidate (release-gated)

#145 and #347 are merged. The consumer branch replaces only `parse_hydrographs`
and removes the duplicate local numeric grammar. It calls the released
`runoff_routing.rorb_readers.readers.read_rorb_table_file`, accepts only one nonempty
valid hydrograph table in a valid standard report or explicitly admitted bare table,
and adapts canonical parsed rows to the existing float-list interface. Explicit
series selection, archive-only scoring, CSV clock comparison, scores and plots
are unchanged. No fallback numeric parsing or inferred sites/clocks.

**Do not open for integration until upstream PyRORB #251 and a compatible public
wheel are accepted.** The lowercase bare-table positive fixture is retained
unchanged and is known to fail with currently published 26.11.29.2. Upstream
#251 head `e5561744c5b4b90ca017851431e0c1d98597743b` passed software checks on
its prior integrated base; the upstream integration owner owns reconciliation.
Original RT345 custody remains blocked in #348. Preserve the accepted #145
comparator `4578e22319ecca897c7ded27a9f7f57e321fa21b`; no native launches.

Candidate tests retain malformed/ambiguous table rejection (canonical error codes),
add missing increments, repeated times, duplicate ordinals and unsupported footer
cases, and exercise signed-report lowercase-footer refusal. No new source or
installed-wheel pass is claimed. After publication reconcile to then-current main,
verify actual public wheel version/hash/imports, run calibration suite on 3.11 then
3.14, repeat the exact custody replay with the final consumer and published wheel,
obtain independent review and submit a PR for separate coordinator approval.

### Retain the legacy scoring-clock guard

The independent upstream #251 Windows review explicitly noted that distinct exact source
times can collapse at float precision. Reproduced against installed published PyRORB
26.11.29.2 (authenticated wheel SHA-256
`9b0c993fb1515ac4bcd6ac0639ff92fae8901dd6adda531e10dd485537a0eedf`):
the canonical table correctly retains two distinct Decimal source times, while both
float convenience values are 1.0. The prior prepared adapter incorrectly admitted
that scoring clock. Restore #145's strict increasing-float check **after** adapting the
validated canonical rows. This is a consumer representation guard, not a change to the
upstream parser, clocks or numerical source grammar.

Focused extracted-function probes on Python 3.13.5 using the installed public wheel:
reproduced the prior acceptance of collapsed clocks, verified rejection after the fix,
verified a nearby representably distinct clock retained all four columns, and confirmed
the existing lowercase bare-table publication dependency remains. Added the two
clock controls to the committed calibration tests. Full candidate suite and published
compatibility wheel qualification remain pending; no upstream changes, native launches,
or private archive acceptance. Coordinate the eventual import namespace with PY-F
against its actual published artifact, not an unpublished import path.

## 1 December 2026: final consumer integration handoff

[#364 `524f68a6`](https://github.com/Chain-Frost/ryan-tools/pull/364) passed all seven hosted checks (3,658 passed, 17 skipped, eight deselected) and clean independent review. [Actual published-wheel archive acceptance](https://github.com/Chain-Frost/ryan-tools/issues/348#issuecomment-7281531603) closed #348: PyRORB 26.11.30.2, all 2,023 Q ordinates and 289 clocks, scores, tokens, plots and original identities retained, zero native launches. [Current-release compatibility](https://github.com/Chain-Frost/ryan-tools/pull/364#issuecomment-7294789480) verified exact published 26.12.1.1 bytes and unchanged canonical reader and producer probes. No repeat archive or native execution. Bare dependency and sole pyrorb namespace retained; #349 remains separate. Final combined qualification and owner approval required.
