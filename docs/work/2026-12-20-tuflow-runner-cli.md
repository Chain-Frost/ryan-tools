# TUFLOW runner CLI and agent results

| Field | Value |
| --- | --- |
| Status | CLI and internal separation merged |
| Owner | ChatGPT |
| Created and updated | 2026-12-20 |
| Next review | 2027-01-05 |
| Delivery | [PR #428](https://github.com/Chain-Frost/ryan-tools/pull/428) from `feat/tuflow-runner-cli` against `main` |
| Next action | Keep licensed GPU placement and resume evidence with #482. |

## Scope and decisions

The installed command, module invocation and copied wrapper share one process
boundary and the existing planner, GPU scheduler and Resume implementation.
The editable file is 92 lines. Both selection fields and TCF ship unset.
The shipped operation previews the full batch before Resume. An explicit
launch can consume licences and overwrite outputs. Installed runs use the
working directory for their CSV, with optional versioned names. Unnamed copies
keep their adjacent output convention.

Revision `2026-12-20.2` accepts multiple values for each event and scenario,
such as `--e1 Q20 Q100 --s1 EXG DES`. Named and legacy arguments append in
command-line order. The existing scheduler treats `--gpu 0 1` as two separate
slots and `--gpu "0,1"` as one slot using both GPUs. GPU selection does not
multiply the runs or change their Resume keys.

The JSON contract reports plan provenance and actual process exits, including
failures, interruption, previous successes and run keys. The append-only CSV
remains authoritative. The MCP catalogue exposes a read-only preview and
retains privileged execution. It suppresses runner commands for wrappers too
old to understand the new flags.

## Compact output

Revision `2026-12-20.3` adds `--compact` for text and `--compact --json` for
agents. The copied wrapper defaults to `COMPACT_OUTPUT = False`. The MCP
examples request compact summaries. Keep `--dry-run` and omit `--compact`
to inspect individual commands. During execution, read the existing CSV for
all observed outcomes. Compact output omits the dashboard, per-run logs,
solver and follow-up stdout, banners and pause. It retains child stderr and
reports up to five diagnostics and five sample failures with exact totals.

The focused suite including all of `tests/mcp` on CPython 3.12.16 passed
(646 passed, 20 Windows or opt-in GIS skips). Ruff, Windows-targeted strict
Pyright, compilation, logging and documentation checks passed. The no-bump
wheel was tested outside the checkout on Linux CPython 3.11.18 and 3.12.16.
The 420-run preview on 3.12 went from 360,433 to 1,363 bytes of JSON stdout
in a temporary project. The text summary was one line. Paths affect byte counts.
Both installations recorded all four synthetic child outcomes in compact
mode and then skipped all four in detailed Resume without changing the CSV.
Strict compact preflight with pinned PyTUFLOW failed when the Q100/DES grid
was missing and passed after it was restored. No licensed solver was used.

## Validation of the event and GPU options on 2026-12-20

The focused suite below with all of `tests/mcp` passed on Linux CPython
3.12.16 with MCP 2.4.0 (638 passed and 20 Windows or opt-in GIS skips).
Ruff, strict Pyright targeting Windows, compilation and a verified no-bump
wheel passed. Separate CPython 3.11.18 and 3.12.16 installations exercised
the console command, module, copied wrapper and MCP preview. Named and legacy
commands gave identical JSON across the 420 former example runs, including
ordered flags and run keys. Both previews left the project directory empty.

Four synthetic launches per configuration gave peak counts of 1, 2, 1 and 2
processes for `--gpu 0`, `--gpu 0 1`, `--gpu "0,1"` and `--gpu "0,1" "2,3"`.
Each child recorded the same GPU switches reported in the JSON. Resume using
the older argument form skipped all four successes and preserved the CSV.
See the PR for current hosted checks. No licensed solver or physical GPU
execution was involved.

## Initial CLI validation at `3d2da442`

Linux CPython 3.12.16, with only the pinned test data and QGIS resource
submodules initialised. Focused tests passed (531 passed and 11 Windows-only
skips). The command was

```sh
python -m pytest -q -ra tests/scripts/test_run_tuflow_simulations.py tests/scripts/test_tuflow_runner_cli.py tests/scripts/test_tuflow_csv_continuation.py tests/scripts/test_tuflow_advisory_runner.py tests/orchestrators/tuflow/test_simulation_workflow.py tests/orchestrators/tuflow/test_simulation_runner.py tests/orchestrators/tuflow/test_launch_log_flags.py tests/functions/tuflow/test_execution_history.py tests/functions/tuflow/test_command_plan.py tests/mcp/test_catalogue_contracts.py tests/mcp/test_registry.py tests/scripts/test_wrapper_utils.py
```

Expanding the two catalogue test files to all of `tests/mcp` using MCP 2.4.0
gave 619 passes and 20 Windows or opt-in GIS skips in total.
Ruff format and lint, strict Pyright targeting Windows on changed Python
files, `python repo-scripts/check_loguru_formatting.py` and
`python repo-scripts/check_documentation.py` passed.
`python repo-scripts/build_library.py --skip-pip --no-bump` built a verified wheel.
A separate pip target and temporary project exercised the installed command,
module imports and copied script outside the checkout. Help, preview, export,
reimport, a noisy synthetic solver with one success and one failure, selective
retry, no-work Resume and Run all passed. The test asserted an unchanged
history on no-work Resume and no history under the package installation.

The PR tracks hosted validation. No licensed solver, project output,
multi-GPU installation or real SMB share was used for this CLI change.
Native results for previous dashboard work are separate evidence.

## 2026-12-22 internal runner separation

PR #428 merged at `e8547871`. RT18-A keeps the 92-line user script, CLI and public
imports intact. The library now separates ordered planning (`simulation_plan`),
protected command output (`simulation_export`), occupancy inspection and display
(`simulation_gpu`) and advisory checks (`simulation_checks`). Process ownership,
cancellation and scheduler state stay together in `simulation_runner`.
Tests call the extracted command, signature and alert helpers directly and
inject export failures into the module that performs the write.
The runner, workflow, CLI, advisory, launch formatting and CSV continuation
suites cover this change. Licensed Windows placement and resume remain separate.

PR #511 merged at `49a539e1` after hosted checks and 311 local passes with 11 skips.
