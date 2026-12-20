# TUFLOW runner CLI and agent results

| Field | Value |
| --- | --- |
| Status | Implementation and local software checks complete, awaiting review |
| Owner | ChatGPT |
| Created and updated | 2026-12-20 |
| Next review | 2026-12-27 |
| Delivery | [Branch and PR comparison](https://github.com/Chain-Frost/ryan-tools/compare/main...feat/tuflow-runner-cli) against main, checked from `57fd77d8` |
| Next action | Review the [runner interface](../../ryan-scripts/TUFLOW-python/README.md#simulation-runner-inputs-and-launch-settings) and the pull request checks before merging. |

## Scope and decisions

The installed command, module invocation and copied wrapper share one process
boundary and the existing planner, GPU scheduler and Resume implementation.
The editable file is 91 lines. Both selection fields and TCF ship unset.
The shipped operation previews the full batch before Resume. An explicit
launch can consume licences and overwrite outputs. Installed runs use the
working directory for their CSV, with optional versioned names. Unnamed copies
keep their adjacent output convention.

The JSON contract reports plan provenance and actual process exits, including
failures, interruption, previous successes and run keys. The append-only CSV
remains authoritative. The MCP catalogue exposes a read-only preview and
retains privileged execution. It suppresses runner commands for wrappers too
old to understand the new flags.

## Validation on 2026-12-20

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
