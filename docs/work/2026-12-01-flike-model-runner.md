# Independent flood-frequency launcher

| Field | Value |
| --- | --- |
| Status | Needs review — local checks passed; hosted and real-backend acceptance pending |
| Owner | Unassigned |
| Created | 2026-12-01 |
| Updated | 2026-12-01 |
| Next review | 2026-12-08 |
| Baseline | main 03b50c6f; source-only checkout |

## Scope and current state

The [standalone launcher](../../ryan-scripts/README.md#independent-single-gauge-flood-frequency-fitting)
adapts the supplied editor-configurable research script without introducing a library
or orchestrator layer. Statistical estimation remains the responsibility of the
separately supplied LP3 research CLI and installed fixed-H GEV CLI. No proprietary
project paths, input data or backend source are included. The script is experimental
and repository-only; wheel/MCP promotion is deferred until its contracts are qualified.

Changes include a read-only preview, deliberate run consent, no-clobber result
directories, validated settings and input shape, input snapshot and hash, explicit
zero and GEV admission choices, probability-keyed GEV results rather than row order,
and a manifest written last. Reruns require a new root rather than overwriting
existing bundles. No native Flike equivalence is claimed.

## Validation and delivery

- Linux, Python 3.12: Ruff format/lint, strict Pyright (zero diagnostics),
  compilation, help and version checks passed for the changed Python files.
- Repository test-data submodule not initialised: focused synthetic tests and
  inventory checks passed (35 tests) using
  `python -m pytest --noconftest -q tests/scripts/test_run_flike_model.py tests/test_script_inventory.py`.
  Five changed Markdown files passed the documentation link checker.
  No external fitting engines or native Flike were run. Actual numerical backend,
  Windows/mapped-drive/UNC and native acceptance remain outstanding.
- Initial branch creation returned HTTP 403. Repository write permission was subsequently granted.
  The checked batch is prepared on `feature/flike-model-runner` from main
  for PR submission; hosted validation will be tracked on that PR.

## Next action and completion criteria

Submit the checked branch for PR review; run required hosted checks, then validate both actual backend
contracts on synthetic nonproprietary data and Windows output handling.
Retain the experimental lifecycle and native-equivalence warning unless separately
qualified. Verify each engine's mathematical and uncertainty outputs independently.
