# Development and execution environments

`ryan-tools` targets Python 3.11–3.15 in the user's normal Python installation. Python 3.14 remains preferred for development and the strict typing environment; Python 3.11/3.15 are the runtime CI endpoints. Installers enforce dependency Python metadata. Users are not expected to create, understand
or activate a virtual environment. Wrappers copied into project folders use the same installed `ryan-tools` package.

Some QGIS, OSGeo4W and GDAL workflows use their application's Python or command environment instead. An operation working
with the normal Python installation does not prove that it works inside those application environments, or conversely.

## Distribution migration

The consumer distribution is `ryan-tools`, with maintained Python imports under `ryan_library`.
A fresh installation selects the latest compatible specialist releases from PyPI.
The normal PyPI and local-wheel installers explicitly upgrade all five specialists,
Ryan Culverts and Run HY-8 in one resolution. The recovery option keeps its existing wheel-only behaviour.
CI logs the selected wheels and checks previously reviewed hashes before validating the generated imports.
To refresh those packages in an existing configured environment with pip, run

```powershell
python -m pip install --upgrade ryan-tools ryan-core ryan-crossings ryan-hydrology ryan-spatial ryan-tuflow ryan-culverts run-hy8
```

See the [compatibility map](../repo-scripts/migration/API.md) for modules supplied by those dependencies.
The PyPI and local-wheel installers automatically migrate an existing `ryan_functions` installation.
They validate the replacement first (verify the local wheel, or resolve the PyPI install with pip's `--dry-run`),
run any dependency bootstrap commands, then uninstall the old distribution immediately before reinstalling `ryan-tools`.
The force path retains `--no-deps`. No migration flag is needed in calling BAT files. Installer dry runs only print commands.
When using pip directly instead of these installers, uninstall the old distribution first:

```powershell
python -m pip uninstall ryan_functions
```

Do not uninstall the old distribution after installing the new one: that can remove files shared by both distributions.
The `ryan_functions` import alias is removed; replace those imports with `ryan_library.functions`.

## Install for repository development

From the repository root, install the checkout and development requirements into the user's Python 3.14 installation:

```powershell
py -3.14 -m pip install --upgrade pip
py -3.14 repo-scripts\install_latest_wheel.py --dependencies-only
py -3.14 repo-scripts\vendor_pytuflow_wheel.py
py -3.14 -m pip install --force-reinstall --no-deps -r repo-scripts\pytuflow-requirement.txt
py -3.14 -m pip install -r requirements.txt
py -3.14 -m pip check
py -3.14 repo-scripts\vendor_pytuflow_wheel.py --installed
py -3.14 -c "from ryan_library.functions.tuflow.pytuflow_compatibility import require_validation_api; print(require_validation_api().diagnostic.message)"
```

`requirements.txt` installs the repository in editable mode with its development and MCP dependencies, plus
the current QGIS MCP Python bridge from upstream GitHub main. Consumer-owned imports use the checkout and
forwarded imports load the installed specialist packages. Use the owning repository's development instructions
when changing a specialist implementation. The dependency-only command installs binary Fiona, Rasterio and GDAL packages from the
configured geospatial wheel index. It supersedes the former single-package batch installers and can be previewed with
`--dry-run`. The parser-only reinstall replaces an incompatible official PyTUFLOW build even when its version matches
the accepted source; the following requirements install resolves all dependencies normally. The final checks verify
dependency consistency and the required public API. For managed or offline environments, use the local approved source with
`repo-scripts/setup_codex_mcp.ps1 -Install -QgisSource <path>` instead of the GitHub-based requirements command.

For an end user, double-click [install-from-pypi.bat](../install-from-pypi.bat)
([install-ryan-tools.bat](../install-ryan-tools.bat) is an alias):

```powershell
.\install-ryan-tools.bat
```

This installs the current published `ryan-tools[mcp]` package and its declared specialist releases from PyPI,
the upstream QGIS MCP Python bridge and the [verified, local PyTuflow wheel](../repo-scripts/pytuflow-requirement.txt),
built from fork commit `14b4bc08fe01` with the `mesh` extra (PyVista and VTK),
using the highest installed Python 3 by default (overrideable with `RYAN_TOOLS_PYTHON`). Pip enforces Python-version metadata; Python versions below 3.11 are unsupported.
On Windows CPython 3.15, the GIS bootstrap and normal package resolution also offer a hash-identified h5py 3.16.0 wheel from the existing GIS wheel provider's release using `--find-links`. Its index does not expose that wheel. Pip selects the compatible version, including newer compatible wheels from the indexes as they become available. Windows Python 3.11–3.14 retains its established h5py bound.

Both normal installers bootstrap binary Fiona, Rasterio and GDAL, require binary lazrs and h5py during the final dependency resolution, and explicitly
reinstall only the accepted PyTuflow wheel, then resolve `ryan-tools` and the
pinned parser together with their dependencies. This replaces an incompatible
official parser even when its package version matches, without forcing a
reinstall of the GIS dependencies. Installation succeeds only after `pip check`,
installed wheel-origin/digest verification and the public PyTUFLOW capability guard pass; a failure stops before Codex registration. Dry runs print
these checks without claiming that they passed.
If Codex or its VS Code extension is installed,
the script safely configures its QGIS and ryan-tools MCP entries in the shared user-level Codex config. Without Codex,
it leaves Codex configuration untouched. Pass `--skip-codex` to disable automatic
registration, `--skip-qgis-mcp` for headless/offline installation, or
`--qgis-mcp-source <path>` to install the bridge from a local source.
After updating Codex configuration, restart Codex or reload the Codex extension in VS Code. Python 3.11–3.15 is the supported runtime target for `ryan-tools`; `ryan-culverts` remains an independent dependency. The QGIS desktop plugin
must still be installed and started through QGIS Plugin Manager.

For developers working from the checkout, keep the local verified-wheel workflow:

```powershell
.\build-and-install-local-wheel.bat
.\install-local-wheel.bat
```

The first builds and installs the latest local wheel; the second installs an
existing wheel without rebuilding. These commands do not replace developer
editable installs (`pip install -r requirements.txt`).

The vendored dependency wheel is checked into ordinary Git under
[`repo-scripts/wheels/pytuflow/`](../repo-scripts/wheels/pytuflow/14b4bc08fe016c1f5af28be49954008a56d23e64/README.md).
Run the repository requirements from the repository root, including if the checkout path contains spaces.
A missing or corrupt wheel fails verification; installation never silently falls back to source code.
Plain `pip install ryan-tools` resolves the published `pytuflow>=1.2` version range through PyPI.
It does **not** automatically discover the wheel stored beside these repository scripts.
That normal PyPI contract is unchanged; use the repository installer to require the accepted fork.

For nested rainfall audits, use `Event File == Event_File.tef` in new TCFs. The accepted fork wheel
(1.3.1) and PyPI 1.4.1 both support this form. The fork already handles `BC Event File`
([fork #61](https://github.com/Chain-Frost/PyTuflow/issues/61)). PyPI 1.4.1 leaves that command unloaded.
For this reader the audit uses PyTUFLOW's TEF parser for a single unconditional root declaration
with one resolved file and no competing events. It does not rewrite the model or choose between
ambiguous sources. Use the accepted wheel for more complex legacy controls and batch validation.
Generation receipts require Ryan Hydrology 26.12.29.44 or later. The rainfall comparison covers
gross and excess series in combined and individual CSVs, including
manifest and checksum verification. It does not qualify other PyTUFLOW APIs.

## Disable Python bytecode for the Windows user

To opt out of `.pyc` writes across Python installations for your Windows user, run:

```powershell
.\disable-python-bytecode.bat
```

The standalone [disable-python-bytecode.bat](../disable-python-bytecode.bat) uses
`setx PYTHONDONTWRITEBYTECODE 1` without administrator rights.
It is not run automatically by the installer. Preview with `--dry-run`.
Restart terminals, editors and Codex to inherit the saved setting. When called from an existing
`cmd.exe` session, the batch file also sets the variable in that session; a parent PowerShell session
must be restarted or use `$env:PYTHONDONTWRITEBYTECODE = '1'` for immediate effect.
Existing `.pyc` files are retained. This controls ordinary Python import caching, not explicit compilation commands.

To undo the persistent setting in PowerShell, then restart applications:

```powershell
[Environment]::SetEnvironmentVariable('PYTHONDONTWRITEBYTECODE', $null, 'User')
Remove-Item Env:PYTHONDONTWRITEBYTECODE -ErrorAction SilentlyContinue
```

## VS Code interpreter and tasks

Select the user's normal Python 3.14 installation as the workspace interpreter. The checked-in settings do not activate
an environment in new terminals.

The repository tasks use `RYAN_TOOLS_PYTHON` when it contains an explicit interpreter path; otherwise they use
`py -3.14`. Available tasks include:

- `python:install-requirements`: installs `requirements.txt` into the selected user Python installation;
- `python:stdin`: sends standard input through `repo-scripts/run_snippet.py`;
- `qgis:python-current-file`: runs the active file using `C:\OSGeo4W\bin\python-qgis.bat`;
- `qgis:python-repl`: opens an OSGeo4W QGIS Python command prompt;
- `qgis:open-qgis`: launches QGIS through OSGeo4W.

Set `RYAN_TOOLS_SNIPPET` to use a different script with the `python:stdin` task. The integrated terminal defaults to
Windows PowerShell, and an `OSGeo4W Cmd` profile is available for workflows that need the OSGeo4W environment.

## Installed package and copied wrappers

Wrappers copied into project folders import `ryan_library` from the selected Python installation.
Install the consumer wheel and its five matching specialist packages in that Python environment.

Maintained wrappers print both their embedded wrapper version and the installed library version. This helps distinguish
an older copied wrapper from an older installed package.

After changing consumer-owned Python code in `ryan_library` or package metadata, rebuild and install before
validating a copied-wrapper workflow.

```powershell
.\build-and-install-local-wheel.bat
```

The underlying build command is:

```powershell
py -3.14 repo-scripts\build_library.py
```

The default build advances the calendar version. Use `--no-bump` to rebuild and verify the current version without
changing `pyproject.toml`, `--skip-pip` when the build dependency is already installed, or `--skip-artifacts` only in
environments that cannot create or retain wheel files. A candidate is built and verified in temporary storage before
it replaces the retained wheel in `dist`; failures restore package metadata and preserve the previous artifact. Inspect
Git status after every build.

The retained wheel can be checked independently with:

```powershell
py -3.14 repo-scripts\verify_wheel.py
```

For a specialist change, build and validate the candidate in the owning repository. To check cross-repository
integration, install the consumer wheel with the matching specialist wheels and the native dependencies required
by the workflow. Run `python -m pip check` in that environment to confirm the wheel versions satisfy the consumer's
declared dependencies.

Run the copied wrapper from a directory outside both source trees with the intended installed interpreter.
The [import provenance smoke check](../repo-scripts/check_compatibility_imports.py) accepts
`--expected-root <site-packages>` and checks that the legacy path module identifies the installed Core module.
The [hosted package job](../.github/workflows/ci.yml) uses an isolated install target, stages the consumer and all
five specialist packages in that target, and passes the target to its wheel and copied-wrapper smoke checks.

## GitHub Actions CI

Windows/Python 3.11 and 3.15 are the minimum/latest runtime acceptance environments. Windows/Python 3.14 remains the strict typing environment. Ubuntu runs
inexpensive portable checks and the existing focused POSIX filesystem-security regressions. Linux success is not
substitute evidence for Windows, QGIS, OSGeo4W or other native applications.

[`ci.yml`](../.github/workflows/ci.yml) runs on pull requests, every push to `main`, and manual dispatch. Its
`Ruff and whitespace` preflight is a prerequisite for expensive jobs; the former independent Fast PR workflow has
been consolidated into it. Script-inventory documentation counts are checked immediately after Python setup, using
only the standard library and Git. A lint, workflow, documentation or logging failure therefore stops Windows installation
from starting. The required `Policy` check also explicitly fails if preflight fails.

| Check | Environment and responsibility |
| --- | --- |
| Ruff and whitespace | Ubuntu/Python 3.11 (PR) or 3.15 (main/manual); complete-PR file scope, patch whitespace, pinned Ruff, actionlint, documentation and logging checks |
| Policy | Windows/Python 3.14 strict typing when Python inputs changed; inexpensive Ubuntu status reporting otherwise |
| Hosted tests | Windows/Python 3.11 on ordinary PRs; 3.11 and 3.15 on CI workflow changes and main; optional full manual matrix; early CI-scope contracts, full hosted selection, explicit MCP profiling, compilation and export checks |
| MCP smoke | Inexpensive status gate requiring successful Windows Hosted tests and explicit MCP acceptance output |
| Package | Windows/Python 3.11 on ordinary PRs or 3.15 on CI workflow changes/main/manual; real wheel construction, verification and isolated installed-package/copied-wrapper acceptance |
| POSIX wrapper security | Small Ubuntu/Python 3.11 (ordinary PR) or 3.15 (CI changes/main/manual) static inventory, SQLite locking and descriptor-safety checks |

The scope helper compares the complete PR base-to-head diff with rename detection disabled. Moving Python code to a
Markdown filename still requires full runtime validation. Only a known, nonempty, entirely Markdown PR diff can skip
runtime/package/POSIX jobs. Main pushes and manual runs always request full validation. An unavailable comparison
selects all first-party static inputs and full validation; patch whitespace is reported as unavailable. A helper
execution failure fails required preflight rather than reporting a successful empty scope.

Changed-file typing uses the cumulative PR diff. All maintained code, including the TUFLOW initialiser,
uses the shared strict configuration in `pyproject.toml`, maintained dependency
typing (including official `types-rasterio`) and the remaining narrow fallbacks in `typings`.
Scope lists use a JSON
manifest rather than large Windows environment variables; large Pyright argument lists are checked in bounded
batches. Changes to lint/type configuration expand the corresponding static-check scope. A committed
`pyproject.toml` change can retain changed-file static checks only when both TOML documents are readable, the
numeric release-version strings differ and every other parsed value and value type is identical. This exception
does not skip runtime or package validation. Dependency, tool, Python-target and other metadata changes still
expand static checks; nested project files and unavailable or invalid comparisons keep the conservative behaviour.

PR concurrency cancels superseded runs. Every main push keeps its own release-validation run. On the first PR
attempt, ordinary hosted pytest stops at the first failure; rerunning the same revision retains complete diagnostics.
All required final-commit checks still apply to draft PRs. Batch related changes into one locally checked push.
See the [CI work record](work/2026-11-08-ci-resource-efficiency.md) for delivery and validation evidence.

### CI dependency profiles

Both normal installers and `requirements.txt` request the pinned parser with its `mesh` extra.
The hosted, typing and dependency jobs use its base wheel. CI checks that PyVista and VTK are absent.
The Windows dependency job also checks a dry-run resolution of the full mesh extra.
The parser payload matches `0121101650fd` byte for byte. Only the packaging metadata changed.

Windows CI runs [`ci_gis_bootstrap.py`](../repo-scripts/ci_gis_bootstrap.py) around the existing binary GIS installation
command. A failed download qualifies for recovery only when pip reports HTTP 502, 503 or 504 for a Fiona, Rasterio or
GDAL wheel in `cgohlke/geospatial-wheels`. The helper resolves that exact release tag and filename through GitHub's
public API, requires the official asset size and SHA-256 digest, and verifies the download before installing it.
Recovery is limited to one asset per distribution and four normal bootstrap attempts in total. The final attempt
must resolve all dependencies successfully; repeated failures, other errors and invalid artifacts fail the job.
Downloads and subprocesses have time and size bounds. Normal user installers and dependency declarations are unchanged.

Normal user/developer installation remains [`requirements.txt`](../requirements.txt), with the unchanged runtime
metadata in [`pyproject.toml`](../pyproject.toml). CI profiles are narrower installation inputs for their particular
checks, not replacements for the expected user environment.

| Profile | Installation | Scope |
| --- | --- | --- |
| CI helpers | `python -m pip install -r repo-scripts/ci-helper-requirements.txt` before fixtures and GIS installation | Pytest only; real-Git CI-scope contracts use the standard library and Git |
| Hosted tests | `python -m pip install -r repo-scripts/ci-test-requirements.txt` | All declared runtime dependencies, the MCP extra, pytest and the immutable accepted PyTuflow wheel; omits unused development tools and the separate QGIS MCP bridge |
| Strict typing | `python -m pip install -r repo-scripts/ci-policy-requirements.txt` | Runtime, development and MCP extras plus immutable accepted PyTuflow wheel; omits the separate QGIS MCP bridge |
| Package smoke | Existing `repo-scripts/wheel-smoke-requirements.txt` workflow | Focused isolated wheel dependencies; real build and copied-wrapper checks remain |

Run these commands from the repository root. Install the full hosted and strict-typing profiles after the Windows
binary GIS bootstrap. The hosted profile includes the helper requirements, so both phases use the same pytest
requirement without maintaining a second copy. The minimum runtime installs pytest-cov separately on main, workflow changes and manual runs.
Ruff, Pyright, pandas-stubs and the build frontend stay in the static checks or Package job.
First-party tests do not import the interactive QGIS MCP bridge. Its normal installation/configuration contract is
unchanged. Build isolation still installs the declared build backend.

Do not remove runtime/GIS dependencies based only on an import search. Pandas loads Excel/Parquet engines dynamically,
hydraulic packages have transitive dependencies, and `importorskip` can silently hide coverage. Any narrower Windows
test group must demonstrate matching collected nodes, deselections, skip reasons and native capabilities against the
same source and fixture revisions. Extra groups also repeat setup; compare total runner minutes as well as elapsed
time before adopting a split. Pip caches store downloaded packages, not a ready-installed environment or test results.

### Hosted test and package boundaries

For code changes, Ubuntu preflight compiles the library and runs the portable GIS bootstrap and PyTuflow
wheel tests with pytest before Windows setup. For installer, packaging, repository helper or main CI workflow
changes, preflight also runs both installer suites, including the offline pip replacement exercise. The same
additional checks run on main, manual dispatch and unavailable comparisons. A first PR attempt stops at
the first failure. Reruns collect all failures in the selected preflight suite. Windows coverage stays unchanged.

For each selected Python version, three Windows jobs start after preflight. Routing tests exercise real Git
comparisons in parallel with the two hosted jobs. Reproduce routing with the helper profile and
`PYTEST_DISABLE_PLUGIN_AUTOLOAD=1`. This command works in a source-only checkout.

```powershell
python -m pytest -q tests/repo_scripts/test_ci_scope.py `
  -rs `
  --junitxml=ci-scope.xml
```

Each hosted job checks out only the required submodules (`qgis-resources` and `tests/test_data`), installs the
full hosted profile after GIS bootstrap and checks Windows MCP exports before the main tests. The hosted test
command uses `--require-test-data` to check the fixture submodule before collection. The TUFLOW job
runs the `tuflow` subdirectories of functions, processors, orchestrators and scripts plus `tests/culvert`.
The general job runs all other hosted tests, including newly added directories, and checks MCP profiling.
The TUFLOW job runs the additional pandas 2.3.3 checks after the default environment where supported.
Neither job depends on the other. The required Hosted tests gate rejects failed, cancelled or skipped
routing or hosted matrices and requires MCP evidence.

Reproduce both hosted selections together with `MPLBACKEND=Agg` after creating `test-results` using the following commands.

```powershell
python -m pytest tests --require-test-data `
  --ignore=tests/repo_scripts/test_ci_scope.py `
  --ignore=tests/functions/gdal `
  --ignore=tests/orchestrators/gdal `
  --ignore=tests/scripts/gdal/test_gdal_flood_extent.py `
  --ignore=tests/scripts/gdal/test_cutline_publication_200.py `
  --ignore=tests/scripts/test_promoted_utilities.py `
  --ignore=tests/scripts/test_archive_compress.py `
  -m "not gdal and not gui and not external" `
  -rs `
  --durations=15 `
  --junitxml=test-results/hosted-tests.xml
python -m pytest tests/functions/gdal/test_profiling.py -m "not gui and not external" `
  --junitxml=test-results/mcp-profiling.xml
```

The specialist packages own calculation, parser and file-handling regressions. In Ryan Tools,
`tests/test_specialist_forwarding.py` verifies legacy imports against the generated public API
in a fresh process. Keep consumer configuration, script, MCP, workbook and multi-package scenarios
here. Archive dry runs, literal volume names, ZIP extraction and Excel checks run in portable
modules. The excluded native modules still require 7-Zip or GDAL.

Compare the combined JUnit cases from both hosted artifacts for each version. Routing has its own
`ci-scope-<version>` artifact. The general artifact also includes the profiling report. Each hosted job
summarises the slowest groups by cumulative test duration. Wall time includes setup and collection as well.
Parallel installation costs additional runner minutes. All code changes retain the entire hosted selection.

The ignored modules import `osgeo` directly or through production modules during collection, so marker deselection
alone cannot define this hosted boundary. Rasterio/Fiona tests, native ASC processing, wrapper dry runs and mocked
subprocess behaviour remain. Windows 3.11 runs the 7-Zip and GDAL modules in separate processes.
Manual runs can enable `mesh` to exercise XMDF with PyVista after the base environment checks.
Ubuntu also exercises POSIX report permissions, CAD refusal and case-sensitive raster paths.
Pytest treats future and deprecation warnings attributed to `ryan_library` as errors. Tests marked
`external` require an explicitly supplied application or executable; ASC_to_ASC parity uses `ASC_TO_ASC_EXE` locally.
The two pre-existing floodway deselections remain in their
[exclusion record](work/2026-10-16-floodway-ci-exclusions.md).

Package initialises `qgis-resources`, installs its focused smoke prerequisites, builds and verifies a fresh wheel,
performs a `--no-bump` rebuild, confirms the declared version is unchanged, and checks isolated installation outside
the checkout with `--expected-root`. Installed MCP behaviour and copied wrappers remain independently verified.
Hosted JUnit and POSIX audit evidence are retained for seven days; the verified wheel is retained for 14 days.

Real QGIS/OSGeo4W acceptance remains a native-environment task. The hosted GIS bootstrap does not establish that every
application-specific GDAL workflow is supported. Historical independent-workflow timings are preserved in the
[17 October work record](work/2026-10-17-fast-pr-checks-129.md); they do not describe the consolidated workflow.

### Audit hosted selection and coverage

Run `python repo-scripts/audit_ci_test_selection.py` from the checkout to list the test files
outside every pytest invocation in `ci.yml` and those selected by multiple invocations. It reads
the current workflow and working tree without importing the tests. It includes conditional steps
and displays item filters. Compare with JUnit for actual collection, skips and parameter counts.
The live workflow test fails on unassigned files and overlap between the two primary Windows suites.
A repeated file can exercise another operating system or dependency version.

For a consumer baseline use a clean checkout with the developer dependencies and the same fixture
revisions as CI. On Windows Python 3.11, install pytest-cov with coverage.py 7.10.6 or newer
and append `--cov=ryan_library --cov=ryan-scripts --cov-branch --cov-report= --cov-fail-under=0`
to the combined hosted pytest command above. Pytest-cov combines the subprocess data on exit.
After the run, use `python repo-scripts/migration/report_coverage.py` from the same checkout.
The table and per-file JSON in `htmlcov` separate mapped forwarders, consumer implementation and
standalone scripts. All tracked Python sources in both trees count, including unexecuted files.
The subprocess patch records Python children running tracked scripts, including those launched
from a temporary working directory. Copied scripts outside the source trees, interpreters that
disable startup hooks and native executables still need separate evidence. Script percentages
are diagnostic. To check collection, run the portable archive dry-run test with the same coverage
options and inspect `archive_compress_individual.py` in `htmlcov/scripts.json` after reporting.
Use a clean data file for each comparison. Record the commit, selection, failures and
skips alongside percentages. The optional `--check` flag requires 80% of consumer statements and 74% of
consumer branches using unrounded counts. The separate local threshold is unchanged.

On main, workflow or coverage configuration changes and manual runs, Consumer coverage combines the general and TUFLOW
Windows 3.11 hosted suites and runs this check. It publishes the three JSON reports for 14 days.
Separate native and compatibility steps do not contribute to these counts.

For a specialist checkout, measure its own source tree with
`python -m coverage run --branch --source=src -m pytest tests` using that repository's supported
selection and fixture setup. Run `python -m coverage json` and compare covered lines and branches
with their respective totals. Keep the selections and platform consistent when comparing revisions.

### TUFLOW input regression

[`tuflow-input-validation.yml`](../.github/workflows/tuflow-input-validation.yml) keeps its targeted PR paths and
manual trigger. The full 161-TCF regression starts only after the public-API and incompatible-parser rejection
checks pass. The jobs import the checkout directly. They install the approved parser together with the
Windows h5py requirements from project metadata. The native job also checks that GDAL and h5py import
in the same process. Python CI exercises installed and editable Ryan Tools packages separately.
Each dependency profile has a distinct pip-cache hash; lightweight jobs cannot freeze the native GIS
profile's cache before its wheels are downloaded. Superseded PR runs are cancelled. All model reports remain
available, with seven-day artifact retention; this exhaustive regression does not stop at the first finding.

## QGIS, OSGeo4W and GDAL

QGIS and OSGeo4W can supply different Python packages, GDAL binaries, drivers and environment variables from the normal
user Python installation. Use the application environment for PyQGIS code or workflows that require its specific GDAL
setup.

The dependency bootstrap above is for the normal Python 3.14 installation. It does not install packages into QGIS or
OSGeo4W and does not replace an application-environment smoke check.

Common entry points are:

```powershell
C:\OSGeo4W\bin\python-qgis.bat path\to\script.py
C:\OSGeo4W\bin\qgis.bat
```

Older scripts may initialise QGIS or OSGeo4W themselves. Review the script's expected installation path before running
it. Static analysis with the user Python installation is useful but is not an application-environment smoke test.

## Interactive and headless execution

Maintained wrappers support human-facing terminal or double-click use. They may show identity banners and pause once the
workflow has returned. Use `--no-pause` for automation, redirected input or agent-driven validation.

Where supported, begin with `--help` or `--dry-run`. Library functions and orchestrators are non-interactive and should
return or raise errors rather than pausing or calling `SystemExit`.

## Test and fixture environment

Initialise only the specific repository submodules required by the selected tests. For the normal maintained test and
build surfaces:

```powershell
git submodule update --init qgis-resources tests/test_data
```

Source review, documentation and static checks need no submodules. Initialise `excel-resources` separately when a
specific workbook task needs it. For source-only automation, set `GIT_LFS_SKIP_SMUDGE=1` for checkout/submodule commands
and restore the prior environment setting afterwards. Fetch a needed LFS asset explicitly, for example
`git -C excel-resources lfs pull --include="*.xlsx"`; do not download every reference binary for routine CI.

`tests/test_data` is required for the broad hosted suite. Fixture-dependent tests fail if their required inputs
are missing. Source-only tests can use the normal pytest configuration with no submodules. Tests do not automatically
download fixture data, and new committed fixtures should be synthetic unless sharing the source data is permitted.

Never initialise, inspect or validate the `unsorted` submodule. Recursive submodule checkout is prohibited because it
would include that excluded repository.

Some focused pytest runs on Windows require a pre-created repository-local base temporary directory. Environment-specific
components, such as the PyPI-installed `run-hy8` package, may have additional import-path instructions in their local docs.

## Domain-joined Windows machines

On machines joined to `bge-resources.com` or the `BGER` domain, PowerShell may occasionally fail to stream file contents
reliably in agent terminals. When that occurs, use a command such as:

```powershell
cmd.exe /C type path\to\file
```

This is a terminal workaround, not a reason to change file encoding or rewrite the affected file.

## MCP server

The optional repository MCP server has separate installation and client configuration requirements. See
[`MCP_SETUP.md`](MCP_SETUP.md).

## Python compatibility validation

Python 3.11–3.15 is the supported runtime target; Python 3.14 remains preferred for development.
The routine hosted test matrix runs Python 3.11 for ordinary PRs, and Python 3.11 and 3.15 on changes to the main
CI workflow and on every main push. Manual Python CI dispatch defaults to the endpoints; select `all_versions`
to test all supported minor versions (3.11–3.15). Dependency-related PRs also run the focused Windows Python 3.15
dependency workflow. On ordinary PRs that touch PO measurement caching, its reader, shared publication or
file identity, the Windows routing job also runs the focused PO cache suite on 3.15. The full endpoints
already cover it on main and workflow changes. The pandas 2.3.3 compatibility regression runs on the compatible older lanes, not on 3.15,
because that release has no 3.15 wheel. The required Hosted tests aggregate fails if any matrix lane or its MCP
contracts fail. The release builder uses Python 3.15; publication controls are unchanged. Native application
qualification remains separate.
The CI Policy dependency profile retains Python 3.14 and uses [typing constraints](../repo-scripts/ci-typing-constraints.txt)
to check the 3.11 API surface. The previously passing NumPy and stub revisions have compatible wheels and annotations;
runtime/test dependency groups remain complete and unconstrained by that file.
See the [migration record](work/2026-11-24-python311-compatibility.md) for exact environments and limitations.
