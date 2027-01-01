# Development guide

Ryan Tools owns the consumer package, Windows installers, wrappers, MCP integration and retained workflows.
The `ryan_library` package provides consumer-owned APIs and compatibility imports for implementations in
`ryan-core`, `ryan-spatial`, `ryan-hydrology`, `ryan-crossings` and `ryan-tuflow`.
Use the [compatibility map](../repo-scripts/migration/compatibility-map.tsv) to locate an implementation before editing it.

This document explains how to classify, change and validate code in `ryan-tools`. It is the canonical repository-wide
reference for architecture, code lifecycle and development environments. Mandatory instructions for automated agents
remain in [`../AGENTS.md`](../AGENTS.md).

## Repository purpose

`ryan-tools` supports geospatial, hydraulic and general data-processing work, especially TUFLOW, RORB, 12D, GDAL and
QGIS workflows. It contains both maintained reusable code and practical scripts accumulated for narrower tasks. Do not
assume that every Python file has the same stability, portability or intended level of reuse.

The main users are:

- project users who edit or copy a wrapper and run it against model results;
- Python users who import reusable functions, processors or orchestrators;
- maintainers who improve shared workflows and build the `ryan-tools` package;
- QGIS, OSGeo4W and GDAL users working in application-specific environments;
- maintainers recovering useful behaviour from older standalone scripts.

## Code categories

Classify a file before changing it. If its category is unclear, inspect its module docstring, imports, callers, filename,
folder README and Git history before deciding to restructure it.

| Category | Typical location | Purpose and change policy |
| --- | --- | --- |
| Maintained library code | Owner package, or `ryan_library/functions` and `ryan_library/classes` for consumer-owned APIs | Reusable behaviour. Keep APIs typed, composable and independent of interactive process behaviour. |
| Processor | Owner package, including [`ryan-tuflow`](https://github.com/Chain-Frost/ryan-tuflow/blob/main/docs/PROCESSORS.md) for TUFLOW result formats | Stateful handling of a recognised format. Follow the owning processor factory and lifecycle. |
| Orchestrator | `ryan_library/orchestrators` for consumer workflows | Coordinates discovery, processing, logging, multiprocessing and export. Delegate reusable algorithms to functions or processors. |
| Maintained library-backed wrapper | Unversioned files under `ryan-scripts` | Human-editable entry point calling functions/processors directly, or an orchestrator if coordination is complex. Preserve editable defaults, CLI overrides, banners, working-directory handling, exit codes and optional pause. |
| Maintained standalone script | Commonly under `ryan-scripts` | Supported self-contained tool: apply the shared version, CLI, safety, path and validation principles without requiring a library split or orchestrator. |
| Legacy/project-specific standalone utility | Commonly under `ryan-scripts` | Narrow or historical code; preserve intentional behaviour and modernise only when requested and justified. |
| Project-specific script | `ryan-scripts` or a project checkout | Encodes project naming, paths, globs or output templates. Keep those choices visible rather than presenting them as universal library rules. |
| Legacy or compatibility code | Versioned scripts and retained `ryan_library` imports | Retain compatibility for existing callers. Edit compatibility forwarders through the generator when their contract changes. The former scripts package under `ryan_library` was removed on 2026-10-18. |
| Experimental or reference code | `ryan-scripts/python-not-polished`, files labelled accordingly | Example, incomplete or superseded material without a stability promise. Review carefully before operational use. |
| Vendored or submodule content | `vendor`, `tests/test_data`, resource and holding-area submodules | Independently maintained code or data. Do not refactor it as if it were ordinary first-party package code. |

Versioned script filenames normally identify historical standalone snapshots.
**Maintenance status does not imply an orchestrator or a library extraction.**
All maintained entry points follow the
[shared script principles](../ryan-scripts/README.md#shared-principles-for-maintained-scripts-and-wrappers).
Library-backed wrappers additionally follow
[`WRAPPER_STANDARD.md`](../ryan-scripts/WRAPPER_STANDARD.md).
Maintained self-contained scripts follow the
[standalone standard](../ryan-scripts/README.md#minimal-standard-for-maintained-standalone-scripts)
and can keep processing in one file.

## Architecture and dependency direction

Three valid execution paths are shown below. Do **not** insert unnecessary
layers just to produce the middle or bottom form:

```text
user / shell --> maintained standalone script --> external libraries / files

user / shell --> library-backed wrapper --> shared functions / processors --> external libraries / files

user / shell --> wrapper --> optional orchestrator --> shared functions / processors --> external libraries / files
```

A standalone script may handle its own focused processing and call external
dependencies directly. A library-backed wrapper may call shared functions
directly. Add an orchestrator only when multi-stage coordination is itself
substantial, reusable or independently testable; avoid layers that simply
forward arguments.

The layers have distinct responsibilities:

- Maintained entry points (standalone scripts and wrappers) own their process
  boundary: editable settings, argument parsing, working-directory selection,
  version/progress reporting, exit codes, and any interactive pause.
- Library-backed wrappers delegate reusable logic to functions or processors
  directly; modest workflow dispatch can remain in the wrapper.
- Orchestrators own substantial reusable multi-step coordination **when needed**;
  they must be callable without pausing or terminating the interpreter.
- Functions own reusable algorithms, transformations and focused I/O helpers.
- Processors own the state and lifecycle associated with supported file formats.
- Classes and configuration registries own shared domain models and authoritative metadata.

Reusable library code must not import human-facing wrappers. The removed `ryan_library.scripts`
namespace and the removed `ryan_functions` alias must not be reintroduced.

For engineering calculations, source adapters and derived reports, apply the
[engineering calculation standard](ENGINEERING_CALCULATION_STANDARD.md) to the behaviour being added or changed.

## Where new code belongs

Find the owner before changing shared behaviour. Core owns general engineering and infrastructure helpers.
Spatial owns shared GIS and terrain processing. Hydrology owns reusable hydrologic methods.
Crossings owns reusable crossing and culvert workflows. TUFLOW owns reusable model-result processing.
Ryan Tools integrates those packages and keeps its scripts, installers, MCP integration and retained workflows.
Use the [compatibility map](../repo-scripts/migration/compatibility-map.tsv) for exact module routing.
For a cross-repository change, validate the implementation at the owner first, then validate the consumer
against the compatible dependency release or candidate wheel.

Use these questions in order:

1. Can the maintained task be understood, configured, tested and run cleanly
   as one standalone script? Keep it self-contained and apply common safety/CLI
   conventions. Do not extract code simply to give it a library-backed label.
2. Is processing, discovery, validation or focused I/O reused by other scripts
   or Python callers? Put that shared part in the appropriate owning package.
   The entry point may call the shared API directly.
3. Does the task need a stateful format-specific processor? Use or extend a
   processor in the format's owning package when that lifecycle adds value.
4. Is there substantial, independently reusable multi-step workflow
   coordination? Use a consumer orchestrator for retained Ryan Tools workflows and
   an owning package for specialist workflows. Keep simple dispatch in the entry point.
5. Keep project configuration, CLI, logging configuration, user-visible
   reporting, pause and `SystemExit` in the entry-point script.
6. Does the module preserve an existing import? Keep compatibility forwarding minimal and follow the
   [generator instructions](../repo-scripts/migration/API.md) for changes to the forwarding surface.

For example, a project-specific TUFLOW filename pattern belongs in the script;
a generic source-path resolver is a shared function; combining many independent
model runs into a reusable pipeline may justify an orchestrator.

### Editable configuration for maintained entry points

The [common maintained-script standard](../ryan-scripts/README.md#shared-principles-for-maintained-scripts-and-wrappers)
requires **every operational CLI option** to have a user-editable
constant near the top of a maintained script or wrapper, including low-frequency
settings, write/dry-run, expensive modes, logging and pausing. No fixed naming
prefix is required: `MODE`, `TCF`, `GPU_DEVICES`, `WORKING_DIR` and existing
`DEFAULT_*` names are all valid. These are user-owned
entry-point settings, not orchestrator responsibilities. A self-explanatory
name and value need **no adjacent comment or docstring** when the user can
reliably infer the purpose and valid edits. Add concise comments or one shared
note for non-obvious choices, units, `None` semantics, path bases,
interdependencies and risks. Complex settings benefit from copy-ready examples
(e.g. a raw Windows `Path` or an old/new directory mapping list). Editable
collections use lists, including nested groups; convert to immutable internal
types after resolving overrides. Destructive
or costly effects and safeguards must remain explicit. CLI overrides
take precedence even when explicitly set to `False` or `0`. Shipped values
remain safe; a deliberate edit may opt into costly behaviour without bypassing
file protection or independent confirmation.

### MCP discovery assessment

When adding or materially changing supported reusable automation, consider whether an AI agent should discover it
through the MCP integration. This is an assessment, not a requirement to expose every script or function.

- Add a maintained CLI workflow to the packaged MCP catalogue when it is
  useful across projects, has a stable headless interface and has explicit
  lifecycle, mutation and approval semantics. Point to the authoritative
  maintained script **or** wrapper, not a duplicate CLI under `ryan_library`.
- Add a focused MCP tool when a bounded, read-only or otherwise clearly controlled function provides recurring
  agent-facing value. Keep inputs typed and outputs small enough for an agent to inspect reliably.
- Add an MCP guidance resource when agents benefit more from knowing the supported Python import, processor,
  collection or source-of-truth registry than from another fixed endpoint.
- Do not automatically catalogue basic helpers, one-off scripts, project-specific wrappers, interactive utilities,
  experimental code or every public library function.

When MCP discovery changes, update the relevant packaged listing or resource, focused tests and
[`MCP_SETUP.md`](MCP_SETUP.md).

## Filesystem path conventions

Use `Path.absolute()` by default for ordinary project paths, script/working directories, file discovery and GDAL inputs/outputs. This preserves user-visible paths (including mapped network drives) and does not dereference junctions or symlinks. Resolve relative paths against their intended base directory before changing the process working directory.

Reserve `Path.resolve()` for operations that explicitly need canonical physical identity, security boundary checks, or symlink-aware containment. A lexical `.absolute()`/`.relative_to()` comparison is not a substitute for canonical containment in security checks. Do not replace physical-identity or linked-path safety checks in destructive operations; maintain or add tests for symlinks/junctions and same-file destinations. See [`../AGENTS.md`](../AGENTS.md#filesystem-paths).

## Common execution environments

The sections below define the important boundaries. See [`ENVIRONMENTS.md`](ENVIRONMENTS.md) for setup commands, VS Code
tasks, interpreter selection and environment-specific entry points.

Windows is the target platform and the primary acceptance environment. Ubuntu is useful for inexpensive portable
checks and narrowly defined POSIX compatibility tests; it does not replace Windows or native GIS acceptance.
Keep the normal user dependency environment intact. CI-only profiles may omit tools that their checks do not invoke,
but removing a test dependency requires Windows collection, skip-reason and capability parity evidence.

### Repository development

Development uses the user's normal Python 3.14 installation, with the project installed through `requirements.txt`.
Users are not expected to create or activate a virtual environment. During development, consumer code resolves
from the editable worktree and forwarded imports load the installed specialist packages. After changing the consumer,
build its wheel before installed-package validation. For a specialist change, build and validate the specialist
candidate in its own repository first.

### Installed package and copied wrappers

Wrappers may be copied into project folders. They use the Python installation's `ryan-tools` package and declared
dependencies without adding the checkout to `sys.path`. The wrapper should report both its embedded version and
the installed library version. For installed acceptance, install the consumer wheel and all five specialist
wheels into the same environment and run the copied wrapper outside the checkout. See the
[environment guide](ENVIRONMENTS.md#installed-package-and-copied-wrappers) for provenance checks.

### QGIS, OSGeo4W and GDAL

Some workflows rely on binaries, Python bindings, drivers or environment variables supplied by QGIS or OSGeo4W. Treat
those requirements as part of the workflow contract. Validation in the normal user Python installation does not prove
that an application-specific workflow can run.

### Interactive Windows use

Some scripts are designed for double-click or terminal use and intentionally show banners or pause when finished. Keep
that behaviour in wrappers. Library functions and orchestrators must remain non-interactive and return errors normally.

### Headless automation

Automation must be able to use CLI arguments, receive meaningful process exit codes and avoid interactive pauses.
Any maintained script that can pause should expose a headless `--no-pause`
or equivalent; destructive, in-place or potentially chargeable behaviour
requires explicit opt-in even in scripts with editable defaults.

## Lifecycle terms

Use these labels consistently in documentation and code reviews:

| Term | Meaning |
| --- | --- |
| Maintained | Expected to receive fixes and conform to current repository standards. |
| Stable | Has callers that should not be broken without migration or explicit agreement. |
| Project-specific | Intentionally encodes one project's assumptions and is not a general contract. |
| Experimental | May change substantially and requires review before operational use. |
| Legacy | Older implementation retained for reference or existing users; avoid extending it. |
| Deprecated | Supported temporarily while callers migrate; point users to the replacement. |
| Compatibility-only | Exists only to forward an old import or invocation to maintained behaviour. |
| Superseded | Replaced by a named maintained implementation. |
| Vendored | Maintained upstream or imported as a dependency; modify only with a clear reason. |
| Not working | Known not to be operational; do not recommend it as a usable entry point. |

## Validation by change type

Validation should be proportional to the category and risk of the change. Follow explicit task instructions when they
ask for more or less than this baseline.

| Change | Baseline validation |
| --- | --- |
| Library function, class or processor | Ruff format, strict Pyright on modified files, focused tests or a representative smoke check, then build the owning package. If consumer behaviour changes, validate the installed consumer workflow. |
| Orchestrator | Ruff format, strict Pyright, focused workflow validation, then build the owning package. |
| Maintained library-backed wrapper | Ruff format/lint, strict Pyright, compilation, `--help`, focused success/failure and dry-run checks, and an installed-wheel copied-wrapper check if shared library code changed. |
| Maintained standalone script | Ruff format/lint, strict Pyright on changed maintained code, compilation, `--help` when present, and focused success/failure tests appropriate to its risk and environment; no mandatory library build or orchestration layer. |
| Legacy, archived or project-specific utility | Compilation and focused smoke check proportional to changed behaviour; do not mandate a wholesale structural migration. |
| Documentation-only change | Check links, commands, filenames and claims against current code; no Python test run is normally required. |
| Compatibility layer | Verify generated forwarders, installed import provenance, module identity where promised, and deprecation behaviour where applicable. |
| Submodule or vendored content | Validate using that component's own instructions and keep the parent repository's pinned state explicit. |

Do not run an unrelated full test suite merely as ritual. Do run focused tests when changing behaviour that has relevant
coverage, when adding tests, or when the user requests them. Exercise specialist behaviour in the owning package
and consumer integration through the active Ryan Tools entry points.

For README-only changes, run `python repo-scripts/check_documentation.py` from the repository root. It checks the seven
repository-owned READMEs for unresolved relative Markdown links and unambiguous inline file references without entering
submodule content. Pass explicit repository-relative Markdown paths to check a different document set; add
`--links-only` for prose-heavy audits that use abbreviated source filenames.

Run applicable lightweight checks before a hosted-validation checkpoint, then push the related changes as one batch.
Multiple local commits do not require multiple pushes. See the
[agent batching rules](../AGENTS.md#batch-pushes-to-control-ci-usage) and the
[current CI dependency profiles](ENVIRONMENTS.md#ci-dependency-profiles).

### Scientific docstring inventory

Use the [compatibility map](../repo-scripts/migration/compatibility-map.tsv) before editing a
scientific contract. The following retained calculations use NumPy-style docstrings.
The linked wrappers document settings and exit codes. The library owns the equations, assumptions,
units, coverage rules and worked examples.

| Calculation and public API | Maintained entry points | Interpretation |
| --- | --- | --- |
| [POMM statistics](../ryan_library/functions/tuflow/pomm_statistics.py) | [Mean and named comparisons](../ryan-scripts/TUFLOW-python/po_and_timeseries/create_pomm_mean_peak_report.py) and [median](../ryan-scripts/TUFLOW-python/po_and_timeseries/create_pomm_median_peak_report.py) | Distinguish observed runs from calculated statistics. Check [TP coverage and ranking](../ryan-scripts/TUFLOW-python/README.md#choosing-a-storm-or-raster-statistic) before adopting a duration. |
| [PO wave timing](../ryan_library/functions/tuflow/flood_wave.py) | [Flood-wave review](../ryan-scripts/TUFLOW-python/po_and_timeseries/review_flood_waves.py) | Interpret model hours, censored crossings, rates and signed lags on a common clock. |
| [Flow and revision comparisons](../ryan_library/functions/tuflow/flow_comparison.py) | The same flood-wave review and direct Python calls in the [hydraulic trials](work/2026-12-22-hydraulic-trials.md) | Match stations and discharge orientation before comparing net and forward volumes. The experimental flags require engineering review. |
| [RORB ensemble analysis](../ryan_library/functions/RORB/ensemble_analysis.py) | Python table API | Distinguish signed peaks and first-to-last exceedance spans from accumulated closures. |
| [Sampled PO closures](../ryan_library/functions/tuflow/closure_durations_functions.py) | Python table API | Count samples strictly above each threshold. A missing or irregular clock makes the event unusable. |
| [3D similarity fit](../ryan_library/functions/geometry/similarity.py) | Python point-array API | Pair control points by row. Review the coordinate frames and weights before interpreting the fitted scale. |
| [Regional screening traces](../ryan_library/functions/hydrology/regional_integration/screening.py) | Regional comparison handoff | Preserve the source ARI. A nominal frequency label cannot supply a qualified annual probability or discharge. |
| [Outlet rock protection](../ryan_library/functions/rock_protection.py) | Multi-pipe outlet lookup | Check per-pipe diameter, band endpoints and the source workbook. |

The [RORB batch reader](../ryan_library/functions/RORB/read_rorb_files.py) counts qualifying samples
for the [closure wrapper](../ryan-scripts/RORB-python/RORB-find-closure-durations.py).
The [standalone peak report](../ryan-scripts/RORB-python/rorb-peaks_v2.py) preserves legacy ranking
unless explicit policies are supplied. See also [D8 routing](../ryan_library/functions/hydrology/d8.py),
[culvert peaks](../ryan_library/functions/tuflow/culvert_peaks.py) and
[peak revision checks](../ryan_library/functions/tuflow/peak_revisions.py).

Related responsibilities across the repositories are summarised below.

| Area | Ryan Tools responsibilities | Ownership boundary |
| --- | --- | --- |
| Other flood results | TUFLOW peak revisions, culvert peak summaries, PO closure reports and RORB ensemble analysis in the [TUFLOW](../ryan-scripts/TUFLOW-python/README.md) and [RORB](../ryan-scripts/RORB-python/README.md) workflows | Ryan Core owns shared median and ensemble helpers. Ryan TUFLOW owns TP membership and processor implementations. |
| Catchments and regional reporting | D8 routing, profiles, closure reporting and [hydrology entry points](../ryan-scripts/hydrology-python) | Check individual map rows for Ryan Hydrology methods and Ryan Spatial raster operations. |
| Crossings and protection | Multi-pipe outlet rock selection, audit workbooks and the [culvert](../ryan-scripts/culvert.py) and [floodway](../ryan-scripts/floodway.py) launchers | Ryan Crossings owns mapped assessment and floodway hydraulics modules. |

### Scientific documentation standard

Use this standard for reviewed public APIs in Ryan Tools and the five specialist repositories.
Choose details that affect a caller’s decision. A path helper needs no physical units or datum.
For a stage calculation, distinguish the datum of an elevation from the origin of a depth.
For an ensemble, explain the axes, ties and missing runs if these affect the answer. Document the calculation
once in its owner. Keep wrappers concise and link to the calculation. Exclude generated forwarders,
vendored code and launchers from example collection.

- Describe inputs and outputs with units and bounds where applicable. For tables,
  identify grouping keys, ordering, source fields, missing values and the treatment of zero.
- State assumptions such as clock alignment, CRS, datum, sign and interpolation where relevant.
  Use Attributes for non-obvious result fields and explain relevant provenance. Use Notes for equations and limits, Raises for
  rejected inputs and References for the controlling method or edition.
- Use a small deterministic Examples block where interpretation is ambiguous. Include imports so a reader
  can run the example in a fresh interpreter. Keep independent
  numerical assertions in regression tests. Simple private helpers can use a single sentence.
- Add import-safe modules to the scientific-docstrings list in [pyproject.toml](../pyproject.toml)
  and their source paths to the NumPy scope in [ruff.toml](../ruff.toml). Review those lists together.
  Ruff checks style. The [shared validator](../repo-scripts/check_scientific_docstrings.py) discovers
  public module-level Python functions defined there, including new functions. It reports passing
  functions per module, excluding imported helpers and unlisted modules.
- List selected methods separately under `methods` using fully qualified `module.Class.method`
  names. The checker reports these separately and runs examples in their defining modules.
  Choose directly declared instance, class or static methods. Properties and inherited names
  are rejected. Register an inherited implementation on its defining class.
- GL06–08 check section names, order and docstring presence. PR01–10 check parameters against the signature,
  type labels and descriptions. RT01–05 check return documentation for value-producing
  functions, with an RT01 exemption for explicit None annotations. YD01 checks generators.
  SA02–04 check references when See Also is present. Examples, See Also and extended
  summaries are optional. Review physical meaning and applicability against engineering evidence.
- Each owner records minimum counts for validated APIs and passing doctest items. Raise the
  counts when adding coverage. Explain removals or replacements in review. A passing count
  cannot detect a substitution, so inspect manifest changes alongside the source diff.

Run from the Ryan Tools root with development dependencies installed.

```sh
python -m repo-scripts.check_scientific_docstrings
python -m pytest -q tests/test_scientific_documentation.py
```

Specialists use the pinned [runtime action](../.github/actions/specialist-runtime/action.yml)
once on Windows Python 3.11 after their installed-wheel tests. It reads the owner manifest from
the working directory, installs the development pin from Ryan Tools and runs pytest doctests only
for the listed modules. To reproduce, install the specialist wheel with its test dependencies, pytest
and the matching numpydoc pin. From the specialist root run the shared validator by its file path
in a checkout of the pinned Ryan Tools revision. Base import checks remain independent of these tools.

### Pull request test order

Each PR pytest invocation stops after its first failure, including on reruns. Independent
matrix jobs still report their own results. For complete failure lists use a manual run
or the normal local pytest commands. Main pushes retain full diagnostics.
The general and TUFLOW suites prioritise inexpensive validation modules with a stable
collection sort. Keep the paths in the hosted test step aligned with the selected suites.
The [specialist action](../.github/actions/specialist-runtime/README.md) uses the same
plugin for the owner-selected paths.

## Data, scale and safety

- Model results may be large, numerous, located on network drives or unavailable outside their project. Avoid loading
  unnecessary full datasets into memory and preserve multiprocessing or streaming behaviour where it matters.
- Use synthetic fixtures for tests when proprietary project results cannot be committed. Do not turn one observed
  project folder hierarchy into a general contract without evidence.
- `tests/test_data`, `excel-resources`, `qgis-resources` and `unsorted` are
  submodules. The HY-8 and culvert solver libraries are published PyPI dependencies. Preserve their independent worktrees and do not assume that a parent-repository change includes their
  contents.
- The `unsorted` submodule is categorically outside automated inspection and validation. Do not initialise, traverse,
  search, lint, test or otherwise check it; select required submodules explicitly instead of using recursive checkout.
- File-management, raster and GIS scripts may overwrite, rename, delete or modify inputs. Prefer dry runs and temporary
  copies, and make destructive scope explicit.
- Windows paths, long paths, spaces, UNC paths and network locations are normal. Examples should be copy-ready for the
  environment they describe.
- Configuration registries and schemas are sources of truth. Update the registry and its consumers together rather
  than hard-coding a second list in a wrapper.

## Repository protection across the Ryan ecosystem

Use this baseline for maintained development branches. Before changing a repository, inspect its default branch,
effective rules, classic protection, merge options and release workflow. Record the current rule IDs and settings
so that you can restore them. Preserve unrelated controls and update existing rules in place where possible.

### Development branches

- Target the default branch. Require a pull request, resolved conversations, linear history and squash merging.
  Disable merge commits and rebase merges at repository level. Block creation, deletion and force pushes for the
  protected ref. Leave ordinary updates available through compliant PRs.
- Set required GitHub approvals to zero. Disable stale dismissal, code-owner approval, last-push approval and extra
  approval for unattributed changes. Record independent review evidence in the PR. Keep the bypass list empty.
- Enabling auto-merge at repository level only makes the feature available. Obtain merge authority before scheduling
  or performing a merge. Preserve project-specific engineering holds.
- Require up-to-date branches and bind required checks to GitHub Actions (app ID `15368`). Verify exact job names
  on successful PR runs. A required workflow must report on every applicable PR. Avoid global requirements for
  path-filtered workflows, manual checks and opt-in matrices.
- Prefer a stable aggregate when it checks every prerequisite and propagates failures and cancellations. Test both
  a normal change and a permitted reduced-scope change. Coordinate check renames with ruleset changes before
  retiring old names. For data-only repositories without a reliable PR check, retain the PR and history rules.

### Release tags and exceptions

Protect `v*` from updates, deletion and force pushes without a routine bypass. Allow the publisher to create a
new tag at the verified commit. Preserve any existing tag-specific checks and compare them with successful **push**
jobs. Ryan Culverts includes Python 3.14 in its release wheel job names and omits it on PRs.

Check publisher assertions before changing rule IDs, targets or workflow names. Hydrology Datapack checks the
literal `refs/heads/main` target. PMP Toolkit and Hydrology Datapack check specific tag rule IDs. Leave disabled
tag-creation restrictions disabled. Tag protection alone does not establish release asset immutability.

For upstream mirrors, preserve exact upstream commit ancestry and the authorised fast-forward path. Protect against
deletion and force pushes separately. Apply normal PR controls to downstream development branches. Keep private
repositories private if their current plan prevents ruleset enforcement.

### Verification

Use read-only queries such as the following for each repository. Check every active rule's target and bypass list,
including tag rules. Classic branch protection can coexist with rulesets. Verify equivalent effective enforcement
before removing a superseded classic rule.

```sh
repo=Chain-Frost/ryan-tools
branch=$(gh api "repos/$repo" --jq .default_branch)
gh api "repos/$repo" --jq '[.allow_squash_merge, .allow_merge_commit, .allow_rebase_merge, .allow_auto_merge]'
gh api "repos/$repo/branches/$branch" --jq '[.protected, .commit.sha]'
gh api "repos/$repo/rules/branches/$branch"
gh api "repos/$repo/rulesets" --paginate --jq '.[].id' |
  while read -r id; do gh api "repos/$repo/rulesets/$id"; done
```

Record the effective rules and final check results in the coordinating issue. Verify the next authorised publication
against its source SHA and tag. Do not create a release or push to a protected branch solely to test enforcement.

## Ongoing work and status records

Use [work tracking](WORK_TRACKING.md) for ongoing coordination. GitHub issues own outstanding scope and acceptance;
pull requests own implementation and validation history. The [active work register](work/README.md) links ongoing
fronts and review dates without authorizing unrelated implementation. Retain local records only for useful
version-controlled handoffs, decisions or evidence; retire temporary records when the scope closes. Keep architectural
policy here rather than in a historical plan.

## Sources of truth

| Subject | Canonical source |
| --- | --- |
| Human overview, setup and navigation | [`../README.md`](../README.md) |
| Mandatory agent behaviour | [`../AGENTS.md`](../AGENTS.md) |
| Architecture, code categories and validation policy | This guide |
| Environment setup, VS Code tasks and specialised runtimes | [`ENVIRONMENTS.md`](ENVIRONMENTS.md) |
| Package metadata, Python and Pyright configuration | [`../pyproject.toml`](../pyproject.toml) |
| Ruff lint and format configuration | [`../ruff.toml`](../ruff.toml) |
| Shared maintained-script principles and standalone contract | [`../ryan-scripts/README.md`](../ryan-scripts/README.md) |
| Library-backed maintained wrapper contract | [`../ryan-scripts/WRAPPER_STANDARD.md`](../ryan-scripts/WRAPPER_STANDARD.md) |
| Forwarded import and implementation ownership | [Compatibility map and generator](../repo-scripts/migration/API.md) |
| TUFLOW result wrappers and compatibility examples | [Ryan Tools TUFLOW guide](../ryan_library/processors/tuflow/README.md) |
| TUFLOW processor implementation | [Processor development in `ryan-tuflow`](https://github.com/Chain-Frost/ryan-tuflow/blob/main/docs/PROCESSORS.md) |
| Test fixture contents and provenance | [Test-data repository README](https://github.com/Chain-Frost/ryan-tools-test-data/blob/main/README.md) and dataset-local documentation; available without initialising the submodule |
| Current proposals and unfinished work | Roadmaps, audits and implementation plans; these are informative, not architectural authority |

When documents conflict, prefer the most specific canonical source above and correct or retire the stale guidance in the
same change when practical.
