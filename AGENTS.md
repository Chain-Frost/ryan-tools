# AGENTS.md

Ryan Tools owns the consumer package, Windows installers, wrappers, MCP integration and retained workflows.
The standard installation resolves the five specialist packages from PyPI. Consult the
[compatibility map](repo-scripts/migration/compatibility-map.tsv) to identify the owning repository for a forwarded module.
Make implementation changes and run focused behavioural tests in that repository, then verify the consumer
integration with the matching installed packages. Use the [generator and release instructions](repo-scripts/migration/API.md)
for map or API changes. Never overwrite a generated forwarder or stub with an implementation.

This file contains mandatory working instructions for automated agents contributing to `ryan-tools`. Before making an
architectural change or deciding where code belongs, read [`docs/DEVELOPMENT_GUIDE.md`](docs/DEVELOPMENT_GUIDE.md).
That guide defines the repository's code categories, environments, dependency direction, lifecycle terms and validation
matrix.

## Repository boundaries

- `ryan_library/functions`: consumer-owned helpers and forwarders to specialist implementations.
- `ryan_library/processors`: processor APIs. TUFLOW processor implementations and registry changes belong in
  [`ryan-tuflow`](https://github.com/Chain-Frost/ryan-tuflow/blob/main/docs/PROCESSORS.md).
- `ryan_library/orchestrators`: consumer workflow coordination, including discovery, processing, logging and export.
- `ryan-scripts`: human-facing maintained standalone scripts and library-backed wrappers, project-specific entry points and older utilities.
- `ryan_library/scripts` and legacy GDAL/data-processing and POMM shim APIs: removed on 2026-10-18; do not recreate these obsolete compatibility boundaries.
- `ryan_functions`: removed import alias; use `ryan_library.functions`. The distribution is named `ryan-tools`.
- `vendor`, `tests/test_data`, `excel-resources`, `qgis-resources` and `unsorted`: vendored content or submodules; preserve
  their independent state.
- `unsorted` is excluded from all automated work. Do not initialise, inspect, traverse, search, lint, test, validate or
  otherwise check that submodule for any reason.

Classify the target before changing it. A maintained standalone script is a
first-class supported entry point: do not automatically split it into a wrapper,
functions and an orchestrator. Reuse or meaningful complexity must justify a
new library boundary. Apply the shared maintained-script CLI, versioning,
configuration, safety and validation principles regardless of architecture.
Do not automatically modernise project-specific or legacy scripts.

`run_hy8` and `culvert_solver` are supplied by the independent PyPI distributions `run-hy8` and
`ryan-culverts`. Both obsolete gitlinks `vendor/run_hy8` and `vendor/ryan_culverts`
are removed alongside their `.gitmodules` entries; do not reintroduce them or local
`PYTHONPATH` overrides. Other retained `vendor` code (notably PyHMA) is a separate inventory.

## Coding conventions

- Support Python 3.11–3.15 using Python 3.11-compatible syntax; prefer Python 3.14 for development.
  Ordinary PR runtime CI uses Python 3.11 with a focused Windows 3.15 check for PO cache and file identity changes.
  Changes to the main CI workflow exercise both runtime endpoints.
  Main-push CI uses Python 3.11 and 3.15 before release. Python 3.12–3.14 remain supported and can be selected
  in the full manual matrix. Dependency changes also require the focused Windows Python 3.15 check.
  The separate strict typing profile retains Python 3.14 and targets Python 3.11.
- Within `ryan_library`, prefer explicit relative imports for intra-package dependencies. Wrappers and other code outside
  the package should import `ryan_library` absolutely; import vendored packages through their public package paths.
- Format Python with `ruff format` using the 120-character line length configured in `ruff.toml`.
- Run Pyright in strict mode only on modified Python files.
- Add type annotations to public functions and methods.
- Preserve unrelated worktree and submodule changes. Stage and commit task-related changes when appropriate without
  requiring a separate request. After making a task-related commit, pushing it to the appropriate GitHub branch is
  permitted without a separate request. Respect explicit user restrictions on commits or pushes; do not force-push
  or push unrelated commits. Merge only when explicitly instructed by the user.

### Filesystem paths

- Prefer `Path.absolute()` when converting user-configured file paths, working directories, script locations, or output paths to absolute paths. Do not use `Path.resolve()` merely to make a path absolute; `resolve()` dereferences symlinks and Windows junctions and can change the path users expect to see (including mapped network-drive locations).
- Keep source, destination, report and logging paths in the user-supplied form where possible. Preserve a path's intended base directory before `chdir`, then call `.absolute()` while that base is still valid.
- Use `Path.resolve()` deliberately when comparing physical file identities, enforcing containment/security boundaries across links, or verifying actual installed modules. These cases require a comment or test explaining why links must be followed.
- For destructive operations, retain separate checks against accidental same-file overwrites, symlink/junction traversal and races; switching to `.absolute()` must never weaken existing protections. Be explicit whether deduplication means identical path spelling or identical physical files.
- Update `ryan-scripts/WRAPPER_STANDARD.md` examples and test mapped-drive/UNC and linked-path behaviour where affected.

### Logging

- Prefer Loguru parameterized formatting for dynamic values at every level, including `SUCCESS`, for example
  `logger.success("Exported {} rows to {}", row_count, output_path)`. Use a plain string for a static message.
- Do not use eager f-strings, percent formatting or `str.format()` in `DEBUG` or `TRACE` calls. If computing a diagnostic
  value is expensive, use `logger.opt(lazy=True)` with a callable; ordinary function arguments are evaluated by Python
  before Loguru receives them.
- Log visibility is controlled by sink levels, not by eager versus parameterized message formatting. Do not treat
  `SUCCESS` as a formatting exception.
- Standalone scripts and wrappers own user configuration and logging setup; orchestrators may coordinate library workflows but reusable functions and processors do not configure process logging.
- Direct library calls show `WARNING` and higher on Loguru's default stderr sink. Explicit sink configuration
  controls its own levels. Use `INFO` for routine per-item progress and reserve `SUCCESS` for workflow outcomes.
- Use console level `SUCCESS` for concise AI/MCP output. File sinks default to `INFO`; select `DEBUG` explicitly
  when detailed diagnostics are needed, and preserve those records independently of console visibility.
- Notebook logging must be safe to reconfigure when cells are rerun and must not require multiprocessing.
- Do not expose internal helper names in user-facing output.
- Run `python repo-scripts/check_loguru_formatting.py` after changing Loguru calls. See `docs/LOGGING.md` for the full
  contract.

## Architecture rules

- Follow the [shared maintained-script principles](ryan-scripts/README.md#shared-principles-for-maintained-scripts-and-wrappers)
  for both maintained standalone scripts and library-backed wrappers: clear
  purpose/version, editable settings, CLI precedence, safe defaults, diagnostics,
  exit codes, path handling and proportionate verification.
- Expose **every user-facing operational CLI option** as a top-level,
  user-editable setting in maintained scripts and wrappers, including paths,
  selection, modes, output/write, console logging and pause. Choose concise,
  descriptive constant names that suit the script; `DEFAULT_*` is optional,
  not required. CLI flags override the editable values (including explicit
  `False`/`0`).
  Ship safe defaults; an intentional edit may opt into chargeable operations
  but may not bypass file-overwrite protections or independent confirmations.
  Clear setting names and values can be sufficient documentation: do not
  require an adjacent comment or docstring when purpose and valid edits are
  reliably obvious. Use brief comments or shared notes for non-obvious choices,
  units, `None`/path semantics, dependencies and structured values, with
  copy-ready examples where useful. Keep cost, mutation and safety warnings
  explicit even when an identifier seems self-explanatory.
- A self-contained script may keep its processing in guarded `main()` with local
  helpers; **a library-backed wrapper does not require an orchestrator**.
- Put genuinely reusable processing and validation in the appropriate owning package. Wrappers may call
  the shared APIs directly. Introduce consumer orchestrators only for substantial reusable workflow coordination.
  Do not add pass-through modules merely to satisfy an architecture diagram.
- Keep pausing, banners, CLI parsing, working-directory selection and
  `SystemExit` at the script/wrapper process boundary. Library helpers and
  orchestrators must not pause the console or terminate the interpreter.
- Follow [`ryan-scripts/WRAPPER_STANDARD.md`](ryan-scripts/WRAPPER_STANDARD.md)
  for maintained library-backed wrappers; the
  [standalone standard](ryan-scripts/README.md#minimal-standard-for-maintained-standalone-scripts)
  applies to maintained self-contained scripts.
- Do not add repository-root `sys.path` manipulation to copied scripts that
  depend on `ryan_library`; require the matching package installation.

## Testing and validation

Use the change-type matrix in [`docs/DEVELOPMENT_GUIDE.md`](docs/DEVELOPMENT_GUIDE.md#validation-by-change-type).

- Do not create tests unless the user requests them or tests are necessary to express the requested behaviour.
- Run focused tests when changing covered behaviour, when adding or modifying tests, or when the user requests them.
- Do not run an unrelated full suite by default.
- Test retained consumer behaviour and integration here. Specialist repositories own focused tests of their
  implementations. Verify forwarding and relevant installed workflows when a dependency or import contract changes.
  Deprecated compatibility APIs normally need forwarding or warning checks.
- Use synthetic fixtures where proprietary project data cannot be shared.
- For documentation-only changes, verify links, commands, paths and behavioural claims against the current repository.
- Windows with Python 3.15 is the latest runtime and installed-package acceptance environment. Use Ubuntu for inexpensive portable checks or a
  specific POSIX compatibility contract when it reduces cost or latency; Linux success does not replace Windows,
  installed-wheel or native application acceptance.
- CI may use task-specific dependency profiles. Preserve the declared user/developer environment in `pyproject.toml`
  and `requirements.txt`. Before narrowing a test profile, compare collected tests, deselections, skips and capability
  probes on Windows; fewer collected tests or new dependency-related skips are not a saving.

### Batch pushes to control CI usage

- Make local commits as useful, but push one coherent, locally checked batch at a review or hosted-validation
  milestone. A series of local commits can share one push. Do not push every edited file, formatting fix or work-note
  update separately.
- Run the applicable inexpensive checks before pushing. Include code, tests and documentation for the checkpoint in
  that batch. Record subsequent CI results in the PR description when no source correction is needed.
- Continue the assigned PR branch. With GitHub APIs, create one tree and commit for the related changes, then update
  the branch once; avoid one Contents API commit per file.
- Before editing shared CI workflows or helpers, inspect current main and open CI-maintenance PRs for an existing
  fix. Use a linked PR stack to share an in-flight fix across simultaneous work fronts, and record that dependency
  in the handoff. Re-read the relevant remote heads immediately before publishing the checked batch.
- For a diagnosed transient CI failure, rerun the failed jobs on the same revision. Do not create empty commits or
  repeatedly rerun already successful jobs. All PR attempts stop each pytest invocation at the first failure.
  Use manual CI for full diagnostics. Keep main pushes and local defaults unrestricted.
- Keep required validation on the final pushed commit. Do not use skip-CI markers or draft status to bypass it.
  Preserve every main push's release validation and existing release concurrency policy.
- Initialise only submodules required for the chosen check. Use source-only checkouts for routine repository work;
  retrieve a specific LFS asset only when its bytes are needed. Never use recursive submodule checkout.

## Build workflow

When modifying consumer-owned Python code in `ryan_library` or package metadata, build from the repository root.

```powershell
python repo-scripts/build_library.py
```

The build increments the date-based package version and rebuilds the wheel in `dist`. Use `--skip-pip` when the build
dependency is already installed. In an environment that cannot save binary artifacts, use `--skip-artifacts` if
supported and state that a maintainer must rebuild the wheel locally. Use `--no-bump` for a verification rebuild of the
current declared version; it must not modify `pyproject.toml`.

After a local build, inspect Git status for version, wheel and index changes. Preserve unrelated working-tree and
index changes; staging and committing the requested work and its build artifacts are permitted.

## Environment notes

- Use the user's normal Python 3.14 installation. This repository does not use a virtual environment by default; do not
  instruct users to create or activate one unless they explicitly request an isolated environment.
- Install through `requirements.txt` for editable consumer development. Use the published or verified local
  consumer wheel and its declared specialist dependencies for installed-package validation. See the
  [environment guide](docs/ENVIRONMENTS.md#installed-package-and-copied-wrappers) for outside-checkout validation.
- Some QGIS, OSGeo4W and GDAL workflows require their application environment; ordinary Python validation is not a
  substitute for an environment-specific smoke check.
- On machines joined to `bge-resources.com` or the `BGER` domain, PowerShell may fail to stream file contents reliably.
  Prefer `cmd.exe /C type <path>` when this occurs.
- Headless validation must use non-interactive options such as `--no-pause` or `--dry-run` where available.

## Pull requests and commits

- Use present-tense imperative commit messages, for example `Add raster validation`.
- Prefix PR titles with a scope, for example `[core] Add data validation`.
- Summarise what changed, why it changed, validation performed and any follow-up work.
- Use `enhancement`, `bug` or `docs` labels as appropriate.
- Update documentation when user-facing behaviour, architecture or validation expectations change.

## Code Review Rules

Use the canonical documents above rather than duplicating their architecture, style or validation rules here. Apply the
nearest local README or workflow document when it defines a more specific contract for changed code.

### Consequential findings

- Prioritise correctness, regressions, unsafe side effects and contract violations. Do not raise formatting, lint,
  naming or other deterministic-tool findings unless they expose a real behavioural risk.
- Treat architecture or lifecycle placement as a review finding only when the change violates the dependency direction
  or compatibility policy in `docs/DEVELOPMENT_GUIDE.md`. Do not request an unsolicited migration merely because code
  could be made more reusable.
- Flag new behaviour added to deprecated compatibility namespaces. The safe path is forwarding to maintained
  APIs and putting new behaviour in the owning implementation.

### Workflow and data safety

- Flag library functions or orchestrators that introduce wrapper-only process behaviour such as pausing, CLI parsing or
  `SystemExit`. Keep those concerns at the human-facing wrapper boundary.
- Flag file-management, raster or GIS changes that can overwrite, delete, rename or broaden the mutation scope without
  an explicit user choice, dry-run boundary or equivalent safeguard appropriate to the workflow.
- Preserve parent-repository and submodule boundaries. The `unsorted` submodule remains outside automated inspection
  and validation.

### Validation evidence

- Judge validation against the change-type matrix in `docs/DEVELOPMENT_GUIDE.md`. Do not demand an unrelated full test
  suite when focused validation is the repository standard.
- Treat missing tests as a review finding only when the changed behaviour needs executable coverage or when existing
  relevant coverage was not run. Documentation-only changes normally need documentation validation rather than Python
  tests.

### MCP discovery maintenance

- When adding or materially changing a supported, reusable script, orchestrator, processor or function, assess whether
  an AI agent would benefit from finding it through the MCP workflow catalogue, a focused MCP tool or a guidance
  resource. Update the relevant MCP listing, metadata, tests and documentation when it is a suitable candidate.
- Do not list basic helpers, narrow project scripts, interactive utilities, experimental code or every public function
  automatically. MCP exposure requires a stable purpose, useful agent-facing inputs, bounded output and clear safety
  semantics.
- Prefer cataloguing an existing maintained CLI wrapper over creating a duplicate package CLI. Prefer guidance to the
  Python API when advanced or open-ended analysis is better composed by the agent than represented as a stable tool.

## Ongoing work and handoffs

- Consult [the active work register](docs/work/README.md) and the relevant GitHub issues before starting substantial
  work. Check due reviews without starting unrelated tasks.
- Follow [work tracking](docs/WORK_TRACKING.md). Issues own outstanding scope and acceptance; PRs own implementation
  and validation history. Keep a local work record only when detailed reproducible evidence or a handoff benefits from
  version control. Do not duplicate status or session logs across all three.
- Update the owning issue or PR with delivery state, validation, blockers and next action before handing back work.
  Keep the register concise and preserve concurrent updates. On completion remove the row and retire redundant
  temporary records after preserving necessary engineering evidence and updating references.

## Documentation routing

- Use [`docs/README.md`](docs/README.md) as the complete index of repository-owned Markdown. When working in a subtree,
  read the nearest `README.md` from the target path first, then use the central index to find related policy, examples,
  format references and historical context.
- Keep script-, processor-, example- and tool-specific documentation beside the files it describes. Add it to the
  central index rather than relocating it solely for discoverability.
- Treat roadmaps, audits and implementation plans as historical or proposed work, not current policy, unless a
  canonical guide explicitly adopts their decisions.
- Human introduction and setup: [`README.md`](README.md)
- Repository architecture and development decisions: [`docs/DEVELOPMENT_GUIDE.md`](docs/DEVELOPMENT_GUIDE.md)
- Documentation index and discovery routes: [`docs/README.md`](docs/README.md)
- Script selection and safety: [`ryan-scripts/README.md`](ryan-scripts/README.md)
- Maintained wrapper rules: [`ryan-scripts/WRAPPER_STANDARD.md`](ryan-scripts/WRAPPER_STANDARD.md)
- Area-specific contracts: the nearest README or workflow document in that subtree

Plans, audits and roadmaps describe proposed or unfinished work. Do not treat them as current architectural policy when
they conflict with the canonical sources above.
