# Project documentation index

This is the central discovery index for repository-owned Markdown. It links both repository-wide documents under
`docs/` and specialised guides that intentionally live beside the scripts, processors, examples or automation they
describe. User-facing setup and introductory navigation remain in the root [`README.md`](../README.md).

For package selection, start with [Ryan Tools and the specialist libraries](../README.md#ryan-tools)
and [related engineering software](../README.md#related-engineering-software).
Use the workflow guides below for current instructions. Dated records preserve the
inputs, decisions and limitations of particular runs. Check the
[active register](work/README.md) before treating a historical action as outstanding.

## Agent and engineering entry points

- [Agent guide](../ryan_library/resources/mcp/start.md) for MCP and command-line discovery.
- [Engineering workflows](../ryan_library/resources/mcp/engineering.md) for worked examples and validation limits.

## How to find the relevant document

Use this order when investigating or changing the repository:

1. Start from the target file or directory and read the nearest `README.md` on the path back toward the repository
   root. A nearby guide contains the most specific workflow contract.
2. Use the topic tables below to find related repository-wide policy, environment requirements, examples and
   maintenance context.
3. Treat canonical policy as authoritative for repository-wide rules. A nearby guide may add stricter or more specific
   requirements for its subtree, but it must not override canonical policy.
4. Treat roadmaps, audits and implementation plans as historical or proposed work unless a canonical guide explicitly
   adopts their decisions.
5. For a Git submodule, use that submodule's own documentation and Git history. This index covers the parent repository
   and does not inventory documentation inside submodules.

Useful discovery commands from the repository root are:

```powershell
git ls-files "*.md"
rg -n -i "search terms" -g "*.md" -g "!unsorted/**" -g "!run-hy8 (PyPI)/**" -g "!ryan-culverts (PyPI)/**"
```

## Canonical policy and starting points

| Document | Use it when | Authority |
| --- | --- | --- |
| [Repository README](../README.md) | Setting up the checkout, choosing a workflow or understanding the repository map | User-facing entry point |
| [Agent instructions](../AGENTS.md) | Making any automated change in this repository | Mandatory contributor instructions |
| [Development guide](DEVELOPMENT_GUIDE.md) | Deciding where code belongs, interpreting lifecycle labels or selecting validation | Canonical architecture and development policy |
| [Work tracking](WORK_TRACKING.md) | Recording concurrent projects, resumable handoffs and review dates | Canonical status and handoff convention |
| [Development and execution environments](ENVIRONMENTS.md) | Selecting Python, VS Code, installed-wheel, QGIS/OSGeo4W or headless execution | Canonical environment guide |
| [Logging guide](LOGGING.md) | Changing Loguru configuration, message formatting, multiprocessing or notebook logging | Canonical logging contract |
| [Engineering calculation standard](ENGINEERING_CALCULATION_STANDARD.md) | Calculations, source adapters, event frequency and reporting | Shared engineering evidence and review contract |
| [Batch dashboard standard](DASHBOARDS.md) | Presenting batch workflow states, optional measures, diagnostics and outcomes | Canonical dashboard contract |
| [Ryan Scripts guide](../ryan-scripts/README.md) | Choosing and safely running scripts, including the minimal standalone script standard | Canonical script-selection and standalone-script guidance |
| [Maintained wrapper standard](../ryan-scripts/WRAPPER_STANDARD.md) | Creating or changing a maintained library-backed wrapper | Canonical maintained-wrapper contract |

## Local workflow and implementation guides

These documents stay near the code they describe so that browsing a target directory exposes its local contract.

| Area | Local document | Relevant work |
| --- | --- | --- |
| Missing TUFLOW runs | [Filename ensemble inference](../ryan-scripts/TUFLOW-python/model_management/MISSING_RUNS.md) | Folder scanning, inferred scenario/event permutations and reporting limits |
| WA regional flow comparisons | [Batch guide](REGIONAL_HYDROLOGY.md) and [generated reference](methods/regional-reference.md) | Method selection, held cases, inputs and probability charts |
| RFFE batch extraction | [RFFE](RFFE.md) | Offline response parsing, authorised requests and output safety |
| Rainfall design-storm screening | [Rainfall-loss screening](RAIN_LOSS_SCREENING.md) | BoM/ARR 2026 reader reuse, temporal-pattern and preburst loss conventions, zero-excess screening and acceptance limits |
| TUFLOW rainfall/loss audit | [Experimental input audit](TUFLOW_RAINFALL_INPUT_AUDIT.md) | Read-only scenario/event input audit for BC-adjusted rainfall, selected material/soil definitions and uncertainty |
| Culvert analysis/design | [Culvert analysis and design workflow](CULVERT_WORKFLOW.md) | Project/scenario models, solver boundary, design search, rating curves, CLI and output contracts |
| TUFLOW culvert engines | [Selectable TUFLOW culvert engines](TUFLOW_CULVERT_ENGINES.md) | TUFLOW Maximums/1d_nwk ingestion, HY-8 vs ryan-culverts dispatch, output and ownership boundaries |
| Hydraulic PO placement | [2D flow lines](TUFLOW_PO_PLACEMENT.md) | Trial configuration, geometry checks, station labels and GIS outputs |
| TUFLOW initialiser | [Initialiser implementation](../ryan_library/orchestrators/tuflow/initialiser/README.md) | Maintained CLI, shared hydrology/project boundaries and #312 engineering framework |
| TUFLOW processors | [Processor development notes](../ryan_library/processors/tuflow/README.md) | Report selection and use. See [ryan-tuflow processor development](https://github.com/Chain-Frost/ryan-tuflow/blob/main/docs/PROCESSORS.md) for implementation. |
| RORB Python scripts | [Calibration](../ryan-scripts/RORB-python/README.md#rorb-command-line-calibration), [storm conversion](../ryan-scripts/RORB-python/README.md#tuflow-rainfall-csv-to-rorb-stm) | RORB_CMD calibration, archive scoring and TUFLOW STEPPED rainfall conversion |
| TUFLOW wrappers | [TUFLOW Python wrappers](../ryan-scripts/TUFLOW-python/README.md) | Maintained entry points, shared CLI behavior and wrapper selection |
| Hydraulic trials | [Profiles and terrain](../ryan-scripts/TUFLOW-python/raster_processing/longitudinal_and_terrain_review.md) | Station plots, sampled road sags, paired terrain differences and volumes |
| TUFLOW run preflight | [Proposed-run input preflight](TUFLOW_INPUT_PREFLIGHT.md) | Check event/scenario-dependent input references, boundary source CSVs and GPKG layers before launching simulations |
| TUFLOW GPU scheduling | [GPU and CodeMeter validation](TUFLOW_GPU_CODEMETER_VALIDATION.md) | Licensed two-GPU procedure, polling benchmark, measured limitations and scheduler evidence |
| TUFLOW GPU hardware handoff | [Licensed two-GPU agent prompt](TUFLOW_GPU_HARDWARE_TEST_PROMPT.md) | Copy-ready prompt for completing PR #193 validation on suitable hardware |
| TUFLOW runner progress handoff | [Local progress-validation prompt](TUFLOW_RUNNER_PROGRESS_HANDOFF.md) | Grouped TCF display, live model-time observations and Windows/SMB acceptance |
| TUFLOW project setup | [Project setup guide](../ryan-scripts/TUFLOW-python/model_management/PROJECT_SETUP.md) | Compact project initialization, canonical empty-file generation and validation evidence |
| Native ASC_to_ASC operations | [Native ASC_to_ASC-style raster operations](ASC_TO_ASC_NATIVE_OPERATIONS.md) | Supported commands, module responsibilities, NoData policies and executable comparison |
| GDAL wrappers | [GDAL Python wrappers](../ryan-scripts/gdal-python/README.md) | Maintained GDAL workflows, recipes, mutation risks and automation catalogue |
| Legacy GDAL | [Legacy GDAL batch files](../ryan-scripts/gdal-bat/README.md) | Mapping retained BAT entry points to maintained Python replacements |
| Examples | [Examples index](../examples/README.md) | Choosing direct library examples instead of wrappers |
| TUFLOW examples | [TUFLOW API examples](../examples/tuflow/README.md) | Filename parsing, processors, batch loading, PO checks and POMM summaries |
| DataFrame examples | [DataFrame examples](../examples/dataframes/README.md) | Table assembly and Excel/Parquet export helpers |
| Rock-protection lookup data | [Outlet rock-protection data](../ryan_library/functions/data/README.md) | Source, interpretation and limits of the bundled multi-pipe lookup tables |
| Migration | [Compatibility map and build instructions](../repo-scripts/migration/API.md) | Package boundaries and generated imports |
| Migration review | [Open PR routing](../repo-scripts/migration/ROUTING.md) | Post-split owners, open acceptance checks and historical PR evidence |
| Maintenance benchmarks | [Benchmark guide](../repo-scripts/benchmarks/README.md) | Running and interpreting file-collection or DataFrame backend benchmarks |
| Accepted temporary PyTuflow wheel | [Vendored PyTuflow wheel and provenance](../repo-scripts/wheels/pytuflow/14b4bc08fe016c1f5af28be49954008a56d23e64/README.md) | Immutable third-party parser wheel, checksum verification, GitHub Actions build provenance and retirement policy |
| Superseded PyTuflow 1.3.1 wheel | [Prior 4ca2dbe provenance](../repo-scripts/wheels/pytuflow/4ca2dbe35c1d7e6a1c7b7150fbea622b1aa0ddb0/README.md) | Retained historical artifact; no longer selected for installation |
| Superseded PyTuflow 1.3.0 wheel | [Prior 887534ea provenance](../repo-scripts/wheels/pytuflow/887534ea8c15b80d185a38a7ead1d42ab42a7167/README.md) | Retained historical artifact; no longer selected for installation |
| 3D similarity transformations | [Similarity transform API](GEOMETRY_SIMILARITY.md) | Supported fit function, parameters and transform conventions |
| Vendored algorithms | [Vendor inventory](../vendor/README.md) | Third-party PyHMA and simil source, licence, import and packaging policy |
| Vendored `simil` | [`simil` upstream README](../vendor/simil/README.md) | Bundled similarity-transform implementation, usage and upstream attribution |
| Vendored `PyHMA` | [`PyHMA` README](../vendor/PyHMA/README.md) | Hydrograph matching usage, requirements and upstream attribution |
| TUFLOW public input-preflight smoke | [TUFLOW input preflight](TUFLOW_INPUT_PREFLIGHT.md) | Windows Python 3.14 accepted local PR17 wheel, incompatible same-version rejection and retained model fixtures |

## Integrations

| Document | Relevant work |
| --- | --- |
| [MCP server setup](MCP_SETUP.md) | Configuring focused MCP helpers and repository-backed workflow discovery in supported AI clients |
| [PyPI publishing](PYPI_PUBLISHING.md) | Configuring Trusted Publishing and releasing verified wheels through GitHub Actions |
| [Automatic PyPI releases](AUTO_PYPI_RELEASES.md) | Publishing only new verified main PR merges after a defined cutover |
| [Specialist CI](../.github/actions/specialist-runtime/README.md) | Shared wheel checks, test reports and branch coverage for the five specialist packages |
| [Automatic release cutover marker](../.github/release-cutover.md) | Recording the first commit after which new merged changes become eligible for releases |
| [MCP workflow-target implementation](mcp-handoff/README.md) | Current execution-target design, wrapper-path reconciliation, validation contract and remaining staged migration |
| [MCP workflow keywords and domain overview](work/2026-11-01-mcp-workflow-discovery-136.md) | Issue #136 contract, implementation and independent review handoff |
| [MCP target safety audit](mcp-handoff/2026-10-21-cf-target-assessment.md) | Per-target safety classification, dependencies and readiness |
| [Windows acceptance evidence](mcp-handoff/2026-10-21-cf-windows-acceptance.md) | Recorded Windows/GDAL/QGIS checks and outstanding licensed-tool acceptance |

## File-format references

| Document | Relevant work |
| --- | --- |
| [Observed binary Surpac STR format](SURPAC_BINARY_STR_FORMAT.md) | STR record layout, validation rules, converter behavior and known limits |
| [Observed binary Surpac DTM format](SURPAC_BINARY_DTM_FORMAT.md) | DTM mesh blocks, triangle topology, validation evidence and known limits |

These references distinguish externally documented facts, repository observations, inferences and remaining limits.
Keep additional empirical format notes discoverable here even when their implementation lives elsewhere.

## Maintenance, migration and historical plans

Start with the [work register](work/README.md) to find ongoing projects and due reviews. GitHub issues and PRs own ongoing scope and delivery; local evidence records are retained only where useful.

These documents describe inventories, completed work, proposed work or unfinished migrations. They are useful context,
but they are not current architectural policy when they conflict with the canonical guides above.

| Document | Scope and status |
| --- | --- |
| [Engineering calculation adoption](work/2026-12-19-engineering-calculations.md) | Shared frequency, Excel, regional methods and phased adoption under #406 |
| [Hydrology and crossing calculation ownership](work/2026-12-21-hydrology-ownership.md) | Historical compatibility inventory and Windows test costs. Ownership recommendations superseded by [#561](https://github.com/Chain-Frost/ryan-tools/pull/561). |
| [Storm sensitivity and engineering review](work/2026-12-20-ensemble-review.md) | Optional RORB and TUFLOW rankings, criterion checks and report reconciliation |
| [Hydraulic review trials](work/2026-12-22-hydraulic-trials.md) | Worked synthetic project, flood timing, grid checks and experiment outcomes |
| [Raster source provenance and duration styles](work/2026-12-07-raster-provenance-qgis.md) | Optional source rasters, duration styles, validation and separate resource/repather handoff |
| [Nested-frequency storms — JSON and catchment batch](work/2026-12-07-nested-storm-batch.md) | Unified wrapper, workbook method and normalized JSON, catchment polygons and provider/QA evidence; #391/#394 |
| [Raster ensemble performance](work/2026-11-18-raster-ensemble-performance.md) | Cache, block-aware reads, source-preserving statistics and provenance, concurrency, profiling and bounded performance acceptance |
| [Raster source output and incomplete TP bins](work/2026-11-05-raster-source-pr207.md) | PR #207 historical validation and incomplete TP-bin controls |
| [Raster processing integration](work/2026-11-29-raster-processing-integration.md) | WP-A integrated #207/#325, #333 row normalization, #343 direct maximum and separate acceptance gates |
| [Spatial IFD rainfall grids](work/2026-11-28-spatial-ifd-grids.md) | Owner-accepted bounded native-grid/catchment delivery; 11,700 comparisons; provider and live-request follow-up #369 non-blocking |
| [Rainfall-loss screening development](work/2026-11-16-rainfall-loss-screening.md) | Merged screening; #317/#319 source and native engine gates; #389/#390 held |
| [TUFLOW rainfall and loss audit development](work/2026-11-18-tuflow-rainfall-audit.md) | #323/#324 read-only BC/rainfall, material/soil loss and spatial grouping implementation; review and native qualification gates |
| [WP06 owned-output publication](work/2026-11-08-wp06-publication.md) | Profile PNG staging, archive and GDAL output safety, validation and stacked PR delivery |
| [WP01 TLF parser metadata reliability](work/2026-11-08-tlf-parser-wp01.md) | Merged #239/#224/#231; optional companion scanning native SMB gate remains |
| [Missing TLF ensemble inference](work/2026-11-07-missing-tlf-ensembles.md) | Folder inference implementation, local validation and delivery |
| [WP08 POMM, PO QA and closure dashboard adoption](work/2026-11-08-po-qa-dashboard-198.md) | #460 completed; #198 representative/native report acceptance remains |
| [RT2-G roadway closure and AATOC](work/2026-12-02-roadway-closure-aatoc.md) | #92/#249 interval, policy, adapter, annualisation and reporting work; acceptance gates |
| [WP04 processor health, canonical selection and lifecycle](work/2026-11-08-wp04-processor-validity.md) | #219/#220/#223 valid/invalid-source outcomes, culvert filters and lifecycle regressions |
| [WP11 fixture contracts and measured PO scalability](work/2026-11-08-wp11-fixture-benchmarks.md) | #228 strict pinned TLF/PO fixture contracts and #229 resource-guarded scaled benchmark; 18 native tests and 32 source/installed scaled cases passed |
| [Dashboard defaults and background file properties](work/2026-11-07-dashboard-file-properties.md) | Shared presentation defaults, nonblocking file-size metadata and preserved legacy banner calls |
| [Offline wrapper revision warnings](work/2026-11-07-wrapper-version-warnings.md) | Shared installed-package comparison, stable script identities and maintained-script rollout |
| [Batch dashboard foundation](work/2026-11-01-batch-dashboard-foundation-180.md) | #180 stacked PR 1: shared batch display/diagnostics, optional workflow metrics, log-summary reference and concrete consumer handoff |
| [Generalised RORB calibration](work/2026-10-21-rorb-calibration.md) | PR #145 calibration acceptance and unconstrained PyRORB dependency follow-up |
| [TUFLOW rainfall to RORB validation](work/2026-11-28-rorb-storm-conversion.md) | Public 60-minute export, timing, per-bin depth, native and release status for #118 |
| [RORB reader audit and MCP scope](work/2026-11-05-rorb-readers-mcp.md) | Canonical source-aware RORB report/CSV readers, preservation, merged consumer; historic archive and installed-wheel acceptance |
| [RORB reader API and format limits](../ryan_library/functions/RORB/README.md) | Strict source-preserving report grammar, explicit statuses, companion associations, source clocks and DataFrame migration |
| [PyRORB canonical reader package](https://github.com/Chain-Frost/pyrorb/tree/main/src/pyrorb/rorb_readers) | Published canonical readers; downstream compatibility imports, no standalone reader wheel |
| [TUFLOW result dashboard adoption](work/2026-11-01-tuflow-result-dashboards-180.md) | #180 stacked PR 2: scope six result wrappers immediately, wait for the implemented foundation, then integrate and validate |
| [TUFLOW proposed-run input preflight](work/2026-10-21-tuflow-input-preflight.md) | PR #143 read-only PyTUFLOW checks, integrated simulation preflight and standalone wrapper; merged as bcc8e5c, with separate follow-up records |
| [TUFLOW batch preflight optimisation](work/2026-10-22-tuflow-batch-preflight-optimisation.md) | Historical merged #156/#143 batch preflight evidence |
| [TUFLOW runner model checks](work/2026-10-23-tuflow-runner-model-checks.md) | PR #159 current decisions, implementation, validation and delivery state |
| [TUFLOW GPU availability alerts and CodeMeter validation](work/2026-11-03-tuflow-gpu-alerts-193.md) | PR #193 implementation, measured evidence, validation and delivery state |
| [Coarse flow PO trial](work/2026-12-22-po-placement.md) | Reader checks, geometry controls and representative model handoff for IMP #99 |
| [TUFLOW initialiser — current record](work/tuflow-initialiser/README.md) | Accepted migration/native evidence, #312 development, #247 archive/private closeout and #314 conditional retention review |
| [TUFLOW initialiser — aoi-entry-catchments.md](work/tuflow-initialiser/aoi-entry-catchments.md) | Historical catchment/subcatchment design and exact entry identities; current acceptance #243 |
| [TUFLOW initialiser — engineering QA](work/tuflow-initialiser/engineering-qa.md) | Persisted D8 entry/reach and missing-flow interface QA (#243, #245) |
| [TUFLOW initialiser — architecture.md](work/tuflow-initialiser/architecture.md) | Historical initial scope and shared function boundaries; current development #312 |
| [TUFLOW initialiser — base-workflow-validation.md](work/tuflow-initialiser/base-workflow-validation.md) | Historical original-fixture validation receipts; authenticated source access and preservation plan in the living record |
| [TUFLOW initialiser — future-work.md](work/tuflow-initialiser/future-work.md) | Deferred ideas and original exclusions; selected development under #312 and terrain integration #242 |
| [TUFLOW initialiser — issue-7-quality-validation.md](work/tuflow-initialiser/issue-7-quality-validation.md) | Historical standalone source quality baseline; preserved validation provenance |
| [TUFLOW initialiser — migration.md](work/tuflow-initialiser/migration.md) | Historical standalone package origins; maintained implementation now belongs to ryan-tools |
| [TUFLOW initialiser — validation.md](work/tuflow-initialiser/validation.md) | Historical integrity checks; retained representative acceptance #243–#245/#266 |
| [TUFLOW initialiser — horizontal CRS and terrain qualification](work/tuflow-initialiser/terrain-horizontal-crs-qualification.md) | Synthetic terrain evidence and representative acceptance limits (#244, #266) |
| [TUFLOW initialiser — windows-verification-handoff.md](work/tuflow-initialiser/windows-verification-handoff.md) | Historical standalone Windows/GRASS/TUFLOW receipts; current engineering work under #312 |
| [Report and configuration consolidation](work/2026-12-22-report-consolidation.md) | Shared settings, descriptive APIs, workflow discovery and reuse decisions |
| [TUFLOW runner CLI and agent results](work/2026-12-20-tuflow-runner-cli.md) | Thin project wrapper, installed CLI, JSON reporting and safe batch discovery |
| [TUFLOW runner grouping and model progress](work/2026-11-04-tuflow-runner-progress.md) | New runner PR, PyTUFLOW filename prediction, bounded live-log observations and local acceptance |
| [PyTuflow #63 and runner #235 local acceptance](work/2026-11-06-pytuflow-63-ryan-235-local-validation.md) | Current-model 390-run timing, native correctness, mapped/UNC safety, wrapper refresh and remaining hardware/policy gates |
| [Live dashboard logging regression](work/2026-11-03-live-dashboard-logging.md) | Default stdout routing for older copied runners, regression evidence and PR delivery |
| [Logical TUFLOW check GeoPackage comparison #309](work/2026-11-29-logical-tuflow-check-geopackage-309.md) | Report-only logical equivalence checks, strict run-prefix mapping and deletion/recovery boundary |
| [Installed scripts and MCP requirements](work/2026-10-17-installed-scripts-mcp-pip-distribution.md) | PR #130/#137: corrected wrapper copying, provisional packaging and outstanding engineering acceptance |
| [Original script distribution requirements](audits/2026-10-17-installed-scripts-original-requirements.md) | Preserved original A–F requirements |
| [QGIS batch drive replacement](work/2026-11-17-qgis-batch-repath.md) | Batch QGS/QGZ layer source repair and qualification evidence |
| [Installed script inventory](audits/2026-10-19-installed-scripts-inventory.md) | All 180 source paths; 85 selected and 95 excluded; lifecycle sign-off outstanding |
| [Script remediation backlog](audits/2026-10-22-script-remediation-backlog.md) | 47 AB items: open/deferred work plus accepted-closed HY-8 evidence (AB-023); triaged safety, engineering and lifecycle tasks |
| [CI resource efficiency and Windows acceptance](work/2026-11-08-ci-resource-efficiency.md) | Merged #272 implementation, post-merge validation and coordinated adoption by active stacks |
| [Fast PR checks and hosted timing](work/2026-10-17-fast-pr-checks-129.md) | Historical PR #129 independent workflow implementation and timing evidence |
| [WP15 culvert/HY-8 engineering evidence](work/2026-11-08-wp15-culvert-engineering-evidence.md) | #101–#103 current physical source/API matrix, upstream evidence, native package and blockage-data gates, Windows validation handoff |
| [TUFLOW culvert engine validation](work/2026-10-08-tuflow-culvert-engines-99.md) | PR #100 retained-wheel repair, numerical evidence and outstanding source-data acceptance |
| [PyPI release automation](work/2026-10-15-release-automation.md) | Merge-only release policy, release opt-outs, validation and historical publication evidence |
| [CI validation efficiency](work/2026-10-15-ci-validation.md) | Actionlint enforcement, focused dependencies and publication-wheel smoke validation |
| [Floodway sweep CI coverage](work/2026-10-16-floodway-ci-exclusions.md) | Restored sweep coverage, supported discharge bounds and unresolved hydraulic cases |
| [Floodway work record](work/2026-09-13-floodway-design-87.md) | Floodway implementation and validation |
| [Floodway research](audits/2026-09-13-floodway-design-research.md) | Source baseline |
| [Floodway calculation specification](audits/2026-09-14-floodway-calculation-specification.md) | Calculation contracts |
| [Floodway validation vectors](audits/2026-09-14-floodway-validation-vectors.md) | Source regression targets |
| [WP05 processor storage / ccA WAL delivery](work/2026-11-08-wp05-processor-storage.md) | Historical accepted source-preserving WAL snapshot evidence; HDF backend retired |
| [HDF5 retirement and Parquet-only processor storage](work/2026-11-08-hdf5-retirement.md) | Breaking change: unpublished HDF5 backend retired, PyPI 26.11.8.3 migration notice retained through 31 March 2027; native ryan-tools readers retained |
| [Repository Python lint and typing cleanup](work/2026-11-08-python-static-cleanup.md) | Full Windows/static audit correction and shared typing standard |
| [Shared dependency type stubs](../typings/README.md) | Strict typing support shared by all maintained code, including the initialiser |
| [Work register](work/README.md) | Open work fronts, review dates, next actions and links to authoritative status records |
| [Culvert uncertainty/sensitivity workflow](work/2026-10-06-culvert-uncertainty-91.md) | Issue #91 implementation; final package verification and authorized squash merge |
| [WP02 compatibility/lifecycle review](work/2026-11-08-wp02-compatibility-lifecycle.md) | Closed #98: historic source-checkout, installed-wheel and optional import evidence; maintained HY-8 and missing-run boundaries |
| [WP12 HU/HD capability and result-format review](work/2026-11-08-wp12-hu-hd-coverage.md) | #237 existing PO/POMM/PyTuflow consumer matrix, independent EG02 HU/HD values, precision/memory limits and #236 reporting-location next stage |
| [Compatibility policy and inventory](COMPATIBILITY_POLICY.md) | Compatibility namespaces, migration state and deprecation checklist |
| [Repository improvement roadmap](REPOSITORY_IMPROVEMENT_ROADMAP.md) | Deferred repository-wide opportunity inventory; no active improvement front is selected |
| [Unsorted upgrade roadmap](UNSORTED_UPGRADE_ROADMAP.md) | Incomplete migration inventory; currently deferred and not actively progressed |

## Historical integration provenance

[Integration #365](https://github.com/Chain-Frost/ryan-tools/pull/365) has nine source-PR provenance records in the
[immutable integration archive](https://github.com/Chain-Frost/ryan-tools/tree/843c88856a5eaec97630316fa83fb76eb11dba61/docs/audits/integration-365).
Their archived blobs matched the pre-cleanup main copies. The archive is not a current task list.

## Contribution and review documents

| Document | Relevant work |
| --- | --- |
| [Agent Code Review Rules](../AGENTS.md#code-review-rules) | Repository-wide Codex review guidance and mandatory automated-agent behaviour |
| [Pull-request template](../.github/pull_request_template.md) | Recording summary, validation and review checklist details for a pull request |

## Where new Markdown belongs

- Put repository-wide architecture, environments, logging, setup or cross-cutting maintenance guidance under `docs/`.
- Put script-, processor-, example- or tool-specific guidance beside the files they describe. Do not move a useful local
  README into `docs/` merely to centralise it.
- Put dated audits and implementation plans under `docs/audits/`. Clearly label their date and whether the work is
  proposed, active, complete or superseded.
- Use `docs/work/` only for useful local handoffs or evidence, following [work tracking](WORK_TRACKING.md). Link retained
  records in this index; scope and status belong in the owning issue or PR.
- Keep the root README concise and user-facing. Keep mandatory automation rules in `AGENTS.md`.
- Add every new repository-owned Markdown document to the appropriate table in this index and link it from the nearest
  parent README when that improves local navigation.
- Prefer one authoritative explanation with links from other documents. Avoid copying detailed inventories into
  multiple READMEs because they drift independently.

Run `python repo-scripts/check_documentation.py` after changing the documentation structure. Its default run checks the
main README links and paths and verifies that every tracked Markdown document is linked from this index.

- [Report export safety](../ryan_library/functions/excel_export.md): shared Excel/Parquet/CSV output policy.
- [Shared result export safety work](work/2026-11-04-result-export-safety-194.md): issue #194 implementation and validation.
- [Office utility guide](../ryan-scripts/misc-python/README.md): safe workbook-copy behavior.
- [Office protection safety work](work/2026-11-04-office-protection-safety-199.md): issue #199 implementation and validation.

- [PyTuflow 1.3.1 optional mesh wheel](../repo-scripts/wheels/pytuflow/14b4bc08fe016c1f5af28be49954008a56d23e64/README.md)
- [PyTuflow 1.3.1 vendored artifact](../repo-scripts/wheels/pytuflow/0121101650fd8e931af8d09cadb23bd43f6fefbd/README.md)

- [Python 3.11–3.14 compatibility migration](work/2026-11-24-python311-compatibility.md) — current cross-repository delivery and validation.

- [DXF overlapping TIN cleanup](work/2026-11-30-dxf-overlap-cleanup.md) — standalone terrain-repair workflow, safety and native acceptance.

## Build the documentation site

The [engineering documentation workflow](../.github/workflows/documentation.yml) checks the five
specialist checkouts and records their commits in the log. It verifies the synthetic
catchment and TUFLOW examples, then uploads `engineering-pages`. Download and extract
that artifact to open `index.html` locally. It is also suitable for GitHub Pages.
Only the four generated HTML files and the empty `.nojekyll` file belong in the site.
The build uses read-only repository permissions and does not change site settings.

From a configured Ryan Tools checkout with the specialist packages installed, run
the following in PowerShell. Use a new output directory on each build.

```powershell
python -m pip install Markdown
python -m repo-scripts.build_documentation build/engineering --revision (git rev-parse HEAD)
python repo-scripts/check_documentation.py --specialist ../ryan-hydrology
```

The reference covers selected public APIs used for discovery and data exchange.
Signatures and docstrings come from the imported packages. Command help comes from
the actual parsers. Extend the reviewed lists in the [builder](../repo-scripts/build_documentation.py)
when adding an entry point. The build renders the same packaged guides used by MCP.
Version-specific FFA, PMP, native HY-8 and routing acceptance stays with the producer
repositories. See the [example commands](../examples/README.md#engineering-examples).
