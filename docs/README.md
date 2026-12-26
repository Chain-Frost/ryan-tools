# Project documentation index

This is the central discovery index for repository-owned Markdown. It links both repository-wide documents under
`docs/` and specialised guides that intentionally live beside the scripts, processors, examples or automation they
describe. User-facing setup and introductory navigation remain in the root [`README.md`](../README.md).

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
| TUFLOW processors | [Processor development notes](../ryan_library/processors/tuflow/README.md) | Processor lifecycle, collections, combinations, filtering, caching and extension |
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

Start with the [work register](work/README.md) to find ongoing projects and due reviews. Each work front has one
authoritative status record; the roadmap summarizes priorities rather than duplicating session histories.

These documents describe inventories, completed work, proposed work or unfinished migrations. They are useful context,
but they are not current architectural policy when they conflict with the canonical guides above.

| Document | Scope and status |
| --- | --- |
| [Integration #365: PR #355 provenance](audits/integration-365/pr-355.md) | Qualified spatial loss audit contribution; retained acceptance and source commit lineage |
| [Integration #365: PR #326 provenance](audits/integration-365/pr-326.md) | Qualified rainfall input audit contribution; retained acceptance and source commit lineage |
| [Integration #365: PR #310 provenance](audits/integration-365/pr-310.md) | Qualified archive staging and dashboard contribution; retained acceptance and source commit lineage |
| [Integration #365: PR #311 provenance](audits/integration-365/pr-311.md) | Qualified runner advisory contribution; retained acceptance and source commit lineage |
| [Integration #365: PR #332 provenance](audits/integration-365/pr-332.md) | Qualified ARR climate-loss contribution; retained acceptance and source commit lineage |
| [Integration #365: PR #352 provenance](audits/integration-365/pr-352.md) | Qualified RORB direct STM producer contribution; retained acceptance and source commit lineage |
| [Integration #365: PR #353 provenance](audits/integration-365/pr-353.md) | Qualified rainfall exporter contribution; retained acceptance and source commit lineage |
| [Integration #365: PR #364 provenance](audits/integration-365/pr-364.md) | Qualified canonical PyRORB producer, calibration and core integration; retained acceptance and source commit lineage |
| [Integration #365: PR #360 provenance](audits/integration-365/pr-360.md) | Qualified core integration of archive, runner and climate-loss changes; retained acceptance and source commit lineage |
| [Engineering calculation adoption](work/2026-12-19-engineering-calculations.md) | Shared frequency, Excel, regional methods and phased adoption under #406 |
| [Hydrology calculation ownership](work/2026-12-21-hydrology-ownership.md) | #449 and #406 compatibility inventory, Windows test cost and ownership decision |
| [Storm sensitivity and engineering review](work/2026-12-20-ensemble-review.md) | Optional RORB and TUFLOW rankings, criterion checks and report reconciliation |
| [Hydraulic review trials](work/2026-12-22-hydraulic-trials.md) | Worked synthetic project, flood timing, grid checks and experiment outcomes |
| [Core utilities, archive and dashboard reliability](work/2026-11-29-core-dashboard-reliability.md) | #308, #310 and #341 implementation, validation and integration handoff |
| [Raster source provenance and duration styles](work/2026-12-07-raster-provenance-qgis.md) | Optional source rasters, duration styles, validation and separate resource/repather handoff |
| [Batch nested-frequency storms](work/2026-12-07-nested-storm-batch.md) | Unified wrapper's catchment-polygon mode, offline WA Datapack and point ARR cache, batch exports and QA; engineering gates tracked by #391/#394 |
| [Nested frequency storms](work/2026-11-28-nested-frequency-storms.md) | Unified wrapper's normalized JSON mode, depth-curve API, ARF/preburst/climate-loss design and experimental TUFLOW CSV workflow |
| [Raster ensemble performance](work/2026-11-18-raster-ensemble-performance.md) | Cache, block-aware reads, source-preserving statistics and provenance, concurrency, profiling and bounded performance acceptance |
| [Raster source output and incomplete TP bins](work/2026-11-05-raster-source-pr207.md) | PR #207 historical validation and incomplete TP-bin controls |
| [Raster processing integration](work/2026-11-29-raster-processing-integration.md) | WP-A integrated #207/#325, #333 row normalization, #343 direct maximum and separate acceptance gates |
| [Spatial IFD rainfall grids](work/2026-11-28-spatial-ifd-grids.md) | Owner-accepted bounded native-grid/catchment delivery; 11,700 comparisons; provider and live-request follow-up #369 non-blocking |
| [Rainfall-loss screening development](work/2026-11-16-rainfall-loss-screening.md) | Draft #317/#318 wrapper, BoM/ARR 2026 adapters, outstanding genuine-data and engine-acceptance gates |
| [TUFLOW rainfall and loss audit development](work/2026-11-18-tuflow-rainfall-audit.md) | #323/#324 read-only BC/rainfall, material/soil loss and spatial grouping implementation; review and native qualification gates |
| [WP13 QGIS project structural comparison](work/2026-11-08-wp13-qgis-project-comparison.md) | Selected read-only #169 structural layer comparison, focused tests, review and Windows acceptance gates for draft #283 |
| [WP06 owned-output publication](work/2026-11-08-wp06-publication.md) | Profile PNG staging, archive and GDAL output safety, validation and stacked PR delivery |
| [Multi-folder archive publication](work/2026-12-02-multifolder-archive-359.md) | #359 staged ZIP publication, identity-bound rollback and split-set native acceptance |
| [WP01 TLF parser metadata reliability](work/2026-11-08-tlf-parser-wp01.md) | Staged #239/#224/#231 implementation, linked PRs and acceptance record |
| [WP07 file discovery and input outcomes](work/2026-11-08-wp07-file-discovery.md) | #203 finder cycle protection and #195 truthful input outcomes accepted with Windows 10/SMB limits; integrated into draft #251 via #257/#268 |
| [Missing TLF ensemble inference](work/2026-11-07-missing-tlf-ensembles.md) | Folder inference implementation, local validation and delivery |
| [Master log append outcomes and safe workbook publication](work/2026-11-08-master-log-append-196.md) | WP08 #196: supported-filesystem append, safe SMB refusal, whole-workflow failure reporting and native acceptance |
| [WP08 POMM, PO QA and closure dashboard adoption](work/2026-11-08-po-qa-dashboard-198.md) | #198 implementation in stacked #265; QA per-file outcomes, POMM and closure workflow lifecycle, validation and unresolved native/partial-input gates |
| [WP09 PO closure population and scenario identity](work/2026-11-08-wp09-closure-populations.md) | #215 valid zero-duration TP retention, scenario-specific grouping, invalid-population contracts and review and independent Windows 10 source/wheel/wrapper acceptance (56/56 tests; 6/6 hosted CI) |
| [RT2-G roadway closure and AATOC](work/2026-12-02-roadway-closure-aatoc.md) | #92/#249 interval, policy, adapter, annualisation and reporting work; acceptance gates |
| [WP04 processor health, canonical selection and lifecycle](work/2026-11-08-wp04-processor-validity.md) | #219/#220/#223 valid/invalid-source outcomes, culvert filters and lifecycle regressions |
| [WP10 PO scenario plotting fidelity](work/2026-11-08-wp10-po-scenario-plotting.md) | #225 scenario identity / Q-H plotting, source-provenance Parquet cache, safe NTFS PNG/cache writes; 17 native passes and genuine source/wheel parity |
| [WP11 fixture contracts and measured PO scalability](work/2026-11-08-wp11-fixture-benchmarks.md) | #228 strict pinned TLF/PO fixture contracts and #229 resource-guarded scaled benchmark; 18 native tests and 32 source/installed scaled cases passed |
| [Dashboard defaults and background file properties](work/2026-11-07-dashboard-file-properties.md) | Shared presentation defaults, nonblocking file-size metadata and preserved legacy banner calls |
| [Offline wrapper revision warnings](work/2026-11-07-wrapper-version-warnings.md) | Shared installed-package comparison, stable script identities and maintained-script rollout |
| [Batch dashboard foundation](work/2026-11-01-batch-dashboard-foundation-180.md) | #180 stacked PR 1: shared batch display/diagnostics, optional workflow metrics, log-summary reference and concrete consumer handoff |
| [Generalised RORB calibration](work/2026-10-21-rorb-calibration.md) | PR #145 calibration acceptance and unconstrained PyRORB dependency follow-up |
| [TUFLOW rainfall to RORB validation](work/2026-11-28-rorb-storm-conversion.md) | Public 60-minute export, timing, per-bin depth, native and release status for #118 |
| [RORB reader audit and MCP scope](work/2026-11-05-rorb-readers-mcp.md) | Canonical source-aware RORB report/CSV readers, preservation, linked consumer and pending original 420-pair acceptance |
| [RORB reader API and format limits](../ryan_library/functions/RORB/README.md) | Strict source-preserving report grammar, explicit statuses, companion associations, source clocks and DataFrame migration |
| [PyRORB canonical reader package](https://github.com/Chain-Frost/pyrorb/tree/main/src/pyrorb/rorb_readers) | Published canonical readers; downstream compatibility imports, no standalone reader wheel |
| [TUFLOW result dashboard adoption](work/2026-11-01-tuflow-result-dashboards-180.md) | #180 stacked PR 2: scope six result wrappers immediately, wait for the implemented foundation, then integrate and validate |
| [TUFLOW proposed-run input preflight](work/2026-10-21-tuflow-input-preflight.md) | PR #143 read-only PyTUFLOW checks, integrated simulation preflight and standalone wrapper; merged as bcc8e5c, with separate follow-up records |
| [TUFLOW batch preflight optimisation](work/2026-10-22-tuflow-batch-preflight-optimisation.md) | Stacked draft against PR #143: consume PyTUFLOW batch API, share GIS/filesystem inspection, preserve parity and benchmark 500-run workloads |
| [TUFLOW preflight grouping and scalability (#320)](work/2026-11-17-tuflow-preflight-scalability-320.md) | Current BC console grouping, complete report CSV, stage counters and outstanding native/SMB performance qualification |
| [TUFLOW runner model checks](work/2026-10-23-tuflow-runner-model-checks.md) | PR #159 current decisions, implementation, validation and delivery state |
| [TUFLOW GPU availability alerts and CodeMeter validation](work/2026-11-03-tuflow-gpu-alerts-193.md) | PR #193 implementation, measured evidence, validation and delivery state |
| [TGC terrain crop workflow](work/2026-11-04-tgc-terrain-crop.md) | Merged #204 baseline; #242/#244 integration, native-grid evidence and acceptance limits under #312 |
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
| [TUFLOW scope index](work/2026-10-31-tuflow-integration-scopes/00_scope_index.md) | Agreed shared decisions, ownership, dependencies and delegation order for #159 and follow-ups |
| [TUFLOW scope 01: PyTUFLOW integration](work/2026-10-31-tuflow-integration-scopes/01_pytuflow_integration.md) | Sole PR17 API, capability guard, existing installer, local raster removal and obsolete-path retirement |
| [TUFLOW scope 02: shared command plans](work/2026-10-31-tuflow-integration-scopes/02_shared_command_plan.md) | BAT/text syntax, multiple TCFs, strict Python-TCF consistency, per-run directories and provenance |
| [TUFLOW scope 03: runner and exports](work/2026-10-31-tuflow-integration-scopes/03_runner_wrappers_export.md) | Thin wrappers, child ownership, advisory checks, startup GPU warning and editable command export |
| [TUFLOW scope 04: CSV continuation](work/2026-10-31-tuflow-integration-scopes/04_csv_resume.md) | Integrated one-CSV Resume/Run all component without recovery scans |
| [TUFLOW scope 05: upstream raster headers](work/2026-10-31-tuflow-integration-scopes/05_pytuflow_raster_headers.md) | Prepared independent PyTUFLOW issue/implementation handoff; public opt-in metadata validation |
| [TUFLOW scope 06: acceptance](work/2026-10-31-tuflow-integration-scopes/06_integration_acceptance.md) | Cross-package contracts, installed-wrapper validation and separate parent/child acceptance |
| [Logical TUFLOW check GeoPackage comparison #309](work/2026-11-29-logical-tuflow-check-geopackage-309.md) | Report-only logical equivalence checks, strict run-prefix mapping and deletion/recovery boundary |
| [Vendor simil and PyHMA integration](work/2026-10-19-vendor-integration.md) | PR #139 packaging, licence notices, independent imports, similarity API and validation |
| [Installed scripts and distribution rename](work/2026-10-18-installed-scripts.md) | PR #120 wheel scripts, automatic MCP resolution, removed import shim and PyPI name migration |
| [Installed scripts and MCP requirements](work/2026-10-17-installed-scripts-mcp-pip-distribution.md) | PR #130/#137: corrected wrapper copying, provisional packaging and outstanding engineering acceptance |
| [Original script distribution requirements](audits/2026-10-17-installed-scripts-original-requirements.md) | Preserved original A–F requirements |
| [Installed script inventory](audits/2026-10-19-installed-scripts-inventory.md) | All 178 source paths; 85 selected and 93 excluded; lifecycle sign-off outstanding |
| [Script remediation backlog](audits/2026-10-22-script-remediation-backlog.md) | 47 AB items: open/deferred work plus accepted-closed HY-8 evidence (AB-023); triaged safety, engineering and lifecycle tasks |
| [CI resource efficiency and Windows acceptance](work/2026-11-08-ci-resource-efficiency.md) | Merged #272 implementation, post-merge validation and coordinated adoption by active stacks |
| [CI dependency and PyTuflow wheel implementation](work/2026-11-08-ci-dependency-groups.md) | Completed #274/#272 wheel delivery and accepted Windows coverage; deferred, bounded dependency follow-up |
| [Fast PR checks and hosted timing](work/2026-10-17-fast-pr-checks-129.md) | Historical PR #129 independent workflow implementation and timing evidence |
| [Mapped-drive-safe filesystem paths and raster progress](work/2026-10-16-absolute-path-policy.md) | PR #128 path policy, multiline raster progress, retained-wheel rebuild blocker and validation handoff |
| [GitHub CI implementation handoff](work/2026-10-07-github-ci.md) | Implemented hosted checks, external-software boundaries and validation record |
| [WP15 culvert/HY-8 engineering evidence](work/2026-11-08-wp15-culvert-engineering-evidence.md) | #101–#103 current physical source/API matrix, upstream evidence, native package and blockage-data gates, Windows validation handoff |
| [TUFLOW culvert engine validation](work/2026-10-08-tuflow-culvert-engines-99.md) | PR #100 retained-wheel repair, numerical evidence and outstanding source-data acceptance |
| [Crossing assessment ownership and import boundaries](work/2026-12-21-crossing-assessment-ownership.md) | #449 crossing API inventory, dependency isolation and evidence required for an ownership decision |
| [PyPI release automation](work/2026-10-15-release-automation.md) | Merge-only release policy, release opt-outs, validation and historical publication evidence |
| [CI validation efficiency](work/2026-10-15-ci-validation.md) | Actionlint enforcement, focused dependencies and publication-wheel smoke validation |
| [Floodway sweep CI coverage](work/2026-10-16-floodway-ci-exclusions.md) | Restored sweep coverage, supported discharge bounds and unresolved hydraulic cases |
| [Safe GeoTIFF recompression](work/2026-10-15-safe-geotiff-recompression.md) | Ready-for-review lossless audit, compression, verification and replacement workflow |
| [TUFLOW shared filesystem verification](work/2026-10-15-tuflow-shared-verification-110.md) | Follow-up to PR #109: shared file snapshots, hashing, raster conversion comparison and CRS safeguards |
| [Floodway work record](work/2026-09-13-floodway-design-87.md) | Floodway implementation and validation |
| [Floodway research](audits/2026-09-13-floodway-design-research.md) | Source baseline |
| [Floodway calculation specification](audits/2026-09-14-floodway-calculation-specification.md) | Calculation contracts |
| [Floodway validation vectors](audits/2026-09-14-floodway-validation-vectors.md) | Source regression targets |
| [WP05 processor storage / ccA WAL delivery](work/2026-11-08-wp05-processor-storage.md) | #222/#226 staged implementation; source-preserving WAL snapshot correction is under hosted/native review |
| [Parquet-directory processor collection snapshots](work/2026-11-08-parquet-processor-bundles.md) | Ordinary ZSTD Parquet tables plus a versioned JSON manifest, preserving native processor identities, filters, source provenance, health and selective reads |
| [HDF5 retirement and Parquet-only processor storage](work/2026-11-08-hdf5-retirement.md) | Breaking change: unpublished HDF5 backend retired, PyPI 26.11.8.3 migration notice retained through 31 March 2027; native ryan-tools readers retained |
| [Repository Python lint and typing cleanup](work/2026-11-08-python-static-cleanup.md) | Full Windows/static audit correction and shared typing standard |
| [Shared dependency type stubs](../typings/README.md) | Strict typing support shared by all maintained code, including the initialiser |
| [Work register](work/README.md) | Open work fronts, review dates, next actions and links to authoritative status records |
| [Culvert uncertainty/sensitivity workflow](work/2026-10-06-culvert-uncertainty-91.md) | Issue #91 implementation; final package verification and authorized squash merge |
| [Culvert provenance and audit reporting](work/2026-12-18-culvert-provenance.md) | Resolver, source propagation, workbook and reproducibility follow-up |
| [Culvert workflow implementation](work/2026-09-13-culvert-workflow-80.md) | Active issue #80 implementation and validation/delivery status |
| [Transactional package build and verification](work/2026-09-13-transactional-packaging.md) | Completed no-bump, verified and failure-safe wheel workflow implementation |
| [TUFLOW statistic-then-maximum workflow](work/2026-09-09-tuflow-stat-then-maximum.md) | Completed generic mean/median raster workflow, provenance validation and delivery state |
| [WP02 compatibility/lifecycle review](work/2026-11-08-wp02-compatibility-lifecycle.md) | Issue #98 current source-checkout, installed-wheel and optional import evidence; maintained HY-8 and missing-run boundaries |
| [WP12 HU/HD capability and result-format review](work/2026-11-08-wp12-hu-hd-coverage.md) | #237 existing PO/POMM/PyTuflow consumer matrix, independent EG02 HU/HD values, precision/memory limits and #236 reporting-location next stage |
| [WP03 POMM/TP report correctness](work/2026-11-08-wp03-pomm-report-correctness.md) | #227/#218/#216/#217 and #238 POMM coverage integrated into draft #251 at `9f38d971`; tested code/accepted unverified RLL metadata limitation; no main merge |
| [Compatibility policy and inventory](COMPATIBILITY_POLICY.md) | Compatibility namespaces, migration state and deprecation checklist |
| [Repository improvement roadmap](REPOSITORY_IMPROVEMENT_ROADMAP.md) | Deferred repository-wide opportunity inventory; no active improvement front is selected |
| [Unsorted upgrade roadmap](UNSORTED_UPGRADE_ROADMAP.md) | Incomplete migration inventory; currently deferred and not actively progressed |
| [README improvement implementation plan](../implementation_plan.md) | Implemented 8 August 2026 README audit and its recorded reasoning |
| [Logging pipeline implementation plan](audits/2026-08-08-logging-pipeline-implementation-plan.md) | Dated logging implementation outcome and supporting audit |
| [`ryan_library` lifecycle audit and implementation plan](audits/2026-08-08-ryan-library-lifecycle-plan.md) | Dated lifecycle inventory and proposed migration work |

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
- Put new living project status records under `docs/work/`, following [work tracking](WORK_TRACKING.md). Register each
  work front and add a direct link to its record in this index; reuse an existing suitable local record where possible.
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

- [PyTuflow PR #17 1.3.1 dependency refresh](work/2026-11-15-pytuflow-pr17-131.md)
- [PyTuflow 1.3.1 optional mesh wheel](../repo-scripts/wheels/pytuflow/14b4bc08fe016c1f5af28be49954008a56d23e64/README.md)
- [PyTuflow 1.3.1 vendored artifact](../repo-scripts/wheels/pytuflow/0121101650fd8e931af8d09cadb23bd43f6fefbd/README.md)

- [Python 3.11–3.14 compatibility migration](work/2026-11-24-python311-compatibility.md) — current cross-repository delivery and validation.

- [DXF overlapping TIN cleanup](work/2026-11-30-dxf-overlap-cleanup.md) — standalone terrain-repair workflow, safety and native acceptance.
