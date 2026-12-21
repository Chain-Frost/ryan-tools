# Hydrology calculation ownership review

| Field | Value |
| --- | --- |
| Status | In review |
| Owner | Repository maintainer for the ownership decision |
| Created | 2026-12-21 |
| Updated | 2026-12-21 |
| Next review | 2027-01-04 |
| Baseline | [Ryan Tools main `4f01eaa`](https://github.com/Chain-Frost/ryan-tools/tree/4f01eaa79571cdfe940f2fb369edbb52b1681822) |
| Tracking | [#449 architecture review](https://github.com/Chain-Frost/ryan-tools/issues/449) and [#406 engineering evidence](https://github.com/Chain-Frost/ryan-tools/issues/406) |

## Decision for review

Keep the hydrology calculations in Ryan Tools. Regional arithmetic has a credible small dependency boundary, but the
current CI evidence gives little reason to add a release for it. The regional implementation also gained a single
maintained owner recently. Reopen the package decision if a named independent Python consumer needs a smaller
distribution or repeated Windows measurements show a net saving after downstream checks and release jobs.

Keep the full `ryan-tools` install, `ryan-scripts` catalogue, copied wrappers, MCP discovery, orchestrators, shared
exports and embedded TUFLOW initialiser together. Dataset publication belongs to Hydrology Datapack. The regional
methods, nested storms and rainfall loss screening retain their existing engineering scope and comparison or screening
status. This review requests a maintainer decision on ownership. Implementation, repository provisioning and package
publication require separate approval.

## Current dependency and compatibility inventory

Module names in the first two columns are relative to `ryan_library.functions.hydrology` unless qualified.
The listed symbols are observed compatibility surfaces, with representative consumers and tests. Package-level
`__init__` imports alone miss direct submodule calls, command entry points and lazy provider imports.

| Boundary and current API | Callers and dependencies | Evidence and test ownership |
| --- | --- | --- |
| Frequency — `event_frequency.Basis`, `aep_from_ari`, `ari_from_aep`, `aep_1_in_x_from_ari`, `aep_from_one_in_x`, `one_in_x_from_aep`, `aep_from_ey`, `ey_from_aep` | Standard library. Used by `regional_flow.methods`, `regional_batch`, `regional_workbook`, the reference generator, `nested_storm_sources` and `rffe`. `aep_ari_conversions.py` is a standalone utility with its own invocation contract. The public percentage convention uses explicit `partial` or `annual` ARI basis. | `test_event_frequency.py`, regional/reference tests, RFFE parser/review tests and `test_repository_only_hydrology.py`. Move exhaustive arithmetic tests only with any future canonical implementation. Preserve separate standalone, model-specific and reporting checks here. |
| WA regional methods — `regional_flow.methods.Catchment`, `MethodRun`, `calculate`, `frequency_factor`, coefficient and event tables. `regional_methods` exposes `Inputs`, `Region`, `Rain`, `Outcome`, `map_regions`, `suggest_methods`, `available_methods`, `method_catalogue`, `method_info` and `compare_methods`. `arr1987` supplies `screen`, `index_flood` and `rational`. | The [documented batch API](../REGIONAL_HYDROLOGY.md#batch-example) uses `regional_batch.compare_catchments` and `pilbara_sites`. `regional_flow_workflow` supplies reviewed input parsing, run tables and manifests. `regional_hydrology_workflow` coordinates project configuration, checks and reporting. `regional_workbook` and `regional_manual` use the method catalogue and source tables. The dependency closure includes Flavell and regional screening modules, `method_reference`, `regional_comparison`, historical rainfall records and `regional_schema.CATCHMENT_FIELDS`. `map_regions` imports pyproj when called. | `tests/functions/hydrology/{arr1987,regional_benchmarks,regional_flow}`, per-region screening/recovered cases and `tests/fixtures/regional-flow`. Pure source arithmetic and independent references can follow a future calculation owner only with the reference and reuse rights checked. `regional_flow/test_methods.py` already imports Ryan Tools' `read_catchments`; `regional_benchmarks/test_batch.py` covers consumer batch behavior. Preserve these integration contracts in Ryan Tools. |
| Project evidence and outputs — `regional_schema`, `regional_flow_comparison.comparison.run_comparison`, `regional_flow_reporting.excel.export`, `regional_integration` and `catchment_characterisation.export_reviewed` / `verified_files` | The four repository-only wrappers call `regional_flow_workflow`, `regional_hydrology_workflow`, `regional_flow_reporting.excel` and `catchment_characterisation`. Keep Python module commands for `regional_flow`, `regional_flow_comparison`, `regional_flow_reporting`, `regional_integration`, `arr1987`, `catchment_characterisation` and `rffe_review`. Report staging uses `ExcelExporter` and `WorkbookOptions`, pandas, openpyxl and shared column definitions. Project sealing uses `regional_hydrology_workflow.module_hashes` to hash named source components before and after each run. | `tests/orchestrators/hydrology`, `tests/scripts/test_hydrology_wrappers.py`, `regional_integration`, `regional_flow_comparison`, `regional_flow_reporting` and `catchment_characterisation` contract tests, plus corresponding `tests/fixtures` trees. Keep these with Ryan Tools, including no-overwrite workbook parity, typed values, held rows, manifest validation, per-catchment failures and module command exit behavior. |
| Nested storms and loss arithmetic — `nested_storms.DepthAnchor`, `RainfallCurve`, `EventLosses`, `StormResult`, `generate_storm`, `curves_from_arr`, `curve_from_bom`, `burst_losses_from_arr` and `write_tuflow_csv`. `rainfall_loss_screening` exposes `LossSpec`, `DesignEvent`, `screen_event`, `summarize_events` and loss increments. | `nested_storm_events`, `nested_storm_batch` and `rainfall_loss_workflow` consume calculation records. `nested_storms` imports loss arithmetic, and has a TUFLOW CSV writer in the same module. `rainfall_loss_screening` also contains PyTUFLOW/PyRORB adapter calls. Keep format publication in Ryan Tools if arithmetic is reconsidered separately. Preserve the difference between gross and excess, preburst reduction and complete-storm loss treatment, climate factors, ARR overrides, time units and first/last output rows. | `test_nested_storms.py`, `test_rainfall_loss_screening.py` and `test_arr_user_climate_losses.py` include calculation contracts. The nested-storm arithmetic test module also checks CSV publication. Keep writer and wrapper acceptance, including `test_nested_storm_pytuflow.py`, `test_arr_native_ssp_loss_parity.py`, `test_nested_storm_batch.py`, `test_nested_storm_wrapper.py` and `promoted_scripts/test_rainfall_loss_wrapper.py`, downstream. |
| Rainfall sources and spatial IFD — `rainfall_inputs.normalize_ifd` / `read_arr_bom_point`, `nested_storm_sources.curve_from_arr_file` / `curve_from_bom_file` / `arr_event_losses`, `datapack_ifd.resolve_wa_ifd` / `read_wa_curves`, `spatial_ifd`, `spatial_ifd_catchments`, `spatial_ifd_rasters` | PyTUFLOW supplies ARR response/config/client/engine/ARF primitives. PyRORB owns the BoM parser used by the adapters. Ryan Tools pairs sources with site/geometry, cache, CRS, weighting, evidence, ARR scenario selection and TUFLOW bundle serialization. Lazy imports in `rainfall_inputs` link to Ryan Tools' spatial modules. Spatial/batch paths use NumPy, Fiona, Rasterio, Shapely and pyproj. The WA consumer loads h5py when reading the published file. The Datapack owns grid/release identity, metadata and bytes. | `tests/functions/hydrology/rainfall_inputs`, `test_datapack_ifd.py`, `test_spatial_ifd*.py`, `test_nested_storm_sources.py`, `test_arr_cached_sources.py`, checked-in synthetic ARR/rainfall fixtures and published benchmark receipts. Retain adapter, cache, offline/network boundary, source identity, no-data/zero and weighting tests here. Source data and reuse permission remain with their custodians. |
| RFFE — `rffe.Catchment`, `parse_response`, `rffe_2016_aep_percent`, `rffe_workflow.run_batch` and the `rffe_review` commands | The client uses requests, pandas and Loguru. `RFFE_batch_calc.py` wraps the client. Offline review binds request, output and capture evidence. The documented parser returns native results/details DataFrames. `RFFE_Only_v6_standalone.py` retains historical replay. Keep the original labels and six reciprocal annual AEP conversions, both confidence bounds, failure counts, unchanged response bytes and opt-in private evidence. | `test_rffe.py`, `tests/functions/hydrology/rffe_review` and `tests/fixtures/rffe-review` cover offline/native schema and receipt handling. Keep service/transport acceptance with the maintained Ryan Tools client under [#398](https://github.com/Chain-Frost/ryan-tools/issues/398). |
| Model-specific hydrology and shared analysis — `d8`, `profiles`, `aatoc`, `aatoc_selection`, `roadway_closure`, `closure_*`, `ensemble_review`, `storm_robustness` | Keep D8 and EAS with their NumPy-backed TUFLOW initialiser consumers (`catchments`, `geometry`, `subcatchments`, `workflow`, `engineering_verification`). `roadway_closure_po` and `roadway_closure_reports` use closure models and selection. `ensemble_assessment` consumes `ensemble_review`; `storm_robustness` uses the shared pandas middle-position helper. | `tests/orchestrators/tuflow/initialiser/test_hydrology_core.py`, closure/AATOC and storm-robustness tests, and consumer TUFLOW tests remain here. A folder-level move would make these independently maintained features downstream callers. |

The `hydrology-python` directory retains its current lifecycles. `calculate_regional_flows.py`,
`run_regional_hydrology.py`, `characterise_catchments.py`, `export_regional_flow_report.py`,
`generate_nested_storms.py` and `generate_spatial_ifd.py` retain their repository-only catalogue status. Verify copied execution for the wrappers that support it.
`screen_rainfall_losses.py` is selected in the [installed script policy](../../ryan_library/resources/mcp/installed_scripts.json)
and absent from the MCP tool surface. `RFFE_batch_calc.py`, the standalone RFFE snapshot, `ARF-calcs.py`,
`aep_ari_conversions.py`, `EAS.py` and `combine_ifds_v2.py` stay under existing source lifecycles. Preserve
user-editable constants, flag precedence, `--help`, headless execution, working directory and path bases, output schemas,
diagnostics and return codes wherever those behaviors exist.

### External owners and consumers

- [Hydrology Datapack v1.2](https://github.com/Chain-Frost/hydrology-datapack/releases/tag/v1.2.0)
  publishes the WA resource `bom.ifd.wa.2016.depths` with its schema, digest and release inventory.
  Ryan Tools is the reader and evidence producer in [#394](https://github.com/Chain-Frost/ryan-tools/issues/394).
  The authorised 15-catchment replay and [#369](https://github.com/Chain-Frost/ryan-tools/issues/369) provider
  conventions are separate gates.
- [Incubation #38](https://github.com/phantom-branch/improvement-opportunities/issues/38) identifies Ryan Tools as
  the current calculation and workbook implementation. [Incubation #48](https://github.com/phantom-branch/improvement-opportunities/issues/48)
  retired the duplicate wheel modules and verified the maintained consumer on Windows 3.11. The native terrain
  bridge, historical captures and independent engineering fixtures stay with their owners.
  [Incubation #41](https://github.com/phantom-branch/improvement-opportunities/issues/41) owns source and engineering
  acceptance. Use pinned, permitted historical fixtures for replay. Preserve the repository's current shared data pins.
- Copied scripts and the documented Python import paths are known user-facing contracts. This review used tracked
  callers and the linked external transfer records. The maintainer should confirm private project, notebook and
  downstream package imports before moving any public module. No independently maintained calculation-only caller was
  identified in the reviewed evidence.

## Windows CI evidence and operating cost

[#449](https://github.com/Chain-Frost/ryan-tools/issues/449) cites an earlier 16.5 s Windows hydrology function
total. The [successful baseline main run](https://github.com/Chain-Frost/ryan-tools/actions/runs/50725926918)
contains reports for both Windows endpoints after the #450 and #452 CI work. The four hosted JUnit archives matched
the SHA-256 values supplied by Actions. The figures below sum JUnit testcase times and count emitted cases, including
skips. The two hydrology directories ran in the general job.

| Selection | Windows 3.11 cases / seconds | Windows 3.15 cases / seconds |
| --- | ---: | ---: |
| All `tests/functions/hydrology` | 966 / 43.030 | 966 / 31.253 |
| All `tests/orchestrators/hydrology` | 22 / 5.360 | 22 / 3.677 |
| ARR1987, regional benchmarks and Pilbara function directories (subset) | 222 / 2.952 | 222 / 2.257 |
| Event frequency, nested storms and rainfall-loss arithmetic test modules (subset, includes adapter/output cases) | 54 / 0.010 | 54 / 0.004 |

There were four hydrology function skips at each endpoint, three for the optional historical PR #5 interoperability
checkout and one for the extracted WA profile. All other cases in the two hydrology directories passed. The directory
totals include consumer and integration obligations. The regional and rainfall subset figures bound the case time for
those listed groups at this revision before keeping any downstream checks. Adding upstream CI might increase total
runner use. Measure repeated cold and warm Windows installs and wall time with #451's procedure, compare JUnit identity,
multiplicity, outcomes and skip reasons, then add the candidate's release and test jobs to the cost. Use the same source
and constraints for each comparison. Package extraction alone leaves the full installer and its dependency costs in use.

A second release needs a maintainer, compatibility policy, [Sustainable Use License](../../LICENSE) and coefficient/fixture reuse review,
build and Windows acceptance lanes, published artifact provenance, dependency-range verification, and coordinated
bugfixes for both published versions. A new repository would also need issue and release ownership. A whole-folder
split brings GIS/binary and provider dependencies with it and leaves Excel, model and project consumer checks in
Ryan Tools. The independent comparison option is a smaller pilot whose only demonstrated benefit so far is being
importable without the full dependency stack for selected source calculations.

## Keep-in-place and extraction options

| Option | Boundaries and decision evidence |
| --- | --- |
| Keep in place (recommended) | Keep a single maintained calculation and workflow release. Run targeted regional or storm subsets locally. Use independent numerical references and the existing generated manual drift check. If faster feedback matters, benchmark a focused CI test profile within this repo before adding a permanent job or changing existing routing. |
| Conditional regional pilot | Start with the two Pilbara `regional_flow.methods` implementations and their exact frequency/field inputs. Prove a leaf dependency graph first. Their current dependencies include `event_frequency` and shared `regional_schema`. Any moved types/constants need one owner and forwarding aliases. Keep CSV reading, CLI command modules, provenance sealing, workbook/batch coordination, GIS and all engineered holds here. Evaluate `arr1987` and Flavell families after changes to both producer and consumer prove worthwhile. |
| Later rainfall arithmetic option | Evaluate separately after #406 evidence and the regional decision. A small API would accept normalized numeric curves, patterns and losses, returning numeric results and diagnostics. Keep provider parsers and captures with their respective owners and keep data access, CRS, weighting, TUFLOW export and project logic here. The loaded current modules contain mixed responsibilities and the loss adapters have native parity obligations. |

Any approved calculation distribution needs its own distinct top-level Python namespace. Ryan Tools can depend on
it and expose existing paths through compatibility shims. The calculation distribution must import independently of
Ryan Tools and have no dependency on either its modules or its distribution. The candidate's arithmetic tests should
use independently prepared inputs in their own test process. Retain downstream tests against the published wheel and
keep existing versions usable while compatibility is verified.

## Phased PR and evidence plan if the owner approves a pilot

1. **Consumer contracts.** Record exact module/name pairs used by downstream callers and freeze baseline behavior in
   a scoped Ryan Tools PR. Use the fixed Pilbara benchmark CSV, Decimal ARR87 reference points and transferred Flavell
   checks where applicable. Compare all supported source ARIs and percentage conventions, table nodes, interpolation,
   missing inputs, both Pilbara equation branches, warnings, applicability holds and opt-in extrapolation. Establish and
   disclose per-case tolerances before running. Benchmark agreement measures software parity. Independent engineering
   acceptance requires separately approved data, limits and reviewer decisions under #406 and incubation #41.
2. **Independent release.** Once the maintainer confirms a consumer, ownership and source/fixture permissions, add the
   narrow callable package under an approved namespace. Copy only authorised equation and test materials. Verify its
   wheel outside the checkout with the umbrella absent on Windows 3.11 and 3.15. Compare immutable baseline and candidate
   wheel results against the independent references and each other. Assert absent reverse imports, check dependency
   resolution, retain rounding/order and known failure behavior, and publish a compatible release before editing the
   umbrella dependency. Keep exhaustive arithmetic tests with the new canonical implementation after release proof.
3. **One consumer switch.** Change only the Pilbara calculation consumer after the released wheel passes a two-endpoint
   installed comparison. Preserve old module imports, public class/exception identity, call signatures/defaults,
   return fields, method IDs and former module commands or entry points. Exercise copied and installed wrappers with
   documented settings, headless help and success/failure sample runs in a fresh directory. Compare native/source labels,
   trace and output schemas, exception messages, hold states, workbook round trips and no-overwrite behavior. Ensure
   `module_hashes` binds both forwarding files and the actual producer implementation for new runs and still verifies
   supported old manifests. Confirm no solver launch or live provider calls in offline tests. Keep the current installer,
   script inventory, MCP and initialiser package smokes active. Gate package metadata changes on the declared dependency
   checks and default full installation.
4. **Compare coverage and costs.** On both Windows endpoints, verify the baseline/candidate testcase lists, passes,
   skips, fixture seals, source origin and effective skips after optional features. Repeat the 100-site mixed regression
   (1,194 success rows, six local errors in the transferred baseline). Test older saved configuration, review receipts
   and sealed outputs where the supported workflow consumes them. Keep desktop Excel, GRASS, genuine project routing and
   authorised live provider checks as distinct qualification gates. Change test placement in a separate PR only if
   total maintenance and workflow time fall. Keep representative valid and invalid cases downstream.
5. **Roll back independently.** Revert the downstream consumer switch including its dependency declaration and
   forwarding changes, build and publish a corrective Ryan Tools release, and restore the existing implementation
   and accepted dependencies. Confirm a clean full install and copied-wrapper tests for the rollback target on both
   endpoints. Keep previous artifacts and the independent public version available for existing users. Do not rewrite
   historical manifests or silently reinterpret their source frequency or evidence fields. Before reverting, record
   which published umbrella versions used the candidate and qualify any saved evidence formats they emitted.

## Validation and delivery

Source inventory used tracked Python imports, string-resolved provider imports, `__main__` commands, package and script
policy, wrapper tests, fixtures and linked issue evidence at the stated main revision. A Linux Python 3.12.16 source
probe with `python -I -S` imported seven calculation modules and exercised partial-series AEP, a fixed Pilbara factor
node and a four-bin nested storm with no compiled, provider or workbook modules imported. This establishes a limited
source dependency boundary. It does not exercise runtime GIS/ARR branches, an independent release or native filesystems.
The Windows figures are existing main CI evidence and are separate from the documentation change.

The default documentation check and explicit links-only checks of the index, register and this record passed.
The documentation branch is `docs/hydrology-ownership`. The maintainer's next action is to record the keep-in-place
decision or name a consumer and approve the first compatibility PR. Existing [engineering adoption](2026-12-19-engineering-calculations.md)
continues separately. Confirm any outstanding official source rights, live transport and native desktop/project evidence
with the relevant owners before claiming engineering acceptance.
