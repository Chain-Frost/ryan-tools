# Crossing assessment ownership and import boundaries

| Field | Value |
| --- | --- |
| Status | In review |
| Owner | ChatGPT / maintainer |
| Created and updated | 2026-12-21 |
| Next review | 2027-01-04 |
| Baseline | Ryan Tools `4f01eaa7`, ryan-culverts `10bf39db`, run-hy8 `92006413` |

This is the crossing review for [#449](https://github.com/Chain-Frost/ryan-tools/issues/449). Keep the crossing
assessment in Ryan Tools and preserve the standard full installation. The current change decouples numerical use
from eager GIS, HY-8 and plotting imports. A distribution or repository migration would require a separate owner decision.

## Ownership and compatibility surface

| Capability | Owner and dependency | Public surface and known callers | Test ownership |
| --- | --- | --- | --- |
| Barrel and crossing hydraulics, roadway integration, ratings and reusable sampling primitives | [ryan-culverts](https://github.com/Chain-Frost/ryan-culverts) supplies `culvert_solver`. Its runtime has no third-party Python dependencies. | `solve_crossing_hydraulics`, `solve_crossing_discharge_for_headwater`, `generate_crossing_rating_curve`, hydraulic types and sampling types consumed by Ryan Tools and direct solver clients. | Solver API, source-method, flow-balance, roadway, rating and sampling regressions upstream. |
| HY-8 project format, automation and result interpretation | [run-hy8](https://github.com/Chain-Frost/run-hy8) supplies `run_hy8`. Native execution requires HY-8. | `Hy8Project`, `Hy8FileWriter`, crossing types and evaluation APIs consumed by the TUFLOW engine bridge, the `tuflow_to_hy8.py` wrapper, the custom TUFLOW example and standalone run-hy8 users. | Project format, parsing and automation fixtures upstream. TUFLOW-to-HY-8 geometry, mapping and bridge outputs downstream. |
| Culvert project loading, alternatives and design criteria, study matrices and aggregation | Ryan Tools calls the public `culvert_solver` interface from its own typed project and result models. | `ryan_library.classes.culvert`, `ryan_library.functions.culvert`, `ryan_library.orchestrators.culvert`, `culvert.py`, the TOML example and the `culvert_analysis_design` MCP catalogue entry. | `tests/culvert` owns representative solver consumption, project and study inputs, failure/provenance propagation, wrapper outputs and import compatibility. |
| Floodway assessment and protection | Ryan Tools owns demand, MRWA/HEC-23 checks, zone applicability, envelopes and sweeps. Its crossing adapter consumes public solver evidence through the culvert workflow. | `ryan_library.classes.floodway`, `ryan_library.functions.floodway`, `ryan_library.orchestrators.floodway`, `floodway.py` and the `floodway_design_assessment` MCP catalogue entry. | `tests/floodway` owns the formation schema, sourced engineering vectors, solver-result adaptation, event envelopes, reporting and wrapper evidence. |
| Workflow integration and presentation | Ryan Tools owns TUFLOW input mapping, engine selection, GIS reads, report files, plots, copied wrappers and MCP discovery. | Package and defining-module imports for plotting, TUFLOW attributes and TUFLOW engines. Maintained `tuflow_culvert_from_maximums.py` and `tuflow_culvert_from_1d_nwk.py` also consume these integrations. | Downstream GIS and mapping, plotting and schema tests, installed-wheel wrapper checks and native project acceptance where applicable. |

Current manifests and source at the baselines above have no reverse dependency on Ryan Tools in either independent
package. They remain independently installable. Preserve both package-level and defining-module Python imports,
class and function identity, result schemas, copied-wrapper commands and MCP IDs. The checked callers above
come from the three source trees. The maintainer would need to confirm any additional consumers before moving
or changing a public surface.

## Keep-in-place option and decision gates

1. **Land the import boundary in Ryan Tools.** Defer the existing adapter exports at the package boundary and keep
   solver calls, formulas, scripts and full dependency metadata in their current locations. The new regression runs
   design, uncertainty and floodway assessment with GIS, `run_hy8` and plotting imports blocked, and separately checks
   that the package accessors return the original objects. Preserve the existing tests in each repository.
2. **Measure the dependency boundary after CI improvements.** The
   [Windows baseline](https://github.com/Chain-Frost/ryan-tools/actions/runs/50631294273) in #449 reports 27.7 seconds
   spent in `tests/culvert` and `tests/floodway`. The observed saving from a package split is currently unmeasured.
   Under [#451](https://github.com/Chain-Frost/ryan-tools/issues/451), compare the same revision on Windows 3.11 and
   3.15 with full installation as the control. Measure clean and warm installs, collection/test time and total runner
   minutes. Compare collected cases, deselections, skips and capability results. Keep full-install CI on main and for
   releases. Release and test maintenance for another distribution would add a package pipeline, wheel compatibility
   matrix and ownership of duplicated acceptance unless obsolete suites could safely be retired.
3. **Require consumer evidence before any later decision.** Run Windows 3.11 and 3.15 source and installed-wheel
   acceptance. Exercise both public import forms, copied culvert and floodway wrappers against representative synthetic
   projects, report columns and JSON/provenance records, preserved solver warnings or failure states and the MCP
   catalogue. Include plot and GIS paths in the full environment. Qualify any changed HY-8 behaviour with a native
   Windows run and comparable inputs. A calculation-only change can use the deterministic existing engineering vectors
   for numerical comparisons. Preserve fixtures and their source provenance with their current owners.
4. **If a later extraction is approved, migrate one caller per PR.** Document the exact reusable API and establish a
   stable upstream test owner first. Publish an additive, independently installable compatible release before switching
   consumers. Keep downstream re-exports and representative successful and failed consumer tests. Revert the affected
   consumer PR or pin back to the last compatible upstream release if a contract breaks. The keep-in-place option needs
   only a Ryan Tools revert to roll back the import strategy.

## Validation and next action

- Linux Python 3.12.16 with published `ryan-culverts` 26.12.20.2 and `run-hy8` 2026.11.24.2 passed 213 tests from
  `tests/culvert` and `tests/floodway`, with the baseline CI selection's two sweep deselections. Ruff, strict Pyright
  on the changed Python files and the repository documentation checks passed.
- `python repo-scripts/build_library.py --no-bump --skip-pip` built and verified 26.12.4.1 after checking out the
  pinned QGIS resources. A temporary installation outside the checkout passed the blocked-import regression,
  package-level and defining-module identity checks, and both copied wrappers against the example project with
  `--sweep-points 0` for the floodway event-only check.
- The same floodway example with the default sweep raises `ConvergenceError` on published `ryan-culverts` 26.12.20.2.
  The baseline produced the same S1/S2 conjugate-depth bracketing error. Sweep behaviour and solver qualification
  have their own work fronts.

Ordinary PR runtime CI runs on Windows 3.11. Use the Windows main or manual matrix at both endpoints for the broader
evidence plan. Review the import-boundary PR and retain #449 for architecture work outside the crossing review.
