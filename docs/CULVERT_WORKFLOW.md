# Culvert analysis and design workflow

The maintained culvert workflow provides project-level solve, comparison, rating-curve and design-search coordination in
`ryan-tools` while keeping `culvert_solver` authoritative for all culvert hydraulics.

## Architecture

The workflow is split by repository responsibility:

- `ryan_library/classes/culvert/` owns typed project, crossing, scenario, alternative, criteria, candidate and workflow
  result models.
- `ryan_library/functions/culvert/` owns the bounded `culvert_solver` adapter, candidate generation, design assessment,
  strict versioned JSON/TOML loading and machine-readable export.
- `ryan_library/orchestrators/culvert/` owns solve, batch analysis, design search, rating-curve coordination and Markdown
  reporting.
- `ryan-scripts/culvert.py` is the maintained human-facing process boundary.

No HDS-5 or other culvert hydraulic equations are implemented in these workflow modules. Crossing definitions are
converted to public `culvert_solver` objects and the public solver APIs perform the hydraulic calculations.

The Python solve, design, uncertainty and floodway assessment APIs can run without importing GIS libraries,
`run_hy8` or plotting. The existing `ryan_library.functions.culvert` exports load the corresponding adapters
when requested. Plotting loads Matplotlib when drawing a figure. The standard Ryan Tools installation includes
the plotting, GIS and HY-8 Python dependencies for those workflows.

## Supported first increment

The initial workflow supports:

- rectangular concrete box barrels;
- circular concrete-pipe and corrugated-steel barrels;
- multiple identical barrels per group;
- multiple groups per crossing for normal solve/analysis;
- optional constant-elevation roadway-weir data;
- fixed-elevation and rectangular/trapezoidal Manning-channel tailwater in project files;
- any public `culvert_solver.TailwaterBoundary` when constructing `Scenario` from Python;
- base crossings, scenarios and named alternatives;
- explicit circular or rectangular size/quantity candidate generation for a single-group template crossing;
- design constraints for maximum headwater elevation, headwater depth, outlet velocity and roadway discharge;
- preservation of complete `CrossingHydraulicResult` objects, structured warning messages, applicability notices,
  source references and tailwater-resolution provenance;
- summary CSV plus detailed JSON and Markdown scenario outputs;
- JSON and Markdown design-search summaries;
- crossing rating curves delegated to `culvert_solver`;
- longitudinal profile and rating plots generated from already-computed structured results.

GUI work is future aspirational issue #89 and is outside PR #86. Plotting remains tracked by #84.

## Project-defined horizontal concrete ellipse

Requires the published `ryan-culverts>=26.10.19.1` package. Set barrel `shape` to
`horizontal_ellipse`, `span_mm` greater than `rise_mm`, `material` to `concrete_pipe`
and explicitly set `physical_inlet` to `square_edge_headwall`. Other common barrel
fields use the same units as circular and rectangular definitions. For example:

```json
{
  "shape": "horizontal_ellipse",
  "span_mm": 2000,
  "rise_mm": 1000,
  "length_m": 20,
  "inlet_invert_elevation_m": 1,
  "outlet_invert_elevation_m": 0.8,
  "roughness_manning_n": 0.013,
  "material": "concrete_pipe",
  "physical_inlet": "square_edge_headwall"
}
```

This is a mathematical ellipse using public native geometry and explicit FHWA HDS-5
Table A.2 Chart 29 Scale 1 inlet coefficients and Table C.2 entrance loss. It needs
no HY-8 executable. HW/D uses rise; spans are never snapped to a catalogue or rotated.
For circular barrels, `roughness_manning_n` can be omitted to request the independent `culvert_solver`
material resolver. An explicit positive value always takes precedence, including for CSP. Optional `roughness_source`
is a structured publication reference (`source_id`, `publication`, `edition`, `locator`, optional `url`,
`applicability`, optional `notes`) for an explicit value. CSP may specify `csp_corrugation` (`68x13`, `75x25`,
`125x25`); otherwise standard MRWA corrugation is inferred for supported diameters. Unavailable defaults fail closed
unless `allow_documented_fallback` is explicitly true and the solver permits a documented fallback. The assumed
roughness is resolved again for each candidate diameter. Rectangular and elliptical project definitions retain their
explicit roughness input and also accept `roughness_source` for that value. The Manning-channel tailwater definition also accepts separate `roughness_source`,
`slope_source`, `geometry_source`, and `channel_invert_source` reference objects.

Project JSON round-trips and crossing audit records preserve dimensions and inlet;
detailed result JSON retains coefficient sources and warnings. Summary CSV retains
its existing scalar/warning contract; keep the project and detailed JSON beside it
for configuration and source provenance.

Vertical ellipses, steel/aluminum, HDPE, other inlets and HY-8 catalogue oval dispatch
are unsupported in this project integration. The TUFLOW Maximums/1d_nwk demos remain
circular-only. A mathematical ellipse is not the HY-8 four-arc concrete oval; no
HY-8 parity or source-model blockage acceptance is claimed. High-head extrapolation
warnings require engineering review. Automatic size candidate generation remains
circular/rectangular only. Existing MCP culvert CLI discovery already reaches project
files; no duplicate tool or catalogue entry is needed for this bounded schema addition.

## Plotting

`plot_longitudinal_profile` consumes a `ScenarioResult` containing a solver-computed profile and plots invert, crown,
water surface, energy grade, headwater, tailwater and any reported hydraulic-jump station.
`plot_rating_curve` consumes a `CrossingRatingResult` and plots headwater elevation and outlet velocity against
discharge. Neither function solves or reinterprets hydraulics. Both return a Matplotlib `Figure`; callers can display it
interactively or use `save_figure` for PNG, SVG, PDF or another Matplotlib-supported headless format.

## Project files

Project files require `schema_version = 1`. Unknown fields are rejected, unsupported schema versions fail explicitly,
and all dimensional configuration keys include units. JSON and TOML use the same schema; JSON is also the deterministic
interchange format. See the [complete TOML example](../examples/culvert_project.toml) for mixed groups, roadway
overtopping, provenance metadata, alternatives and Manning-channel tailwater.

A minimal fixed-tailwater JSON project is:

```json
{
  "schema_version": 1,
  "name": "Demo",
  "crossings": [
    {
      "name": "Crossing A",
      "groups": [
        {
          "name": "Pipes",
          "quantity": 2,
          "barrel": {
            "shape": "circular",
            "diameter_mm": 1200,
            "length_m": 40,
            "inlet_invert_elevation_m": 10.0,
            "outlet_invert_elevation_m": 9.5,
            "roughness_manning_n": 0.013,
            "material": "concrete_pipe"
          }
        }
      ]
    }
  ],
  "scenarios": [
    {
      "name": "Design",
      "discharge_m3s": 4.0,
      "tailwater": {
        "type": "fixed",
        "elevation_m": 10.0
      }
    }
  ]
}
```

Rectangular barrels use `shape: "rectangular"`, `span_mm`, `rise_mm` and `material: "concrete_box"`. Circular barrels
use `diameter_mm` with `material: "concrete_pipe"` or `"corrugated_steel"`.

An optional crossing `roadway` object accepts `crest_elevation_m`, `crest_length_m`, `discharge_coefficient` and
optional `label`. An optional top-level `alternatives` array contains objects with `name` and a complete nested
`crossing`. Project, crossing, scenario and alternative objects accept optional `source` and `notes`; scenarios also
accept `aep_percent`.

There are no implicit override layers in schema version 1: every crossing and alternative contains its complete
hydraulic definition. Parser defaults are limited to group `quantity = 1`, empty alternatives and omitted optional
metadata. Migration is deliberately explicit: a file with any other schema version is rejected instead of guessed.

## Wrapper use

Typical commands are:

```powershell
python ryan-scripts/culvert.py analyse --project C:\Project\culvert_project.json --no-pause
python ryan-scripts/culvert.py compare --project C:\Project\culvert_project.toml --no-pause
python ryan-scripts/culvert.py solve --project C:\Project\culvert_project.json --crossing "Crossing A" --scenario Design
python ryan-scripts/culvert.py design --project C:\Project\culvert_project.json `
    --diameters-mm 900 1200 1500 --quantities 1 2 3 --max-headwater-elevation 11.5
python ryan-scripts/culvert.py rating --project C:\Project\culvert_project.json `
    --min-discharge 0.5 --max-discharge 8 --points 16
python ryan-scripts/culvert.py report --directory C:\Project --no-pause
python ryan-scripts/culvert.py analyse --project C:\Project\culvert_project.toml `
    --events-csv C:\Project\design_events.csv --no-pause
```

Outputs default to a `culvert_results` directory under the wrapper working directory. `solve` and `analyse` write
`scenario_results.json`, `scenario_results.csv` and `scenario_results.md`. The CSV is a compact summary; the JSON retains
per-group hydraulic state, critical/normal depth, adopted coefficient and roughness provenance, loss components,
convergence evidence, warnings, applicability notices and tailwater-resolution provenance. `design` writes
`design_results.json` and `design_results.md`; the JSON retains the applied criteria and complete candidate definitions.
`rating` writes `rating_curve.csv` and `rating_curve.json`, with the JSON retaining warnings and tailwater provenance.

## Design-search behaviour

Automatic candidate generation is deliberately bounded in the first increment. It accepts explicit candidate dimensions
and quantities and varies one single-group template crossing. Mixed-group candidate generation is not inferred because
there is no unambiguous policy for which groups should be resized or duplicated.

Every candidate is solved independently for every requested scenario. Passing candidates precede rejected
candidates. Within each group, candidates sort by increasing total full-flow area, then barrel count, then name.
This ranks hydraulic size. Costs and constructability require separate review.

In `design_results.json`, each assessment retains its `ranking_key` and the `criterion_checks` evaluated for
each solved scenario. The **Candidate ranking** and **Criterion checks** sheets link to **Summary** by
`result_id`. Feasibility priority is 0 for passing candidates and 1 for rejected candidates. Each check shows
the measurement, comparison, threshold, units where applicable, outcome and any rejection reason. For example,
a headwater ratio equal to its maximum passes. A minimum freeboard check without a roadway crest fails with
a blank measurement. A solver failure appears in **Candidate failures** without invented measurements.

Use JSON for full precision when a measurement and its limit look equal in Excel or in a rounded message.
Reports preserve the recorded decision. Older saved runs without check or ranking details leave those rows empty.

## Imported events

`load_event_csv` imports externally supplied event rows with a name, AEP, or both. Each row must contain exactly one
of `discharge_m3s` or `target_headwater_elevation_m` and may override `tailwater_elevation_m`. Use unique column headers
and supply one cell per column in every record, leaving optional cells empty when needed. The equivalent Python/list API
is a `Sequence[EventDefinition]` passed directly to `materialize_event_scenarios`.

`materialize_event_scenarios` passes supplied discharges through unchanged and resolves headwater targets with the
public `culvert_solver.solve_crossing_discharge_for_headwater` API. Source, notes, AEP, target headwater, resolved
discharge and any event-level tailwater override remain in structured scenario results and exports. A subsequent forward
solve reports the target-headwater residual (`solved HW - requested HW`) so the inverse result is auditable. This workflow
performs no hydrology.

The maintained wrapper accepts the table through `--events-csv`. A `compare` run evaluates the same complete
alternative/scenario matrix as `analyse` and writes deterministic comparison outputs. A later `report` command reads
the saved `scenario_results.json` and prints a Markdown summary without loading a project or rerunning hydraulics.
With a scenario manifest it verifies the effective project and all three saved outputs before rendering
and leaves the original Markdown unchanged. A missing or changed member requires restoring the original
run or creating a fresh run. Standalone historical JSON without a manifest still generates Markdown.
With `--audit-workbook`, this also writes `scenario_audit.xlsx` using the shared Excel exporter. It includes
summary results, inputs, adopted parameters, warnings and applicability, the saved calculation trace, a deduplicated
reference register with result/field links, run metadata and a data dictionary. The JSON remains the authoritative result.

`solve`, `analyse` and `compare` write `scenario_manifest.json`; design, rating and uncertainty write
`design_manifest.json`, `rating_manifest.json` and `uncertainty_manifest.json`, respectively. Each manifest
contains the effective parsed project (including materialised events), its canonical JSON SHA-256,
the execution selections, package/interpreter versions and streamed SHA-256 fingerprints of the completed outputs.
The original project and optional event CSV are read once, recording their paths, SHA-256 and byte counts for the
exact bytes parsed.
The effective project digest is distinct from the original file digests. The audit workbook validates its source
JSON against the scenario manifest when present and includes the original input receipts.
The effective project and design export use the same criteria fields and units, including null limits.
**Run Metadata** includes project source and notes when supplied. Its `run_manifest_status` is `verified`
when the manifest checks pass. In that case **Effective inputs** shows the saved project and execution
settings, including any alternative source and notes. Check the execution selections when the project lists
more options than the run used. Standalone historical scenario JSON shows `legacy_standalone` and omits
**Effective inputs**. A present but invalid manifest blocks the report.
 Inputs includes crossing and event notes,
discharge, target and override information. Adopted Parameters lists effective Manning roughness,
selection basis and supplied references. Notes are optional and do not affect hydraulic calculations.
These receipts identify the files used; they do not independently certify the engineering source of every input.
The audit workbook uses shared literal-text and staged verification options: formula-like and Excel error-like strings
remain text without an added apostrophe, numeric zero stays distinct from missing values, and changed or truncated
cells prevent publication. Staged publication requires a destination filesystem supporting hard links; see the
[shared export safety contract](../ryan_library/functions/excel_export.md). Existing audit workbooks
are not overwritten; select a new output directory or explicitly move the old workbook before regenerating.

## Hydraulic boundary

Workflow code may select candidates, apply project criteria and format results, but it must not reproduce hydraulic
relationships from `ryan-culverts`. Missing hydraulic behaviour belongs upstream in `ryan-culverts` and should be added
there before being exposed through this workflow.

## Uncertainty and sensitivity studies

Project schema version 1 accepts an optional `uncertainty_studies` array. The
[complete TOML example](../examples/culvert_project.toml) includes a synthetic bounded roughness study.
Use project evidence for bounds and source references before applying it to engineering work.

```powershell
python ryan-scripts/culvert.py uncertainty --project C:\Project\culvert_project.toml `
    --study "Roughness sensitivity" --console-log-level SUCCESS --no-pause
```

The Python entry point is `ryan_library.orchestrators.culvert.run_uncertainty_study(project, study)`.
`UncertaintyStudy` and study results belong to the application layer; bounds, distributions, parameter identities,
samples and expected failure records use the public `culvert_solver` contracts directly. Hydraulic calculations use
`solve_crossing_hydraulics`, including upstream group allocation, roadway flow and tailwater resolution.

Every study requires `name`, `sampling_mode`, `sample_count` and a nonempty `parameters` array. Each parameter requires
`parameter`, `bounds` (`lower`, `upper`, `unit`) and `source` (`source_id`, `publication`, `edition`, `locator`,
`applicability`; optional `url` and `notes`). Supported identities and canonical units are:

| Parameter | Unit | Application |
| --- | --- | --- |
| `manning_roughness` | `s/m^(1/3)` | Replace roughness in every barrel group; retain its source as a user override. |
| `entrance_loss_coefficient` | `1` | Attach a sourced coefficient to every barrel group. |
| `discharge` | `m3/s` | Replace total crossing discharge; let the solver allocate flows. |
| `tailwater_elevation` | `m` | Replace downstream boundary with an absolute elevation. |

Values are absolute SI inputs, not multipliers or relative perturbations. Unvaried inputs retain their base definitions;
unvaried flow-dependent tailwater is resolved at the sampled discharge. Group-specific variation and correlated
distributions are not represented by this study policy.

`bounded_sweep` forms a deterministic Cartesian grid with `sample_count` points per parameter, inclusive of both bounds
when count is at least two; a single point uses the midpoint. It does not accept a seed. With `k` parameters the sample
count is `sample_count ** k`. `monte_carlo` uses uniform bounds and requires an integer `seed`; it creates `sample_count`
multi-parameter samples using the public sampler with `seed + parameter_index` for each parameter stream. Parameter
order therefore forms part of reproducibility. Reproducibility assumes the same input definitions and solver version.

Optional `crossing_names`, `scenario_names` and `alternative_names` select exact project names. Omitted or empty lists
select all available members within an enabled target class; unknown or duplicate names fail explicitly.
`include_base_crossings = false` disables base crossings, while `include_alternatives = false` disables alternatives.
Both flags default to `true`, preserving the existing all-target behavior. A disabled target class requires its
corresponding name selector to be empty. Setting `crossing_names` filters base crossings independently of the alternative
selection; it does not imply a relationship between a crossing and an alternative. The entire matrix is checked against
`maximum_evaluations` (default 10000) before samples are allocated or hydraulic evaluation starts. CLI `--crossing` and
`--scenario` are rejected for uncertainty; put selections in the study. `--study` defaults to the editable wrapper
setting or the first configured study. Imported `--events-csv` flows can supply the scenario matrix through the existing
event boundary; they remain externally supplied hydrology. Discharge rows are geometry-independent. A
`target_headwater_elevation_m` row is an inverse hydraulic solve and therefore requires the selected study to resolve
to exactly one base crossing or alternative; the wrapper uses that target geometry and rejects ambiguous multi-target
studies instead of deriving one discharge from an unrelated crossing.

Every evaluation retains its sample, crossing, scenario, alternative, sources and full hydraulic result or expected
failure. Input-domain and convergence exceptions become public `HydraulicEvaluationFailure` records with category,
exception type, message, bracket and iteration evidence where supplied. Unexpected programming errors propagate.
Valid, advisory, approximate and unresolved results retain their authoritative status and warnings; failed evaluations
have a distinct `failed` outcome and no invented hydraulic result.

Statistics are computed separately for each crossing/scenario/alternative. `aggregation_statuses` defaults to
`["valid", "valid_with_advisory"]`; `"approximate"` can be explicitly included. Unresolved and failed outcomes always
remain outside the statistics but visible in status counts and detailed output. Each metric includes its finite-value
count, minimum, maximum, mean, configured percentiles and governing maximum sample ID. Defaults are P5/P50/P95;
percentiles use linear interpolation at `(n-1)*p/100`. Empty populations have null statistics and no percentiles.
These are conditional sample descriptions, not confidence limits; bounded-grid percentiles imply no probability model.

Outputs include headwater elevation/depth, outlet velocity, total discharge, culvert/roadway discharge and each group
discharge. Sampled discharge is an imposed flow, not a solved capacity. The separate design-search API remains the
boundary for project acceptance criteria and candidate ranking; uncertainty summaries do not choose a preferred
alternative across unrelated crossing sites.

The wrapper writes `uncertainty_results.json` with study policy, input project, every evaluation and detailed solver
evidence. Its project field is an audit snapshot, not a project-file interchange document. Public fixed, channel and rating
tailwater boundaries retain their typed input definitions. Other Python boundary implementations are identified by type
with an explicit unavailable-definition marker; retain their external configuration separately. Imported event overrides
remain in the input snapshot even when a sample replaces the applied tailwater. The result-level event-override flag
then correctly describes the applied boundary.

It also writes `uncertainty_results.csv` (one row per outcome, including failures, with sourced parameter JSON and
warning/failure cells), `uncertainty_summary.csv` (one row per metric with denominators, percentiles and governing sample
IDs) and `uncertainty_results.md` (concise review summary). A completed study returns exit code 0 even when failed,
unresolved, approximate or otherwise excluded outcomes are retained for engineering review; the wrapper emits a warning
for those outcomes. Exit code 1 means a configuration, execution or export failure. Invalid CLI arguments retain
`argparse` exit code 2. Existing files at these output names are never overwritten; use a fresh output directory.

### Audit workbooks for sealed runs and publication recovery

Run `python culvert.py report --report-workflow design --audit-workbook --no-pause` (or `rating` or `uncertainty`) against the output directory from a completed run. These commands do not rerun hydraulics. The effective project, execution selections, saved result summaries, failures, trace and references are retained; JSON remains authoritative. Rating records retain each solver group's adopted Manning roughness, selection basis, source and notices, alongside each point's status and tailwater evidence. The workbook does not infer missing per-point inlet or loss coefficients or convergence evidence; optional upstream retention is tracked by [Ryan Culverts #48](https://github.com/Chain-Frost/ryan-culverts/issues/48).

For uncertainty runs, **Percentiles** lists the saved levels and values by crossing, scenario, alternative and
metric, with each metric's unit. The status policy determines `eligible_count`. The metric's `count` includes
only finite values among those evaluations. For example, two eligible evaluations with one missing velocity
give a velocity count of one. **Metrics** retains the governing maximum sample ID and any empty populations.
An empty population has no percentile rows.

All calculation commands now stage their result family and validate its manifest before exclusive publication. Existing results or audit workbooks are not overwritten; use a fresh directory or move the old output set. Publication uses hard links on the destination filesystem and publishes the manifest last. A `.<workflow>_publication_pending` marker rejects interrupted or active reports. If interrupted, preserve the partial set for diagnosis and move it to a separate directory before retrying; do not simply delete the marker. This is not power-failure durability or atomic group rename. Legacy standalone scenario JSON can still be reported when no pending marker or manifest exists.
