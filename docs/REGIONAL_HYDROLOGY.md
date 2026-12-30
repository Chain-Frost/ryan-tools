# WA regional flood comparisons

Use the [generated reference](methods/regional-reference.md) for method IDs, equations, applicability limits, units and numerical conventions. These are comparison results. The engineer decides which methods and estimates to adopt. Geographic eligibility alone does not establish calibration or project suitability.

## Declaring and converting units

Regional equations use their published units. For example, the ARR1987 Pilbara index flood equation expects
area in km² and mean annual rainfall in mm/year. Entering hectares in the area field changes the answer even
though the number might fall inside the calibration range. Confirm units from the source before calculating.
A numeric value alone cannot establish its unit.

The ARR1987, Kimberley and Wheatbelt screens accept equivalent spellings of their supported units
automatically, including `km2`, `km^2`, `km**2` and `km²`. Explicitly convert a value when its
unit requires a different numerical scale. For example, `Quantity(100, "km2")` is accepted as 100 km²,
whereas `Quantity(100, "ha")` must be converted before submission to a method requiring km².
Existing imports of `Quantity` from those screens remain valid.

```python
from ryan_library.functions.hydrology.units import Quantity, convert_value

area = Quantity(10_000, "ha").to("km²")
slope = Quantity(0.3, "%").to("m/km")
rainfall = Quantity(0.3, "m/year").to("mm/year")
assert (area.value, slope.value, rainfall.value) == (100, 3, 300)
assert area.supplied == Quantity(10_000, "ha")
assert convert_value(250, "L/s", "m³/s") == 0.25
```

Use these quantities in the review's `area_km2`, `eas_m_per_km` and `mar_mm` fields.
Leinster also accepts labelled inputs through `Review.from_quantities`. The existing numeric constructor
expects km², km and m/km. The shared units module delegates conversion to Pint and rejects incompatible engineering unit families
and nonfinite values. The original declaration is retained when an alias or conversion is used.
Annual rainfall, event intensity and depth are distinct. Converting an intensity to a depth requires a
duration. Changing an ARI to an AEP requires a frequency convention.

### Alternate Pilbara CSV headers

Keep the standard headers for data already in the documented units. If a source reports hectares, use a
distinct column in place of `area_km2` and give the source of the declaration. The other columns stay unchanged.

```python
from pathlib import Path

from ryan_library.orchestrators.hydrology.regional_batch import pilbara_sites
from ryan_library.orchestrators.hydrology.regional_flow_workflow import CatchmentColumn

sites = pilbara_sites(
    Path("catchments.csv"),
    columns={"area_km2": CatchmentColumn("area_ha", "ha", "Survey data dictionary, column 4")},
)
```

The same mapping is available to `read_catchments` and `run_workflow`. Supplying both area columns is ambiguous
and stops import. Alternative mappings also cover mainstream length, equal-area slope, mean annual rainfall
and 12-hour and 24-hour rainfall depths. Coordinates and datum retain their separate validation rules.

The batch workbook shows supplied and effective values in **Inputs** and identifies units for known
**Calculation Trace** terms. Use the source reference to check empirical coefficients. The result
`flow_m3s` is in m³/s. Use `result.flow_in("L/s")` for an explicit discharge conversion. The result label cannot detect an equation implemented with an incorrect scale
factor. Independent numerical reference tests check this separately.

## Batch example

Run from the checkout with the matching Ryan Tools package. Start with the [synthetic Pilbara CSV](../tests/fixtures/regional-flow/synthetic_catchments.csv). Supply your own reviewed catchment data for real work.

```python
from pathlib import Path

from ryan_library.functions.hydrology.regional_methods import (
    available_methods,
    method_catalogue,
    method_info,
)
from ryan_library.orchestrators.hydrology.regional_batch import (
    compare_catchments,
    pilbara_sites,
)

sites = pilbara_sites(Path("tests/fixtures/regional-flow/synthetic_catchments.csv"))
print(method_catalogue())
first = sites[0]
choices = available_methods(first.inputs, first.regions, 20, nearby_km=0)
for key in choices:
    print(method_info(key))
rows = compare_catchments(
    sites,
    [2, 5, 10, 20, 50, 100],
    methods=choices,
    output=Path("comparison.xlsx"),
)
print([(row.catchment_id, row.method, row.error) for row in rows if row.error])
```

The example applies the first site's choices across the batch to demonstrate manual selection. Omit `methods` for suggestions by site and specify `mode="applicable"`, `"nearby"` or `"both"` to calculate. For regional data outside the Pilbara CSV schema, construct `BatchSite` records with method-specific inputs and documented region evidence. Set a nearby distance in kilometres. A missing method input leaves the corresponding flow blank with a reason. Invalid shared settings, duplicate identities and publication errors stop the run.

In the batch workbook, filter **References** by catchment, method and source ARI to find the equation or table used for a calculated result alongside its input references. Rows with a method alone describe the catalogue. A blocked calculation has no result-specific equation entry. See **Results** for the reason.

The [shared workbook exporter](../ryan_library/functions/excel_export.md#engineering-workbooks) verifies saved tables before publication. Use a new filename on a filesystem supporting hard links. The chart uses unrounded annual AEP in percent. Source ARI remains the equation input. Methods with unresolved frequency conventions stay off the chart unless the caller supplies a documented basis. Historical ARR87 inputs must retain their calibration vintage.

## Reviewed projects and RFFE

Use [run_regional_hydrology.py](../ryan-scripts/hydrology-python/run_regional_hydrology.py) with a reviewed configuration. The [integration example](../tests/orchestrators/hydrology/regional_integration/test_workflow.py) constructs one from synthetic data. This workflow retains its method holds, calculation evidence and completion manifest. It now generates the consolidated review workbook by default. The batch API supports additional comparison equations independently.

Pass `external=project_rffe_points(project_directory)` to the workbook call after importing the helper from `ryan_library.orchestrators.hydrology.regional_batch`. It checks the completed project's records against the native run and returns only imported RFFE points. Supply the same catchment identifiers. Inspect the linked native records for intervals and missing events. Keep project records and hashes together. A hash checks consistency and does not authenticate a provider.

The [RFFE client](RFFE.md) owns service requests. The offline review command `python -m ryan_library.functions.hydrology.rffe_review review --help` describes the separate receipt-based handoff. Use `--replay-raw` to compare captured responses against native CSV via the installed parser. The historical HTTP receipt workflow still blocks live acceptance. Never submit project inputs during a test.

## Scope and maintenance

The [source revision](https://github.com/phantom-branch/improvement-opportunities/tree/fd5678b9bbadc4e5c1e9a43c934456cfb3e8c473) retains the original source reviews and the optional [native terrain bridge](https://github.com/phantom-branch/improvement-opportunities/tree/fd5678b9bbadc4e5c1e9a43c934456cfb3e8c473/docs/tools/catchment-characterisation). Use the reviewed external bridge only in its supported environment. Supply REGIONAL_GRASS and REGIONAL_BRIDGE_DIR for its optional test. Avoid installing both distributions into the same Python environment because their regional module paths overlap.

Regenerate the manual from the repository root with `python -m ryan_library.orchestrators.hydrology.regional_manual`. Append `--check` to check for drift. Track adoption in [#406](https://github.com/Chain-Frost/ryan-tools/issues/406) and independent engineering outstanding items in [#41](https://github.com/phantom-branch/improvement-opportunities/issues/41).


## Sealed project workbook layout

The existing project-report wrapper `export_regional_flow_report.py` presents the approved regional layout from [improvement-opportunities #42](https://github.com/phantom-branch/improvement-opportunities/pull/42), merged at `802fba0e60e0016e29eb705f9432b167f5b67b88`. The first sheet is Regional Flow Summary, followed by applicable Flavell equation/trace sheets, method notes, references and complete audit tables. The RFFE inputs retain reciprocal annual AEP; published Flavell ARIs retain their original basis. Matching display labels do not establish identical probabilities. No calculation is repeated at report export.

The maintained writer uses the shared ExcelExporter and WorkbookOptions for literal text, staged no-overwrite publication and a round-trip check of the original values and review layout. The specialised formatting and optional report data dictionary remain report-specific. The multi-method comparison batch remains distinct; this presentation does not restrict its 32-method catalogue. Native desktop Excel outline and visual review remain unperformed.

## Consolidated project workbook

For engineering review, use the normal project wrapper:

```sh
python run_regional_hydrology.py --config project.json --no-pause
```

Or call `run_project(config_path)` with the optional reviewed
`comparison_sites=` sequence of BatchSite objects. This publishes one workbook
at `excel/regional_hydrology_consolidated.xlsx`, with the data dictionary.
The original calculation CSV/JSON and diagnostic artifacts remain sealed;
`integration_evidence_manifest.json` preserves the exact manifest cited by the
report, and the final integration manifest binds the evidence and workbook.
The completion marker is still written last; failure during reporting does not
publish a partial project. To reproduce the legacy standalone project layout,
use `--report-format legacy` or `run_project(config_path, report_format="legacy")`.
The existing data_dictionary configuration controls only that legacy layout.
The standalone native-report and batch exporters remain available.

To generate a separate combined review workbook from an already completed
(sealed) source project, use:

```python
from pathlib import Path

from ryan_library.orchestrators.hydrology.regional_consolidated import export_consolidated

workbook = export_consolidated(
    Path("reviewed_project"),
    Path("consolidated_review"),
)
print(workbook)
```

In a Python project workflow, pass the path returned by `run_project(config)`
as the first argument. The second argument must be a new directory outside the
sealed project. The original project remains unchanged, including its audit
workbook; only the consolidated workbook is the combined review deliverable.
To reproduce a previous comparison selection, pass the same reviewed `sites=`,
event choices, radius and frequency basis to this API. It does not reload the
project's regional-selection sidecar.

Default comparisons use the native Pilbara inputs and confirmed typical-region
evidence only. Supply reviewed `BatchSite` records with documented regional
evidence for additional regions, using `comparison_sites=` in the project API or `sites=` in the separate export API. For separate export use optionally `methods=`,
`aris=`, `nearby_km=`, and `basis=`. Site identifiers must exactly match the
project, valid shared geometry values must agree, and held geometry cannot acquire region
evidence. The JSON wrapper supports the reviewed selection file described below.
Non-Pilbara methods require their own regional evidence and, where applicable,
qualified historical rainfall. Default mode calculates applicable candidates; explicitly selected or
nearby comparisons remain comparison-only. No region is inferred from a
coordinate or missing metadata. Do not set an event basis without evidence.

| Existing information | Consolidated sheet |
| --- | --- |
| Project regional summary, Flavell and RFFE summaries, batch results | Regional Flow Summary and one event-level Flow Results audit |
| Batch charts and plot data | Flood Frequency Charts, linked directly to Flow Results |
| Project method inventory and batch catalogue | Method Catalogue |
| Batch published limits and individual event checks | Method Applicability |
| Project held screening and batch failures | Flow Results, with original status, reason and source trace |
| Project and batch trace | Calculation Trace; equal method-wide intermediates retain the batch event list |
| Project and batch references | References; exact batch references grouped with original contexts |
| Both data dictionaries | Data Dictionary, built from final sheet schemas |
| Project inputs, detailed equations, RFFP diagnostic, RFFE requests and provenance | Catchments, Rainfall Inputs, existing applicable Flavell sheets, Method notes, Optional RFFP Max, RFFE Requests and Provenance |

A matching catchment, method and original event must agree in numeric peak flow
and annual probability (including blank versus numeric). Otherwise publication
fails rather than substituting one workflow's result. Distinct status,
qualification and source fields are retained. Method notes now documents the non-Pilbara Flavell and available ARR1987 calculation branches, symbolic equations, parameter definitions, event coefficients, node factors and interpolation rules; shared ARR1987 branches are listed together. The dedicated Pilbara sheets remain. Method Applicability retains the screening ranges without repeating them in Method notes. These are documentation of implemented comparison kernels, not new method approvals. The flood-frequency chart uses actual, unrounded annual probability
and excludes unknown probabilities and unavailable flows, not nominal event
labels. The diagnostic RFFP maximum is not plotted as an independent flood
estimation method.

The consolidated output includes a SHA-256 manifest; all original source
artifacts remain authoritative. Native desktop Excel, supported Windows
runtimes and independent engineering acceptance remain separate gates. No design
flow is automatically adopted.

### Reviewed regional selection (Step 3)

For the default consolidated project workflow, add the optional `regional_selection`
reviewed input to the project JSON, using the existing `path`, `sha256`, and
`review_evidence` fields. This is an input to Python, not an editable workbook
sheet. It cannot be combined with the legacy report or explicit `comparison_sites`.
The file uses `regional-selection-v1`:

```json
{
  "schema": "regional-selection-v1",
  "nearby_km": 10,
  "sites": [
    {
      "catchment_id": "Example-A",
      "regions": [
        {"name": "leinster", "source": "Reviewed map and delineation reference", "covers_catchment": true, "distance_km": 0},
        {"name": "arid_interior", "source": "Reviewed ARR1987 boundary reference", "covers_catchment": false, "distance_km": 5}
      ],
      "leinster": {"physical_class": "representative_incised_channel", "physical_reference": "Reviewed field and imagery evidence"}
    }
  ]
}
```

Illustrative only: no default geographic distance, region, or physical class is
assumed. Provide exactly one record per sealed catchment; use `regions: []` for
unassessed or held geometry. Do not add physical inputs to held sites. Review full
polygon coverage and nearest boundary distance using the original study area
and source edition; the existing `regional_methods.map_regions` API can measure
reviewed polygons in a common metre CRS. A crossing or touching extent with zero
distance but incomplete coverage is nearby, including at zero radius. A missing
region assessment is **not** evidence of being outside. ARR1987 catalogue region
IDs are distinct from the Flavell study-area IDs. Native typical Pilbara
classification and supplied Flavell Pilbara coverage must agree.

Optional site properties (only supply independently reviewed information):

| Property | Required review fields |
| --- | --- |
| `arr1987` | `physical_class`, `physical_evidence`; `mar_basis` and `mar_source` for historical MAR; `clearing_percent` where the branch requires it. MAR value comes from the sealed catchment CSV. |
| `leinster` | `physical_class`, `physical_reference`; `missing_slope_reason` only when slope really is unavailable; no substitution for a supplied EAS. |
| `kimberley` | `physical_class`, `physical_reference`, `study_region` (reviewed northern, central or southeastern Kimberley ID). |
| `wheatbelt` | `soil`, `clearing` (three disjoint percentages for agricultural, other and unknown), `history`, `storage`, `physical_reference`; optional `growth` (`semi-log` or `log-log`, independently reviewed). |

Use the physical classification codes required by the existing method screens
and Method Catalogue; absence is not acceptance. Shared geometry and MAR are
taken from the sealed catchment handoff, not duplicated in this file. Qualified
historic IFD inputs use the existing `historical_ifd` manifest and raw receipt
entries. Replay the pinned ARR87 curves with the existing receipt/node/duration
checks: exact PRM durations, Kimberley 24-hour events, and Wheatbelt 12-hour
events and 24-hour screening depth. Missing exact curves block affected
events; modern IFDs, reference-only receipts and unverified nodes cannot substitute.
Retain the source receipt's explicit historical freshness policy. No network
requests or fabricated rainfall values.

The **Method Applicability** sheet begins with one selection decision per
catchment and each of the 32 available local method variants, followed by the
existing source limits and event-specific checks. Distinguish full coverage
from proximity, missing input/physical/scope refusals, unsupported events,
partial calculation, missing geography and outside-radius exclusions.
The **Flow Results** sheet keeps nearby calculations explicitly labelled,
with source event identities; nearby peaks are not included in the headline
summary or frequency charts. All estimates remain comparison-only. The pinned
selection file is copied into the sealed project evidence, and the workbook
records the selection and qualified inputs in Provenance. Existing external RFFE
and optional Pilbara RFFP diagnostics remain separate from the 32 local variants.
Existing held screening traces are not automatically converted into calculated
flows: conflicting records fail closed. Until actual study-region polygon evidence
is reviewed, no automatic geographic assignment from a centroid is performed.

For a read-only diagnostic of candidate regional polygons, see the
[candidate boundary review guide](methods/regional-boundary-review.md).
It documents the independently pinned catalogue, overlap and trial-proximity
audit, and the distinction between candidate evidence and reviewed method
selection. Candidate polygons cannot activate or exclude calculation methods.
