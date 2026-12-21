# WA regional flood comparisons

Use the [generated reference](methods/regional-reference.md) for method IDs, equations, applicability limits, units and numerical conventions. These are comparison results. The engineer decides which methods and estimates to adopt. Geographic eligibility alone does not establish calibration or project suitability.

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

The [shared workbook exporter](../ryan_library/functions/excel_export.md#engineering-workbooks) verifies saved tables before publication. Use a new filename on a filesystem supporting hard links. The chart uses unrounded annual AEP in percent. Source ARI remains the equation input. Methods with unresolved frequency conventions stay off the chart unless the caller supplies a documented basis. Historical ARR87 inputs must retain their calibration vintage.

## Reviewed projects and RFFE

Use [run_regional_hydrology.py](../ryan-scripts/hydrology-python/run_regional_hydrology.py) with a reviewed configuration. The [integration example](../tests/orchestrators/hydrology/regional_integration/test_workflow.py) constructs one from synthetic data. This workflow retains its method holds, specialised audit workbook and completion manifest. The batch API supports additional comparison equations independently.

Pass `external=project_rffe_points(project_directory)` to the workbook call after importing the helper from `ryan_library.orchestrators.hydrology.regional_batch`. It checks the completed project's records against the native run and returns only imported RFFE points. Supply the same catchment identifiers. Inspect the linked native records for intervals and missing events. Keep project records and hashes together. A hash checks consistency and does not authenticate a provider.

The [RFFE client](RFFE.md) owns service requests. The offline review command `python -m ryan_library.functions.hydrology.rffe_review review --help` describes the separate receipt-based handoff. Use `--replay-raw` to compare captured responses against native CSV via the installed parser. The historical HTTP receipt workflow still blocks live acceptance. Never submit project inputs during a test.

## Scope and maintenance

The [source revision](https://github.com/phantom-branch/improvement-opportunities/tree/fd5678b9bbadc4e5c1e9a43c934456cfb3e8c473) retains the original source reviews and the optional [native terrain bridge](https://github.com/phantom-branch/improvement-opportunities/tree/fd5678b9bbadc4e5c1e9a43c934456cfb3e8c473/docs/tools/catchment-characterisation). Use the reviewed external bridge only in its supported environment. Supply REGIONAL_GRASS and REGIONAL_BRIDGE_DIR for its optional test. Avoid installing both distributions into the same Python environment because their regional module paths overlap.

Regenerate the manual from the repository root with `python -m ryan_library.orchestrators.hydrology.regional_manual`. Append `--check` to check for drift. Track adoption in [#406](https://github.com/Chain-Frost/ryan-tools/issues/406) and independent engineering outstanding items in [#41](https://github.com/phantom-branch/improvement-opportunities/issues/41).


## Sealed project workbook layout

The existing project-report wrapper `export_regional_flow_report.py` presents the approved regional layout from [improvement-opportunities #42](https://github.com/phantom-branch/improvement-opportunities/pull/42), merged at `802fba0e60e0016e29eb705f9432b167f5b67b88`. The first sheet is Regional Flow Summary, followed by applicable Flavell equation/trace sheets, method notes, references and complete audit tables. The RFFE inputs retain reciprocal annual AEP; published Flavell ARIs retain their original basis. Matching display labels do not establish identical probabilities. No calculation is repeated at report export.

The maintained writer uses the shared ExcelExporter and WorkbookOptions for literal text, staged no-overwrite publication and a round-trip check of the original values and review layout. The specialised formatting and optional report data dictionary remain report-specific. The multi-method comparison batch remains distinct; this presentation does not restrict its 32-method catalogue. Native desktop Excel outline and visual review remain unperformed.

## Consolidated project workbook (opt-in)

For engineering review, the new combined workbook retains the reviewed project
layout and the regional method comparison evidence in one deliverable. Generate
it from a completed (sealed) project, not by copying values between XLSX files:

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
The standalone project and batch exporters are unchanged while this candidate
undergoes review.

Default comparisons use the native Pilbara inputs and confirmed typical-region
evidence only. Supply reviewed `BatchSite` records with documented regional
evidence for additional regions, using `sites=`, and optionally `methods=`,
`aris=`, `nearby_km=`, and `basis=`. Site identifiers must exactly match the
project, native inputs must agree, and held geometry cannot acquire region
evidence. Default mode calculates applicable candidates; explicitly selected or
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
qualification and source fields are retained. Non-Pilbara comparison methods
retain their existing calculation trace and source references; the existing
dedicated symbolic detail sheets are supplied for the reviewed Pilbara
regressions. The flood-frequency chart uses actual, unrounded annual probability
and excludes unknown probabilities and unavailable flows, not nominal event
labels. The diagnostic RFFP maximum is not plotted as an independent flood
estimation method.

The consolidated output includes a SHA-256 manifest; all original source
artifacts remain authoritative. Native desktop Excel, supported Windows
runtimes and independent engineering acceptance remain separate gates. No design
flow is automatically adopted.
