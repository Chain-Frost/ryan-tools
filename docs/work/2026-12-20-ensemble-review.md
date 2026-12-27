# Storm sensitivity, project criteria and report reconciliation

| Field | Value |
| --- | --- |
| Status | Software validation in progress, synthetic evidence only |
| Owner | Unassigned |
| Created | 2026-12-20 |
| Updated | 2026-12-22 |
| Next review | 2026-12-27 |
| Baseline | Ryan Tools main 57fd77d8, branch feat/ensemble-review-evidence |
| Scope | Optional Python APIs. Existing defaults are unchanged. Planned delivery review is optional. |

## Independent choices across reports — 2026-12-22

Follow-up to #480 and #488. The nine scripts accept the same statistic, event and
ranking choices. The [selection guide](../../ryan-scripts/TUFLOW-python/README.md#choosing-a-storm-or-raster-statistic)
and `tests/functions/tuflow/test_peak_selection_matrix.py` share a ten-member example with PyRORB.
Test the calculated value and the real event separately, including an absent event and a reversal
of the winning duration. Keep native RORB verification and calibration outside this change.
The guide includes a four-duration worked example and an exclusive-create CSV comparison of four statistics.
Check [#491](https://github.com/Chain-Frost/ryan-tools/pull/491) for installed-wheel evidence. Reconcile all three choices with #356 before integrating it.

## Ensemble statistics — 2026-12-21

The [calculation standard](../ENGINEERING_CALCULATION_STANDARD.md#ensemble-statistics-and-event-selection)
records the scalar API, selection rules, population policies and existing reporting conventions.
Branch `feat/ensemble-statistics` starts at `d0c1e3dd`. Review the Windows reports on the PR for
the exact tested revision. The comparison tests cover reversed duration rankings, missing members,
tie handling, zeroes, weights, report provenance and raster source selection. No calibration changes.
#480 merged as `5669ce51`. The [wrapper options](../../ryan-scripts/TUFLOW-python/README.md#choosing-a-storm-or-raster-statistic)
and [RORB settings](../../ryan-scripts/RORB-python/README.md#peak-summaries-and-hydrographs) expose
existing defaults and explicit alternatives. Test copied scripts against an installed wheel.
Keep the GeoTIFF provenance call and both median ranks when reconciling the raster work in #356.

## Check a delivery before exporting results

The delivery review extends the [run, GIS and map checks](https://github.com/phantom-branch/improvement-opportunities/pull/81)
and [performance ledger](https://github.com/phantom-branch/improvement-opportunities/pull/83).
It is opt-in. Existing unguarded exports do not verify attempts. Treat a match as evidence
for the stated check only. The project reviewer owns the run scope, input provenance,
units, vertical datum, transformation choices and issue decision.

### Reproduce the failed retry

Run in a writable directory with no existing delivery.xlsx. The result was produced by
attempt A. Attempt B superseded it and failed. The workbook retains a Hold row even
though a result exists and its digest is correct.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from ryan_library.functions.engineering_review import write_review_workbook
from ryan_library.functions.file_verification import hash_file
from ryan_library.functions.tuflow.population_review import (
    Attempt,
    PeakKey,
    PopulationPlan,
    Receipt,
    population_table,
)

with TemporaryDirectory() as folder:
    root = Path(folder)
    run = "Existing_01p_0060m_TP04"
    old, retry = root / "A" / f"{run}.tlf", root / "B" / f"{run}.tlf"
    old.parent.mkdir()
    retry.parent.mkdir()
    old.write_text("Simulation FINISHED", encoding="utf-8")
    source = root / f"{run}_POMM.csv"
    source.write_text("synthetic evidence", encoding="utf-8")
    receipt = Receipt("A", source, hash_file(source).hex())
    retry.write_text("Aborted", encoding="utf-8")
    plan = PopulationPlan(
        "P1",
        (PeakKey(run, "Outlet", "Flow"),),
        (Attempt(run, "A", 1, old, 0), Attempt(run, "B", 2, retry, 1)),
        (receipt,),
    )
    raw = pd.DataFrame([{"internalName": run, "Location": "Outlet", "Type": "Flow", "path": source, "AbsMax": 0.0}])
    tables = {"Population": population_table(plan, raw)}
    assert tables["Population"].loc[0, "review_status"] == "Hold"
    write_review_workbook(Path("delivery.xlsx"), tables)
```

Freeze the approved plan before discovery. For each TCF revision, scenario, AEP,
duration, TP and variant, use the exact internal run name and one PeakKey per required
location and type. Preserve unique launch references and primary logs in separate
directories. Supply the complete execution history, including aborted retries. Use
increasing positive launch sequence numbers within each run. A missing exit code
is unverified. Capture the producer reference and SHA-256 for each immutable result
at production time. A digest taken later from an unverified file cannot establish its
producer. Archive prior files separately when paths are reused.

Pass `population=plan` to `export_mean_peak_report`, `export_median_peak_report` or
`run_peak_report_workflow` in `ryan_library.orchestrators.tuflow.pomm_max_items`.
Plan for **all** returned rows after discovery and location filtering. Supply
`include_data_types=("POMM",)` to limit discovery to POMM. For
`ensemble_assessment.assess_tuflow`, plan for the selected discharge type only.
A hold raises ValueError before the exporter runs. Processor errors still stop the
batch. To diagnose a hold, use population_table on the unsummarised aggregate.
No current-runner schema or inference from file timestamps is required. The caller
must establish that the history is complete and applies to this revision.

### Screen adjacent design peaks by percent AEP

Use the [IMP10-D control](https://github.com/phantom-branch/improvement-opportunities/pull/98)
with one scheduled peak per event. The caller must establish a common scenario,
duration, variant, units and peak-selection rule. Use one location and one
quantity per plan. Do not pass EY, ARI or the individual members of a TP ensemble.

```python
from ryan_library.functions.tuflow.population_review import event_order_table

tables["Event order"] = event_order_table(
    plan, raw, aep_percent={"A": 20, "B": 5, "C": 1},
    scenario="Existing", duration_min=60, unit="m3/s",
)
```

Use a matching three-run plan and raw rows here. The existing launch and receipt
checks run before comparisons. A missing middle run stops the screen. Flow values
10, 20 and 18 give an increase of 10 followed by a reversal of 2 (signed change
−2). Investigate the pair using the population sheet and source evidence. An exact
tie is reported separately. This diagnostic sets no tolerance and leaves peaks
unchanged. The existing review workbook accepts both sheets together.

### Combine evidence in one workbook

Build a dictionary of the tables below, then call `write_review_workbook(new_path, tables)`
once. Use separate sheet names for each map. Store reports privately because they
can contain local paths and review details.

| Table | Inputs and interpretation |
| --- | --- |
| Population | `population_table(plan, raw)` keeps duplicates, missing keys and unplanned results. Distinguish result rows from unique runs. |
| Attempts and Exceptions | Use `tables.update(performance_tables(plan, project="Demo", attempts=attempt_csv, exceptions=exception_csv, master=("M2", snapshot)))` from `ryan_library.functions.tuflow.performance_review`. Use the [IMP-021 schemas](https://github.com/phantom-branch/improvement-opportunities/tree/ddb23bc80e1d68b2e37064f7dc56935e090623cb/templates/model-performance) for a single project and plan. |
| GIS | `gis_delivery_table(project, schedule)` compares persistent IDs, exact paths, provider, table or band and EPSG with the scheduled local data. Include standalone data with `in_project=False`. |
| Afflux | `afflux_table(diff, transitions, controls, tolerance_m=0.0)` checks independent zero-based cell controls. Specify signed proposed minus existing in metres, a separate +99 or -99 validity code, or neither for unknown. NoData is distinct from zero. |
| Extent | `extent_table(depth, mask, polygons, cutoff_m=0.125, expected_area_m2=400, tolerance_m2=0)` checks the inclusive raw depth threshold, coverage, valid value-1 polygons, centre agreement and areas. These numbers apply only to the synthetic example. |

Supply one plan-scoped frozen master worksheet, default Log Summary, with Runcode,
orig_log_path (absolute) and Final_RunTime (hours) in row one. Worksheet numbers
are one-based. Extra unmapped rows stop the review. Missing master evidence holds
the affected rows. Use exact archived log paths or unambiguous relative suffixes.
Only compare verified positive clocks under identical build, host, execution
profile and workload. Positive change means slower. An unresolved current exception
remains on hold even when a calculation succeeds. Review historical decisions separately.

The spatial functions are in `ryan_library.functions.delivery_spatial`. Supply
`LayerRequirement(layer_id, source, epsg, table="A")` for a GeoPackage vector table
or omit table for a local TIFF. Use authorised paths only. QGIS rendering, styles,
filters, attachments, band use and vertical controls require native review. Supply
`AffluxControl(row, column, rise_m, transition=None)` independently of the output.
For north-up projected metre extents use a binary 0/1 mask and one polygon layer.
Use `sieved=True` only after independently confirming the processing receipt and
expected filtered footprint. The check reports changes from the raw threshold
without reproducing the sieve. Record omissions, settings and independent decisions
under [the project follow-up](https://github.com/phantom-branch/improvement-opportunities/issues/76).


### Compare terrain and flood extent revisions

For aligned, single-band rasters, calculate terrain volumes and wet area
transitions independently or together. The paired result can be added to
the same review workbook as the separate extent and polygon checks.

```python
from pathlib import Path
from ryan_library.functions.delivery_spatial import raster_change_table

tables["Changes"] = raster_change_table(
    terrain=(Path("ground_old.tif"), Path("ground_new.tif")),
    depth=(Path("depth_old.tif"), Path("depth_new.tif")),
    cutoff_m=0.125,
)
```

Use north-up projected metre grids with unscaled band units of `m`. Supply
a matching `vertical_datum` dataset tag on both terrain sources. Confirm
the survey references, event, model inputs and threshold independently.
The example threshold only illustrates the inclusive depth comparison.

The output contains one row per observed combination across the grid.
Area is the projected cell area times the count. A revised level 0.5 m
lower over six 2 m × 3 m cells gives −18 m³ of signed cut. Sum signed
volumes for net change over common terrain coverage. Missing elevations
give blank volumes. Depth NoData and invalid masks give unknown transitions,
with each side's wet or dry state retained where available. Equal wet area
totals can hide wetting and drying in different places. Co-occurrence with
earthworks does not establish causation. Omit `terrain` for depth alone,
or omit both `depth` and `cutoff_m` for earthworks alone.

## Compare two revisions

[Dependency roles](https://github.com/phantom-branch/improvement-opportunities/pull/61) and
[report links](https://github.com/phantom-branch/improvement-opportunities/pull/63) come from
improvement-opportunities at 6b74a25b. Ryan Tools reuses the same structured CSV reconciliation
and verified Excel exporter as the assessment below. Run this example in a directory
without an existing revisions.xlsx.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from ryan_library.functions import dependency_revisions as inputs
from ryan_library.functions import result_revisions as results
from ryan_library.functions.engineering_review import revision_tables, write_review_workbook

rain = inputs.Role("Existing 1%", "rainfall")
before = inputs.Record(role=rain, source="rain.csv", sha256=None, active=True, evidence_ref="A ledger 3")
after = inputs.Record(role=rain, source="rain.csv", sha256=None, active=False, evidence_ref="B ledger 6")
inventory = inputs.compare_revisions(baseline="A", candidate="B", expected=[rain], before=[before], after=[after])
with TemporaryDirectory() as folder:
    old, new = Path(folder) / "a.csv", Path(folder) / "b.csv"
    header = "item,kind,location,scenario,run_id,quantity,aep_pct,value,unit,reference\n"
    for path, run in [(old, "TP1"), (new, "TP2")]:
        path.write_text(header + f"Q1,peak,North,Existing,{run},Flow,1,25,m3/s,peaks row 2\n", encoding="utf-8")
    review = results.compare_revisions(
        old,
        new,
        previous_revision="A",
        current_revision="B",
        expected_items=["Q1", "Q2"],
        previous_links={"Q1": ("Table 2",)},
        current_links={"Q1": ("Table 3",)},
    )
assert review.missing == (("A", "Q2"), ("B", "Q2"))
assert review.affected == {"Table 2": ("Q1",), "Table 3": ("Q1",)}
write_review_workbook(Path("revisions.xlsx"), revision_tables(dependencies=inventory, results=review))
```

Supply independent expected roles and stable result IDs required in both revisions.
An omitted result plan means unchecked coverage. Empty plans and empty extracts are refused.
Each missing or unexpected pair identifies the revision and item. A result absent in both
revisions creates two gaps and no invented change. `compared_items` counts the observed union. Inspect `missing`, `unexpected` and `unmapped` even if `affected` is empty.
Only map observed IDs. Resolve legitimate additions and removals against the issue schedule.
The workbook repeats each result once per reference per side, or shows a placeholder.
Filter differences to locate changes, including a new governing run with unchanged discharge.

Only use a successful inventory hash when its scope matches the reviewed dependency.
Blank means unknown. A digest cannot prove layer selection or model use. In this example,
the activation change remains visible alongside both missing hashes. Compare the two
sheets independently. Neither attributes result changes to a particular input.
For project adoption follow [the separate evidence checks](https://github.com/phantom-branch/improvement-opportunities/issues/64).
The synthetic checks in tests/functions/test_dependency_revisions.py and test_result_revisions.py
exercise coverage, provenance, report links and workbook read-back.

## Run the combined assessment

The [assessment workflow](../../ryan_library/orchestrators/hydrology/ensemble_assessment.py)
uses the RORB Parquet reader or TUFLOW peak report workflow. It writes a new workbook
with a summary, the duration rankings and every omission. Optional criteria and
extracts add case evidence and a side-by-side reconciliation. The last sheet defines
the columns. A missing optional section means that check was not requested.

Run this synthetic example from the repository root. The output file must be new.

```python
from pathlib import Path

import pandas as pd

from ryan_library.functions.project_criteria import Criterion, Observation
from ryan_library.orchestrators.hydrology.ensemble_assessment import AssessmentPlan, assess_rorb

fixture = Path("tests/fixtures/report-reconciliation")
example = Path("assessment-example")
example.mkdir()
records = [
    ("Existing", "Outlet", "1%", f"r{d}-{tp}", d, tp, t, value)
    for d, flows in [(30, [12, 5, 14, 8]), (60, [9, 9, 9, 9])]
    for tp, q in enumerate(flows, 1)
    for t, value in enumerate((0, q, 0))
]
source = example / "series.parquet"
pd.DataFrame(records, columns=["Model", "Location", "AEP", "RunID", "Duration", "TP", "Time", "Flow"]).to_parquet(
    source
)
rule = Criterion(
    rule_id="Q1",
    asset="Outlet",
    metric="flow",
    unit="m³/s",
    operator="<=",
    limit=10,
    clause="Illustrative rev 1",
    cases=("r30-1", "unavailable"),
)
observed = Observation(
    asset="Outlet",
    metric="flow",
    case="r30-1",
    unit="m³/s",
    value=12,
    source="series.parquet r30-1",
)
plan = AssessmentPlan(
    durations_min=(30, 60),
    tps=range(1, 5),
    criteria=[rule],
    observations=[observed],
    extracts=(fixture / "model.csv", fixture / "report.csv"),
)
result = assess_rorb(source, plan=plan, output=example / "review.xlsx")
print(result["Review summary"])
```

Expect two changed winner sets, no ranking disagreements, one breached rule, one
missing case and three extract discrepancies. Criteria and extracts are supplied
independently. The workflow does not infer which report rows correspond to run peaks
or parse arbitrary Word documents. Use extracts from the same reviewed project revision.

For TUFLOW call `assess_tuflow([results_directory], plan=plan, output=destination, flow_type="Flow")`
from the same module, inside a main guard for multiprocessing. The ordinary POMM
discovery and failed-input checks apply. Use `assess_peaks` for an existing peak table.
Supply a separate plan per scenario population where the schedule differs. RORB
hydrographs need stable run IDs and a single Method and CC setting if present.

## Review a complete storm plan

Use [review_peak_ensemble](../../ryan_library/functions/hydrology/ensemble_review.py)
before summarising away the individual runs. Supply the expected durations and temporal
pattern IDs independently. Check the inventory of sites, scenarios and frequencies first.
An entirely absent group cannot be detected from its own results. Split projects with
different plans before calling this function.

| Source | Cohort fields | Run fields | Discharge in m³/s |
| --- | --- | --- | --- |
| RORB | Model, Location, AEP | RunID, Duration in minutes, TP | PeakFlow from [calculate_peak_flows](../../ryan_library/functions/RORB/ensemble_analysis.py) grouped by all six identifiers |
| TUFLOW | trim_runcode, Location, aep_text, Type | internalName, duration_numeric in minutes, tp_numeric | AbsMax in the [POMM event table](../../ryan_library/functions/tuflow/pomm_utils.py) |

Keep POMM Flow, Structure Flow, Flow into Region and Flow out of Region separate.
For RLL_Qmx the aggregated Q row contains the magnitude of the signed maximum.
That value cannot recover a missing minimum. A Q row stays separate even where
all site and event identifiers match a POMM Flow record. Filter out levels,
velocities and volumes. Missing duration or TP metadata prevents comparison.

Use unique run IDs within each cohort and positive integer TP IDs. Preserve the source
frequency basis. Convert duration units explicitly before supplying RORB records.
Use only discharge in m³/s. An absolute extremum can represent reverse flow. Do not
interpret it as the positive maximum without checking the source.

The following synthetic example runs from the repository root with the candidate installed.

```python
from pathlib import Path

import pandas as pd

from ryan_library.functions.engineering_review import write_review_workbook
from ryan_library.functions.hydrology.ensemble_review import review_peak_ensemble

rows = [
    ("Existing", "Outlet", "1%", f"{duration}-{tp}", duration, tp, q)
    for duration, flows in [(30, [12, 5, 14, 8]), (60, [9, 9, 9, 9])]
    for tp, q in enumerate(flows, 1)
]
peaks = pd.DataFrame(rows, columns=["Model", "Location", "AEP", "RunID", "Duration", "TP", "PeakFlow"])
tables = review_peak_ensemble(peaks, model="RORB", durations_min=[30, 60], tps=range(1, 5))
write_review_workbook(Path("storm-review.xlsx"), tables)
```

The 30-minute arithmetic median is 10 m³/s, ahead of 9 m³/s by 10% of the leader.
Its representative peak is 12 m³/s. Removing either 12 or 14 individually reduces
the median to 8 and changes the winner to 60 minutes. Two of eight omissions change
the outcome. This is a diagnostic count. It gives no probability and supplies no
basis for discarding any run.

[The calculation](../../ryan_library/functions/hydrology/storm_robustness.py) retains
all ties. The upper-middle observation uses numeric TP order for equal peaks.
With ten observations the arithmetic median averages the fifth and sixth sorted peaks.
The representative peak is the sixth. If the middle peaks are 5 and 15 at one duration
and both 11 at another, arithmetic medians favour the latter and upper-middle peaks
favour the former. Report the adopted convention explicitly. Equal TP labels across
durations need not correspond to the same rainfall pattern.

## Assess planned cases and compare report values

Use [assess_project](../../ryan_library/functions/project_criteria.py) with a versioned
criterion and a complete case schedule. Keep source references with each observation.
The [criteria_table](../../ryan_library/functions/engineering_review.py) result can be
added to the tables above before writing the workbook. This example uses a fictional
threshold for verification only.

```python
from ryan_library.functions.engineering_review import criteria_table
from ryan_library.functions.project_criteria import Criterion, Observation, assess_project

rule = Criterion(
    rule_id="A1",
    asset="Bridge",
    metric="afflux",
    unit="m",
    operator="<=",
    limit=0.1,
    clause="Synthetic rev A §1",
    cases=("A", "B"),
)
value = Observation(asset="Bridge", metric="afflux", case="A", unit="m", value=0.15, source="example row 1")
tables["Criteria"] = criteria_table(assess_project([rule], [value]))
write_review_workbook(Path("combined-review.xlsx"), tables)
```

Case A fails, B is unverified and no governing case is nominated. No units are
converted. Existing culvert design rules continue to own hydraulic assessments.

Use [reconcile](../../ryan_library/functions/report_reconciliation.py) on two independently
prepared CSV extracts. See [model](../../tests/fixtures/report-reconciliation/model.csv)
and [report](../../tests/fixtures/report-reconciliation/report.csv) for the exact schema.
The key is item. References remain side by side. There is no implied rounding tolerance.
Word output requires python-docx, already in the development extra.
The installed command prints all findings as JSON. Omit `--word` for a read-only comparison.

```sh
python -m ryan_library.cli.report_reconciliation model.csv report.csv --word comparison.docx
```

Pass `--unit-aware` (or `unit_aware=True` in Python) to compare compatible registered units
only when item context and quantity agree. Original values and references remain unchanged;
unknown/incompatible units require review. The JSON and Word output show conversion evidence.
Without this option, the exact label/value comparison remains unchanged.

Exit 0 indicates agreement, 1 indicates differences and 2 indicates invalid input
or an output error. Existing Word files are never replaced.

```python
from ryan_library.functions.report_reconciliation import reconcile, write_review

folder = Path("tests/fixtures/report-reconciliation")
findings = reconcile(folder / "model.csv", folder / "report.csv")
write_review(findings, Path("comparison.docx"))
```

Expect three items requiring review out of five. The comparison cannot establish that
an extract accurately represents its source document. All example output paths must be new.

## Evidence and next action

Source candidates in improvement-opportunities are [#52](https://github.com/phantom-branch/improvement-opportunities/pull/52)
at e4c8cb09, [#51](https://github.com/phantom-branch/improvement-opportunities/pull/51)
at 7d0396fa and [#50](https://github.com/phantom-branch/improvement-opportunities/pull/50)
at 7f995bf4. All three merged before the combined assessment. Their implementation blobs match the reviewed revisions at incubation main a23010d3.
The initial transfer omitted the incubation CLI. Its command now lives in Ryan Tools. The destination adds model adapters, paired
ranking methods, review tables and shared verified Excel export.

20 December 2026. Linux CPython 3.12.16, Ruff 0.16.6 and strict Pyright. The focused
initial source suite passed 60 checks with existing RORB and POMM tests. The locally built
partial wheel passed all 43 new tests. The base library came from the 26.12.20.5
wheel. Use hosted CI for a full build. An independent enumeration of 729 synthetic
plans verified 4,374 individual omission results using sums and extrema.

```sh
python -m pytest -q tests/functions/test_assessment_workflow.py tests/functions/hydrology/test_storm_robustness.py tests/functions/test_engineering_review.py tests/functions/test_project_criteria.py tests/functions/test_report_reconciliation.py tests/functions/tuflow/test_pomm_utils.py tests/scripts/promoted_scripts/test_rorb_ensemble_reader.py
```

### Project review before adoption

1. Use the PR head on the branch above and an authorised complete ensemble. Record
   versions, source peak field, units, event labels and expected run IDs. Check both
   model adapters against the original peak rows. Investigate incomplete inputs.
2. Independently sort the runs, compare median and upper-middle rankings, check all
   ties and reproduce each changed omission from original records. Confirm ordinary
   model reports remain unchanged. Keep zero and missing cases distinct.
3. Compare an approved criterion schedule and manual results for equality, breach,
   missing evidence and tied cases. Reconcile two independently prepared extracts
   back to their model and report references. Inspect Excel and Word readability.
4. Record redacted results, unresolved differences and scope in the PR. Keep private
   inputs outside GitHub. No live model run is needed if authoritative results exist.

## Coincident depth and speed checks (IMP10-G)

Use original depth in metres and speed magnitude in metres per second. Each
single-band raster must have matching projected grid geometry, a common
`event` and `instant` in the dataset tags, and a `units` tag of `m` or `m/s`
respectively. Use an ISO instant with a UTC offset. Verify provenance before
use. A pair of separately calculated maxima cannot establish coincidence.
Keep display masking out of this check.

The limit below is synthetic. Supply a reviewed rule identifier, edition,
clause and limit for each project. Coordinates are zero-based row and column.

```python
from pathlib import Path
from ryan_library.functions.delivery_spatial import assess_depth_speed
from ryan_library.functions.engineering_review import criteria_table
from ryan_library.functions.project_criteria import Criterion

rule = Criterion(
    rule_id="Example v2", asset="Crossing", metric="depth times speed",
    unit="m2/s", operator="<=", limit=0.25, clause="Synthetic exercise",
    cases=("North", "South"),
)
review = assess_depth_speed(
    Path("depth.tif"), Path("speed.tif"), rule,
    event="E", instant="2026-07-02T09:05:00+08:00",
    cells={"North": (0, 1), "South": (0, 2)},
)
tables = {"Depth and speed": criteria_table([review])}
```

A depth of 0.5 m at 0.5 m/s meets this example limit exactly. A depth of
0.025 m at 20 m/s exceeds it even if a display filter hides the shallow cell.
NoData and masked cells remain unverified. Review the source paths, values
and case status in the existing engineering workbook. This is a point check
against one declared rule and cannot establish a complete hazard classification.
