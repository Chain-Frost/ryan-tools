# Storm sensitivity, project criteria and report reconciliation

| Field | Value |
| --- | --- |
| Status | In review, synthetic evidence only |
| Owner | Unassigned |
| Created | 2026-12-20 |
| Updated | 2026-12-20 |
| Next review | 2026-12-27 |
| Baseline | Ryan Tools main 57fd77d8, branch feat/ensemble-review-evidence |
| Scope | Optional Python APIs. Existing RORB and TUFLOW selection, summaries, scripts and MCP tools are unchanged. |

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
at 7f995bf4. Preserve their history and compare final source changes before adoption.
The transfer omits the incubation CLI. The destination adds model adapters, paired
ranking methods, review tables and shared verified Excel export.

20 December 2026. Linux CPython 3.12.16, Ruff 0.16.6 and strict Pyright. The focused
source suite passed 60 checks with existing RORB and POMM tests. The locally built
partial wheel passed all 43 new tests. The base library came from the 26.12.20.5
wheel. Use hosted CI for a full build. An independent enumeration of 729 synthetic
plans verified 4,374 individual omission results using sums and extrema.

```sh
python -m pytest -q tests/functions/hydrology/test_storm_robustness.py tests/functions/test_engineering_review.py tests/functions/test_project_criteria.py tests/functions/test_report_reconciliation.py tests/functions/tuflow/test_pomm_utils.py tests/scripts/promoted_scripts/test_rorb_ensemble_reader.py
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
