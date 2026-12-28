# RT2-G — Roadway closure and AATOC (#92, #249)

## Sample spacing, 2026-12-23

RT25-D allows round-off from the two stored timestamps, subtraction and
declared maximum spacing, capped relative to the cadence. Tests cover regular
1, 5, 6 and 10-minute series, missing samples, reversed or duplicate times,
overruns and large clock offsets. Threshold comparisons and interval endpoints
are unchanged. Representative project checks remain under #249.

## RT7-B — Multiple road sites in one table (#249)

**2026-12-22, in review.** The Python API accepts one event per wide, UTF-8
tab-separated or comma-separated table with a common clock. Give each site
its own hydraulic columns and reviewed criterion. The example uses invented
values for testing, with minutes, discharge in m³/s, depth in m and velocity
in m/s. Replace each threshold and description with the applicable project
decision and its source.

```python
from pathlib import Path

from ryan_library.functions.hydrology.closure_adapters import ClosureSite, assess_closure_table
from ryan_library.functions.hydrology.closure_reporting import closure_summary_record
from ryan_library.functions.hydrology.roadway_closure import TrafficabilityPolicy

sites = {
    "East": ClosureSite({"discharge": "Q"}, TrafficabilityPolicy("discharge", 5, "East test", magnitude=True)),
    "West": ClosureSite(
        {"depth": "H", "velocity": "V"},
        TrafficabilityPolicy("depth_velocity", 0.5, "West test", magnitude=True),
    ),
}
results = assess_closure_table(
    Path("roads.tsv"), sites, time_column="min", time_unit="min",
    column_units={"Q": "m³/s", "H": "m", "V": "m/s"},
    delimiter="\t", max_gap_hours=0.5, no_data_values=(-999.0,),
    scenario="Design", aep="01p", duration="0060m", tp="TP01",
)
for result in results.values():
    print(closure_summary_record(result))
```

The time unit and hydraulic column units are explicit caller declarations, not
inferred from headers or values. Equivalent labels and supported alternative
scales (e.g. L/s, cm, km/h) are converted before calculation. Supply exactly
one of `time_unit` and the legacy `time_to_hours`. If supplied, `column_units`
must cover exactly the selected hydraulic columns; otherwise they retain the
legacy SI assumption. Thresholds and maximum supported gap remain in
canonical units, while no-data markers apply to original source values.
Each site's typed input-unit evidence records source column, declared label
(or unknown for legacy assumptions), effective unit, and conversion factor
once; detailed `closure_records` includes this evidence without changing the
legacy summary or sampled-state schema. AATOC frequency bases still require
an explicit semantic choice; they are not physical unit conversions.

With samples at 0, 30 and 60 minutes, zero endpoints and middle values
Q = −10, H = 1 and V = −2, linear interpolation gives East 0.5 h and
West 0.75 h. Each site uses distinct columns. Only selected columns are
parsed as numbers. A missing column, invalid observation or excessive gap
rejects the whole assessment. Existing PO wrappers keep their defaults.

The 55 focused closure and annualisation tests passed on Linux Python 3.12,
along with Ruff, strict Pyright and a verified wheel build. Check actual site
criteria and clock support against an approved project before adoption.
Keep the independent [road review](https://github.com/phantom-branch/improvement-opportunities/pull/89)
and [observed closure checks](https://github.com/phantom-branch/improvement-opportunities/pull/98)
in Improvement Opportunities. Next review 2027-01-03 under #249.

## Earlier delivery status — 2026-12-20

**Status:** CSV and verified PO snapshot input merged. Site-specific adoption remains open.

**Next review:** 2027-01-03 or when the specified evidence or owner decision becomes available.

#377/#379/#380/#381 formally merged via #387 at `3c97400c`; #92 closed. Preserve legacy sampled default, actual source-health and incomplete/censored protections. #249 remains open for additional formats; local thresholds, tail and trafficability choices require explicit site inputs, not inferred defaults.

The current snapshot contract follows. Earlier planning and acceptance records are retained as history.

### Verified PO Parquet snapshot input (#249)

The interval wrapper can read a trusted PO Parquet snapshot using
`--po-parquet-snapshot` or the editable `PO_PARQUET_SNAPSHOT` setting.
The native-CSV workflow remains the default. Source freshness, loaded-member
integrity, original source provenance and PO processor health are required.
Interval and explicit annualisation policies, including declared cohort
completeness, use the same calculations and protected publication as native
input. See the [TUFLOW wrapper guide](../../ryan-scripts/TUFLOW-python/README.md#pomm-peak-and-closure-duration-dashboards).

The copied wrapper was exercised on the native TUFLOW tutorial example using
both input routes. Stale and partially rejected snapshots, and mixed input
options, were exercised separately. [#444](https://github.com/Chain-Frost/ryan-tools/pull/444) merged.
An installed combined wheel reproduced six Module 09 events and seven intervals from the same six PO
files. The CSV and snapshot routes produced byte-identical CSV and Parquet reports. Trafficability,
frequency and tail choices remain under the existing project acceptance gates.

## Historical evidence (prior checkpoints)

| Field | Value |
| --- | --- |
| Status | Active; staged independent calculations; no engineering acceptance yet |
| Owner | RT2-G |
| Updated | 2026-12-02 |
| Next review | 2026-12-09 |
| Baseline | Main 575409ad2a3f0be69ebdd052b54b8fd4aeec2480 |
| Coordination | #240, RT2-F (#229), RT2-C (#194) |

## Calculation contract

The existing PO workflow and #215 population semantics remain unchanged. Its
legacy method counts strict exceedance samples and multiplies by the inferred
first distinct timestep, including both endpoints. It is not interval integration.

New generic intervals use hours, strict greater-than (equality is open), finite
strictly increasing times, finite values and a caller-declared maximum supported
gap. An explicit None accepts adjacent spacing without asserting expected sample
completeness. Missing/nonfinite values and gaps exceeding the support limit are
rejected, never interpolated. Linear crossing and previous-sample hold are
separate methods. No extrapolation outside the observed window. Endpoint-censored
intervals give observed lower bounds; unknown onset/reopening is None. A closed
singleton has a zero-duration censored interval; an open singleton has none.
Equality between two closed periods separates the periods even at a shared
boundary timestamp.

The generic sampled-count helper documents the established metric; the existing
vectorised pandas pathway remains authoritative for the legacy workflow. Do not
replace its grouping, source validity, zero-versus-unusable or export behaviour.

## Acceptance gates and next work

- G1: generic interval core and analytical tests, strict validation; Python 3.11,
  Ruff and strict typing pending exact-head evidence.
- G2: trafficability policy and tabular/PO adapters; use supplied hydraulic state,
  no duplicate culvert solver or authority thresholds. Preserve six PO grouping keys.
- G3: explicit event-rate/AEP interpretation and tail assumptions; no default
  annualisation method claimed to be workbook-equivalent.
- G4: report calculated result objects and safe static figure outputs.
- G5: generic adapter contract plus integration with existing PO ingestion.
- Workbook verified from owner upload; exact integration and the rare-tail
  formula defect are recorded below. Explicit site-specific extrapolation
  remains required.
- RT2-F owns performance; RT2-C owns shared publication. Interface proposal posted
  on #240. Do not change shared closure orchestrator before agreement.
- Coordinator to reconcile shared documentation indexes and formally merge the
  stack after final review; no direct main merge.

## G2/G5 checkpoint

HydraulicSeries and EventIdentity accept supplied SI hydraulic states. All
thresholds are caller-specified. Magnitudes are opt-in; explicit Boolean
compound rules use previous-sample hold. Depth-velocity crossing uses the
sampled product, not separately interpolated fields. The generic CSV adapter
accepts explicit column mapping, time scaling and no-data markers. The PO
adapter retains the six grouping keys and yields unusable events with errors.
One measurement per group is supported; aligned multivariate states can be
supplied directly. Missing source files/cadence require upstream evidence.
Existing processors, orchestrators and exports remain untouched. Synthetic
legacy parity and dry/invalid event tests are provided, not yet executed.

## 2026-12-03 — Native PO fixture acceptance extension

The owner pointed to the existing pinned test-data submodule. No new dataset,
private hydrographs or submodule update is required for this bounded replay.
Its revision b7fca6986abb870564452c6ed8f886461e2e8a10 includes 43 native PO CSVs.
Six Module 09 tutorial simulations cover 1%, 2%, 5% AEP and one/two-hour storms;
each contains 181 flow samples at Loc1_L (1,086 samples total). Raw CSV values
were independently read via the authenticated connector. The separate
segment-wise threshold-crossing calculation gave these reference results:

| AEP | Storm hours | Sampled 50 m3/s (h) | Linear 50 m3/s (h) | Periods | Linear 1 m3/s (h) |
| --- | --- | --- | --- | --- | --- |
| 1% | 1 | 0.633346 | 0.6361423275449206 | 1 | 2.416038924230554 |
| 1% | 2 | 0.816683 | 0.8188927404903472 | 1 | 2.315991902089972 |
| 2% | 1 | 0.500010 | 0.511183582740752 | 1 | 2.393803440598786 |
| 2% | 2 | 0.683347 | 0.6758992407377385 | 1 | 2.2830974352756623 |
| 5% | 1 | 0.150003 | 0.14123356092140393 | 1 | 2.3620724720462545 |
| 5% | 2 | 0.316673 | 0.3097574619321163 | 2 | 2.249686546199905 |

All six close at the final sample for the 1 m3/s test criterion. None closes at
100 m3/s. The last 50 m3/s case has two distinct periods and longest duration
0.1689267905326357 h. These are test thresholds, not adopted trafficability policy.

Added a six-case regression exercising the maintained BaseProcessor, processed
PO adapter, legacy sampled calculation and interpolated intervals at all three
thresholds, with source values checked against CSV and expected durations fixed
from the independent calculation. The files are genuine model results, but
not a full stochastic TP population or an independent engineering road policy.
The current hosted Python 3.11 execution is a separate gate; no test pass
is claimed before checking its result.

Prior #377 exact head fcbc053a: all seven CI jobs passed. Prior #379 exact head
2804f4d5: hosted tests and six of seven CI jobs passed; Policy failed at the
untyped csv.reader empty-default argument. Replaced that default by None and
explicitly reject an absent header.

Native replay follow-up: hosted run 47113293909 reached the original CSV but the
independent test reader failed on the trailing empty record. The new reference
reader ignores empty CSV records, matching the maintained parser; it still
requires all 181 observations. Replaced float-indexed pandas scalar access
with an explicit threshold-to-duration mapping and set absolute-only numerical
comparison tolerance. No change to the production PO processor or interval
calculation. Re-run exact-head CI before claiming native replay acceptance.

## Independent review follow-up — 2026-12-03

The PO adapter now accepts a BaseProcessor directly and consumes its existing
input_health, processed and rejected_samples evidence. Partial or failed
sources return an unusable source record, including when all values were
removed. Bare DataFrames require explicit source_complete=True after upstream
validity checking. This behaviour is confined to the new closure API; no PO
processor schema, default filtering, raw data, legacy sampled calculation or
other workflow is changed. Real PO-format regressions cover rejected first,
interior and final observations, wholly rejected input and unchanged processor
frames. Generic CSV source directory is derived from the actual file path.

## G3 checkpoint — annualisation

The candidate explicitly distinguishes the annual-maximum probability integral
from the event-rate integral. AEP is a fraction, never a percent. The former
computes an expectation for one annual-maximum event per year, not all event
closures. The latter integrates additive hours against exceedance event rate;
unique road closure hours also require absence of overlapping closure events.
Poisson conversion lambda = -ln(1 - p) is available only when selected and
requires p < 1. Trapezoids are exact for an assumed piecewise-linear curve in
the integration coordinate, not necessarily for the physical frequency curve.

Rare-tail endpoint duration at zero frequency is explicit (constant
continuation is one option, not a default). Frequent tail may be continued
linearly to a specified zero-duration cutoff, then assumed zero. Otherwise
uncovered tails are reported as incomplete, not a total AATOC. No extrapolation
is inferred from the workbook. Original points, assumptions, coordinate
units and per-range contributions are retained.

The ensemble selection requires a complete declared TP/frequency/storm grid,
refuses duplicates and censored events, and separates scenarios/locations and
policy provenance. Upper-middle TP or arithmetic mean is explicit; critical
storm maximises that statistic, ties choose the shortest storm. Input source
records remain available. Neither a representative TP nor a critical-duration
design envelope is asserted to be an unbiased expected-event estimator.

Analytical tests cover the integral of 10(1-p) = 5 hours/year, event-rate
and Poisson conversion agreement = 6 hours/year, partial tails, invalid
probabilities, complete cohort selection and missing TP rejection. Workbook formula reconciliation is recorded below; engineering tail policy remains explicit.

## 2026-12-03 — Workbook reconciliation

The owner uploaded the exact LFS object. Verified 172,793 bytes and SHA-256
a6986e5a5c549d79425a09d21d481d2a27e4c6508b48df54a497da01bb597c04.
Read the original XLSX ZIP XML formulas and cached numeric values without
editing/recalculating the workbook. Three visible sheets; no defined names.

The actual workbook integrates **annual maximum AEP**, not event rate:
C = 1 - A/100; D(next) = (B(next)+B(previous))*(C(next)-C(previous))/2.
Sum column D to obtain the workbook-labelled AATOC hours/year. The current
annual_maximum_aep basis with explicit points reproduces this directly.
The alternative J column is algebraically equivalent where finite; the
Chinnamon 300 m3/s case has a repeated zero-duration endpoint, so E52/G52/J52
and G53/J53 contain #DIV/0! while the primary D52 contribution is correctly zero.

Independent recalculation from the original cached A/B cells (math.fsum of
trapezoids) matches all 43 individual D contributions within 2.7e-15 h/year
and all six D totals within 7.2e-15 h/year:

| Sheet/cell | Cached hours/year | Rare duration hours |
| --- | --- | --- |
| AATOC-QLDexample D14 | 16.962199491499995 | 65 (fixed) |
| AATOC D11 | 9.177124947992386 | 69.42509902357703 |
| AATOC D23 | 13.615128572537566 | 75.02583953335338 |
| AATOC D35 | 6.329257222361424 | 66.85154132382662 |
| AATOC D47 | 7.728705896351146 | 69.74128301151264 |
| AATOC D59 | 1.8140912475039732 | 56.81832031911534 |

Workbook tails: all five WA curves assume 100% AEP at zero hours; QLD uses
74% at zero hours. All stop at 0.000001% AEP (= 1e-8 fractional AEP), so
the implementation reports the unintegrated rare tail rather than claiming
full coverage. No additional frequent tail is assumed in exact reproduction.
The rare terminal WA durations use FORECAST.LINEAR(A10,A3:A9,B3:B9) and its
four analogous row ranges: Excel's known_y is AEP (%) and known_x is duration
(hours), reversed relative to predicting duration from AEP. Independently
reproduced all five cached rare durations via statistics.linear_regression
using the reversed axes. This is a dimensional error, not an acceptable
engineering extrapolation. Correcting argument order alone yields endpoint
durations of 28.2742, 38.1727, 21.5949, 24.4283 and 8.97043 h, each below the
corresponding 1% duration; do not adopt that regression automatically either.
The QLD endpoint 65 h is an input, not the same regression. Keep explicit
physically justified endpoint assumptions or report an incomplete integral.
No change to production method defaults or forced adoption of the workbook
error.

Summary Closure Flows-DurExc contains supplied RORB exceedance duration,
critical storm, critical TP and low/high summary fields for 30 cases, not the
underlying TP-by-duration populations or their selection formulas. The source
does not establish median vs mean or a universal 0.3 m trafficability rule
(the 0.3 m is this workbook's project assumption). Existing explicit selection
options remain unchanged. Workbook agreement is for supplied inputs and
integration only, not validation of the originating hydrographs or tail policy.

Added compact workbook receipt JSON and 11 parametrized tests (six integral
and five forensic reversed-regression cases), without redistributing the binary
workbook or adding dependencies. Exact-head CI remains required. Prior #380
e81a9d1c had six of seven CI jobs pass; Policy failed due to an unannotated
candidate list. Added its concrete tuple annotation.

The independent review identified unknown generic CSV directory scope as an
ensemble mixing risk. CSV source directories now come from actual input
paths. AATOC selection rejects an absent directory/cohort scope and refuses
mixed scopes; in-memory sources may provide an explicit nonempty cohort
identifier. Added regressions for two separate directories with complementary
TPs, a valid same-directory cohort and missing scope. This changes only the
new AATOC selection API, not existing ensemble statistics.

## G4 checkpoint — reporting

Reporting consumes calculated ClosureAssessment and AnnualisationResult
objects; it does not rerun the calculations. JSON records contain event
summary, intervals, samples, original frequency points, contributions,
tail completeness and optional complete design selection records.
Figures show criterion and threshold, shaded closure periods, open/closed
timeline, total/longest duration, likelihood-duration input points and
annualised contributions. Censored intervals and partial integrals are
labelled. PNG/SVG are returned as bytes; publication remains caller-owned
under #194, with no new overwrite mechanism.

### Example: generic event and reports

```python
from pathlib import Path

from ryan_library.functions.hydrology.closure_adapters import read_hydraulic_csv
from ryan_library.functions.hydrology.closure_plots import figure_bytes, plot_closure_event
from ryan_library.functions.hydrology.closure_reporting import closure_records, report_json
from ryan_library.functions.hydrology.roadway_closure import (
    EventIdentity,
    TrafficabilityPolicy,
    assess_trafficability,
)

series = read_hydraulic_csv(
    Path("event.csv"),
    EventIdentity("", "Example road", "Existing", "01p", "0060m", "TP01"),
    time_column="minutes",
    time_to_hours=1 / 60,
    columns={"discharge": "Q"},
)
# Illustrative test policy only, not a recommended trafficability threshold.
assessment = assess_trafficability(
    series,
    TrafficabilityPolicy("discharge", 5.0, "Example project criterion"),
    max_gap_hours=1 / 60 + 1e-10,
)
payload = report_json(closure_records(assessment))
image = figure_bytes(plot_closure_event(assessment), image_format="png")
# Exclusive creation is illustrative for single files. Use the maintained
# shared publication workflow for protected multi-file deliverables.
with Path("closure.json").open("xb") as stream:
    stream.write(payload)
with Path("closure.png").open("xb") as stream:
    stream.write(image)
```

This checkpoint is independent API delivery, not operational wrapper
acceptance. See the updated native-data and workbook receipts above. Final
hosted execution, independent review and coordinated wrapper integration
remain required. No automatic main merge or release.

### Hosted preflight corrections

The first hosted runs exposed deterministic lint/format and strict typing
findings. The interval Boolean check is now delegated to a runtime validator;
CSV parsing is split into column and scalar validation, rejecting blank
observation rows as well as missing/extra fields. Annualisation formatting and
plot range labels were corrected, and the timeline no longer shades any
unobserved positive-length period for a singleton event. All fixes have been
carried forward through the stack. Final checks must be read at the exact
current PR heads rather than inferred from earlier runs.

## 2026-12-03 — Follow-up status

The uploaded workbook removed the local file dependency. The pinned test-data
submodule removed the native model-result availability dependency for the
bounded tutorial replay. Prior #381 exact head a28fb278: six of seven CI jobs
passed, including hosted Python 3.11 tests; Policy failed on partial unknown
Matplotlib method signatures. This module follows the existing culvert
plotting module's local reportUnknownMemberType=false policy, retaining all
other strict typing checks. The three follow-up commits preserve all previous
work and carry the updated PO and workbook regressions forward. No new
dependency or separate validation PR. Read latest CI and exact-head review.

Outstanding: final hosted native replay/workbook regression and typing checks,
independent review, approved engineering rare-tail/trafficability assumptions
for a real roadway assessment, and coordinated optional wrapper/publication
integration. The original RORB TP cohort is not contained in the workbook.
Do not conflate the verified workbook integration with scientific validation
of its reversed rare-event regression or qualification of a design ensemble.

## 2026-12-03 — Operational wrapper and final replay

The original sampled mode, legacy output names and shared export APIs are
unchanged. The existing PO wrapper now has opt-in linear and previous-sample
interval modes. Explicit measurement-to-field mapping, one threshold,
positive maximum supported gap, magnitude selection and policy description
are required; no default road trafficability threshold is introduced.
The interval path refuses partial or invalid source files before filtering,
and refuses missing or invalid grouped observations before publication.
Individual file paths and the established directory/scenario/location/AEP/
duration/TP identities are retained; multiple source paths within one
event group are rejected.

The new interval report includes event summary and individual interval
tables, in CSV and gzip-Parquet plus the selected formatted report. Empty
interval tables retain their schema (a dry event remains a summary row).
Optional editable POAnnualisationOptions require explicit frequency and
duration label mappings, expected TP labels, selection statistic, frequency
basis, rare endpoint and frequent zero cutoff (None leaves that tail
uncovered), and method provenance. One directory/scenario/location/policy
cohort per annualisation report is required. Complete expected grids are
checked; censored/invalid/missing members are refused, not treated as zero.
The annualisation summary, frequency contributions and critical-duration
selection are exported in the same shared protected batch. AATOC is never
silently enabled by the wrapper. Depth-velocity and compound rules remain
available through the existing aligned HydraulicSeries API, not inferred
from PO water level.

Example single-field interval report (threshold is illustrative only):

```powershell
python calculate_po_closure_durations.py --working-directory . --closure-method linear --thresholds 50 --measurement-type Flow --hydraulic-field discharge --max-gap-hours 0.017 --policy-description "Project-specific closure rule" --no-pause
```

For annualisation, edit ANNUALISATION_OPTIONS in the copied wrapper using
the documented POAnnualisationOptions example. Set the actual project labels,
expected cohort and justified endpoints; do not use the defective workbook
rare-tail regression. Annual maximum AEP trapezoids reproduce the workbook
integration, and event-rate or Poisson conversion remain explicit alternatives.
The plotting API produces PNG/SVG bytes; the wrapper publishes tables only
through the shared ExcelExporter/RawTableExport transaction (no competing
figure-file publisher). Continue coordinated integration after #378 and #383,
preserving their qualified shared interfaces.

Hosted run 47113293909 failed in the independent native fixture reader
(trailing blank CSV record) and its pandas scalar indexing type check, not
the production interval solver. The test and source provenance contract
have been corrected on #379 and carried into this stack. Exact-head
CI and independent review are still required. The uploaded workbook and
pinned tutorial PO data resolved the former local-data access gates; no
need to request additional files merely for this bounded acceptance.

### Optional AATOC settings

The following is a synthetic illustration of the copied wrapper's editable
ANNUALISATION_OPTIONS. Replace every label, cohort member and tail assumption
with project-specific evidence. The mapping keys must match the actual
parsed PO labels, not guessed filename conventions.

```python
ANNUALISATION_OPTIONS = POAnnualisationOptions(
    frequency_by_label={"01p": 0.01, "05p": 0.05},
    storm_hours_by_label={"0060m": 1.0, "0120m": 2.0},
    expected_tps=("01", "02"),
    tp_statistic="upper_median",
    basis="annual_maximum_aep",
    rare_tail_hours=None,
    frequent_zero_cutoff=None,
    method_provenance="Illustrative observed-frequency range only",
)
```

Select linear or previous interval mode and the actual threshold, policy
description and maximum gap in the wrapper settings. This example deliberately
reports a partial frequency integral until justified endpoints are provided.
Annualisation is restricted to one directory/location/scenario/policy cohort
in a run; use explicit input and location selection. For ordinary interval
reports only observed measurement groups are included, not a certified
expected-run inventory. Use a declared cohort to detect missing design events.

### Independent review correction and compatibility boundary

The user requested that any invalid-items handling remain optional or avoid
disrupting existing workflows. No new invalid-item view is injected into PO
processing or legacy exports. The new closure adapter consumes existing
processor evidence, and bare-frame users must explicitly confirm completeness.
Only the opt-in interval/annualisation workflow enforces this stricter
source-health gate. The legacy sampled path and every other processor
consumer continue with existing semantics. A partial source is refused
before any publication; its remaining finite samples are not presented as a
complete zero-closure event. Source scope is derived from actual generic CSV
paths and explicitly required for annualisation. Tests cover both corrections.
