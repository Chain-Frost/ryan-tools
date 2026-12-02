# RT2-G — Roadway closure and AATOC (#92, #249)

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
- Workbook path Chain-Frost/excel-resources/workbooks/aatoc_pptx-dev.xlsx:
  connector returns Git LFS pointer sha256
  a6986e5a5c549d79425a09d21d481d2a27e4c6508b48df54a497da01bb597c04,
  size 172793. Actual formulas/cached values not accessed. Local review required.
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
probabilities, complete cohort selection and missing TP rejection. Exact
workbook formulas, method choice, and native evidence remain pending.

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

This checkpoint is independent API delivery, not wrapper or workbook
acceptance. Remaining: focused Python 3.11, Ruff and strict typing checks,
representative PO replay and native project acceptance, workbook method
reconciliation, RT2-F/RT2-C interface confirmation and final integrated
qualification. No automatic main merge or release.

### Hosted preflight corrections

The first hosted runs exposed deterministic lint/format and strict typing
findings. The interval Boolean check is now delegated to a runtime validator;
CSV parsing is split into column and scalar validation, rejecting blank
observation rows as well as missing/extra fields. Annualisation formatting and
plot range labels were corrected, and the timeline no longer shades any
unobserved positive-length period for a singleton event. All fixes have been
carried forward through the stack. Final checks must be read at the exact
current PR heads rather than inferred from earlier runs.
