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
