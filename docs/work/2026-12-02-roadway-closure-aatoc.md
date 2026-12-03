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
