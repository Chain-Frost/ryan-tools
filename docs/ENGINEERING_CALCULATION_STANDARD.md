# Engineering calculation standard

Use this standard when adding or materially changing an engineering calculation, lookup, source adapter or derived report. Apply the relevant sections to the touched behaviour. Existing tools can adopt it in stages. A scalar helper can meet the standard with a docstring, validation and a test. A regional study needs a trace that another engineer can reproduce.

Follow the [development guide](DEVELOPMENT_GUIDE.md) and [wrapper standard](../ryan-scripts/WRAPPER_STANDARD.md). The [adoption plan](work/2026-12-19-engineering-calculations.md) owns sequencing and status.

## Start with the existing implementation

Check the [compatibility map](../repo-scripts/migration/compatibility-map.tsv) when an existing calculation is
accessed through a forwarded `ryan_library` import. Make changes to reusable calculations and their focused tests
in the owning package. Verify any changed consumer reports or wrappers against the matching installed release.

Use the [regional units guidance](REGIONAL_HYDROLOGY.md#declaring-and-converting-units) for explicit conversions.
Use the shared Pint-backed unit helper for supported conversions. Accept equivalent spellings without rescaling.
Require explicit conversion for a different numerical scale and preserve engineering distinctions even for
quantities with identical physical dimensions. Declare each empirical equation's input and output units. Keep its calibrated coefficients and units together.
Preserve the original value, unit and source when converting. Check a canonical case, an equivalent conversion
and a rejected incompatible unit. Test the numerical result against a reference independent of the conversion code.

[`ryan_core.functions.engineering_units`](https://github.com/Chain-Frost/ryan-core/blob/main/src/ryan_core/functions/engineering_units.py)
owns shared conversions. Ryan Tools scripts can use `ryan_library.functions.engineering_units`, and the
original hydrology import remains compatible. Validate and convert at external inputs and equation boundaries. Keep numeric arrays and table columns
in their documented canonical scale during calculation. Store homogeneous column/band units once; if a value column
contains multiple quantities, key unit metadata by the existing measurement discriminator instead of copying a label
into every row. Record schema expectations separately from observed declarations; unknown is not an SI declaration.
Compatible units do not establish compatible engineering meanings (depth versus elevation, hazard versus unit
discharge, or probability versus frequency). Preserve CRS, datum, frequency basis and other semantic metadata
independently.

Keep result types specific to the calculation. There is no repository-wide result class or mandatory serializer. Before changing a producer, check which evidence the detailed report and its manifest already preserve. If the report drops a required field, carry it through from the existing result. For large tables, keep shared source details once and link rows by a stable identifier where practical.

1. Identify the function, dataset, external model or maintained package that owns the result. Check its actual inputs, outputs, units and failure behaviour. Locate its reference tests.
2. Reuse that implementation. When information is available internally but missing at the boundary, extend the existing result, add an opt-in inspection function or carry an existing receipt forward. Keep old signatures, output schemas and defaults compatible unless a migration is documented.
3. Keep equations and lookup tables in their owning library. Orchestrators coordinate steps. Wrappers expose settings. Reports read saved results without recalculating engineering values. A separate implementation is appropriate for an independent test oracle.
4. Distinguish provider results from local calculations. Preserve the provider label, model or dataset version when supplied, and any transformations. Never infer a model version from the date or a filename. Keep private inputs and raw responses in the authorised environment.

## Austroads drainage sources

Use the three drainage parts of the Austroads *Guide to Road Design* together. Record the
publication number, edition, applicable jurisdictional supplement and exact clause, figure or
worked example used in the calculation. The publisher links can move to newer editions. Page numbers below are printed pages.

| Guide and edition | Where to look |
| --- | --- |
| [Part 5, AGRD05-25](https://austroads.gov.au/publications/road-design/agrd05), ed. 4.1, 30 July 2025 | General drainage and hydrology. Check scour protection (§3.6.4, p. 59), flood immunity and freeboard (§§4.4–4.6, pp. 94–96) and design rainfall (§6.7.3, p. 199). |
| [Part 5A, AGRD05A-24](https://austroads.gov.au/publications/road-design/agrd05a), ed. 2.2, 23 December 2024 | Road surface drainage (§3), drainage outfalls (§6.2.2, p. 99), starting hydraulic grade line and tailwater (§6.6.3, p. 112), basins (§7) and subsurface drainage (§8). |
| [Part 5B, AGRD05B-23](https://austroads.gov.au/publications/road-design/agrd05b), ed. 1.2, 30 January 2023 | Channels (§2), culvert outlets (§3.13, pp. 96–99), single-pipe example (§3.15.2, pp. 107–109), floodway closure (§4.4, p. 128) and protection examples (§4.7, p. 146). |

For an outlet review, trace the adopted event and discharge through the receiving-water
conditions to the protection check. Record how the barrel arrangement, tailwater and
downstream exposure affect applicability. The [multi-pipe lookup evidence](../ryan_library/functions/data/README.md)
identifies the workbook interpretation of Part 5B Figure 3.17 and the unresolved limits.
These references identify relevant guidance. Numerical verification requires a separate
comparison against the cited source.

## Check the PMP Toolkit handoff

| Exchange field | Effective unit | Examples of declared alternatives |
| --- | --- | --- |
| Catchment area | km² | km2, hectare (ha), m2 |
| Event duration | Integer seconds (s) | second, min, hour |
| Rainfall depth | mm | millimetre, cm |
| Rainfall intensity | mm/h | mm/hr, mm/min |
| Gross rainfall volume | m³ | m3, L, mm km2 |

Use native GDA94 (EPSG:4283) longitude, latitude order for the
[WA Datapack reader](https://github.com/Chain-Frost/ryan-hydrology/blob/main/src/ryan_hydrology/functions/hydrology/datapack_ifd.py).
Transform projected catchments to that CRS before extraction. The reader calculates polygon weights in ellipsoidal
m² and decodes packed depths to mm once. Carry the original event token, source digest, extraction evidence and
integer-minute source clock. For example, 60 min converts to 3,600 s and 100 ha to 1 km². The returned values
represent point depth or a catchment mean of point depths. Applying a depth uniformly across a footprint requires
an explicit modelling assumption. Record ARF and climate treatment separately. Preserve zero and hold an
extraction with missing contributing cells. Convert intensity to depth only with a declared duration and a
defensible temporal basis.

With a compatible PMP Toolkit installed in the test environment, run the optional handoff as well as the
offline Ryan Tools exchange checks.

```console
python -m pytest -q tests/functions/test_engineering_units.py tests/functions/hydrology/test_datapack_ifd.py
```

## Document a calculation once

For public calculations use NumPy-style docstrings. Describe purpose, method variant, input definitions and units, return values, exceptions, assumptions and a worked example. Cite the publication, edition and equation, table or software version where applicable. Explain rounding, interpolation axes, exact nodes, extrapolation, default selection and alternatives when they affect results.

Keep limits, coefficients and references in the same tables used at runtime. Generate manuals and comparison matrices from those tables and docstrings. Give a regeneration command and test for drift wherever a generated manual is committed. Link to maintained sources instead of restating their tables. For a source adapter, explain what the provider supplies, what the adapter validates and what the caller must decide.

## Qualify an engineering result

Record evidence against a method variant and a defined range of inputs. Identify the claim each source supports.
Use the governing standard for requirements, the original publication for calibration and an official manual for
implementation details. Keep a separate locator for each coefficient table, correction or alternative assumption.
Where these disagree, preserve the discrepancy and the reason for the chosen interpretation. A legacy workbook
can establish compatibility. An observation can test one project. Neither establishes the governing requirement.

Use a stable identifier in the owning package. Include author or agency, title, edition or version, section and
equation, table or printed page as available. Link to the authoritative publication or record the digest of the
reviewed excerpt. Distinguish unknown edition, transcription checked and independently verified arithmetic.
For each material default, trace the effective value to its single definition and classify its basis as published,
derived, conventional, project-specific or illustrative. Test omission and explicit override through the consumer.

### Verification evidence

Use the following labels for individual claims. Several can apply. They describe the evidence available and
do not confer approval to use an estimate for design.

| Label | Evidence | What to retain |
| --- | --- | --- |
| V0 | Experimental | Assumptions, exclusions and missing checks |
| V1 | Regression or internal consistency | Fixture, invariant and shared implementation dependencies |
| V2 | Analytical or independent calculation | Derivation, intermediate values and units |
| V3 | Published example or external software | Exact locator or executable version, matched settings and discrepancies |
| V4 | Representative project qualification | Reviewed scope, input fingerprints, acceptance criteria and reviewer decision |

Keep each check beside the implementation or integration it exercises. Include an ordinary case, a relevant
boundary and an invalid case. Check a physical or numerical invariant where justified, such as mass balance,
datum translation or invariance to input order with a defined tie rule. A comparison between two wrappers
calling the same solver is V1 even when the results agree exactly.

Before comparing, declare absolute tolerance in the output unit and relative tolerance as a fraction.
For a reference value r, a maximum-error rule can use max(abs_tol, rel_tol × |r|). State the rule used.
Use absolute error near zero. Separate floating-point and file representation error from solver convergence,
published rounding, digitisation and project acceptance. Check identifiers, units, discrete states and missingness
exactly. Never widen a threshold just to admit an unexplained discrepancy.

### Applicability decisions

Retain the owning method's detailed codes and reasons. For a review summary, use these meanings per check.

| Outcome | Decision |
| --- | --- |
| applicable | The declared conditions were checked and met. |
| conditional | Record the judgement or departure required before use. |
| outside_domain | Identify the exceeded limit and isolate any diagnostic result. |
| unknown | Identify the missing evidence and leave dependent decisions open. |
| unsupported | Do not infer an answer for an unimplemented configuration. |

A geographic match can coexist with an unknown frequency convention and an exceeded table limit.
Keep those findings distinct. Missing evidence must never silently become a pass.

### Pilbara workbook benchmark

The [regional workbook tests](../tests/functions/hydrology/regional_benchmarks/test_reference.py)
exercise the installed Hydrology methods through the Ryan Tools export. For the synthetic loam case use
100 km² (10,000 ha), 20 km mainstream length, 3 m/km equal-area slope and 300 mm/year historical rainfall.
The reviewed ARR1987 Vol. 1 Book IV §1.4.7 excerpt identifies equation 1.31 on printed page 19.
[Main Roads WA, Streamflow Based Methods](https://www.mainroads.wa.gov.au/technical-commercial/technical-library/road-traffic-engineering/drainage-waterways/bridge-waterways/streamflow-based-methods/)
§1.2, Tables 2.1 and 2.2 give an independent route to the arithmetic at the 100 km² node.

1. Evaluate Q5 = 0.000673 × 100^0.72 × 300^1.51 = 101.968999673762 m³/s.
2. Multiply the unrounded Q5 by 3.20 to obtain Q20 = 326.300798956039 m³/s.
3. Compare the exported index and flow with these V2 values within 1e-9 m³/s. This allows decimal
   display of the reference and spreadsheet round-trip error. It says nothing about prediction accuracy.
4. Verify that changing only the chart convention leaves discharge unchanged. Without a convention,
   retain the source ARI and discharge, leave AEP blank and omit that point from the chart.
   At 12,000 km² the catchment passes the area calibration range but exceeds table coverage.
   The blocked case retains the reason and has no flow.

The [regional matrix](methods/regional-reference.md#method-matrix) lists 24 ARR1987 methods with
unresolved basis and eight separate Flavell methods with partial-series basis in the reviewed version.
The [excerpt review](https://github.com/phantom-branch/improvement-opportunities/blob/fd5678b9bbadc4e5c1e9a43c934456cfb3e8c473/docs/methods/wa-arr1987.md)
leaves the printing unconfirmed. Main Roads WA §1.2 associates a two-year index with 50% AEP in some
regions but gives a five-year index for the North West and Wheatbelt. The
[archived BoM glossary](https://www.bom.gov.au/water/designRainfalls/ifd-arr87/glossary.shtml)
explains rainfall probabilities. Neither establishes a single flood-series convention across those methods.
Require original calibration or published quantile evidence before changing the catalogue.

## Preserve the calculation basis

For each significant result, expose enough information to reproduce it through the existing API, saved records or a linked manifest. Share run-level information once. Use stable keys to join individual results to it.

| Evidence | Include when relevant |
| --- | --- |
| Identity | Site or asset, event, scenario, method or variant, software and source version |
| Inputs | Supplied values, effective values, units, relevant conversions, defaults and explicit overrides |
| Origin | User input, library default, lookup, file, provider or derived value. Retain available source notes, source IDs, hashes and retrieval times |
| Spatial and rainfall basis | CRS, coordinate role, point or polygon support, duration, rainfall edition, adjustments and the order applied |
| Applicability | Named rule and source, units, actual value, inclusive or exclusive limits, outcome and reason |
| Trace | Selected equation or row, controlling branch, intermediate terms, interpolation nodes and weights, governing case and uncertainty limits |
| Outcome | Value and units, status, warnings, reason for missing results and any interpretation restriction |

Explicit valid user choices take precedence over optional defaults. Retain the adopted value and its origin. For example, distinguish a supplied Manning roughness from a diameter-dependent default. Do not require survey evidence or a source note for every user input. Optional notes must stay optional. Never invent provenance. Calculations may have genuine mandatory inputs, such as calibration-era rainfall.

## Apply limits deliberately

Distinguish physical validity, published applicability, observed calibration ranges, table coverage and implementation limits. Identify which checks reject a result, which warn and which require an explicit review choice. Document the action for missing evidence and boundary equality. Preserve numerical precision until presentation. Declare extrapolation and prohibit it where unsupported.

For batch comparisons keep the user's selection across sites. Record failures at the smallest independent unit, usually site, method and event. Retain the error and a missing value, then continue independent cases. Preserve genuine zeroes. Stop on invalid shared configuration, ambiguous identity, compromised common data or publication failure. Keep partial outputs identifiable. Keep nearby or diagnostic methods distinguishable from applicable methods. Selection of an adopted design flow belongs to the user.

## Frequency and event identity

Use the [event frequency helpers in `ryan-hydrology`](https://github.com/Chain-Frost/ryan-hydrology/blob/main/src/ryan_hydrology/functions/hydrology/event_frequency.py). Store the original label, notation, numeric value when available, basis and conversion assumption alongside any derived AEP. Use percent internally for fields named `aep_percent`. An AEP of 1% is stored as 1.

| Source notation | Annual exceedance probability in percent | Example |
| --- | --- | --- |
| AEP percent | Supplied percentage | 2% remains 2% |
| 1 in X AEP | 100 / X, X ≥ 1 | 1 in 2 AEP is 50% |
| EY | 100 × (1 − exp(−EY)) under independent Poisson exceedances | 0.5 EY gives about 39.35% |
| ARI in years | For partial series use EY = 1 / ARI under the same assumption. Use the reciprocal annual definition only if documented | A two-year partial-series ARI gives about 39.35% |

See the [BoM probability terminology and examples](https://www.bom.gov.au/water/designRainfalls/). Keep a source ARI as the equation input. Use unrounded annual probabilities for comparison plots. Keep an unresolved event in the results and omit it from an AEP axis until its basis is established. Preserve native tokens, including leading zeroes. A converted probability does not authorise selecting a different provider event, interpolating between events or mixing rainfall vintages.

For RFFE Model 2016 v1 the embedded result field named `aep` contains **1 in X AEP** denominators. Use the [model-specific adapter](RFFE.md) only for that schema. ARR Data Hub, BoM and Datapack labels follow their own contracts.

## Publish reviewable reports

Use [ExcelExporter and its existing data dictionary](../ryan_library/functions/excel_export.md) for tabular reports. If a shared capability is missing, extend the exporter with a tested opt-in path. Keep existing specialised writers until their replacements preserve the same evidence and validation. Avoid a second generic exporter.

Choose the useful sheets for each workflow. A detailed report might include Results, Inputs, Adopted Parameters, Applicability Checks, Calculation Trace, References, Charts and Data Dictionary. Use the shared column registry for definitions and units. Make source and effective values easy to compare. Keep missing results blank with reasons. Write untrusted strings as literal text. Never imply adoption through a chart, colour or default sort.

Validate the saved workbook against authoritative records, including identifiers, counts, units, values, missingness and chart references. Use existing staging and no-overwrite safeguards. Report publication failures. Test native Excel behaviour when a feature depends on it.

## Review checklist

- [ ] Name the reused implementation and identify any gap that justified new code.
- [ ] Check units, source editions, event conventions, input precedence, boundaries and failures.
- [ ] Compare against independent examples or analytic values. Record tolerances and their basis before comparing.
- [ ] Exercise each relevant branch, including missing data, genuine zero, invalid values, out-of-domain cases and batch continuation.
- [ ] Confirm evidence survives export and replay. Separate offline fixtures, live service checks, native application checks and independent engineering validation.
- [ ] Run the development guide checks for the change. Record outstanding limits and link follow-up work.

## Ensemble statistics and event selection

Use the [ensemble statistics helpers in `ryan-core`](https://github.com/Chain-Frost/ryan-core/blob/main/src/ryan_core/functions/ensemble_statistics.py)
for scalar duration bins.
Group comparable simulations first. Check the location, units, event identity, frequency, time basis and
planned TP membership in the calling workflow. A count alone cannot detect duplicate or substituted TPs.
Report the calculated value, the selected source if any, and which value determines critical duration.

```python
from ryan_library.functions.ensemble_statistics import summarise_ensemble

peaks = [0, 2, 3, 4, 5, 15, 16, 17, 18, 19]
result = summarise_ensemble(peaks, statistic="median", representative="upper_middle", expected_count=10)
assert result.ranking_value("statistic") == 10
assert result.ranking_value("representative") == 15
assert result.index == 5  # zero-based position in the input
```

A second duration with ten peaks of 11 wins on the calculated median. The first wins on
the adopted upper-middle peak. This distinction also applies to mean-based summaries.

| Statistic | Calculated value |
| --- | --- |
| `mean`, `mean_nonzero` | Arithmetic mean of eligible members, with zeroes removed for the latter |
| `median` | Middle value, or midpoint of the two central values |
| `median_lower`, `median_upper` | Lower or upper central value in ascending order |
| `weighted_mean` | Arithmetic mean weighted by the supplied nonnegative masses |
| `weighted_median` | First observed value attaining at least half the contributing mass |
| `percentile` | Linear interpolation at a supplied percentile from 0 to 100 |

By default zeroes contribute, non-finite values raise an error and no source is adopted.
Use `exclude_zeroes=True` or `missing="exclude"` only when justified. Zero weights never
contribute. Empty populations fail. The result records contributing and excluded counts.
Provide `weights` only for weighted calculations. PyRORB's conditional Monte Carlo selection
has additional domain and mass checks that belong in PyRORB.

Choose `nearest` to require a unique closest observation. `nearest_lower` and `nearest_upper`
resolve equal distances toward the lower or higher value. `at_or_below` and `at_or_above`
restrict selection to one side of the statistic. These directional rules take the first source
among equal values. `lower_middle` and `upper_middle` take the actual sorted rank, independent
of weighting. Stable input order resolves equal values at a rank. Preorder by TP or source as required.
`none` leaves the index and selected value absent.

For scalar and tabular peaks, compare the bracketing flows at calculation precision.
An exact observed value takes priority. Close to an arithmetic midpoint, account for
the rounding residual of the mean with compensated summation. Treat distances as tied
when they differ by at most two floating-point steps at the smaller distance. Never round values to report precision to
choose a representative. For example, five values of 0.3 and five of 0.9 give an arithmetic
mean of 0.6 and a lower representative of 0.3. Against a second duration with a constant
0.5, ranking by the statistic selects the first duration and ranking by the representative
selects the second.

The [worked example and comparison export](../ryan-scripts/TUFLOW-python/README.md#choosing-a-storm-or-raster-statistic)
show a 60-minute critical duration by median and a 90-minute critical duration by adopted peak.
Use the same validated cohorts and units when comparing rules. Store both scores, the source TP
where available and the basis used for ranking. Never invent a hydrograph for an interpolated peak.

### Existing workflow conventions

The [common settings](../ryan-scripts/TUFLOW-python/README.md#choosing-a-storm-or-raster-statistic)
apply to POMM and culvert peaks, [RORB peaks and closures](../ryan-scripts/RORB-python/README.md#peak-summaries-and-hydrographs),
PO closures including annualisation, and raster ensembles. The four statistics and seven event
rules allow 52 valid configurations across both ranking bases. A representative ranking with
no event is undefined. Record all three settings, contributing population and tie treatment.
The same statistic can have different adopted events. Preserve the calculated and adopted
quantities separately. The table gives legacy presets and diagnostic conventions.

| Workflow | Critical-duration or output rule |
| --- | --- |
| POMM mean | Rank the observed peak nearest the inclusive mean, lower value on equal distance. Also report the nonzero mean. |
| Culvert mean | Rank the calculated mean Q. Adopt the nearest Q event for associated values, lower value on equal distance. |
| POMM and culvert medians, closure and RORB peak reports | Upper middle of the contributing responses. The closest fields report the adopted event, which may differ under explicit settings. |
| Storm sensitivity | Rank conventional medians, show the upper-middle run separately and retain tied durations. |
| AATOC | Require complete membership. Legacy presets use `mean` or `median` without an adopted TP, or `median_lower` or `median_upper` with the ranked TP. `upper_median` remains supported. |
| Python rasters | Keep vectorised operations. Median uses upper middle. Closest-source mean ties favour the higher value. Arithmetic and ASC_to_ASC modes write the mean and use different source rules. |

The original [PyRORB deterministic selection](https://github.com/Chain-Frost/pyrorb/blob/58014c71fe483dce8f8e2b4318b2a171abcbbd7c/docs/ARR_DETERMINISTIC_RESULTS.md#explicit-engineering-design-selection-241274)
ranks complete ten-member duration bins by the conventional median, then considers a lower- or
upper-middle event. It retains tied candidates. This is an engineering policy, with no claim of
universal RORBwin equivalence.

### Check a linked TUFLOW event

The [peak report checks](../tests/functions/tuflow/test_peak_parity.py) exercise the
[Core selection policy](https://github.com/Chain-Frost/ryan-core#scalar-ensemble-selection)
through POMM and culvert consumers. These are reporting choices. For five discharges
of 2 and five of 6 m³/s, the V2 arithmetic check gives 40 / 10 = 4 m³/s exactly.
The default mean selection takes the lower tied observation, 2 m³/s. In
`test_default_mean_tie_and_linked_event_survive_reordering` the V1 identity check
requires TP01 and its velocity and levels in either row order. Compare the integers
and the source identity exactly. `test_midpoint_storm_and_linked_fields` exercises
both tie directions and ranking choices. Never infer complete membership from a
mean alone. Supply the expected TP schedule when checking population coverage.

See also the [outlet lookup evidence](../ryan_library/functions/data/README.md#evidence-for-a-design-review)
for a discrete design selection using velocity from an identified event.
