# Engineering calculation standard

Use this standard when adding or materially changing an engineering calculation, lookup, source adapter or derived report. Apply the relevant sections to the touched behaviour. Existing tools can adopt it in stages. A scalar helper can meet the standard with a docstring, validation and a test. A regional study needs a trace that another engineer can reproduce.

Follow the [development guide](DEVELOPMENT_GUIDE.md) and [wrapper standard](../ryan-scripts/WRAPPER_STANDARD.md). The [adoption plan](work/2026-12-19-engineering-calculations.md) owns sequencing and status.

## Start with the existing implementation

1. Identify the function, dataset, external model or maintained package that owns the result. Check its actual inputs, outputs, units and failure behaviour. Locate its reference tests.
2. Reuse that implementation. When information is available internally but missing at the boundary, extend the existing result, add an opt-in inspection function or carry an existing receipt forward. Keep old signatures, output schemas and defaults compatible unless a migration is documented.
3. Keep equations and lookup tables in their owning library. Orchestrators coordinate steps. Wrappers expose settings. Reports read saved results without recalculating engineering values. A separate implementation is appropriate for an independent test oracle.
4. Distinguish provider results from local calculations. Preserve the provider label, model or dataset version when supplied, and any transformations. Never infer a model version from the date or a filename. Keep private inputs and raw responses in the authorised environment.

## Document a calculation once

For public calculations use NumPy-style docstrings. Describe purpose, method variant, input definitions and units, return values, exceptions, assumptions and a worked example. Cite the publication, edition and equation, table or software version where applicable. Explain rounding, interpolation axes, exact nodes, extrapolation, default selection and alternatives when they affect results.

Keep limits, coefficients and references in the same tables used at runtime. Generate manuals and comparison matrices from those tables and docstrings. Give a regeneration command and test for drift wherever a generated manual is committed. Link to maintained sources instead of restating their tables. For a source adapter, explain what the provider supplies, what the adapter validates and what the caller must decide.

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

Use [event_frequency.py](../ryan_library/functions/hydrology/event_frequency.py). Store the original label, notation, numeric value when available, basis and conversion assumption alongside any derived AEP. Use percent internally for fields named `aep_percent`. An AEP of 1% is stored as 1.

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
