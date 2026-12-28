# RFFE batch extraction

Use `ryan_library.functions.hydrology.rffe.parse_response(html)` for offline replay.
It returns the results and catchment details tables with the native field names.
The parser checks structure only. Independently review model version, event labels,
intervals, applicability and request identity before accepting a flow.

Calling `ryan_library.orchestrators.hydrology.rffe_workflow.run_batch(inp, out)`
or running the script sends coordinates to the external service. Use authorised
locations only. No project submission is required to run tests.

    python RFFE_batch_calc.py --input-dir input --output-dir new-run --no-pause

Keep the original v6 input columns. Names must be safe and unique. Existing output
files cause refusal. HTTPS is mandatory, redirects and retries are disabled and
empty result arrays fail. Check the exit status and failed_catchments.csv for
partial runs. Raw responses retain their original bytes. The standalone script
is preserved separately for historical replay. Live service acceptance is pending.

## Interpreting annual probabilities

For **RFFE Model 2016 v1** the embedded results array uses 1 in X AEP denominators in its
`aep` field. The [Four Mile Brook comparison](https://github.com/phantom-branch/improvement-opportunities/blob/fd5678b9/docs/work/issue-6-rffe-qualification.md#bounded-public-reference-ui-and-response-observation)
matched the six labels and 18 displayed flow and interval values using transcribed data.
That comparison did not test the current automated client against the live service.

Preserve the original columns. After checking the response model and schema, derive a separate
annual percentage for comparison. For example, given the native HTML as `html`:

```python
from ryan_library.functions.hydrology.rffe import parse_response, rffe_2016_aep_percent

results, details = parse_response(html)
review = results.assign(aep_percent=results["aep"].map(rffe_2016_aep_percent))
```

The six supported denominators are 2, 5, 10, 20, 50 and 100. For example, 2 denotes 50% AEP.
Do not apply this conversion to percentages already displayed by the UI, unrelated JSON arrays or
other model versions. Keep flow and both confidence limits on their original row. Validate event
completeness, duplicates and interval ordering separately. See the [calculation standard](ENGINEERING_CALCULATION_STANDARD.md).

## Optional evidence for hydrology comparisons

Use `--evidence` on the managed RFFE wrapper or `run_batch(inp, out, include_evidence=True)` to
write rffe_evidence.json alongside the usual outputs. Keep it with the private project files.
It contains the submitted coordinates and area, URL, package version, input hash, UTC start and
finish for each attempt, row counts, errors and SHA-256 digests of saved responses and CSVs.
A failed fetch has no response file. A failed parse retains the response digest. Check the exit
status and failure count even when the file exists. This local record cannot verify the provider
model, replace an engineering review or serve as a historical capture receipt.

For rainfall inputs, the existing hydrology adapters can carry source evidence to the TUFLOW
event manifest. Keep source files alongside the results.

- Use `datapack_ifd.read_wa_curves(path, sites, tokens, durations, include_evidence=True)`.
  Each curve carries the original token and anchors. Its evidence records the grid digest,
  GDA94 geometry WKB digest, zero-based stop-exclusive window, contributing cells, weighting
  and native band packing. Retain the exact geometry for reproducibility. A point has no area.
- Use `nested_storm_sources.curve_from_arr_file(path, "1%", arf_override=1)` for a saved ARR
  response when an ARF of one is intended. Omit the override for normal ARF selection.
  Inspect the file digest, supplied version, coordinate echo and available layers in
  `curve.evidence`. Echoed fields are unverified. The curve retains the chosen baseline,
  scenario and factors. The loss selection carries its own source and preburst layer.
  Reading a file performs no live request.

The bundle writer serialises this evidence under each event's curve. Ordinary curves without
evidence keep the original manifest keys. A replayable input is still subject to the project's
coverage, calibration and applicability checks.

The offline review and Pilbara comparison workflows assemble their CSVs, retained trace and
completion manifest in a sibling staging directory. A complete result is published to a new
destination with an exclusive directory rename. A failed write leaves no partial result at
the destination, and an existing destination is preserved. The manifests fingerprint the
saved files. The CSV writers quote formula-like text as literal text, with signed decimal
and scientific notation allowed in the regional flow interchange to preserve numeric input text.
