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
