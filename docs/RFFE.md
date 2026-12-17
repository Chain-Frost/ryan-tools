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
