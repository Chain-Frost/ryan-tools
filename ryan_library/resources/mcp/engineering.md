# Engineering workflows

These examples use synthetic inputs or published comparison cases. Check the
package versions, source units and applicability before substituting project data.
The examples are separate from the list of runnable MCP workflows. The links open
maintained source guides. The discovery server does not fetch them.

## Catchments and regional flow

[Catchment to regional flow](https://github.com/Chain-Frost/ryan-tools/blob/main/examples/engineering/catchment_to_regional_flow.py)
uses Ryan Spatial and Ryan Hydrology. Verify the outlet, projected coordinates,
catchment boundary and area in km². A numerical estimate outside the applicable
region or parameter range requires separate review.

## At-site and regional frequency

[Compare the synthetic GEV fit](https://github.com/Chain-Frost/ryan-tools/blob/main/examples/engineering/compare_frequency.py)
with a regional discharge in m³/s. Install FFA Toolkit separately. Match the
catchment, annual probability and fitted statistic. For 1% AEP, the exceedance
fraction is 0.01 and the non-exceedance fraction is 0.99. A partial-series ARI
requires an explicit conversion. See the [exchange conventions](https://github.com/Chain-Frost/ryan-hydrology/blob/main/docs/ffa-comparison.md).

## Design rainfall and runoff

[Build and route a catchment](https://github.com/Chain-Frost/pyromb/blob/main/examples/catg_workflow.py)
with PyRomb and PyRORB. Pass a new output directory. The example uses a synthetic
IFD cell and temporal pattern. Expect Kc 0.5 and base and edited outlet peaks of
16.574074 and 20.717592 m³/s. These are regression values for a synthetic model.
Review [engine support](https://github.com/Chain-Frost/pyrorb/blob/main/docs/ENGINES.md)
before applying the workflow to a project.

## PMP and model rainfall

[Check a model rainfall export](https://github.com/Chain-Frost/ryan-tools/blob/main/examples/engineering/check_storm_export.py)
with PMP Toolkit and PyRORB. Verify interval depths, duration and subarea order.
The example checks transport of a prescribed gross storm. A real PMP assessment
requires [method selection and prepared data](https://github.com/Chain-Frost/pmp-toolkit).
Keep losses separate and do not infer discharge probability from rainfall probability.

## Culvert sizing

[Compare a sizing calculation with HY-8 evidence](https://github.com/Chain-Frost/ryan-culverts/blob/ba354d645aa62be56c3265143d688bde63366c02/docs/culvert-sizing-example.md).
The synthetic screen selects 1.20 m with 10.768 m headwater elevation versus
10.78 m for the retained benchmark. Check datum, tailwater, roughness, inlet and overtopping assumptions before
comparing headwater. Use [Ryan Crossings](https://github.com/Chain-Frost/ryan-crossings)
for alternatives and [Run HY-8](https://github.com/Chain-Frost/run-hy8) for native Windows runs.

## TUFLOW results

[Select a critical event](https://github.com/Chain-Frost/ryan-tools/blob/main/examples/engineering/tuflow_critical_event_report.py)
from synthetic results. Record location, units, event grouping and selection rule.
Check missing or failed simulations before interpreting a critical duration.
For a model run, review the [runner preview](https://github.com/Chain-Frost/ryan-tools#run-tuflow-models)
before launching. A dry run checks selection only.
