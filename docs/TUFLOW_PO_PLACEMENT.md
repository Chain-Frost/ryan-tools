# TUFLOW 2D flow plot-output placement trial

Use `place_2d_po.py` to propose `Q_` lines for specified reporting sites. Supply a completed coarse run, the intended reporting extents and one exact result timestep. The trial previews by default. With `--write`, it publishes a new GeoPackage and a separate engineering QA bundle.

## Setup

Use the matching Ryan Tools checkout or installed package, with Fiona/GDAL GeoPackage support, Shapely and pyproj. For controlled trials install the [repository-pinned PyTuflow wheel with its mesh dependencies](../repo-scripts/pytuflow-requirement.txt) from the repository root. Its XMDF path uses h5py and PyVista/VTK. Use QGIS to inspect the input overlay and the output.

```powershell
$wheel = (Get-Content repo-scripts/pytuflow-requirement.txt -Raw).Trim()
py -3.14 -m pip install "${wheel}[mesh]"
```

Select the XMDF and its associated 2DM from the same run. Confirm the mesh and GIS coordinates against the model CRS and an independent model reference before setting `confirm_result_si = true`. The 2DM cannot establish its own authoritative CRS. The adapter expects projected grid east/north components, depth in metres, velocity in metres per second or unit flow in square metres per second, and native timestamps expressed in relative hours. An unavailable exact time fails and reports the nearest recorded time. Use that value only if it is representative of the intended flow conditions. The source must have coincident scalar depth and signed temporal components. The reader prefers unit flow when available, then velocity. The placement CLI uses a single snapshot. The experimental Python audit below evaluates explicitly selected native times from the same source.

Input GeoPackages must contain explicitly named layers with known CRS metadata. The workflow can transform valid channel and station coordinates into the declared project CRS. The result CRS must match that projected metre-based CRS.

## Configure and run

Save this example as `po_trial.toml` and adapt it to your selected model. All relative paths are relative to the TOML file. The numbers describe a hypothetical 10 m coarse mesh and are illustrative. Use site- and run-specific criteria. Declare `min_vector_quantity = "velocity"` for m/s or `"unit_discharge"` for m²/s, and enter `min_vector_magnitude` in that quantity’s canonical unit. The reader prefers unit flow if available, so a mismatched declaration stops the trial instead of applying the velocity threshold to unit discharge. Older configurations without the declaration retain the selected-dataset convention; new configurations should declare it. The source unit still depends on the operator’s `confirm_result_si` and reader dataset convention, not independent XMDF unit metadata. Give the rationale in the configuration.

```toml
project_root = "TUFLOW_PARABURDOO"
run_id = "PARA_coarse_010"
xmdf = "TUFLOW_PARABURDOO/results/PARA_coarse_010.xmdf"
mesh = "TUFLOW_PARABURDOO/results/PARA_coarse_010.2dm"
project_crs = "EPSG:28350"
result_crs = "EPSG:28350"
confirm_result_si = true
time_hours = 1.5
output_directory = "po_trial_01"
output_layer = "2d_po_PARA_L"
# prefix = "PARA"
# prior_register = "po_trial_previous/po_labels.csv"
station_mode = "points"
channel_id_field = "SiteID"
station_id_field = "StationID"
station_channel_field = "SiteID"
criteria_rationale = "Trial at a representative wet snapshot on the 10 m coarse mesh."

[channels]
path = "TUFLOW_PARABURDOO/model/gis/reporting_sites.gpkg"
layer = "site_extents"

[stations]
path = "TUFLOW_PARABURDOO/model/gis/reporting_sites.gpkg"
layer = "station_points"

[[existing_po]]
path = "TUFLOW_PARABURDOO/model/gis/current_po.gpkg"
layer = "2d_po_PARA_existing_L"

[criteria]
radius_m = 30
spacing_m = 10
cell_size_m = 10
min_depth_m = 0.10
min_vector_magnitude = 0.05
min_vector_quantity = "unit_discharge"  # m²/s; use "velocity" for m/s instead
min_coverage = 0.80
min_coherence = 0.85
min_samples = 3
min_crossing_cells = 2
geometry_tolerance_m = 0.02
```

- In `points` mode, supply an interior reporting point with a persistent station ID and its assigned site ID. Multiple stations may share a site. Point identity is the pair of site ID and station ID. IDs must be unique within their respective scope.
- For short, purpose-made site polygons, select `station_mode = "polygon"` and remove the `[stations]` table, `station_id_field` and `station_channel_field`. Each site ID is also its station ID. The workflow uses the interior centroid or an interior representative point if the centroid lies outside. Multipart sites require an explicit point.
- Reference every relevant existing PO label layer using a separate `[[existing_po]]` table. Omit this table if there are no existing layers. Supply the previous `po_labels.csv` on reruns to retain known station labels and reserve retired IDs. An existing GIS label alone reserves that label and does not establish station identity.
- When both a prior register and an existing layer contain the same label, the existing feature must be a `Q_` feature with the exact label spelling and a `Comment` identifying the same `site ID / station ID`. The workflow also recognises its `REVIEW REQUIRED` comment prefix. If a comment is missing, truncated or ambiguous, reconcile the ownership before retrying. Retain the register when publishing a replacement for a previous trial.
- The default prefix uses the first four ASCII letters or digits after removing a leading `TUFLOW_` and normalising the project folder name. Set `prefix` when the derived token is ambiguous or unsuitable. IDs are allocated by site ID, then station ID, skipping reserved numbers. Prior labels retain their original spelling. Padding starts at three digits and expands as needed.
- The output directory's parent must already exist. Select a new output directory for each write. Existing files, directories and layers are preserved. Configuration and screening must succeed before publication begins. A successfully screened run may contain individual rejected sites.

```powershell
py -3.14 ryan-scripts/TUFLOW-python/po_and_timeseries/place_2d_po.py --config "D:\hydraulics\po_trial.toml" --no-pause
py -3.14 ryan-scripts/TUFLOW-python/po_and_timeseries/place_2d_po.py --config "D:\hydraulics\po_trial.toml" --write --no-pause
```

The wrapper exits with code 1 for a failed run or when any station is rejected. A written partial bundle still contains the remaining candidate lines and the complete QA records. A run with only accepted and review-required candidates exits with code 0. The outcome labels describe automated geometry checks. Engineering approval remains a separate decision.

## Sampling and QA

A regular lattice centred on each station is clipped to the assigned polygon component and the search radius. Use a spacing at least the declared local coarse cell size. Provide a conservative size appropriate to the sites when cell sizes vary. Data coverage is the fraction of eligible lattice positions where both vector and coincident depth are valid. The anchor itself must have usable data and pass the wet-depth and directional-strength criteria. Each containing mesh cell contributes at most one wet, above-threshold vector to the signed mean. Coherence is the magnitude of that resultant divided by the mean of contributing vector magnitudes.

A line perpendicular to the resultant is clipped through the station. A usable crossing reaches two exterior boundaries. Disconnected components remain separate, and a section terminating at a hole is rejected. For northward flow the line runs west to east. For eastward flow it runs north to south. The left-hand normal points downstream and is checked again after opening the GeoPackage. Native calculated discharge can be negative during subsequent reversals.

The workflow checks the full proposed crossing at the midpoints of equal intervals no longer than half the declared coarse cell size, with at least three probes. Any missing probe, dry near-bank probe, separated wet paths or wet probe below the directional-strength cutoff requires review. Repeated probes in a face contribute only one face to each of the valid and wet face counts. Under-resolution checks use the wet face count and crossing length relative to the declared cell size.

At each wet probe with sufficient vector magnitude, the workflow projects the signed vector on the exported line's downstream normal. A negative projection flags reverse flow. For the remaining probes, the cosine of the angle to the downstream normal must meet `min_coherence`. For example, `0.85` corresponds to about 31.8°. The QA field `crossing_net_normal_fraction` divides the signed sum of normal components by the sum of their absolute values, and is empty if that denominator is zero. When there is reverse flow and the absolute ratio is below `min_coherence`, opposing components substantially cancel. The ratio uses the native vector components at the selected time and serves as a direction screen. Native TUFLOW discharge is calculated in a separate model run.

Crossing warnings keep a geometrically valid candidate in the `review_required` category. A station without a resolved neighbourhood direction or a valid transect is `rejected` and has no candidate line. Nearby reporting extents can signal a junction or bypass. The end-cap screen compares crossing length with the downstream projection of the site polygon. Inspect the actual banks and reporting width in QGIS. Coarse mesh resolution and discrete probes limit the detection of narrow gaps, bypass flow and hydraulic connectivity. The line represents 2D flow across the supplied reporting width. Wider floodplain discharge, overtopping, adjacent flow paths and 1D/2D combined flows require separate review.

## Inspect and use the outputs

| Output | Contents |
| --- | --- |
| `2d_po_PARA_L.gpkg` | Candidate LineStrings with native fields in order `Type` (20), `Label` (30), `Comment` (250). `Type` is exactly `Q_`. A line needing review carries a `REVIEW REQUIRED` comment. |
| `po_placement_qa.gpkg` | `stations` includes every attempted station, including rejected ones, and `directions` contains headed line symbols for resolved vectors. A record may have null geometry when an input point is missing or there is no unique proposed anchor. |
| `po_labels.csv` | Durable site/station-to-label register, including historical mappings supplied on input. |
| `manifest.json` | Run files, source file sizes and modification times, CRS, mesh extent, software versions, layer selections, criteria, declared/effective vector threshold quantity and unit, outcome counts and the model input reference. |

1. Load the reporting extents, coarse-result vector view, candidate lines, QA stations and direction arrows in QGIS. Label stations with `label` or `station_id`, colour them by `outcome` and inspect the `warnings` and `reason` fields.
2. Inspect the full reporting cross-section at each site, especially any possible disconnected wet paths, near-bank gaps, grid alignment, 1D assets and bypass outside the prescribed extent. Resolve review-required and rejected stations before relying on the set.
3. After engineering review, copy the `Read GIS PO` reference from the console or manifest into the intended control file. Use the appropriate path from that file's location.
4. For native qualification, compare with independently digitised lines and approved angle/flux tolerances. In an authorised separate model run, inspect native cell-side selection and the PO/POMM labels and discharge sign. Review the [TUFLOW output and PO documentation](https://docs.tuflow.com/classic-hpc/manual/2026.3/09-Outputs.html).

```text
Read GIS PO == gis\2d_po_PARA_L.gpkg >> 2d_po_PARA_L
```

The workflow reads completed results and GIS sources. Model runs and TCF editing are manual.

## Synthetic control

A square site from eastings and northings 0–20 m has an anchor at (10, 10) m. With uniform grid-east/north velocity (3, 4) m/s and depth 1 m, the normalized downstream vector is (0.6, 0.8) and bearing is 36.8699° clockwise from grid north. Intersecting the straight perpendicular with the site gives vertices (0, 17.5) and (20, 2.5) m in that order. Its length is 25 m and the normalized left-hand normal points downstream. Reversing the vectors reverses the vertex order.

The analytical test uses the same square translated to the origin. It exercises north, east, oblique and reversed vectors as well as rejected and review-required cases. The reader test generates a separate synthetic XMDF, rotated 2DM and multilayer GeoPackage, then reopens the written outputs to check the direction and station outcomes.

```powershell
# From the ryan-tuflow checkout
py -3.14 -m pytest tests/functions/tuflow/test_po_placement.py -q
# From the ryan-tools checkout
py -3.14 -m pytest tests/functions/tuflow/test_po_vector_reader.py tests/orchestrators/tuflow/test_po_placement_workflow.py -q
```

Synthetic cases check the software behaviour. Representative coarse-run comparison, native solver ingestion and follow-up discharge qualification require an authorised model and native test environment.


## Experimental audit of existing and proposed PO lines

Use the wrapper's `--audit` mode or the Python API to compare manually drawn sections with proposed ones. Provide a named layer and a persistent ID
field for each group. Native layers are filtered to exact `Q_` features. For generic trial lines, supply
`native_po=False` and name the ID field. The audit keeps the vertex order of each line, including at bends.
It reprojects the source geometry into the supplied projected metre CRS. Put every line across its intended
reporting width before comparing the results.

Save the following as `po_audit.toml` and adapt the paths, exact native times, CRS and criteria. Relative paths are
interpreted from the TOML file's directory. Supply any number of named `[[layers]]` entries with the appropriate role.

```toml
xmdf = "results/coarse.xmdf"
mesh = "results/coarse.2dm"
result_crs = "EPSG:28350"
confirm_result_si = true
times_hours = [0.0, 1.5, 2.0, 2.5, 4.0]
output_directory = "po_audit_01"

[[layers]]
path = "gis/current_po.gpkg"
layer = "2d_po_current_L"
role = "existing"

[[layers]]
path = "po_trial_01/2d_po_PARA_L.gpkg"
layer = "2d_po_PARA_L"
role = "proposed"
# id_field = "Label"
# native_po = true

[criteria]
max_step_m = 2.5
min_depth_m = 0.10
min_coverage = 1.0
significant_flow_m3s = 0.5
bypass_extension_m = 10.0
```

```powershell
py -3.14 ryan-scripts/TUFLOW-python/po_and_timeseries/place_2d_po.py --audit --config "D:\hydraulics\po_audit.toml" --no-pause
py -3.14 ryan-scripts/TUFLOW-python/po_and_timeseries/place_2d_po.py --audit --config "D:\hydraulics\po_audit.toml" --write --no-pause
```

The first command previews. The second writes a new output directory. The audit returns 1 on a failed run or if a
section is unresolved. A published bundle retains unresolved rows and their reasons. Review-required sections can
still be resolved geometrically and are included in the output.

To call the same audit from Python, supply the layers, exact times and criteria directly.

```python
from pathlib import Path

from pyproj import CRS

from ryan_library.functions.tuflow.po_audit import AuditCriteria
from ryan_library.orchestrators.tuflow.po_audit import run_po_audit
from ryan_library.orchestrators.tuflow.po_placement_config import LayerSource, PoAuditLayer

criteria = AuditCriteria(
    max_step_m=2.5,
    min_depth_m=0.10,
    min_coverage=1.0,
    significant_flow_m3s=0.5,
    bypass_extension_m=10.0,
)
report = run_po_audit(
    Path("results/coarse.xmdf"),
    Path("results/coarse.2dm"),
    result_crs=CRS.from_epsg(28350),
    confirm_result_si=True,
    times_hours=(0.0, 1.5, 2.0, 2.5, 4.0),  # Replace with the run's exact timestamps.
    layers=(
        PoAuditLayer(LayerSource(Path("gis/current_po.gpkg"), "2d_po_current_L"), "existing"),
        PoAuditLayer(LayerSource(Path("po_trial_01/2d_po_PARA_L.gpkg"), "2d_po_PARA_L"), "proposed"),
    ),
    criteria=criteria,
    output_directory=Path("po_audit_01"),  # Omit for in-memory results.
)
```

Choose times that bracket the expected active period, including possible flow reversals. Each specified time must
occur exactly in both the source vector and depth datasets. The API processes a snapshot at a time. It retains the
small per-line/timestep summaries and repeats source validation for each snapshot, so begin with a limited, deliberate
time selection on a large model.

For each straight segment of a line, the calculation uses midpoint quadrature with intervals of equal length no longer
than `max_step_m`. The left-hand normal follows the digitised order on each segment. It multiplies the normal
component of unit flow by the interval length. When the source contains velocity components, it also multiplies by the
local coincident depth. Probes with valid depth at or below `min_depth_m` contribute zero. Missing coincident data
reduce length-weighted coverage. Reported flux totals for a partially covered line describe its observed length.
The default example requires full coverage to select a representative time or assess temporal sign. Select a smaller
step when narrow paths are plausible and test sensitivity to the probe spacing.

The earliest adequately covered snapshot with the greatest sum of absolute normal flux is representative. This can
select a snapshot with strong opposing flow even when its net flow is small. Totals in both directions, net flux,
normal fraction, wet runs, coverage and distinct supporting mesh faces are retained. A significant negative net result
is relative to the digitised order. A temporal reversal requires observations of both significant signs. The reported
pair of native times brackets consecutive significant observations and may span dry, weak or missing observations.
The audit only detects changes visible in the chosen snapshots.

Wet runs split at dry or missing probes. A separated-wet-path warning requires observed wet probes on both sides of
a known dry gap. If `bypass_extension_m` is positive, the audit extends the first and last segments outward by that
distance and reports their measurements separately. Significant normal flow on an extension flags a possible bypass.
An extension can leave the mesh or miss water around an island, bend or junction. Review coverage, adjacent wet areas
and the full floodplain in QGIS. The calculation screens sampled coarse-model flow. Native PO discharge and hydraulic
connectivity require separate comparison against the solver and the model layout.

The output directory must be new and its parent must exist. Load `sections` from `po_audit.gpkg` in QGIS and apply
`po_audit.qml` using the layer's style menu. The style uses the audit status. Use the role and warnings fields to
identify each line's origin and the issues to inspect. The CSV has a row per section and observation with separate
measures for the supplied line and extensions. For unresolved geometry it records the reason with an empty timestamp.
The manifest records the source files, layers, native times relative to model start, CRS, source vector, SI units and criteria.
The API checks the input files' sizes and modification times across the audit and during output publication.

### Centreline stations and section sensitivity

Use an ordered, projected centreline to generate explicit station points. Width still comes from a supplied site
polygon when using `place_section`. Assign persistent IDs when writing a station layer for the placement CLI. Keep
the centreline and origin fixed for any ID convention based on chainage.

```python
from shapely.geometry import LineString

from ryan_library.functions.tuflow.po_section_trials import centreline_stations, nearby_transects

centreline = LineString([(300000, 6170000), (300000, 6170200)])
stations = centreline_stations(centreline, [50.0, 100.0, 150.0])

reference = LineString([(299980, 6170100), (300020, 6170100)])
variants = nearby_transects(
    reference, offsets_m=[-5.0, 5.0], rotations_deg=[-10.0, 10.0]
)
```

Positive offsets follow the left normal of the original end-to-end chord. Angles are counterclockwise. Variants include
the base, the pure adjustments and their combinations. The line length is preserved, so check whether a trial still
spans the intended banks, reporting limits and wet width. To evaluate them, call `prepare_section` for each line, then
`sample_section` for each prepared variant at the same native times. Use `summarize_section` for each variant and pass
the resulting `(variant, summary)` pairs to `compare_transects`. It ranks by overall audit status, coverage, fraction
of vector activity normal to the line, distance and angle from the base, then gross normal flux. It measures the
changes in net and gross flow at the base line's representative time so each difference uses the same source
conditions. Review the audit for each variant, especially changes in wet paths and off-end flux.

```powershell
# From the ryan-tuflow checkout
py -3.14 -m pytest tests/functions/tuflow/test_po_audit.py -q
# From the ryan-tools checkout
py -3.14 -m pytest tests/functions/tuflow/test_po_vector_reader.py -q
```

The tests check uniform velocity/depth, bent sections, flow reversal, coincident coverage, separated wet paths, bypass,
and side-by-side input lines read through synthetic XMDF and reopened in a GeoPackage. Site-specific tolerances,
representative runs, QGIS desktop rendering and native discharge comparison remain engineering qualification steps.
