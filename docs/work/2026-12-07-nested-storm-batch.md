# Nested-frequency storms: event JSON and catchment batch

**Status:** #393 merged; catchment mode consolidated into the experimental nested storm wrapper; engineering gates retained. Issue [#391](https://github.com/Chain-Frost/ryan-tools/issues/391).
**Owner:** contributor / maintainer.
**Updated:** 2026-12-20. **Next review:** 2027-01-03.
**PR:** [#393](https://github.com/Chain-Frost/ryan-tools/pull/393).
**Branch:** `feat/nested-storm-batch-catchments`; base `25945198da3be57d7d8a1f479c61d58f1036f986`.
Historical feature delivery merged at `611f3eb779b5835a9e34994e898ca1bcfb766661`; no release, native model modification or wider engineering acceptance implied.

## Scope and methodology

The [original #350 storm engine](https://github.com/Chain-Frost/ryan-tools/pull/350) is unchanged.
Both catchment and normalized event JSON modes now use the single repository-only `generate_nested_storms.py` entry point and the same curve, loading-order, loss and ARR adapters. The numerical workflows retain their distinct input/output contracts.
This workflow uses **one nominated active footprint per catchment** with ARR centroid rainfall by default or an explicitly selected WA grid extraction.
The batch defaults to **ARF = 1.0 at every duration**. Use `--apply-arf` or set `APPLY_ARF = True` to calculate
duration-specific ARR factors. Applying these factors before deriving the increments changes both the total and
the shape of a nested-frequency hyetograph. Assigning a joint frequency to the resulting areal storm requires
separate evidence. Check the hydrological catchment and the order of TUFLOW activation and deactivation commands
before accepting the area and centroid in the inventory. The provider request datum and cadence remain subject to
[#369](https://github.com/Chain-Frost/ryan-tools/issues/369).

## Offline WA Datapack example

Use the extracted [v1.2.0 release](https://github.com/Chain-Frost/hydrology-datapack/releases/tag/v1.2.0)
with its public `datapack-v1.2.json` at the root. Install h5py in the runtime. Keep the catchment definitions
from the ARR example below and set the following in the copied wrapper. Check the native probability
convention before selecting tokens. This example uses zero losses and no preburst for illustration.

```python
WA_ROOT = Path(r"C:\Hydrology\Datapack")
WA_TOKENS = ["01000"]  # Original source notation, retaining leading zeroes
WA_SAMPLING = "centroid"  # Or "polygon"
ARR_REQUEST_CRS = None  # GDA94 is selected automatically for WA
DURATIONS_MIN = [60, 1440]
TIMESTEP_MIN = 5
INCLUDE_BASELINE = True
CLIMATE_SCENARIOS = []
APPLY_ARF = False
LOSSES = {"spec": {"initial_loss_mm": 0, "continuing_loss_mm_per_hour": 0}}
CATCHMENT_OVERRIDES = {}
EVENT_LOSS_OVERRIDES = []
ALLOW_NETWORK = False
```

Run without `--write` to preview the GIS/event matrix. On write, the native reader checks the release
inventory and hashes the NetCDF once for the batch before creating the output directory. The CLI overrides
are `--wa-root`, `--wa-tokens` and `--wa-sampling`. ARR's editable AEPS and IFD_BASELINE_YEAR settings
apply only in ARR mode. Explicit conflicting CLI selections fail. For the Python API supply `aeps=()`,
`wa_root`, `wa_tokens`, `request_crs="EPSG:4283"` and `baseline_year=1990`. No ARR cache or network
access is required. The historical 1961–1990 grid uses unity ARF. Climate adjustments, ARR regional
losses and ARR preburst lookups require separate inputs and are refused in this mode.

Centroid sampling selects the containing native cell. Polygon sampling averages point depths over the
active footprint using ellipsoidal intersection areas. This spatial mean does not establish the frequency
of a catchment-wide event. All shorter native anchors through the longest selected duration are retained.
Missing targets, uncovered or unacquired cells, and missing contributing depths cause an error.
Check legitimate zero depths for geographical applicability. Each WA event starts with `WA_` and the
native token. The QA summary separates native tokens from percentage AEPs and point depths from polygon
means. The manifest records the extracted depths and source bands, native cell window, geometry hash,
weighting, cell counts and dataset digest. Retain original GIS inputs for replay. The reserved name
`bc_dbase` is refused for catchments to protect the control CSV.

## Worked example: 15 separate catchments

Copy [generate_nested_storms.py](../../ryan-scripts/hydrology-python/generate_nested_storms.py) to your
project folder. Install the matching candidate package and the repository-approved PyTUFLOW wheel (see
[environments](../ENVIRONMENTS.md)). This wrapper is maintained as a review candidate, repository-only until the
acceptance gates below are satisfied. Run it with ordinary Python; no QGIS or TUFLOW process is started.

Select the batch mode with `--catchment-files`, `--catchment-json` or `--search-directories`, or edit the catchment settings in the copied wrapper. Do not combine these selectors with `--config` (the [normalized event JSON mode](#experimental-cli--normalized-json-mode)). Batch writes default to a new `nested_storms` directory; JSON writes require explicit `--output`. The following project values are illustrative, **not recommended design losses or storm selections**.

```python
CATCHMENT_FILES = [
    {"path": r"C:\Project\gis\2d_code_C01.gpkg", "layer": "code", "catchment_id": "C01"},
    {"path": r"C:\Project\gis\2d_code_C02.shp", "catchment_id": "C02"},
]
# Alternatively set CATCHMENT_FILES = [] and discover all 15:
SEARCH_DIRECTORIES = [r"C:\Project\catchment_codes"]
FILE_PATTERNS = ["2d_code*.gpkg", "2d_code*.shp"]
RECURSIVE = False
ARR_REQUEST_CRS = "EPSG:4326"  # select explicitly after agreeing the provider convention
AEPS = ["50%", "20%", "10%", "5%", "2%", "1%", "0.5%", "0.2%"]
DURATIONS_MIN = [60, 180, 360, 720, 1440, 4320]
TIMESTEP_MIN = 5
LOADING_PATTERNS = ["FL", "ML", "BL"]
IFD_BASELINE_YEAR = 2030
INCLUDE_BASELINE = True
CLIMATE_SCENARIOS = ["2050:SSP2"]
APPLY_ARF = False  # Unity at every duration; opt in to calculated ARR factors.
LOSSES = {"spec": {"initial_loss_mm": 15, "continuing_loss_mm_per_hour": 2}, "mode": "burst"}
CATCHMENT_OVERRIDES = {
    "C01": {"area_km2": 5.4, "losses": {"spec": {"initial_loss_mm": 18, "continuing_loss_mm_per_hour": 2}}},
}
EVENT_LOSS_OVERRIDES = [
    {"catchment": "C01", "aep": "1%", "duration": 60, "scenario": "BASE",
     "losses": {"spec": {"initial_loss_mm": 12, "continuing_loss_mm_per_hour": 2}}},
]
EXPORT_GROSS = True
EXPORT_EXCESS = True
EXPORT_MODE = "independent"
OUTPUT = Path("nested_storms")
ARR_CACHE = Path("nested_storm_arr_cache")
WRITE_QA_WORKBOOK = True
WRITE_PLOTS = False
WRITE = False
ALLOW_NETWORK = False
MAX_REQUESTS = 0
```

Use either explicit input or directory discovery (or both with disjoint files). For discovered files, use the
filename stem as the ID in overrides, e.g. `2d_code_C01` rather than `C01`. Remove or adapt the illustrative
overrides when their IDs do not match. A GeoPackage with more than one layer requires explicit layer selection.
To split one layer by a field use e.g. `{"path": "codes.gpkg", "layer": "codes", "catchment_id": "Site",
"group_by": "Catchment"}`. The ID becomes `Site_<attribute>`. IDs must be unique safe ASCII letters, digits
or underscores. Code must be numeric 1; configure `code_field` if needed. Mixed codes are refused by default;
use `accept_mixed_codes=True` only after verifying that selecting and dissolving Code 1 is the intended footprint.
The workflow validates every geometry, unions polygon features without overlapping area double-counting, retains
holes and multipart areas, projects to a local WGS84 Lambert azimuthal equal-area CRS (densified source edges),
calculates physical area and area-weighted centroid, and transforms coordinates to the selected request datum.
A centroid outside the geometry is retained and warned, including centroids inside holes.

Preview (no request, no writes):

```powershell
py -3.14 generate_nested_storms.py --no-pause
```

The preview gives the catchment inventory and requested matrix count. Apply project-specific changes first.
For 15 catchments, 8 AEPs, 6 durations, 3 patterns, baseline plus one scenario: 4,320 series and at most
30 unique point/layer requests. Enable network **only with an appropriate provider-approved request plan**.
The cap is a user-supplied upper bound, not a provider quota. The pinned client performs serial requests
with zero retries; a failed request, including 403/429, prevents further requests. No TP archives are downloaded.
The public client requests its standard ARR layers, including TP link metadata, but not the TP archives.
The public `build_params` establishes that the AEP, duration and individual climate scenario do not change the
layer-set request. Climate-enabled and baseline requests have separate keys.

```powershell
py -3.14 generate_nested_storms.py --write --allow-network --max-requests 30 --no-pause
```

Replay with the exact same geometry, datum and cache snapshot, no live access, and a **new** output directory:

```powershell
py -3.14 generate_nested_storms.py --write --no-allow-network --output nested_storms_replay --no-pause
```

The cache is separate from run outputs to make replay convenient. Each immutable receipt contains the exact
request parameter map, endpoint, user-declared datum and snapshot, retrieval UTC, source version if supplied,
complete parsed response as exposed by PyTUFLOW's public `raw` property and SHA-256 of canonical JSON. This is
not a hash of the original HTTP response bytes; the public reader does not provide those bytes. Request identity
and echoed coordinates must match exactly; a mismatch or missing data fails closed. The snapshot is a local
namespace, not a source version. A deliberate refresh uses a different snapshot and request budget.
The existing spatial IFD cache keys explicitly selected native-grid data and does not accept RecIFD; do not
share its entries with this recommended point IFD workflow. A cache miss with network disabled/budget exceeded
is a preflight failure; no production directory is created.

All operational settings have CLI equivalents; use `--help`. For structured values the JSON argument
(`--catchment-json`, `--losses`, `--catchment-overrides`, `--event-loss-overrides`) replaces that setting,
not an individual storm configuration. Paths are relative to the terminal working directory. For common
configuration use editable numbers in the `LOSSES` spec; zero explicitly selects zero loss. Loss overrides
are applied common → catchment → ordered matching event rules (later rule wins for a duplicate option).
A `spec` override supplies the **entire** spec, not just one field. Event selectors may omit catchment, AEP,
duration or scenario to match all values of that axis. Unknown IDs and unmatched rules fail preflight.

### Loss options and climate basis

- `burst`: supplied IL has already been reduced for preburst; no further PB subtraction.
- `storm_reduce`: full storm IL, with `arr_preburst_percentile: "recommended"` (or an explicit supported
  percentile, `preburst_depth_mm` or `preburst_ratio`). A preburst larger than available IL is rejected.
- `complete`: full storm IL and explicit `preburst_increments_mm`; alternatively ARR percentile plus
  explicit `preburst_duration_min` divisible by timestep. Constant prefix is deliberately selected by the
  user; no ensemble pattern download or inferred prefix shape.
- Explicit `arr_regional_losses: True` instead of a user spec uses the shared regional adapter and requires
  full storm loss semantics. Missing user losses never silently use regional losses.
- Manual values default to **no** climate loss adjustment, even for a future scenario (the rainfall still
  uses the existing historical IFD × SSP factor method). Use event override(s) with
  `"scenario": "2050_SSP2", "losses": {"arr_climate_loss_factors": True}` only when user losses are
  on the historical reference basis of the existing #350 absolute-factor adapter. Already adjusted values
  or other reference years need explicit scenario-specific specifications. Regional future losses use the
  existing absolute factors by default. Never multiply an already adjusted loss a second time.
- Proportional losses are supported for precomputed excess only. Gross native IL/CL controls cannot
  represent this convention or a runoff coefficient; select `EXPORT_GROSS=False`, `EXPORT_EXCESS=True`.
- A source must have an exact target-duration anchor and coverage at or below the requested timestep.
  A 1-minute timestep is not implied by a 5-minute minimum source. No short-duration rainfall extrapolation.
  The existing rolling-depth discrepancy calculation is preserved; review nonzero departures, not a changed pattern.

### Output and TUFLOW use

Independent mode is default. For each selected kind, a separate folder for each catchment contains a
column-oriented rainfall CSV, BC database, TEF and TRD with unique event names. Time is hours, increments
are mm, with leading/trailing zeros and blank tails for shorter storms.

```text
nested_storms/
  catchment_inventory.gpkg
  catchment_inventory.csv
  rainfall_gross/C01/C01.csv
  rainfall_gross/C01/bc_dbase.csv
  rainfall_gross/C01/Event_File.tef
  rainfall_gross/C01/rainfall_losses.trd
  rainfall_excess/C01/...
  qa/event_summary.csv
  qa/rolling_depth_checks.csv
  qa/failed_events.csv
  qa/nested_storm_summary.xlsx
  qa/manifest.json
```

Combined mode is explicit (`--export-mode combined`): one rainfall CSV per uniquely named boundary in the
kind directory, one BC database and one TEF for all boundaries, and one TRD. The shared event axis is
identical across sites. It supports only the global event IL/CL mechanism: if any adopted gross IL/CL
differs across catchments for the same event, **no combined gross export is produced**. Select independent
output or explicitly reviewed precomputed excess, or design a separate qualified material/soil loss workflow.
TRD variables include common `IL_RF` and `CL_RF` and corresponding equal per-boundary variables.
Explicitly connect the proper variables to your model's intended rainfall losses; the script does **not**
modify TCF/TBC, materials, soil files or GIS. For example a single global rainfall boundary uses the
generated BC database name and the two global rainfall loss variables. Polygon RF boundaries still require
project-specific GIS assignment. In excess mode both generated model losses are zero; review and disable
any duplicate material/soil rainfall loss yourself. Binned Python excess and native TUFLOW within-interval
IL exhaustion are not hydraulically interchangeable without qualification.

Read the workbook and manifest before using any rainfall. The `arf_override` field is `1.0` for unity and `null`
when the run uses calculated factors. The event summaries report the resulting target-duration factors.
The manifest is written last, with a success/failure
status; an interrupted run without a manifest is incomplete. Source failures and unsupported events are
enumerated; a failed calculation or incompatible bundle writes QA only rather than an incomplete rainfall
set. Existing paths/cache entries are never replaced. Choose a fresh directory after a failed/interrupted run.

## Validation and remaining acceptance

- Reused the existing #350 numerical engine; no new rainfall/ARF equations, no repeat of the 450/324-storm campaigns.
- Portable Linux Python 3.12 with repository-pinned PyTUFLOW 1.3.1
  (`0121101650fd8e931af8d09cadb23bd43f6fefbd`): synthetic GIS (including overlap, holes, multipart, mixed Code,
  explicit layer selection, geographic/projected CRS and invalid/missing geometry cases), request-key and
  429-stop, offline replay and no-clobber, direct-engine rainfall comparison and 2-boundary parser checks passed.
- The 15-catchment synthetic acceptance uses genuine retained baseline numerical tables and a distinct
  genuine retained climate-table extract, deliberately combined **only in a mocked source** with coordinate
  echoes. This is not a genuine response for the synthetic catchments, real combined climate acceptance
  or a project rainfall recommendation. 4,320 requested/generated; 30 mocked calls; 288 event columns/site;
  workbook, expected series count and CSV-to-QA rainfall mass checks passed. Initial benchmark 16.36 s wall including process startup,
  762,596 KiB peak child RSS, approximately 37 MiB output and 360 KiB receipts. No multiprocessing.
- Focused source verification: 46 passed in the final corrected combined suite across the five files. Used
  `python -m pytest --noconftest -q tests/functions/hydrology/test_nested_storms.py
  tests/functions/hydrology/test_nested_storm_sources.py tests/functions/hydrology/test_nested_storm_pytuflow.py
  tests/functions/hydrology/test_nested_storm_batch.py tests/scripts/test_nested_storm_wrapper.py`.
  The selected files are self-contained; the unrelated test-data submodule/root fixture check was not
  initialised locally. Hosted CI retains its normal fixture and runtime policy. Ruff 0.16.6 format/lint,
  strict Pyright 1.1.414 on all modified Python, Loguru policy, documentation links and inventory check passed.
- Pinned public `validate_batch_inputs` resolved every one of the 4,320 independent gross BC/TEF
  event references (15 disposable minimal TCFs, 288 runs each, 101.15 s wall). Each used
  `ValidationOptions(check_bc_csv_headers=True, check_raster_metadata=False, check_crs=False)`.
  This is parser/header acceptance, not solver or projection acceptance; small dual-boundary gross/excess
  tests also read the selected rainfall columns through the public TCF context.
- Verified exact PyTUFLOW wheel SHA-256 `b223a803d5c900b85c50855fc18128855dde016ac60e191de63043b440538fc3`.
  Initial no-bump build required the QGIS resource submodule; after initialising only that dependency,
  `python repo-scripts/build_library.py --no-bump --skip-pip` passed. Candidate wheel version 26.12.4.1,
  SHA-256 `18b7fb09bd0b478081c2d1bdb47c05e8a11c463307dcdb834d0045d10389541c` (corrected build).
  Installed into an isolated target using `pip install --no-deps --target`, confirmed imports originate
  there, and ran the copied wrapper outside the source tree with explicit CLI settings, preview and
  offline combined gross/excess export (12 series); selected CSVs byte-identical to source outputs; 12 optional headless plots also produced.
  The wheel is a local verification artifact, not a release.
- Existing JSON wrapper remains compatible. Existing native evidence is single-boundary #350; new combined
  controls have parser evidence only. `native_qualified` stays false. Test on licensed native TUFLOW with
  at least two polygon rainfall boundaries; verify total rainfall, selected columns, loss handling and
  within-interval timing. Do not infer hydraulic parity from parser readback.
- Linux checks are not Windows Python 3.11/3.15, mapped-drive, native TUFLOW or provider live-request acceptance.
  Owner-local testing and current exact-head GitHub CI are required. No live ARR data requested in development.
- **Lifecycle:** maintained candidate wrapper, repository-only, not listed as a supported installed-wrapper/MCP
  workflow until owner review, real provider and native combined-control gates. The copied wrapper uses the
  installed package (no repository path injection); MCP catalogue promotion is a separate review decision.

**Hosted first checkpoint:** [run 47743839181](https://github.com/Chain-Frost/ryan-tools/actions/runs/47743839181)
on `bb7f9741e0de83014e369f5ea58d99b0634ff1a9`: Ruff, package and POSIX checks passed;
Windows Policy found one unnecessary Matplotlib type-ignore annotation. Replaced the version-sensitive
pyplot call with the public object-oriented headless figure API, tested optional plots and rebuilt/replayed
the package. No numerical engine or provider change. Corrected head must pass fresh hosted CI.

Historical next action at the earlier checkpoint: review PR and check exact-head CI. Following merge and CLI
consolidation, confirm the unified CLI's exact-head CI, complete Windows installed and copied-script acceptance
and permission-cleared single-point provider replay, then bounded native combined RF acceptance.
Release/promotion and engineering acceptance remain distinct from feature delivery.


### 2026-12-20 integration

Grid-aligned GDA94 inputs retain their original edges. Other footprints transform directly from the source CRS to the sampling CRS, independently of the equal-area centroid calculation. Regression checks cover one cell and the 100 by 100 cell limit. Five installed-wheel checks passed, including the copied wrapper.

The branch reconciles the original batch work with main and reuses the WA reader from #400.
Linux Python 3.12, pinned PyTUFLOW, synthetic HDF5 and GPKG checks covered centroid and polygon modes,
the retained shorter anchor, explicit zero losses, rejected unsupported targets and conflicting settings,
and the case-insensitive control basename. Run `python -m pytest --noconftest -q` with the four
hydrology modules for nested storms, sources, batch and Datapack IFD and the original wrapper tests.
56 passed across these selections. The published-grid test requires WA_IFD_ROOT and was skipped.
The source overlay used the released 26.12.20.6 wheel for unchanged components. A verification rebuild
used its staged QGIS styles. Hosted source validation remains separate.

Keep [#394](https://github.com/Chain-Frost/ryan-tools/issues/394) open for the authorised 15-catchment
Windows comparison. Record only public-safe counts and residuals. Preserve the outstanding owner approval,
native solver, mapped-drive and live-provider gates above. No live requests or project inputs were used.

## Outcome and scope

Implement the user-selected [v2 workbook](https://github.com/Chain-Frost/excel-resources/blob/6cb86e7c4bece209099891ab7004d074bd02598b/workbooks/TUFLOW/TUFLOW%20Nested%20Frequency%20Storms%20v2.xlsx) as reusable Python hydrology code and an offline experimental CLI. No RORB storm export or model execution. The attached workbook has SHA-256 3b7fd4066d209dca109db239d27f78efda72cff77e070d087b820617aad59959 (39,427,881 bytes). Credit the workbook's original author, Krey Price / Surface Water Solutions. Instructions!A7/D7 links directly to [the original frequency storm calculator](https://surfacewater.biz/frequency/), which now points to [HydroSchool](https://www.hydroschool.org/frequency/). Instructions!A9 credits its creator. [Australian Water School](https://awschool.com.au/) is a possible distribution channel recalled by the owner, not verified for this v2 adaptation. The original public page links V1.0 and describes a conservative sensitivity/screening storm, not a probability-equivalent ARR ensemble. Do not commit the original workbook or cached site data.

The nested algorithm follows the workbook's piecewise-linear depth-duration calculation and FL/ML/BL order, not arbitrary intensity sorting. The ML one-minute conventions for 360/1440/4320 minutes rotate the sequence by one. The known Calculations!B1837 band transition at 30 h is not reproduced: conserve the intended design depth. Record discrepancies against the workbook rather than regenerate golden values. Other timesteps are an explicit extension, not Excel parity. Exact target anchor and source coverage at/below timestep are mandatory; interpolation is linear between adjusted depth anchors, with zero origin. Missing 1-minute ARR IFD data must not be silently extrapolated: choose a timestep supported by the input.

## API and adjustments

Use `ryan_library.functions.hydrology.nested_storms`. `RainfallCurve` is one site/source, exact AEP label, scenario and increasing `DepthAnchor` records. Each anchor stores point depth, ARF and rainfall factor separately. Compute scenario point depth then apply ARF at EVERY anchor, not just the target duration. An explicit `arf_override=1.0` disables reduction across all anchors. Do not treat adjusted areal rainfall as point rainfall. A falling adjusted depth curve is invalid; rolling maximum checks expose any departures from the input nested depths (not all curves are concave). Report aligned durations only.

- `curve_from_bom` accepts the existing parsed BoM IFD object; the maintained reader lives in `runoff_routing.bom_ifd` and is already used by rainfall-loss screening. No RORB conversion is included. Factors may be provided by duration; no implicit missing-factor fallback.
- `curves_from_arr` consumes the public PyTUFLOW ARR `EventResult` fields, groups by AEP/scenario and checks point x ARF against areal depth. Scenario point rainfall is already climate adjusted, so leave the additional rainfall factor at unity. It requires a single site's events and adequate source IFD anchor coverage. Do not infer absent short-duration anchors from available ARR temporal patterns. A saved-response depth-only adapter now supplies exact IFD rows independently of TP selection; see the [original qualification record](https://github.com/Chain-Frost/ryan-tools/blob/83f5afd8f32512cbe2fb130d08d2038eda846b8c/docs/work/2026-11-28-nested-frequency-storms.md).
- Reuse the existing [rainfall-loss screening](../RAIN_LOSS_SCREENING.md) IL/CL and IL/coefficient calculation. Each requested target event receives its own `EventLosses`, including separate initial/continuing loss multipliers and crossing-bin convention. Apply loss multipliers before preburst reduction. No default site losses are invented.
- `burst`: supply already adjusted burst IL; do not subtract preburst again. `burst_losses_from_arr` reuses a burst-only upstream event's IL/CL without reapplying its factors.
- `storm_reduce`: supply storm IL plus an explicit scenario preburst depth, or an ARR-style preburst ratio multiplied by the adjusted POINT depth at the target duration. The adopted burst IL is adjusted storm IL minus PB. If PB exceeds storm IL, reject and require complete storm; no clipping.
- `complete`: supply a deliberate preburst hyetograph in mm at the chosen nested timestep, with full storm IL and no additional PB subtraction. Prefix is already scenario-adjusted. An upstream per-TP preburst pattern is not automatically assigned to the synthetic nested storm.
- For climate change, distinguish already adjusted upstream events from baseline user loss values requiring multipliers. Scaling an already reduced burst IL and recomputing from adjusted storm IL minus PB are DIFFERENT conventions. No second adjustment to upstream ARR outputs.
- For gross rainfall export, apply the corresponding loss basis in the hydraulic model. For excess rainfall, do not apply the same losses again. Complete storm includes preburst; reduced-burst output omits it by design. CL units mm/h.

The original workbook applies proportional loss before IL/CL (Enter Losses!B5:B6 and 1-hr FL!C5, AQ5, BK5). The optional proportional_loss_fraction now scales rainfall before the shared loss kernel; gross remains unmodified. For storm_reduce, subtract PB after proportional loss, consistently with complete-storm accounting. The shared IL + coefficient mode applies the coefficient AFTER IL and is not equivalent; combining it with nonzero proportional loss is rejected. The workbook subtracts full CL capacity per minute; select full_increment to reproduce that convention. Its IL formula references the previous post-IL cell (including a header at the first interval) rather than persistently tracking remaining IL; this can mis-handle first-bin exhaustion or a dry gap. The shared kernel deliberately tracks remaining IL instead. Synthetic tests cover nonzero proportional loss, PB reduction and dry gaps. Cached workbook loss settings are all zero; nonzero formula comparison/acceptance remains outstanding. No implicit claim of ARR AEP-equivalent runoff or native TUFLOW loss equivalence.

## Experimental CLI — normalized JSON mode

The repository-only script `ryan-scripts/hydrology-python/generate_nested_storms.py` supports both normalized event JSON and a catchment-polygon batch mode described above. Select event JSON with `--config`; do not combine it with `--catchment-files`, `--catchment-json` or `--search-directories`. The batch mode defaults to a `nested_storms` output directory; JSON writes require an explicit `--output` path. JSON mode accepts explicit per-event options. It reads either normalized rainfall curves or saved BoM/ARR inputs, using the existing readers and public ARF and climate factor interfaces. Saved inputs remain the default; point retrieval requires explicit network opt-in. See the source settings below. Example synthetic config:

```json
[
  {
    "name": "1pct_60min_baseline",
    "curve": {
      "aep": "1%",
      "source": "synthetic",
      "anchors": [
        {"duration_min": 1, "point_depth_mm": 4, "arf": 0.95},
        {"duration_min": 60, "point_depth_mm": 60, "arf": 0.85}
      ]
    },
    "duration_min": 60,
    "options": {
      "loading": "ML",
      "arf_override": 1.0,
      "losses": {
        "spec": {"initial_loss_mm": 30, "continuing_loss_mm_per_hour": 3},
        "mode": "storm_reduce",
        "preburst_ratio": 0.1,
        "initial_loss_factor": 1.0,
        "continuing_loss_factor": 1.0
      }
    }
  }
]
```

Preview: `python ryan-scripts/hydrology-python/generate_nested_storms.py --config events.json`.

Write a NEW file (explicit `--output` is required with `--config --write`): `python ryan-scripts/hydrology-python/generate_nested_storms.py --config events.json --output gross.csv --kind gross --write`. Use `--kind excess` only when losses are provided for every event. Separate gross and excess outputs. CSV uses hours, mm per interval, leading/trailing zero, blanks after shorter columns. The candidate bundle exporter also writes BC database, TEF and event loss variable controls; native TUFLOW ingestion and loss timing remain unqualified. CLI is experimental and not yet an installed/MCP-discoverable supported wrapper.


### Original workbook and native qualification

The [original #350 qualification and source record](https://github.com/Chain-Frost/ryan-tools/blob/83f5afd8f32512cbe2fb130d08d2038eda846b8c/docs/work/2026-11-28-nested-frequency-storms.md) preserves the independent workbook comparisons, native Global Rainfall runs and exact tested scope. The generic manifest remains `native_qualified=false`; do not generalise the bounded native evidence or infer AEP-equivalent runoff. #391/#394 retain the batch and provider acceptance; #319 retains loss timing.
