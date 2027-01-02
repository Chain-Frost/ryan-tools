# Ryan Tools workflow examples

[Installation and workflow guide](../README.md) · [File converters](#supported-file-converters-and-formats)

## Parse a TUFLOW result filename

`TuflowStringParser` extracts the configured data type and run metadata from a result path:

```python
from pathlib import Path

from ryan_library.classes.tuflow_string_classes import TuflowStringParser

parser = TuflowStringParser(Path("M11_01p_00120m_TP01_1d_Q.csv"))

print(parser.data_type)
print(parser.raw_run_code)
print(parser.clean_run_code)
print(parser.aep)
print(parser.duration)
print(parser.tp)
```

The authoritative suffix registry is
[owned by `ryan-tuflow`](https://github.com/Chain-Frost/ryan-tuflow/blob/main/src/ryan_tuflow/classes/tuflow_results_validation_and_datatypes.json).
It contains both processor-backed tabular types and raster classifications used for discovery.

## Load TUFLOW data for exploration

`load_tuflow_data()` handles discovery, logging, serial or parallel processing and optional location filtering:

```python
from ryan_library.functions.tuflow.notebook_helpers import load_tuflow_data

collection = load_tuflow_data(
    paths=["results"],
    data_types=["Q", "V", "H", "Nmx", "Cmx", "Chan", "EOF"],
    parallel=True,
    locations=["Culvert_01"],
)

timeseries = collection.combine_1d_timeseries()
maximums = collection.combine_1d_maximums()
```

Processor-backed types currently include `POMM`, `PO`, `Cmx`, `Nmx`, `Chan`, `ccA`, `RLL_Qmx`, `Q`, `H`, `CF`,
`V`, `EOF` and `TLF`. See the [compatibility guide](../ryan_library/processors/tuflow/README.md) for combination behaviour and caching.

## Run TUFLOW models

Use the installed [TUFLOW runner](../ryan-scripts/TUFLOW-python/README.md#simulation-runner-inputs-and-launch-settings)
for model batches, GPU allocation, input checks and Resume. Agents can preview
the exact selection from the project directory without writing a launcher.

```powershell
tuflow-runner --tcf "runs/Model_~e1~_~s1~.tcf" --e1 Q20 Q100 --s1 EXG DES --gpu 0 1 --dry-run --compact --json
```

This previews four simulations. `--compact` hides the run list and dashboard.
Use it alone for a short text summary or with `--json` for agents. Omit
`--compact` to review the ordered runs. Use `--gpu 0 1` for two parallel runs or
`--gpu "0,1"` for one run at a time using both GPUs. For an existing BAT/CMD/TXT
selection use `--input-file runs.bat`. Check the plan before replacing `--dry-run`
with `--run-simulations`, which may consume licences and overwrite results.

## Run a ready-made TUFLOW workflow

Orchestrators are callable workflow controllers; wrappers add editable defaults, CLI handling, banners, exit codes and
optional pauses:

```python
from pathlib import Path

from ryan_library.orchestrators.tuflow.tuflow_culverts_merge import combine_culvert_maximums

combine_culvert_maximums(
    paths_to_process=[Path("results")],
    include_data_types=["Nmx", "Cmx", "Chan", "ccA", "RLL_Qmx", "EOF"],
    locations_to_include=["Culvert_01"],
    output_dir=Path("outputs"),
    export_mode="both",
)
```

Representative orchestrators cover culvert maximums and time series, PO/POMM combination, closure durations, peak and
stability checks, TUFLOW log summaries and result styling. The corresponding maintained wrappers are under
`ryan-scripts/TUFLOW-python`; use that folder's README and each wrapper's `--help` output as the current interface.

## Use other library helpers

RORB hydrograph discovery and parsing:

```python
from pathlib import Path

from ryan_library.functions.RORB.read_rorb_files import find_batch_files, parse_batch_output

batch_files = find_batch_files([Path("rorb_outputs")])
runs = [parse_batch_output(path) for path in batch_files]
```

12D culvert export processing:

```python
from pathlib import Path

from ryan_library.functions.process_12D_culverts import get_combined_df_from_files

culverts = get_combined_df_from_files(Path("12d_exports"))
```

For GDAL raster conversion, mosaics, flood extents, footprints, metadata and point-cloud conversion, use the
[maintained GDAL Python wrappers](../ryan-scripts/gdal-python/README.md). The BAT files that remain under
`ryan-scripts/gdal-bat` are legacy migration references and should not be selected for new work.

## Supported file converters and formats

The library provides Python-native and GDAL-backed conversion functions, batch orchestrators, and maintained wrappers across geospatial, point-cloud, CAD, hydrologic, and tabular formats:

| Domain | Source formats | Destination formats | Key library APIs and entry points | Notes |
| --- | --- | --- | --- | --- |
| **Raster translation & compression** | Any GDAL raster (`.flt`, `.asc`, `.rst`, `.xyz`, `.tif`, `.ecw`, etc.) | `.tif` (GeoTIFF), `.ovr` (pyramid overviews) | [`translate_to_geotiff()`](../ryan_library/functions/gdal/raster_processing.py), [`convert_rasters()`](../ryan_library/orchestrators/gdal/raster_workflows.py), [`gdal_translate_TIF_ovr.py`](../ryan-scripts/gdal-python/README.md#raster-conversion-and-compression) | Lossless conversion with choice of `tuflow` (DEFLATE) or `efficient` (tiled ZSTD) profiles. |
| **Raster mosaics & virtual datasets** | Multiple raster tiles (`.tif`, `.xyz`, `.asc`, `.flt`) | `.tif` (GeoTIFF mosaic), `.vrt` (VRT dataset) | [`merge_directory()`](../ryan_library/orchestrators/gdal/raster_merge.py), [`create_grouped_mosaics()`](../ryan_library/orchestrators/gdal/raster_mosaic.py), [`gdal_merge.py`](../ryan-scripts/gdal-python/README.md#mosaics), [`build_VRT.py`](../ryan-scripts/gdal-python/README.md#grouped-tuflow-result-mosaics) | Supports vector extent clipping, assigned CRS/NoData, and grouped TUFLOW result sets. |
| **Vector dataset translation** | `.gpkg`, `.shp`, `.fgb`, `.geojson`, `.sqlite` | `.gpkg` (GeoPackage), `.shp` (ESRI Shapefile), `.fgb` (FlatGeobuf), `.geojson` (GeoJSON), `.sqlite` (SQLite) | [`translate_vector_dataset()`](../ryan_library/functions/gdal/vector_conversion.py), [`require_vector_driver()`](../ryan_library/functions/gdal/vector_conversion.py) | Atomic vector translation via GDAL; multi-layer support for GPKG and SQLite. |
| **File Geodatabase export** | `.gdb` (ESRI File Geodatabase directories) | `.gpkg`, `.shp`, `.fgb`, `.geojson`, `.sqlite` | [`export_file_geodatabase()`](../ryan_library/orchestrators/gdal/file_geodatabase_export.py), [`discover_file_geodatabases()`](../ryan_library/orchestrators/gdal/file_geodatabase_export.py) | Batch GDB discovery; exports each layer to separate files or one multi-layer database. |
| **Raster to vector classification** | Depth, water level, or DEM rasters (`.tif`, `.ecw`, etc.) | `.gpkg`, `.shp`, `.geojson`, `.fgb`, `.sqlite` (flood extent polygons, raster footprints) | [`generate_flood_extents()`](../ryan_library/orchestrators/gdal/gdal_flood_extent.py), [`polygonize_flood_extent()`](../ryan_library/functions/gdal/raster_processing.py), [`gdal_flood_extent.py`](../ryan-scripts/gdal-python/README.md#flood-extents), [`gdal_raster_footprint.py`](../ryan-scripts/gdal-python/README.md#metadata-footprints-and-point-clouds) | Thresholding, band selection, optional GDAL sieve filtering, and boundary vectorization. |
| **LiDAR & point clouds** | `.laz` (compressed LiDAR) | `.las` (uncompressed ASPRS LAS point clouds) | [`convert_laz_to_las()`](../ryan_library/functions/lidar_processing.py), [`convert_laz_directory()`](../ryan_library/functions/lidar_processing.py), [`laz_to_las.py`](../ryan-scripts/gdal-python/README.md#metadata-footprints-and-point-clouds) | Memory-efficient chunked streaming preserving headers, point formats, scales, offsets, and VLRs. |
| **Elevation rasters to tables/points** | `.tif` (GeoTIFF DEMs) | Tabular `X, Y, Z` DataFrames, `.csv`, `.xyz`, `.las` | [`read_geotiff()`](../ryan_library/functions/terrain_processing.py), [`tile_data()`](../ryan_library/functions/terrain_processing.py), [`thin-raster-terrain-for-12D_v5.py`](../ryan-scripts/12D-python/thin-raster-terrain-for-12D_v5.py), [`tif-to-LAS-valid-only_v6.py`](../ryan-scripts/12D-python/tif-to-LAS-valid-only_v6.py) | Spatial tiling, NoData masking, and point thinning for 12D Model or tabular workflows. |
| **CAD, mining & 12D geometry** | `.str` (Surpac binary/text strings), `.dtm` (Surpac binary/text DTM meshes), `.dxf` (polyface meshes), 12D culvert export text | `.gpkg` (3D lines & polygon meshes), `.parquet` (geometry tables), DataFrames | [`get_combined_df_from_files()`](../ryan_library/functions/process_12D_culverts.py), [`dtm_str_converter_to_gpkg.py`](../ryan-scripts/cad-python/dtm_str_converter_to_gpkg.py), [`extract_dxf_polyface.py`](../ryan-scripts/cad-python/extract_dxf_polyface.py), [`polyface_parquet_to_gpkg.py`](../ryan-scripts/cad-python/polyface_parquet_to_gpkg.py) | Translates mining CAD and 12D export formats into modern GIS/Parquet geometries. |
| **Hydrologic & model results** | TUFLOW 1D/2D CSVs (`_POMM`, `_PO`, `_Cmx`, `_Nmx`, `_Chan`, `_ccA`, `_RLL_Qmx`, `_Q`, `_H`, etc.), `.tlf` logs, RORB `.out` files | `.xlsx` (multi-sheet styled workbooks), `.parquet`, `.csv`, DataFrames | [`load_tuflow_data()`](../ryan_library/functions/tuflow/notebook_helpers.py), [`parse_batch_output()`](../ryan_library/functions/RORB/read_rorb_files.py), [`ExcelExporter`](../ryan_library/functions/excel_export.py), [`save_to_excel()`](../ryan_library/functions/excel_export.py) | Ingests simulation outputs into consolidated tabular datasets, summary reports, and Excel exports. |

## Regional flows and rainfall data

For example, use [Ryan Hydrology](https://github.com/Chain-Frost/ryan-hydrology) for a
[regional estimate](../docs/REGIONAL_HYDROLOGY.md), then compare it with a fitted at-site
discharge using the [FFA comparison example](https://github.com/Chain-Frost/ryan-hydrology/blob/main/docs/ffa-comparison.md).
Keep the fitted statistic and source units with each result. Compare discharges in m³/s at
the same annual exceedance probability (AEP). An FFA non-exceedance fraction of 0.99
corresponds to an AEP fraction of 0.01, or 1% in Ryan Hydrology.

```python
from ryan_hydrology.functions.hydrology.event_frequency import aep_from_one_in_x, aep_percent_to_fraction

percent = aep_from_one_in_x(100)
assert percent == 1.0
assert aep_percent_to_fraction(percent) == 0.01
```

[PMP Toolkit probability inputs](https://github.com/Chain-Frost/pmp-toolkit/blob/main/docs/COMMON_CONTRACTS.md)
also use fractions where an annual probability is requested. The conversion above does
not assign a frequency to PMP or equate rainfall and discharge probabilities.
Extract the complete ZIP into an empty directory. With PMP Toolkit installed, run
`pmp-toolkit data verify --config project.json` there for the baseline and
`pmp-toolkit data verify --config preburst.json` for the historical GSAM pre-burst data.
Record the release, profile and catchment coverage used in the assessment.

## Exchange engineering data between packages

Keep the source identifier or file, original event label and quantity units with the exchanged values.
Also record the choices that affect interpretation, such as a duration-selection policy, loss model or
vertical datum. The source file, generated report and model input may each carry different metadata.

| Handoff | Fields to verify before use | Worked control |
| --- | --- | --- |
| IFD → TUFLOW rainfall boundary | Retain the exact IFD frequency label, source unit, file digest, area, areal reduction and losses. Convert intensity in mm/h to depth with the **source** duration in hours. Give the boundary event a separate model token. The boundary uses model hours and interval depth in mm. Identify gross or excess so losses are applied once. | The synthetic IFD's 1% AEP depths at 15, 30 and 60 minutes are 12, 18 and 24 mm. The 60-minute front-loaded event passes 12, 6, 3 and 3 mm to the reader, with zero boundary rows before and after. That is 24,000 m³ gross over 1 km². |
| TUFLOW POMM → critical event | Keep the source run, location, duration, temporal pattern and frequency token. Record the ensemble statistic, duration ranking and representative-event rule. Signed discharge and magnitude are separate fields. | The 60-minute mean magnitude is 30 m³/s. Observed TP03 has 20 m³/s magnitude and −20 m³/s signed discharge. The 120-minute mean is 23 m³/s. |
| TUFLOW PO → crossing solve | Match positive flow direction to the culvert geometry. Select flow in m³/s at the crossing and the downstream elevation in metres on the same datum as the culvert inverts. Pair samples by model hour within the same run. A missing water level stops the handoff. | In `Demo_01p_0060m_TP01_PO.csv`, the forward peak is 6 m³/s at 0.25 model h. Its tailwater is 10.2 m AHD and calculated headwater is 11.210 m AHD. The later −8 m³/s and 10.8 m AHD observations remain part of the source record. |
| Terrain → regional flow | Retain a projected, metre-based CRS for area and profile distances, the outlet and geometry source, and the mainstream slope method and units. Convert m² to km² and m/m to m/km before calling the regional method. Preserve the source ARI convention. | A 1,000 km² synthetic Pilbara catchment with equal-area slope 2 m/km has a review-stage 100-year source ARI estimate of 2,080.832 m³/s. |
| FFA → regional comparison | Match discharge units, numeric AEP and site. Keep the fitted statistic, regional method and probability convention with each value. An FFA non-exceedance fraction of 0.99 maps to a 0.01 AEP fraction, or 1% AEP. | The deterministic fitted 1% AEP discharge is 21.675 m³/s versus a synthetic regional value of 22.000 m³/s. |

Run the [engineering examples](../examples/README.md#engineering-examples) from the checkout with the indicated
packages installed. The rainfall and crossing examples use checked-in synthetic CSVs and need no native model
executable. The rainfall control demonstrates event resolution, timing and mass balance at the parser boundary.
The crossing control checks one steady hydraulic boundary at a selected timestep. A project assessment can also
require review of other timesteps, events, flow directions and tailwater boundary conditions.

### Independent exchange checks

These checks establish [V2 arithmetic](ENGINEERING_CALCULATION_STANDARD.md#verification-evidence)
for the cases below. Each addresses a different question from a regression against a previous run.
The tests use synthetic inputs. Native model comparisons and site acceptance remain separate.

| Check | Independent calculation and acceptance |
| --- | --- |
| [Pilbara flow](../tests/test_regional_exchange_evidence.py) | The 40 cells give 1,000 km² and the profile rises 110 m in 55 km. With [Flavell (2012)](https://doi.org/10.7158/W11-865.2012.16.1) §4.1.4, Eq. 5 controls over Eq. 4. Table 3 gives the Q100 multiplier 3.03. Q20 and Q100 must match 686.743 and 2,080.832 m³/s within half the printed increment of 0.001 m³/s. The test uses unrounded references. Retain `CALCULATED_REVIEW` and the [regional review](https://github.com/Chain-Frost/ryan-hydrology/issues/36). |
| [IFD to rainfall boundary](../tests/test_storm_exchange_evidence.py) | Derive cumulative depths from the source intensities with rational arithmetic. Check the 1% event at all three anchor durations. For the synthetic 2% event apply a 0.75 areal factor, interpolate at 20 and 40 minutes, reverse the increments and add a 2 mm preburst. Across 2.4 km² the gross 40,800 m³ less 13,440 m³ of losses leaves 27,360 m³. Read both files separately. Allow 1e-12 h or mm and 1e-8 m³ for decimal conversion and CSV parsing. |
| [Gross storm to PyRORB](../examples/engineering/check_storm_export.py) | Each mm over 2.4 km² is 2,400 m³. The four bins must carry exactly 10,200, 0, 12,000 and 7,800 m³. Verify the start, interval counts and dry gap as well as the total. The [export contract](https://github.com/Chain-Frost/pmp-toolkit/blob/84d234e4d932599d35f2269ff06df206e0edef08/docs/MODEL_EXPORTS.md) allows 1 µs of clock drift across 200 five-minute steps. This checks transport only. |
| [Rectangular critical depth](../tests/test_culvert_exchange_evidence.py) | Minimise specific energy `y + (Q/(b y))²/(2g)` below the 4 m soffit with Q = 6 m³/s and b = 2 m. The minimum must agree with the reported depth within 1e-7 m, allowing for the flat objective near the minimum. |
| [Drowned crossing](../tests/test_culvert_exchange_evidence.py) | Use the first tied positive peak and the simultaneous downstream level. Check each head loss and upstream elevation within 1e-9 m for algebraic roundoff under full outlet control. The separate inlet-control check below covers the original event. |

The hydraulic controls use [FHWA HDS-5, third edition](https://www.fhwa.dot.gov/engineering/hydraulics/pubs/12026/hif12026.pdf),
Eq. 1.1 and §3.1.4, Eqs. 3.2 through 3.4d, with standard gravity 9.80665 m/s².
For three identical 1.2 m concrete pipes at 6 m³/s, each barrel conveys 2 m³/s.
The hydraulic radius is 0.3 m. Table C.2 gives an entrance coefficient of 0.5 for
the square-edged headwall. The receiving pool has negligible velocity.
For 40 m length and Manning n = 0.013, use SI conveyance with the full 2/3
exponent instead of the rounded friction constants printed in Eq. 3.4b.
The entrance, friction and exit heads are 0.079721, 0.105262 and 0.159443 m.
Adding the unrounded losses to 13 m AHD gives 13.344426 m AHD upstream.
The check assumes uniform approach and equal sharing. It excludes partial flow,
transitions, inlet control, unequal barrels and overtopping.

#### Partial flow and the control switch

The [partial-flow checks](../tests/test_partial_flow_exchange.py) use the same three pipes,
with 0.5 m fall in 40 m. For the original 6 m³/s at 10.2 m AHD tailwater, solve
`Fr² = Q² T / (g A³) = 1` with the **per-pipe** flow of 2 m³/s, wetted area A
and surface width T. Critical depth is 0.778130 m. HDS-5 Appendix A Eq. A.1,
Table A.1 chart 1 scale 1, gives 11.209767 m AHD inlet headwater. The SI
flow parameter uses 1.811, the full circular area and the square root of the
diameter. The comparison allows 1e-6 m for the critical-depth root.
It does not establish the hydraulic jump location.

At a tailwater of 10.6 m AHD the outlet depth is 1.1 m. Integrate
`dx/dy = (1 − Fr²)/(S₀ − Sf)` to that depth by adaptive quadrature.
Here S₀ is 0.0125 and Sf is the SI Manning slope from the wetted circular
segment. Solve for the inlet depth that gives 40 m, then add the inlet
invert and 1.5 velocity heads. This checks the direct-step profile using
a separate numerical method. At 1.25, 1.5 and 1.8 m³/s total the absolute
head errors are below 0.007 mm against a 0.1 mm discretisation tolerance.

When the inlet just reaches critical depth, the integrated length gives
a limiting total flow of 2.38240307 m³/s. The two calculations on either
side have different control assumptions. Both return
`control_transition_unresolved` with Ryan Culverts 26.12.31.3.

| Total flow (m³/s) | Reported branch | Reported head (m AHD) | Independent branch calculation (m AHD) |
| ---: | --- | ---: | ---: |
| 2.37740307 | S1 outlet control | 10.744448 | 10.744549 |
| 2.38740307 | Inlet control with internal jump | 10.669337 | 10.669337 |

At the lower flow the 50-step head misses the ordinary 0.1 mm tolerance
by about 0.00058 mm. The 200- and 800-step errors fall to 0.00643 and
0.00041 mm. Refinement still leaves about 75 mm between the two branch
results. **Do not interpolate capacity across this interval or adopt either
branch from this check.** Physical selection remains open in
[Ryan Culverts #50](https://github.com/Chain-Frost/ryan-culverts/issues/50).
The [solver basis](https://github.com/Chain-Frost/ryan-culverts/blob/15ab1976f207fd93245f0f9ab75d03b341a307b2/docs/computational_basis.md#steep-control-transitions)
describes the overlap screening.

#### Regional branches and frequency estimates

The [second Pilbara case](../tests/test_regional_exchange_evidence.py) uses
500 km², 52.5 km and 4 m/km. Flavell Eq. 4 gives 433.714 m³/s and exceeds
Eq. 5 at 407.590 m³/s, reversing the choice in the 1,000 km² case.
Log-log interpolation between the 100 and 1,000 km² nodes gives Q50
808.793 and Q100 1,292.866 m³/s. The test compares all six source ARIs
with independent substitution at 1e-11 relative tolerance for coordinate
and floating-point evaluation. Both examples remain comparison-only.

The [FFA exchange](../examples/engineering/compare_frequency.py) fixes the
L-moment order at H = 0 and estimates the GEV shape. It independently
computes unbiased probability-weighted moments from the ten ranked annual
maxima, solves for shape by bisection, then uses SciPy survival quantiles.
See the [FFA method notes](https://github.com/Chain-Frost/ffa-toolkit/blob/99667d82b3bc05690a2a16851ffa83dad967a894/docs/wp04-fixed-h-gev-evidence.md).
At 50%, 20%, 10% and 1% AEP the flows are 14.486929, 17.314426,
18.743918 and 21.675207 m³/s. Both the source and converted values must
agree with the unrounded reference within 1e-8 relative error, allowing
for the different numerical inversions. The 1% estimate extrapolates beyond
the sample. The artificial 22 m³/s regional comparator provides no evidence
for selecting a distribution or adopting a design discharge.

## Excel and QGIS resources

The resource submodules contain project templates and application assets:

- `excel-resources/workbooks/`: Excel templates for hydrology, frequency and culvert workflows.
- `qgis-resources/processing-models/tuflow/`: QGIS models for common TUFLOW input layers.
- `qgis-resources/processing-models/tuflow/supporting-workbooks/`: formula-driven supporting workbooks used by relevant models.
- `qgis-resources/styles/`: QML styles, QPT layouts and supporting spatial assets.
- `qgis-resources/scripts/`: QGIS Python console and PyQGIS utilities.

Except for the TUFLOW QML files staged into wheel builds, treat these resources as project templates rather than files
installed with the Python package. The parent repository pins each submodule to a reviewed commit.
