# ryan-tools

Install the full Windows workflow from the repository root with [install-ryan-tools.bat](install-ryan-tools.bat).
It installs the published package, the approved PyTUFLOW build and GIS dependencies.
See [Build and install](#build-and-install) for the difference between the Windows installer and plain pip.

Ryan Tools supplies scripts, project workflows, MCP integration and the existing `ryan_library` imports.
Installing `ryan-tools` brings in the five specialist packages. For a smaller Python installation,
choose the relevant package and follow its instructions for optional dependencies.

| Package | Main responsibilities |
| --- | --- |
| [ryan-core](https://github.com/Chain-Frost/ryan-core) | Shared units, validation, ensemble statistics and file utilities |
| [ryan-hydrology](https://github.com/Chain-Frost/ryan-hydrology) | Rainfall, regional methods, storm generation and closure calculations |
| [ryan-crossings](https://github.com/Chain-Frost/ryan-crossings) | Culvert and floodway assessment, solver adapters and uncertainty |
| [ryan-spatial](https://github.com/Chain-Frost/ryan-spatial) | GDAL raster and vector operations, terrain and QGIS projects |
| [ryan-tuflow](https://github.com/Chain-Frost/ryan-tuflow) | Model inputs, result processors, caches and TUFLOW-specific raster operations |

Contributors can look up individual modules in the [compatibility map](repo-scripts/migration/compatibility-map.tsv).

## Find a workflow

Read the [agent guide](ryan_library/resources/mcp/start.md) or run `ryan-tools guide`.
For [engineering examples](ryan_library/resources/mcp/engineering.md), run `ryan-tools guide engineering`.
MCP clients can read `ryan-tools://guidance/start` after calling `check_repo_health()`.

## Related engineering software

[Choose a workflow](#choose-a-workflow) for examples. The five packages above install with
`ryan-tools`. The following tools have different installation requirements.

| Task | Software | Installation |
| --- | --- | --- |
| Fit at-site flood frequency models to annual maxima | [FFA Toolkit](https://github.com/Chain-Frost/ffa-toolkit) | Separate alpha package. Run `python -m pip install --pre ffa-toolkit`, then `ffa examples`. |
| Assess probable maximum precipitation | [PMP Toolkit](https://github.com/Chain-Frost/pmp-toolkit) | Install the [verified release wheel](https://github.com/Chain-Frost/pmp-toolkit/releases/latest) separately and obtain the data below. |
| Use prepared PMP, GSAM and WA design rainfall data | [Hydrology Datapack](https://github.com/Chain-Frost/hydrology-datapack) | Download the [v1.4.0 complete ZIP](https://github.com/Chain-Frost/hydrology-datapack/releases/tag/v1.4.0) separately. |
| Build RORB catchments and simulate runoff | [PyRomb](https://github.com/Chain-Frost/pyromb) and [PyRORB](https://github.com/Chain-Frost/pyrorb) | Install PyRomb separately. PyRORB comes with Ryan Tools. Check engine coverage before simulation. |
| Calculate culvert performance or automate HY-8 | [Ryan Culverts](https://github.com/Chain-Frost/ryan-culverts) and [Run HY-8](https://github.com/Chain-Frost/run-hy8) | Both Python packages are included. Native runs require a separate Windows HY-8 installation. |

For example, use [Ryan Hydrology](https://github.com/Chain-Frost/ryan-hydrology) for a
[regional estimate](docs/REGIONAL_HYDROLOGY.md), then compare it with a fitted at-site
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

## Project overview

> **TUFLOW initialiser:** The [maintained initialiser](docs/work/tuflow-initialiser/README.md) is incorporated into `ryan-tools`, retaining `tuflow-initialiser init|build|catchments`. [#312](https://github.com/Chain-Frost/ryan-tools/issues/312) coordinates development and engineering acceptance; [#247](https://github.com/Chain-Frost/ryan-tools/issues/247) tracks the authorised archive/private closeout. The [separate July 2027 review](https://github.com/Chain-Frost/ryan-tools/issues/314) tracks conditional deletion readiness.

`ryan-tools` is a collection of Python utilities for TUFLOW, RORB, 12D, GDAL, QGIS and general data-processing
workflows. The `ryan_library` package exposes reusable APIs and consumer-owned integrations.
Files under `ryan-scripts` are human-facing wrappers and standalone utilities.

The distribution is named `ryan-tools`, while maintained imports use `ryan_library`. The wheel also installs
`ryan-scripts` beside `ryan_library`, so MCP workflows do not require a Git checkout.

The PyPI and local-wheel installers automatically migrate the old distribution. When using pip directly, run
`python -m pip uninstall ryan_functions` before installing `ryan-tools`. The removed `ryan_functions` import alias must be replaced with `ryan_library.functions`.
See the [migration policy](docs/COMPATIBILITY_POLICY.md#removed-ryan_functions-import-namespace--2026-10-18).
The `ryan_library.scripts` import namespace and its six root-level forwarding aliases were retired
on 18 October 2026. Import maintained modules directly instead (breaking change).

## Project status

Python 3.11–3.15 is the supported runtime target. Python 3.14 remains the preferred development interpreter. Routine PR runtime CI uses 3.11; main and release validation use the 3.11/3.15 endpoints, and dependency changes have a focused Windows 3.15 check. Maintained library code, orchestrators and unversioned wrappers follow the current
repository standards; older standalone, versioned and compatibility files remain where they still support migration or
narrow workflows.

Start with:

- [Development guide](docs/DEVELOPMENT_GUIDE.md) for architecture, code categories, lifecycle terms and validation.
- [Environment guide](docs/ENVIRONMENTS.md) for Python, VS Code, installed-wheel and QGIS/OSGeo4W setup.
- [Ryan Scripts guide](ryan-scripts/README.md) for choosing and safely running scripts.
- [Maintained wrapper standard](ryan-scripts/WRAPPER_STANDARD.md) when changing a library-backed wrapper.
- [Project documentation index](docs/README.md) for the complete topic map, including specialised guides kept beside
  scripts, processors, examples and maintenance tools.
- [Examples](examples/README.md) for direct library use when an existing wrapper is not the right fit.

## Repository map

```text
ryan-tools/
|-- ryan_library/              # Consumer package and compatibility imports
|   |-- classes/               # Consumer classes and forwarded domain APIs
|   |-- functions/             # Local helpers and forwarded APIs
|   |-- orchestrators/         # Complete workflow controllers
|   `-- processors/            # Processor APIs, including TUFLOW forwarders
|-- ryan-scripts/              # Human-facing wrappers and standalone utilities
|-- docs/                      # Development guidance, plans and setup documentation
|-- examples/                  # Example notebooks and supporting demonstrations
|-- repo-scripts/              # Build, environment and repository maintenance tools
|-- tests/                     # Unit, integration and regression tests
|   `-- test_data/             # Required synthetic test-data submodule
|-- excel-resources/           # Excel workbook resources submodule
|-- qgis-resources/            # QGIS resources submodule
|-- unsorted/                  # Separate holding-area submodule
|-- pyproject.toml             # Package metadata and tool configuration
`-- setup.py                   # Setuptools hook that stages QGIS styles into wheels
```

## Set up the repository

The repository uses Git submodules and Git LFS for optional workbook resources. **Do not use recursive submodule checkout**: the `unsorted` submodule is excluded from all automated work. Initialise only the required, maintained submodules.

```powershell
git clone https://github.com/Chain-Frost/ryan-tools.git
cd ryan-tools
```

Source review, documentation and static checks need no submodules. Initialise the maintained fixtures only when the
selected test or build needs them. The hosted test suite uses:

```powershell
git submodule update --init tests/test_data qgis-resources
```

Initialise `excel-resources` separately when working with its workbook resources. For source-only automation where Git
LFS is installed, set `GIT_LFS_SKIP_SMUDGE=1` for checkout and submodule commands, then restore the prior environment
setting afterwards. This leaves LFS pointers available without downloading optional binaries.

Git LFS binary downloads are **not required for routine source and CI checks**. Install Git LFS when you need an LFS-tracked workbook, then retrieve only the resources required for that task (for example, `git -C excel-resources lfs pull --include="*.xlsx"`). Avoid unconditional `git lfs pull` in every checkout: repeated downloads consume the account's LFS bandwidth allowance.

Hosted integration runs use `--require-test-data` to check the
[fixture submodule](https://github.com/Chain-Frost/ryan-tools-test-data) before collection.
Focused tests that supply their own inputs can run without it. Pytest does not download missing data.

`run_hy8` and `culvert_solver` are independent PyPI dependencies (`run-hy8` and `ryan-culverts`), not Git submodules or bundled code. Install `ryan-tools` with pip to resolve supported dependencies automatically. Python 3.11–3.15 is the supported runtime target for `ryan-tools`; dependency Python metadata remains enforced.

Install the repository requirements into the user's normal Python 3.14 installation. `ryan-tools` does not require or
assume that users know how to create or activate a virtual environment:

```powershell
py -3.14 -m pip install --upgrade pip
py -3.14 repo-scripts\install_latest_wheel.py --dependencies-only
py -3.14 repo-scripts\vendor_pytuflow_wheel.py
py -3.14 -m pip install --force-reinstall --no-deps -r repo-scripts\pytuflow-requirement.txt
py -3.14 -m pip install -r requirements.txt
```

`requirements.txt` installs the checkout and development tools into that Python installation. Installing the project is
important when running wrappers copied outside the repository because they import `ryan_library` from the selected
Python installation. The editable install also resolves the published specialist dependencies. The dependency bootstrap
installs binary Fiona, Rasterio and GDAL packages
from the configured geospatial wheel index, avoiding a local source build on Windows.
The parser-only replacement handles incompatible PyTUFLOW builds with the same
version number; the following requirements install resolves dependencies normally.
See [installation verification](docs/ENVIRONMENTS.md#install-for-repository-development)
for the dependency and public-API checks.

## Build and install

After changing consumer-owned Python code in `ryan_library` or package metadata, rebuild from the repository root.

```powershell
python repo-scripts/build_library.py
```

By default, the build script advances the normalized calendar version in `pyproject.toml`. Use `--no-bump` to rebuild
and verify the current version without changing it, `--skip-pip` when the build dependency is already installed, or
`--skip-artifacts` in an environment that cannot create or retain wheel artifacts. The wheel is built in temporary
storage, checked against the project metadata, Python sources and bundled resources, and only then promoted into `dist/`; a
failed build or verification leaves the previous wheel and package version intact. Wheel builds require the QGIS
resource submodule because `setup.py` stages the pinned TUFLOW QML styles into the package.

For automation that imported a TUFLOW wrapper through `culvert_results`, `gis_processing`, `log_processing`,
`model_management`, `po_and_timeseries` or `raster_processing`, use the relevant `ryan_library` API or copy the
reviewed wrapper with `ryan-scripts copy`. The installed `tuflow-runner` command and
`python -m model_management.run_tuflow_simulations` continue to use the same runner.

To re-check the retained wheel without rebuilding it:

```powershell
python repo-scripts/verify_wheel.py
```

Windows convenience entry points are:

```powershell
.\install-ryan-tools.bat
.\build-and-install-local-wheel.bat
.\install-local-wheel.bat
```

`install-ryan-tools.bat` installs the latest published `ryan-tools[mcp]` release
directly from PyPI, along with upstream QGIS MCP and the [locally vendored PyTuflow dependency wheel](repo-scripts/pytuflow-requirement.txt)
from fork revision `14b4bc08fe01` with the `mesh` extra for PyVista and VTK. The verified
dependency wheel is distinct from the built `ryan-tools` wheel.
It keeps the binary GIS bootstrap, replaces incompatible same-version PyTUFLOW
builds, and checks installed dependencies and the public validation API before
reporting success. The local-wheel installer uses the same dependency setup and
verification, including the installed parser wheel's source path and SHA-256. Plain `pip install ryan-tools`
does **not** discover the wheel stored alongside these repository scripts: use the supplied installer or
the repository requirements when the accepted fork is needed. If Codex is detected, the PyPI installer
configures the QGIS and ryan-tools MCP servers only as needed, preserving other
settings and backing up any changed Codex configuration. `install-from-pypi.bat` is the explicit PyPI entry point;
`install-ryan-tools.bat` forwards to it.
The installers select the highest installed Python 3 release through the Windows launcher; override with `RYAN_TOOLS_PYTHON` to select a particular interpreter.
On Python 3.15, the normal installation uses binary lazrs and h5py packages, with an additional h5py wheel candidate from the existing GIS wheel provider's release because the index does not list it. Pip selects the compatible version from the available candidates. A dependency fix in a checkout does not change the PyPI installer until the corrected distribution is published. Pip enforces Python-version metadata. Python versions below 3.11 are unsupported. The PyPI installer also recognises the `openai.chatgpt` Codex extension in VS Code, even without the Codex CLI.
For developers, `build-and-install-local-wheel.bat` builds and installs a local wheel, including
installing or updating its dependencies and the QGIS MCP bridge.
`build-and-force-reinstall-local-wheel.bat` builds locally and forcibly reinstalls only that wheel
with `--no-deps`, leaving dependency installation to the normal installer.
Both use the local `dist/` wheel for `ryan-tools`; dependencies may still be downloaded.
`install-local-wheel.bat` installs an existing local wheel without rebuilding.
`force-reinstall-local-wheel.bat` reinstalls that wheel with `--no-deps`.
`build-local-wheel.bat` builds and verifies a local wheel without installing it.
The ambiguous installer and packager filenames have been renamed; update saved shortcuts accordingly.
QGIS itself and its QGIS MCP desktop plugin must be installed separately.

For a forwarded implementation, change and validate it in the owning repository. Use the compatible specialist
release or candidate wheel alongside the consumer when checking an installed workflow. See the
[installed-package validation guide](docs/ENVIRONMENTS.md#installed-package-and-copied-wrappers).

## License

This project is licensed under the [Sustainable Use License v1.0](LICENSE) (`SUL-1.0`).

The software may be used and modified for personal, non-commercial and internal business purposes, including
commercial professional and consulting work where the software itself is not provided as a commercial product or
service. Commercial distribution, incorporation into software supplied commercially to third parties, or provision of
the software or its functionality as a paid hosted service, SaaS or API is not permitted under the licence.

## Test changes

Use focused pytest commands for a bounded change. Keep temporary files under the repository on this Windows checkout:

```powershell
python -m pytest tests\path\to\test_file.py --basetemp=.pytest_cache\basetemp
```

Run the complete suite through the repository runner:

```powershell
cmd.exe /C repo-scripts\run_tests.bat
```

The runner uses installed PyPI hydraulic dependencies and a repository-local base temporary directory, and
generates terminal, HTML and XML coverage reports. See the [development guide](docs/DEVELOPMENT_GUIDE.md#validation-by-change-type)
for proportional validation expectations.

## Choose a workflow

| Need | Start here |
| --- | --- |
| Run or adapt a human-facing script | [`ryan-scripts/README.md`](ryan-scripts/README.md) |
| Compare regional flows with at-site estimates | [Regional batch guide](docs/REGIONAL_HYDROLOGY.md) and [FFA Toolkit exchange](#related-engineering-software) |
| Assess PMP or obtain prepared rainfall data | [PMP Toolkit and Hydrology Datapack setup](#related-engineering-software) |
| Generate nested design storms | [Single and batch storm workflows](ryan-scripts/README.md#nested-frequency-rainfall-storms) |
| Process TUFLOW results with maintained wrappers | [`ryan-scripts/TUFLOW-python/README.md`](ryan-scripts/TUFLOW-python/README.md) |
| Choose a TUFLOW result wrapper or use the processor API | [TUFLOW result wrappers and compatibility APIs](ryan_library/processors/tuflow/README.md) |
| Extend the TUFLOW processor framework | [Processor development in `ryan-tuflow`](https://github.com/Chain-Frost/ryan-tuflow/blob/main/docs/PROCESSORS.md) |
| Use reusable Python APIs directly | [`examples/README.md`](examples/README.md) |
| Run maintained GDAL workflows | [`ryan-scripts/gdal-python/README.md`](ryan-scripts/gdal-python/README.md) |
| Convert geospatial, point-cloud, CAD or model files | [Supported file converters and formats](#supported-file-converters-and-formats) |
| Map a remaining legacy GDAL BAT file to its replacement | [`ryan-scripts/gdal-bat/README.md`](ryan-scripts/gdal-bat/README.md) |
| Connect the repository MCP server | [`docs/MCP_SETUP.md`](docs/MCP_SETUP.md) |

### Parse a TUFLOW result filename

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

### Load TUFLOW data for exploration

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
`V`, `EOF` and `TLF`. See the [compatibility guide](ryan_library/processors/tuflow/README.md) for combination behaviour and caching.

### Run TUFLOW models

Use the installed [TUFLOW runner](ryan-scripts/TUFLOW-python/README.md#simulation-runner-inputs-and-launch-settings)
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

### Run a ready-made TUFLOW workflow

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

### Use other library helpers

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
[maintained GDAL Python wrappers](ryan-scripts/gdal-python/README.md). The BAT files that remain under
`ryan-scripts/gdal-bat` are legacy migration references and should not be selected for new work.

### Supported file converters and formats

The library provides Python-native and GDAL-backed conversion functions, batch orchestrators, and maintained wrappers across geospatial, point-cloud, CAD, hydrologic, and tabular formats:

| Domain | Source formats | Destination formats | Key library APIs and entry points | Notes |
| --- | --- | --- | --- | --- |
| **Raster translation & compression** | Any GDAL raster (`.flt`, `.asc`, `.rst`, `.xyz`, `.tif`, `.ecw`, etc.) | `.tif` (GeoTIFF), `.ovr` (pyramid overviews) | [`translate_to_geotiff()`](ryan_library/functions/gdal/raster_processing.py), [`convert_rasters()`](ryan_library/orchestrators/gdal/raster_workflows.py), [`gdal_translate_TIF_ovr.py`](ryan-scripts/gdal-python/README.md#raster-conversion-and-compression) | Lossless conversion with choice of `tuflow` (DEFLATE) or `efficient` (tiled ZSTD) profiles. |
| **Raster mosaics & virtual datasets** | Multiple raster tiles (`.tif`, `.xyz`, `.asc`, `.flt`) | `.tif` (GeoTIFF mosaic), `.vrt` (VRT dataset) | [`merge_directory()`](ryan_library/orchestrators/gdal/raster_merge.py), [`create_grouped_mosaics()`](ryan_library/orchestrators/gdal/raster_mosaic.py), [`gdal_merge.py`](ryan-scripts/gdal-python/README.md#mosaics), [`build_VRT.py`](ryan-scripts/gdal-python/README.md#grouped-tuflow-result-mosaics) | Supports vector extent clipping, assigned CRS/NoData, and grouped TUFLOW result sets. |
| **Vector dataset translation** | `.gpkg`, `.shp`, `.fgb`, `.geojson`, `.sqlite` | `.gpkg` (GeoPackage), `.shp` (ESRI Shapefile), `.fgb` (FlatGeobuf), `.geojson` (GeoJSON), `.sqlite` (SQLite) | [`translate_vector_dataset()`](ryan_library/functions/gdal/vector_conversion.py), [`require_vector_driver()`](ryan_library/functions/gdal/vector_conversion.py) | Atomic vector translation via GDAL; multi-layer support for GPKG and SQLite. |
| **File Geodatabase export** | `.gdb` (ESRI File Geodatabase directories) | `.gpkg`, `.shp`, `.fgb`, `.geojson`, `.sqlite` | [`export_file_geodatabase()`](ryan_library/orchestrators/gdal/file_geodatabase_export.py), [`discover_file_geodatabases()`](ryan_library/orchestrators/gdal/file_geodatabase_export.py) | Batch GDB discovery; exports each layer to separate files or one multi-layer database. |
| **Raster to vector classification** | Depth, water level, or DEM rasters (`.tif`, `.ecw`, etc.) | `.gpkg`, `.shp`, `.geojson`, `.fgb`, `.sqlite` (flood extent polygons, raster footprints) | [`generate_flood_extents()`](ryan_library/orchestrators/gdal/gdal_flood_extent.py), [`polygonize_flood_extent()`](ryan_library/functions/gdal/raster_processing.py), [`gdal_flood_extent.py`](ryan-scripts/gdal-python/README.md#flood-extents), [`gdal_raster_footprint.py`](ryan-scripts/gdal-python/README.md#metadata-footprints-and-point-clouds) | Thresholding, band selection, optional GDAL sieve filtering, and boundary vectorization. |
| **LiDAR & point clouds** | `.laz` (compressed LiDAR) | `.las` (uncompressed ASPRS LAS point clouds) | [`convert_laz_to_las()`](ryan_library/functions/lidar_processing.py), [`convert_laz_directory()`](ryan_library/functions/lidar_processing.py), [`laz_to_las.py`](ryan-scripts/gdal-python/README.md#metadata-footprints-and-point-clouds) | Memory-efficient chunked streaming preserving headers, point formats, scales, offsets, and VLRs. |
| **Elevation rasters to tables/points** | `.tif` (GeoTIFF DEMs) | Tabular `X, Y, Z` DataFrames, `.csv`, `.xyz`, `.las` | [`read_geotiff()`](ryan_library/functions/terrain_processing.py), [`tile_data()`](ryan_library/functions/terrain_processing.py), [`thin-raster-terrain-for-12D_v5.py`](ryan-scripts/12D-python/thin-raster-terrain-for-12D_v5.py), [`tif-to-LAS-valid-only_v6.py`](ryan-scripts/12D-python/tif-to-LAS-valid-only_v6.py) | Spatial tiling, NoData masking, and point thinning for 12D Model or tabular workflows. |
| **CAD, mining & 12D geometry** | `.str` (Surpac binary/text strings), `.dtm` (Surpac binary/text DTM meshes), `.dxf` (polyface meshes), 12D culvert export text | `.gpkg` (3D lines & polygon meshes), `.parquet` (geometry tables), DataFrames | [`get_combined_df_from_files()`](ryan_library/functions/process_12D_culverts.py), [`dtm_str_converter_to_gpkg.py`](ryan-scripts/cad-python/dtm_str_converter_to_gpkg.py), [`extract_dxf_polyface.py`](ryan-scripts/cad-python/extract_dxf_polyface.py), [`polyface_parquet_to_gpkg.py`](ryan-scripts/cad-python/polyface_parquet_to_gpkg.py) | Translates mining CAD and 12D export formats into modern GIS/Parquet geometries. |
| **Hydrologic & model results** | TUFLOW 1D/2D CSVs (`_POMM`, `_PO`, `_Cmx`, `_Nmx`, `_Chan`, `_ccA`, `_RLL_Qmx`, `_Q`, `_H`, etc.), `.tlf` logs, RORB `.out` files | `.xlsx` (multi-sheet styled workbooks), `.parquet`, `.csv`, DataFrames | [`load_tuflow_data()`](ryan_library/functions/tuflow/notebook_helpers.py), [`parse_batch_output()`](ryan_library/functions/RORB/read_rorb_files.py), [`ExcelExporter`](ryan_library/functions/excel_export.py), [`save_to_excel()`](ryan_library/functions/excel_export.py) | Ingests simulation outputs into consolidated tabular datasets, summary reports, and Excel exports. |

## Excel and QGIS resources

The resource submodules contain project templates and application assets:

- `excel-resources/workbooks/`: Excel templates for hydrology, frequency and culvert workflows.
- `qgis-resources/processing-models/tuflow/`: QGIS models for common TUFLOW input layers.
- `qgis-resources/processing-models/tuflow/supporting-workbooks/`: formula-driven supporting workbooks used by relevant models.
- `qgis-resources/styles/`: QML styles, QPT layouts and supporting spatial assets.
- `qgis-resources/scripts/`: QGIS Python console and PyQGIS utilities.

Except for the TUFLOW QML files staged into wheel builds, treat these resources as project templates rather than files
installed with the Python package. The parent repository pins each submodule to a reviewed commit.

## Repository automation

- [Agent instructions](AGENTS.md#code-review-rules) contain the repository-wide Code Review Rules used for Codex
  GitHub reviews, alongside mandatory automated-agent guidance.
- [Pull request template](.github/pull_request_template.md) records summaries, validation and review checklists.
- [Development guide](docs/DEVELOPMENT_GUIDE.md) is the canonical architecture and validation reference.
- [MCP setup](docs/MCP_SETUP.md) documents focused inspection tools and staged CLI workflow discovery for AI clients.
