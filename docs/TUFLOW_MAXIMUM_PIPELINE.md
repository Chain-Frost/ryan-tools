# TUFLOW cell-wise maximum raster pipeline

The script `ryan-scripts/TUFLOW-python/raster_processing/tuflow_maximum_pipeline.py`, backed by `ryan_library.orchestrators.tuflow.maximum_rasters`, constructs cell-wise maximum rasters from TUFLOW result grids, clips them to polygons, writes compressed GeoTIFFs, optionally builds external overviews, and creates a job report.

The processing is performed by the **Python GDAL bindings** (`from osgeo import gdal, ogr, osr`). This pipeline requires **GDAL 3.12 or later** to use the built-in maximum pixel function in `BuildVRT`. The supported desktop environment is QGIS 4; QGIS 3 compatibility is not planned. Install the Ryan Tools wheel with its declared Ryan Spatial dependency before running the copied wrapper. See [GDAL support policy](GDAL_SUPPORT.md).

## Drop-in defaults (no CLI arguments)

The wrapper has the original PR #112 defaults and can replace the project script without a separate configuration file:

| Setting | Default |
| --- | --- |
| Input results directory | Parent of the copied script (`SCRIPT_DIR.parent`) |
| Source version folders | `v06`, `v07` |
| AEP subfolders | `01.0p`, `05.0p`, `10.0p`, `20.0p`, `50.0p` |
| Grid types | `d_HR_Max`, `h_HR_Max`, `V_Max`, `Z0_Max` |
| Main output zones | `SCRIPT_DIR/Model Output Zones.gpkg` |
| FG output zones | `SCRIPT_DIR/FG/FG Outputzones.gpkg` |
| Zone-name attribute | `Model` |
| FG composite | `FG01` + `FG02` source extents -> `FG` output zone |
| Other FG zone | `FG03` -> `FG03` output zone |
| Main output path | `SCRIPT_DIR/<AEP>/RTIO_<version>_<model>_EXG_CCNear_<AEP>_MAXIMUM_04M_<grid>.tif` |
| FG output path | `SCRIPT_DIR/FG/<AEP>/RTIO_..._<grid>-clip.tif` |
| Compression | `tuflow` (DEFLATE) |
| Overviews | External `.ovr`, levels 2, 4, 8, 16, 32, nearest |
| Excel report | `MaxRaster_Summary_<timestamp>.xlsx` next to the script |

Both GeoPackages must contain **exactly one vector layer**. A multi-layer GeoPackage is an error, not something this workflow needs to support.

## Optional project overrides

The default workflow remains unchanged when no options are supplied. For other projects, paths and conventions can be supplied on the CLI:

```powershell
python tuflow_maximum_pipeline.py --dry-run

python tuflow_maximum_pipeline.py `
  --input-root "D:\Model\Results" `
  --output-root "D:\Model\Maximums" `
  --main-zones "D:\Model\zones.gpkg" `
  --version v09 --aep 02.0p --grid h_HR_Max `
  --output-template "{model}_{version}_{aep}_{grid}.tif" `
  --group "main:WEST=WEST01,WEST02"
```

- Each `--group` has the form `[main|fg:]OUTPUT=SOURCE1,SOURCE2,...`. If any `--group` is provided, it replaces the two default FG group mappings. All matching standalone main-zone extents are still discovered automatically.
- `main:` means the output polygon is in the main GeoPackage; `fg:` means it is in the FG GeoPackage and receives the FG `-clip` output path pattern.
- Group sources are exact extent subfolder names, matched without case sensitivity. Every configured extent must supply the grid type or the job reports failure; a partial aggregate is not silently accepted.
- `--zone-field` selects the attribute used for polygon name matching; `--main-zones` and `--fg-zones` select the two supported single-layer GeoPackages.
- `--legacy-local-crs` explicitly overrides the default `EPSG:28350` assumption when input rasters declare the legacy local name `GDA94_MG`. This assigns the declared raster coordinate system; it does **not** copy the zone polygon CRS.
- When no FG groups are configured, the FG GeoPackage is not required.
- `--profile efficient` enables tiled ZSTD compression. `--no-overviews` disables pyramids; `--no-report` skips the Excel report. `--overwrite` rebuilds rasters, not Excel reports. `--dry-run` previews raster operations and may create a new summary workbook unless `--no-report` is selected.

## Safety and numerical semantics

- The VRT uses a **cell-wise maximum** for overlapping source cells, not a last-file-wins mosaic.
- Sources must be single-band, north-up, matching-CRS rasters with compatible NoData and data types.
- Explicit GDAL validity masks are applied before the maximum. A masked source cell cannot win, even when its stored value is greater than every valid value.
- The original default permits nearest-neighbour sampling when sources have different grid geometry. Composite groups align VRT pixels to the selected source resolution. Misaligned pixel origins/resolutions are reported as warnings; add `--strict-grid-alignment` to reject them. The strictness setting is included in incremental metadata, so changing it triggers fresh validation.
- Incremental state includes the assumed legacy source CRS and zone-name field; changing either forces a rebuild rather than reusing incorrectly referenced outputs.
- The legacy raster-local-CRS label `GDA94_MG` is explicitly interpreted as `EPSG:28350` by default to preserve the RTIO project assumption. With another known source CRS, specify `--legacy-local-crs EPSG:...`. A differently referenced zone polygon is transformed into the assumed source CRS for clipping; the source CRS is **not** borrowed from the zone. These assumptions are not datum transformations or substitutes for CRS verification.
- Incremental signatures are SHA-256 digests of **file paths, sizes and nanosecond modification times**, including present source `.msk` and `.aux.xml` sidecars. They do not hash file bytes.
- The wrapper prints its own version and the installed `ryan-tools` version at startup and completion; `--no-pause` disables the interactive completion pause.
- Existing output `.msk` masks and `.aux.xml` GDAL PAM sidecars (including orphaned sidecars) are refused before incremental reuse, overview refresh or rebuilding, even with `--overwrite`. PAM metadata can override the TIFF georeferencing or NoData; even a seemingly harmless statistics cache is not silently trusted. A staged raster with either sidecar is also refused. Existing sidecars are not deleted or detached automatically; choose an unused output path or review and relocate the existing raster and its sidecars together.
- Normal publication errors trigger rollback of the previous GeoTIFF and external overview together. Two-file replacement is not a single atomic filesystem operation and sudden power loss may still leave backup files requiring recovery.
- Output filename collisions are rejected across the entire job list before writes; omitting distinguishing placeholders from a custom output template is an error.
- Destinations that alias a discovered input or its external overview through their physical path or a hard link are refused before processing.
- Summary workbooks, including dry-run reports, are staged before exclusive publication. Existing report paths are refused even with `--overwrite`; choose a new `--report` path or disable reporting. A concurrent destination creation is refused without deleting that destination. Filesystems that cannot provide exclusive publication fail closed.

## Validation status

Ryan Spatial tests cover the shared VRT builder, including mosaic precedence, virtual paths and pixel-function overlap maxima. Ryan Tools tests cover project defaults, group discovery, path collisions, source CRS checks, explicit masks and TIFF, overview and report publication safeguards. The pixel-function tests require GDAL 3.12+. Final acceptance requires the installed Windows workflow, authorised RTIO v06/v07 grids and zone GeoPackages with independent references, and publication and rerun checks on the target share.
