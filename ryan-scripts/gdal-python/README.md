# GDAL Python wrappers

## Convert selected QGIS FLT layers to COG TIFF

[`qgis_convert_selected_flt_to_tif.py`](qgis_convert_selected_flt_to_tif.py) is a
standalone, application-specific script, not a command-line GDAL wrapper.
Use QGIS Desktop 3.34 or later with its GDAL 3.8+ Python bindings and COG driver.
It does not require the ryan-tools wheel. Only selected local single-band
Esri FLT rasters using the GDAL provider are supported.

1. Open the QGIS Python Console and its script editor. Open the script and
   select one or more FLT raster layers in the Layers panel.
2. Run with the shipped `DRY_RUN = True` to preview the selected operations.
   Set `DRY_RUN = False` and run again to create or reuse a TIFF and relink the
   same layer in the current project. Non-FLT layers are skipped.
3. Confirm the displayed results and save the QGIS project yourself; the tool
   never saves the project or removes the FLT. Failed layers remain unchanged
   where rollback succeeds, and processing continues for the remaining selection.

Each new file is a same-stem `.tif` beside the FLT, created with the GDAL COG
driver, LZW compression, internal CRS and internal overviews for images larger
than 512 pixels in either dimension. `FALLBACK_CRS = None` refuses untagged FLTs;
set an appropriate CRS explicitly (for example `"EPSG:28350"`) only after
verifying the coordinates. This is metadata assignment, not reprojection.
Existing FLT CRS and valid QGIS per-layer CRS overrides are preserved.

Before publication or reuse, the script compares dimensions, affine grid, band
type, NoData, scale/offset, native base-resolution pixels and validity masks
in bounded windows. It checks COG layout, compression, CRS and overview
presence (not the individual overview pixels). External raster or georeferencing
sidecars are refused. QGIS can generate a statistics-only `.tif.aux.xml` while
opening a TIFF; a narrowly validated statistics cache is permitted because the
raster and georeferencing are self-contained. No such cache is removed.
Existing TIFFs are never overwritten. Missing FLTs normally fail; deliberately
set `ALLOW_UNVERIFIED_EXISTING_TIFF = True` to relink to a structurally valid
same-stem COG when the FLT is unavailable. Its grid and pixel equality cannot
be established; inspect it before saving the project.

New TIFFs are rendered in an owned directory beside the destination and
published with no-replace semantics. Linked raster paths, Windows reparse
points, same-file aliases, case conflicts and unexpected existing sidecars are
refused. On non-Windows systems the destination filesystem must support hard
links for atomic no-clobber publication. Avoid running while another process
is updating the rasters. A successfully published TIFF remains available if
relinking fails; QGIS live and serialized datasource paths are checked, and
the original source, renderer and CRS are restored on a verified rollback.
The script reports a rollback failure explicitly; do not save in that case.

`SHOW_PROGRESS = True` displays a progress dialog and console progress while
GDAL converts. This interactive tool is repository-only, not an installed or
MCP workflow. Native Linux QGIS/GDAL acceptance is covered by focused tests;
Windows mapped-drive/UNC and full desktop GUI acceptance remain separate.

See the [implementation and acceptance record](../../docs/work/2026-12-01-qgis-flt-to-cog.md).
For folder-wide batch conversions without QGIS selection, use the CLI recipe
below; the separate FLT/TIFF presence and recency audit follow-up is
[issue #367](https://github.com/Chain-Frost/ryan-tools/issues/367).

## Safe GeoTIFF recompression

`recompress_geotiffs.py` audits `.tif` and `.tiff` files recursively without
reading all pixel values. It reports uncompressed files and changes nothing
unless `--replace` is supplied. Replacement is atomic and happens only after
the compressed output has passed exact decoded-pixel, validity-mask, and
substantive-metadata checks. It never creates overviews.

```bat
python recompress_geotiffs.py "Q:\Project\Results"
python recompress_geotiffs.py "Q:\Project\Results" --replace
python recompress_geotiffs.py "Q:\Project\Results" --replace --yes --no-pause --staging-directory "D:\RasterStage"
```

The default `auto` strategy has two paths:

- Ordinary, north-up, single-band Float32 TUFLOW GeoTIFFs use a deliberately
  constrained streaming implementation. Each source pixel window is read once,
  hashed as decoded bytes, written with DEFLATE, then checked after reopening
  the output. This avoids a second source-pixel read.
- All other inputs use the safer generic `gdal.Translate` implementation. For
  network data, `--staging-directory` is recommended: the source and any
  GDAL-reported sidecars are copied and file-hash checked once, then conversion
  and exact comparison occur locally.

Replacement currently supports **self-contained GeoTIFFs only**. If GDAL reports
external `.aux.xml`, `.msk`, `.ovr` or other raster dependencies, the tool
refuses to replace the TIFF rather than risk losing or overriding metadata in
a non-atomic sidecar update. Paths traversing symlinks or Windows junctions are
also rejected. Paths are normalised using `Path.absolute()` rather than
`Path.resolve()` so symlink and junction components remain detectable. The
audit remains read-only; handle dependent file sets manually.

The audit obtains dimensions, bands, data types, CRS, transform, NoData,
compression, masks, metadata, and overview presence from GDAL/raster headers.
Reading every pixel is the expensive operation and is reserved for output
verification. Whole-raster RAM caching is intentionally not the generic
default because large rasters, masks, and concurrent jobs make its memory use
unpredictable; window digests or local-disk staging provide bounded behavior.

Use `--strategy translate` to force the conservative generic path, or
`--strategy stream` to require the narrow Float32 contract and fail every file
outside it. Existing compressed files are skipped.

The command-line wrappers are editable user-facing scripts around reusable functionality
installed with `ryan-tools`. They do not modify `sys.path` and therefore expect
the current `ryan-tools` wheel (or editable package) to be installed.

GeoTIFF output defaults to the conservative `tuflow` profile. Select the
`efficient` profile where smaller tiled ZSTD files are preferred. Raster
overviews are external `.ovr` files, and vector outputs default to GeoPackage
with Shapefile available as an option.

## Wrapper identity

Each wrapper contains a `WRAPPER_VERSION` in `YYYY-MM-DD.N` form and prints it
with the resolved path of the running file. That identity remains with a
wrapper copied into a job folder. The separately printed `ryan-tools`
version identifies the installed shared library that performs the work. Both
identities are printed at the start and end of processing, so the closing
details remain visible after lengthy output and beside the interactive pause.

New and updated wrappers follow the repository-wide
[`WRAPPER_STANDARD.md`](../WRAPPER_STANDARD.md).

The wrappers promoted from `unsorted-python` on 20 August 2026 retain a source comment stating that they have not yet
been tested in production. Focused automated validation has passed, but use copied data and verify representative
outputs before relying on them for a project. The promoted set covers vector clipping/translation/splitting, File
Geodatabase export, raster-to-XYZ conversion, retiling, stage-storage, raster counterpart checks, cutline clipping,
NoData removal and GeoPackage vacuuming.

Stage-storage volumes are reported in cubic metres. The input DEM must have CRS metadata for a projected,
metre-based coordinate system; geographic and non-metre projected CRSs are rejected.

## AI and automation discovery

[`gdal_cli_tools.json`](../../ryan_library/resources/mcp/gdal_cli_tools.json) is the packaged machine-readable catalogue
for AI assistants and automation. It lists a curated set of stable, reusable workflows with recurring agent-facing
value, including their relative locations, purposes, defaults, mutation risks and common argument arrays. Basic or
narrowly scoped wrappers remain available in this directory but are not automatically MCP catalogue items.

The ryan-tools MCP server reads this catalogue from the installed package and exposes it through the generic
`list_workflows` and `get_workflow` discovery tools. GDAL entries resolve to their existing maintained repository
wrappers when `RYAN_TOOLS_REPOSITORY_ROOT` is configured. An AI should use the resolved command arrays returned by MCP,
replace values such as `{input_directory}`, and include `--no-pause`. The wrapper's help command can be executed
whenever the complete current CLI reference is needed. The MCP server discovers these commands but does not execute
the wrappers.

Run any wrapper with `--help` for its supported options and examples.

Flags such as `--overwrite` permit replacement of existing outputs. Use them only after confirming that replacement is
intended; the catalogue's `mutation` field identifies tools that create, replace or modify files.

## Usage recipes

### Raster conversion and compression

```powershell
# Recursively convert FLT/ASC/RST beside each source.
python gdal_translate_TIF_ovr.py "D:\Terrain" --extensions flt asc rst

# Convert one explicitly selected raster.
python gdal_translate_TIF_ovr.py --input-file "D:\Terrain\surface.asc"

# Produce *_compress.tif, including from existing TIFF inputs.
python gdal_translate_TIF_ovr.py "D:\Terrain" --extensions flt asc rst tif tiff --output-suffix _compress

# Import XYZ files and create TIFFs under another output root.
python gdal_translate_TIF_ovr.py "D:\XYZ" --extensions xyz --output-directory "D:\GeoTIFF"
```

When `--output-directory` is used, source subdirectories are preserved below
the output root. This avoids filename collisions when identically named XYZ
files exist in different source subdirectories.

`--input-file` and the editable `INPUT_FILE` must name an existing file;
directories and missing paths fail before processing. Positional paths accept
either a file or a directory, and `--working-directory` retains directory discovery.

### Cutline clipping

`gdalwarp_clip_to_polygon.py` clips `.tif` files using each raster's source CRS
metadata. `--target-crs` independently selects the output CRS (default
`EPSG:28350`). Use `--source-crs` only to correct missing or incorrect source
metadata; untagged rasters require this explicit correction. It does not select the output CRS.

```powershell
python gdalwarp_clip_to_polygon.py -i "D:\Rasters" --cutline "D:\Boundary\clip.gpkg" --target-crs EPSG:7850 --dry-run --no-pause
python gdalwarp_clip_to_polygon.py -i "D:\Rasters" --cutline "D:\Boundary\clip.gpkg" --target-crs EPSG:7850 --no-pause
```

Relative cutlines are based on the first input directory; a relative
`--output-directory` is based on each input directory. An absolute output
directory combines the selected roots and rejects duplicate destination names.
All batch input/output identities and case collisions are checked before any
output directory is created. Existing outputs fail by default; `--overwrite`
explicitly permits replacing an output but never an input. `--no-overwrite`
can override an edited `OVERWRITE = True` setting.

Each TIFF is rendered in a unique owned directory beside its destination,
closed and reopened before publication. Default publication cannot replace a
late concurrent creator. Linked paths (including Windows junctions), existing
output sidecars and staged outputs requiring sidecars are refused. A failed
warp or publication preserves the previous output and removes only owned
staging. Outputs publish individually: earlier successful TIFFs remain if a
later raster fails. File locks can prevent publication and return a failure;
they are never bypassed. Physical identity checks follow mapped-drive/UNC
aliases without changing the paths shown to the user.

### Existing TIFF overviews

```powershell
# Create external overviews recursively.
python gdaladdo_tif_pyramids.py "D:\Model\Results"

# Rebuild existing .ovr sidecars.
python gdaladdo_tif_pyramids.py "D:\Model\Results" --refresh
```

### Flood extents

```powershell
# Recursively threshold band-1 TIFFs at 0.1 and create GPKG output.
python gdal_flood_extent.py "D:\Results" --patterns "*.tif" --recursive --cutoff 0.1

# Threshold band 4 of ECW files at 50 and create Shapefiles.
python gdal_flood_extent.py "D:\Imagery" --patterns "*.ecw" --recursive --input-band 4 --cutoff 50 --vector-format shp

# Remove regions smaller than eight connected pixels and retain raw masks.
python gdal_flood_extent.py "D:\Results" --patterns "*.tif" --recursive --cutoff 0.1 --sieve-pixels 8 --connectedness 8 --keep-intermediate-masks
```

### Mosaics

```powershell
# Merge using input folder, glob, and output basename.
python gdal_merge.py "D:\Tiles" "*.tif" Final_DEM

# Create an XYZ mosaic with assigned CRS and NoData metadata.
python gdal_merge.py "D:\XYZ" "*.xyz" Higginsville_DTM_1m_EPSG7851 --output-srs EPSG:7851 --nodata -9999

# Select XYZ tiles intersecting a vector extent.
python gdal_merge_by_extent.py "D:\XYZ" "D:\Extent\site.gpkg" --pattern "*.xyz" --nodata -9999
```

### Grouped TUFLOW result mosaics

`build_VRT.py` groups TUFLOW result TIFFs by filename fields, creates one GeoTIFF mosaic per group and builds external
overviews. Review representative filenames and the one-based field-removal rule before processing a full result set.

```powershell
python build_VRT.py "D:\Model\Results" --remove-field 2 --suffixes d_HR_Max h_HR_Max V_Max DEM_Z_HR
```

### Metadata, footprints, and point clouds

`gdal_set_nodata.py` edits NoData metadata in the source rasters in place. It does not recalculate or replace pixel
values; use copied inputs when the original metadata must be preserved.

```powershell
python gdal_set_nodata.py "D:\Terrain" --pattern "*.tif" --nodata -9999
python gdal_raster_footprint.py "D:\Rasters" --pattern "*.tif" --vector-format gpkg --recursive
python laz_to_las.py "D:\Classified_LAZ" --output-directory "D:\Classified_LAS"
```
