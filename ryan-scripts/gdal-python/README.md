# GDAL Python wrappers

## Convert selected QGIS FLT layers to COG TIFF

Use the [selected-layer converter](https://github.com/Chain-Frost/qgis-resources/blob/ed16518527c51250604bdbcdab2762f650f8aac9/scripts/qgis_convert_selected_flt_to_tif.py)
in the QGIS Python console. Initialise the resource checkout with
`git submodule update --init qgis-resources` from the repository root.
This utility ships in QGIS Resources and is excluded from the Ryan Tools wheel.

Preview the selection first. Check source CRS, destination conflicts and
renderer settings before enabling conversion. The selected-layer tool preserves
the source FLT and PRJ and leaves project saving to the operator. The active
and loaded variants can change source projection metadata to EPSG:28350.
[Native acceptance](https://github.com/Chain-Frost/qgis-resources/issues/10)
remains open for Windows and network shares.

## FLT/TIFF migration audit

`check_flt_tif.py` scans selected roots recursively for missing, ambiguous,
unusable or stale TIFF counterparts. An FLT requires a same-stem `.hdr`; its
optional filename-qualified `.flt.aux.xml` is included in freshness checks.
Standalone `.prj` files do not count. This is a filename and modification-time
screen, not verification of raster values, CRS, georeferencing, masks or NoData.

```powershell
python check_flt_tif.py -i "Q:\\Results" --preview --no-pause
python check_flt_tif.py -i "Q:\\Results" --output migration-audit.txt --no-pause
python check_flt_tif.py -i "Q:\\Results" --output migration-audit.txt --overwrite --no-pause
```

Relative report paths use the first input root, including when several roots
are selected. `--write`/`--no-write` (or `--preview`) and
`--overwrite`/`--no-overwrite` override editable defaults in either direction.
Preview creates neither report nor log; write runs create only the report.
Existing reports are protected unless overwrite is explicitly selected. Report
publication uses owned sibling staging, refuses linked/raster/hard-linked
outputs, and rechecks the destination before publication. Windows overwrites
require a local fixed drive because network filesystems can underreport hard
links. Use a fresh report name on a UNC or mapped drive. Keep the destination
directory under your control during publication. Unsupported hard-link
publication on POSIX fails closed. Findings alone do not cause a nonzero exit;
configuration, scan or publication failures do.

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

These scripts are editable user-facing wrappers around reusable functionality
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
Elevation bounds and volumes require metre elevations stored with scale 1 and offset 0. An untagged elevation band
is assumed to contain metres. Convert other units and decode packed elevations before running the calculation.
Bounds and volumes exclude non-finite values, masked cells and the effective NoData value. An explicit
NoData override replaces only the numeric sentinel. Independent raster masks still apply. Both routines
raise `ValueError` for a DEM with no valid cells. Valid terrain entirely above a stage gives zero volume.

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

The flood extent workflow writes a `*_FE_*m.settings.json` receipt beside each completed pair. Reuse requires
matching source name, cutoff, band, sieve and connectivity settings, raw mask request, raster profile and vector
format. Source and product checks use file sizes and modification times, including source `.msk`, `.aux.xml`,
`.hdr`, `.prj`, `.tfw` and `.wld` companions. A changed source or missing product in a recognised set triggers
regeneration. Use a fresh folder for sources with external dependencies such as VRTs or changes that preserve
both size and timestamp.

Use separate working folders for different settings. Changed settings, edited products and older outputs
without a matching receipt require a fresh folder or explicit `--overwrite`. Back up prior products before
overwriting. A failed rebuild may leave partial outputs without a valid receipt. An old raw mask or vector
of another format left in the directory is outside the new result. Avoid concurrent runs on the same files.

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

Check each group's source grid before processing. The grouped workflow expects north-up tiles in one CRS with
matching cell dimensions. Tile origins may differ by whole pixels along each axis. A half-cell shift can duplicate
an edge value during mosaicking. The grid check runs before any group is published. If all tiles lack a CRS, verify
their common local coordinate system independently.

When grids differ, select a target CRS, cell size, origin, extent, NoData rule and resampling method explicitly.
Warp to new files on that grid, inspect seams and coverage, then group the new files. The wrapper's
`--resampling` setting controls overviews only.

### File geodatabase delivery

Use a fresh destination for each delivery. For example, run

```powershell
python convert_gdb_to_gpkg.py -i "D:\GIS\source.gdb" -o "D:\GIS\review-02" -f gpkg --single-database --no-pause
```

An existing output stays untouched. Review `skipped_outputs` in the export summary even if the command succeeds.
A skip leaves the file unchecked. An unrelated or corrupt database can occupy the intended path. Reconcile each
source layer against the intended output, including feature IDs, counts, geometry, CRS, attributes and NULLs.
Check database integrity separately. If any check fails, export to a new directory and repeat the comparison.

### Metadata, footprints, and point clouds

`gdal_set_nodata.py` edits NoData metadata in the source rasters in place. It does not recalculate or replace pixel
values; use copied inputs when the original metadata must be preserved.

```powershell
python gdal_set_nodata.py "D:\Terrain" --pattern "*.tif" --nodata -9999
python gdal_raster_footprint.py "D:\Rasters" --pattern "*.tif" --vector-format gpkg --recursive
python laz_to_las.py "D:\Classified_LAZ" --output-directory "D:\Classified_LAS"
```
