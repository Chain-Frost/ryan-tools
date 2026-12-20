# Horizontal CRS and terrain qualification — #244 / #266

Both GDAL warp paths explicitly disable vertical shifts and reject compound
or three-dimensional source/target CRSs when warping. The optional native crop
route remains matching-CRS only. An explicit vertical CRS requires engineering
review; we do not discard it or silently apply a correction. GDAL documents
[APPLY_VERTICAL_SHIFT and MULT_FACTOR_VERTICAL_SHIFT](https://gdal.org/en/stable/doxygen/structGDALWarpOptions.html).
Horizontal reprojection can still interpolate varying terrain; a constant
surface test detects unintended value offsets, not proof of field equivalence.

## 2 December 2026 native component probe

Linux, Python 3.13.5, Rasterio 1.5.0, GDAL 3.12.1, pyproj 3.7.2, PROJ 9.5.1.
Not execution of the repository checkout, GRASS, QGIS or TUFLOW.

Generate 100x100 EPSG:4326 float32 pixels at 0.0003 degree spacing, upper-left
(115, -31), value 123. Transform bounds to EPSG:28350; centre a 1000x1000
1 m projected grid within them (round centre coordinates, shift origin 500 m
west and north). Write 200 except [450:550,450:550] = -9999. Both rasters have
NoData -9999. Use WarpedVRT(bilinear, add_alpha=True, APPLY_VERTICAL_SHIFT="NO",
MULT_FACTOR_VERTICAL_SHIFT="1") on the fine grid, fine source first, fallback
only at invalid cells. Compare source-index and values against the known
200/123 pattern; hash inputs before and after.

Results: 990000 rank-1 cells, 10000 rank-2; 0 source-index disagreements;
maximum absolute elevation difference 0 m; 0 uncovered cells; SHA256 unchanged.
Wall time 0.0839 s for component probe, process peak RSS 218.4 MiB including
Python and loaded libraries (not incremental memory). Input SHA256:
- fine: 34ce77b248e1b2ca21978523ce6f4410d4256bc30b2682e18708782565fe34aa
- coarse: c2c10e1105bb828b765f49d18163275b368cd4b8ef0cab0d35a2fd7eba268471

The committed tests exercise the maintained mosaic path at 100x100 m, check
geographic fallback values in the hydraulic preparation test, and reject
EPSG:4979 and EPSG:9518. These are synthetic checks only, not large-area or
representative mixed-CRS evidence.

## Outstanding engineering qualification

Use authorised co-located LiDAR/SRTM with source hashes, native resolutions,
horizontal CRS and independently documented vertical datum/units (unknown if
unavailable). Approved private AHD71 provenance applies only to its identified
dataset, never to synthetic data. Compare original and prepared hydraulic
stacks in the same TUFLOW version, projection, footprint, grid origin,
resolution and geometry. Compare DEM_Z at identical active cell locations:
counts, maximum absolute error, distribution and spatial locations of
differences, especially NoData fallback and seams. Retain TGC read/clip order,
source-index/elevation checks for the analysis DEM, native GDAL/GRASS/QGIS
validation, command/software versions and representative large-area elapsed
time and peak process-tree RSS. No DEM_Z equivalence claimed. Keep #266
representative mixed-CRS acceptance deferred until genuine co-located inputs
are available.
