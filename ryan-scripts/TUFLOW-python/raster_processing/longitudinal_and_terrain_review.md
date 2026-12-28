# Longitudinal profiles, road low points and terrain change

Use [review_profiles_and_terrain.py](review_profiles_and_terrain.py) with the matching `ryan-tools` package.
The wrapper uses existing results. Relative paths use the working directory. The default is preview.
Add `--write` and name a new output directory with an existing parent to publish a complete bundle.
Terrain preview computes totals without writing a raster. Profile preview checks the sources and alignments
without sampling the raster bands.

## Hydraulic longitudinal profiles

Supply a GeoPackage line layer with a defined CRS and one unique ID per alignment. Connected multipart lines
are merged. Supply disconnected alignments as separate features. Chainage starts at the first vertex of the
sampled line. For multipart inputs, verify the merged direction using the first and last station coordinates.

Supply the terrain GeoTIFF and any number of named water-level GeoTIFFs. The inputs must be unscaled single-band,
north-up rasters in the same projected metre CRS. The line layer is reprojected to that CRS as needed. Confirm the
shared vertical datum and metre units using `--vertical-datum`. Existing datum tags must agree with that declaration.
Use `--case` for independent water level envelopes. Use `--concurrent-case` for water elevation and speed
(`m/s`) representing the same event, scenario and model time. Separate maximum level and maximum speed grids
generally represent different times and cannot establish a simultaneous energy grade.

```powershell
py -3.14 review_profiles_and_terrain.py --working-directory C:\Model --mode profiles --lines river.gpkg --terrain ground.tif --vertical-datum AHD --case existing existing_h_max.tif --case proposed proposed_h_max.tif --concurrent-case snapshot snapshot_h.tif snapshot_v.tif --spacing 2 --output profile_review --write --no-pause
```

The bundle contains a PNG per alignment, a `stations.csv` table and a manifest with input paths, CRS, datum, station
spacing, sampling method and plot names. With no hydraulic case the CSV contains terrain stations only. Chainage
includes both endpoints. The default maximum interval is half the smaller terrain cell dimension. The default
bilinear sampler requires a valid containing cell and normalises weights over available neighbours. Use
`--sampling nearest` to inspect containing-cell values, or `--sampling bilinear` to require every neighbour with
positive weight. Missing values remain blank in the CSV. The table retains raw water levels and signed
water-minus-terrain differences. Energy grade is water level plus `V²/(2g)` with `g = 9.80665 m/s²` and
velocity-head coefficient 1. Positive water-minus-terrain difference and contemporaneous speed are required.

For directory-based TUFLOW case discovery and AEP plots, use
[plot_water_level_profiles.py](../po_and_timeseries/plot_water_level_profiles.py).

## Candidate road low points

Use a road crest surface or terrain that reliably resolves the road crest. A centreline over bare-earth
terrain may miss bridge decks, fill and surveyed crest changes.

```powershell
py -3.14 review_profiles_and_terrain.py --working-directory C:\Model --mode profiles --lines road.gpkg --terrain crest.tif --vertical-datum AHD --road-low-points --spacing 1 --output road_review --write --no-pause
```

`road_low_points.csv` gives the start and end chainages of each sampled low, its midpoint coordinates, crest
elevation and rise to each immediately adjacent sample. A run of equal elevations counts as one plateau when both
adjacent stations are higher. Endpoints and NoData edges have no two-sided sag. The PNG marks each midpoint.
Import the CSV as a point layer using its easting and northing columns and the CRS from `manifest.json`.
Review candidate locations against survey, surface resolution and station spacing before assigning an overtopping
threshold or road design level.

### Profile control case

The synthetic alignment is 16 m long with 2 m station spacing. Crest samples in route order are
`12, 10, 10, 11, NoData, 6, 9, 4, 8 m`. The expected road lows are a plateau from chainage 2 to 4 m and a
single low at chainage 14 m. The 6 m sample adjoins a NoData cell and is excluded. At the first station,
ground 12 m, water level 14 m and matched speed 2 m/s give a 2 m water-minus-terrain difference and energy grade
of about 14.20394 m. The regression test checks the exported coordinates and values.

## Terrain difference and cut/fill

Supply two GeoTIFFs with the same CRS, affine grid and shape. For untagged terrain, use `--vertical-datum` after
confirming both surfaces represent raw metre elevations on that datum. Existing datum tags and units must agree.
Prepare compatible grids separately if they differ.

```powershell
py -3.14 review_profiles_and_terrain.py --working-directory C:\Model --mode terrain --base existing_ground.tif --revised design_ground.tif --vertical-datum AHD --output terrain_review --write --no-pause
```

`difference.tif` contains revised minus base elevation in metres. Negative is cut and positive is fill.
NoData in either input produces NoData in the difference. The JSON summary lists the area and signed volume of
each observed class and the asymmetric and absent coverage. The headline cut and fill are nonnegative volumes and
net is fill minus cut. If paired coverage is empty, the reported zero totals represent zero contributing cells.
The raster estimate uses cell area and includes every valid change. Interpret small differences against the
source accuracy and registration. Construction quantities may require an agreed work boundary, survey control,
material allowances and a separately validated volume method.

### Terrain control case

On 2 m × 3 m cells, paired changes of `−2, +1, 0 m` give 12 m³ of cut, 6 m³ of fill and net −6 m³. One base-only
cell, one revised-only cell and one cell missing from both inputs contribute no volume. The regression test checks
the saved difference band, CRS, datum, classes and volumes against these values.

Portable evidence uses [synthetic regression controls](../../../tests/orchestrators/tuflow/test_longitudinal_review.py).
This exploratory workflow remains repository-only while representative project, native Windows and GIS acceptance
are pending.
