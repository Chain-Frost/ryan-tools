# Hydraulic result review and feasibility trials

| Field | Value |
| --- | --- |
| Status | Experimental software, synthetic and tutorial evidence |
| Owner | Unassigned |
| Created and updated | 2026-12-22 |
| Next review | 2026-12-29 |
| Git delivery | PR #507 via #508, followed by experimental PO caching and anomaly screening |
| Next step | Validate project results under [#509](https://github.com/Chain-Frost/ryan-tools/issues/509) and native cache behaviour under [#510](https://github.com/Chain-Frost/ryan-tools/issues/510). |

## Reproduce the worked project

Use the matching library and the repository scripts. The generator needs h5py, Fiona, Rasterio and Shapely.
From the checkout root, use a fresh directory. The grid and time-series examples have independent
analytical answers. The generated northward mesh is also usable with the separate PO placement trial.
These are format controls on a shared site, not outputs from one continuous solver simulation.

```powershell
python -m repo-scripts.benchmarks.make_hydraulic_trial demo
$tools = "ryan-scripts/TUFLOW-python"
python "$tools/po_and_timeseries/review_flood_waves.py" --po demo/pulse_PO.csv --output demo/waves.json --threshold 2 --max-gap-h 1 --rate-limit 3 --reference A --no-pause
python "$tools/po_and_timeseries/review_flood_waves.py" --po demo/alternating_PO.csv --output demo/reversals.json --threshold 2 --max-gap-h 1 --rate-limit 3 --min-reversals 2 --cache-dir demo/cache --no-pause
python "$tools/raster_processing/review_hydraulic_grids.py" --inputs demo/checker.tif --mode checkerboard --limit 1 --unit m --output-folder demo/checks
python "$tools/raster_processing/review_hydraulic_grids.py" --inputs demo/h60.tif --mode gradient --limit 0.1 --unit m --output-folder demo/gradients
python "$tools/raster_processing/review_hydraulic_grids.py" --inputs demo/h30.tif demo/h60.tif --minutes 30 60 --mode duration --limit 0.1 --unit m --output-folder demo/durations
python "$tools/raster_processing/review_hydraulic_grids.py" --inputs demo/h60.tif --mode extrema --limit 0.5 --unit m --output-folder demo/extremes
python "$tools/raster_processing/review_hydraulic_grids.py" --inputs demo/h30.tif demo/h60.tif --mode difference --limit 0.2 --unit m --output-folder demo/changes
python "$tools/raster_processing/review_profiles_and_terrain.py" --working-directory demo --mode profiles --lines site.gpkg --layer road --terrain ground.tif --vertical-datum LOCAL --case short h30.tif --case long h60.tif --spacing 10 --road-low-points --output profiles --write --no-pause
python "$tools/raster_processing/review_profiles_and_terrain.py" --working-directory demo --mode terrain --base ground.tif --revised revised.tif --vertical-datum LOCAL --output earthworks --write --no-pause
```

### Flood wave timing and anomalies

Use the original two-header PO CSV in model hours. Set `--measurement` to the exact type, e.g. `"Water Level"` or
`Flow` (default). Use source units for the threshold and source units per hour for the rate limit.
The wrapper writes JSON to a new file. Relative paths use the launch directory.
Strict exceedance of 2 on 0, 4, 0, 0 at hourly samples starts at 0.5 h and ends at 1.5 h.
Station B is one hour later. The rate flags identify the actual two steps of magnitude 4.
They describe steep slopes, not evidence of solver failure.

Linear interpolation applies only within the observed window. No extrapolation, gap filling or absolute
value transformation of signed flows occurs. Maximum gap includes timestamp rounding. A bad clock fails
the file. Missing ordinates or dry level sentinels reject that station. A series beginning above the
threshold has unknown arrival. Observed durations are lower bounds when censored. The output retains
all intervals and the first time of a tied peak. Lags are signed station minus reference, with no peak
lag for a tied or boundary peak. Compare similar thresholds and review multi-wave alignment before
interpreting lags as travel times. Exit 2 indicates rejected stations, 1 a failed review and 0 a completed
review, including any rate flags. On the Module 09 tutorial 01p 2hr run, Flow above 1 starts at about
0.684008 h. The peak is 93.4108 at 1.116667 h and the final crossing is unobserved.

With `--min-reversals 2`, three consecutive slopes of +4, −4, +4 each exceed the rate limit of 3
in magnitude. This gives one episode with two reversals. An isolated peak has only one reversal.
A flat or slower step ends the sequence. Check output frequency, structure operations and boundary
conditions before interpreting repeated reversals. Omit the setting or use `--no-oscillations` to disable it.

### Optional PO measurement cache

Repeat the alternating example with a **new** JSON output path. The cache receipt should change from
`populated` to `hit`. The cache stores the parsed timestamps and selected measurement in Parquet.
It recomputes every threshold, reference comparison and anomaly on each review. Changing source bytes,
measurement or cache version selects another entry. Each hit still reads the CSV to verify its digest.
Use a trusted private directory on local disk. Use `--no-cache` to override configured caching.
A `bypassed` receipt explains fallback to CSV. Corrupt entries stay in place for inspection.
There is no automatic eviction. Remove obsolete entries only when no process is using them.

A local replay of 43 tutorial PO files compared direct, first-use and repeat reviews at threshold zero
and rate limit 1 with the largest observed time step allowed per series group. All 125 measurement
groups matched, including 167 valid series (142,547 samples) and four rejected bridge levels with
missing data. These settings test parity only.

The 24-file WP11 benchmark on Linux CPython 3.12 measured a complete review of all 12 discharge
locations per file. Three direct passes had a median of 2.72 s. Populating the cache took 7.39 s
and three repeat passes had a median of 1.28 s. All station reports matched. This small local trial
favours reuse across multiple analyses. Disk, CPU load and network storage can change that trade-off.

### Grid review and QGIS

Each new directory contains a multiband GeoTIFF with source paths, limits, units, minutes and band
descriptions. Use QGIS band selection to inspect each diagnostic. The duration layer includes a companion
QML style for band 1 using the existing QGIS style builder. Rasters must be single-band, unscaled,
aligned and projected. Confirm event, reference datum, measurement, units and population externally.
Explicit masks and NoData both remove support. A missing contender prevents a critical duration claim.
No interpolation or automatic reprojection occurs. Zero complete cells fails the review.

| Mode | Bands in order | Worked answer |
| --- | --- | --- |
| duration | Winning minutes, first minus second, count within inclusive limit of first, valid input count | The two prepared duration surfaces tie at 44 cells. The shorter duration wins ties. The other 37 cells select 60 minutes. |
| difference | Second minus first, absolute difference strictly above limit, valid input count | 36 changes of 0.25 m and one of 2 m exceed 0.2 m. |
| extrema | Signed distance outside the four cardinal neighbours' range, absolute contrast strictly above limit | 49 interior cells have full support. Only the 2 m spike exceeds 0.5 m. |
| checkerboard | Diagonal separation, strict flag | The two elevated diagonal cells in checker.tif give one 2 m separation above 1 m. |
| gradient | Maximum absolute gradient, strict flag, signed column and row gradients | Four edges around the 2 m spike exceed 0.1 m/m. The 0.25 m step over 10 m does not. |

Both new modes also write `flags.gpkg` for inspection over the source raster. Checkerboard polygons cover
complete 2 × 2 blocks, keyed to the upper-left cell. Both values on one diagonal must exceed both
on the other by more than the limit. Gradient lines join adjacent cell centres along increasing column
or row indices. Each valid edge is tested once with its own projected length in metres. A single cell
can contribute two flagged edges. Review structures and abrupt terrain before attributing a flag to instability.

Feed duration mode one already calculated statistic or representative surface per duration from a single
cohort in increasing order. The existing raster ensemble workflow owns TP selection and source provenance.
Difference mode can compare timestep variants on an identical grid. A resolution study needs independently
approved common support. A pairwise difference alone cannot establish numerical convergence. Extrema uses
a one-cell halo across tile boundaries. Real structures can also cause abrupt gradients.

See [profiles and terrain](../../ryan-scripts/TUFLOW-python/raster_processing/longitudinal_and_terrain_review.md)
for the remaining two calls. The example sag lies at chainage 30 m. Two changes to 100 m² cells give
100 m³ cut, 200 m³ fill and 100 m³ net fill.

## Experiment decisions

Reproduce with `python -m repo-scripts.benchmarks.benchmark_hydraulic_review` and
`python -m pytest -q tests/benchmarks/test_hydraulic_trials.py tests/culvert/test_design.py`.
The benchmark uses the pinned public test data at `b7fca698`. The research cases live outside maintained
calculation APIs. The wrappers are repository trials, excluded from MCP and the installed script catalogue.

| Trial | Evidence and decision |
| --- | --- |
| EXP-01 to 04, 06, 09, 10 | The worked project covers generation, profiles, sampled low points, duration margins, paired changes and local anomaly checks. No alignment is inferred from terrain. |
| EXP-05 | Scenario setup remains with the model owner. The runner already executes configured events. No TCF edits, sampling layer or additional runner. |
| EXP-07 | Reused existing circular and rectangular candidate generators and the design orchestrator. Existing tests verify feasible ranking, failures and all-scenario criteria. Further design work needs actual candidate constraints. |
| EXP-08 | Local Linux CPython 3.12.16, pandas 2.2.3, PyArrow 27.0.0, DuckDB 2.0.1. WP11 generated 24 files (7,332,202 bytes), 12 locations and 721 times each. The Q-only Zstandard Parquet table used 521,702 bytes. Build 0.881 s. Five-query medians for one location's peaks were 1.392 s with full CSV validation, 0.010 s with projected Parquet and 0.008 s with DuckDB reading that Parquet. All 24 peaks matched. The CSV contains three quantities. This measures a reuse workflow, not a pure format comparison. Keep DuckDB optional. The separate full-review benchmark includes cache validation and analysis. |
| EXP-11 and 21 | Four sampled crest levels and two events support a first modelled inundation class. SciPy shortest paths gave a 7-unit detour and one hour of isolation. Real work needs a connected road graph and reviewed closure rules. |
| EXP-12 and 18 | Two 1 km² cells with a 30-minute shift preserve 13 mm excess each. PyRORB conservative interval flux plus end storage reconciles 26,000 m³. Deliberate last-interval removal exposes the missing volume. No native hydraulic run or general storm transposition is implied. |
| EXP-13 | Coarse search plus local refinement examined 378 of 800 duration groups, each with ten TPs. All 20 smooth maxima were found but only 6 of 20 with narrow secondary peaks. Retain complete ensembles. |
| EXP-14 | Replaced by automatic PO placement under [IMP #99](https://github.com/phantom-branch/improvement-opportunities/issues/99). |
| EXP-15 and 19 | Synthetic ponding without a barrel and a freely flowing barrel defeat a head-difference screen. A sag can have the same surface with or without buried drainage. Require asset evidence. |
| EXP-16 and 17 | Static four-neighbour connectivity found the 4 m saddle. Three-by-three mean aggregation produced 1.778 m, maximum 6 m and minimum 0 m. None preserved connectivity in this control. No dynamic flood prediction. |
| EXP-20 | Of 174 finished TLF records, 81 had at least two qualifying earlier same-family runs. Use same host, version and GPU, with one minute of timing allowance. Family median reduced mean absolute error from 4.84 to 4.29 s relative to the hardware-matched median. Too narrow to schedule production runs. |
| EXP-22 | Four linear reservoir coefficients tested using PyRORB against an analytical step response. Only 2 and 4 h met the illustrative 4 m³/s limit. Real basin geometry and outlet optimisation remain unqualified. |

## Review boundary

Focused Linux tests, Ruff, strict Pyright and a verification wheel build are the local gates. The PR carries
the final counts. Keep this work experimental until a modeller reviews a common-datum alignment, concurrent
speed and level data, actual PO sampling, QGIS rendering and manual GIS comparisons. No solver runs are
needed for the included exercises. Do not infer cause, immunity between modelled events or design suitability.
