# Hydraulic result review and feasibility trials

| Field | Value |
| --- | --- |
| Status | Experimental software, synthetic and tutorial evidence |
| Owner | Unassigned |
| Created / updated | 2026-12-22 / 2026-12-23 |
| Next review | 2026-12-29 |
| Git delivery | PR #507 via #508, #513 and the experimental RT20–23 reviews |
| Next step | Validate project results under [#509](https://github.com/Chain-Frost/ryan-tools/issues/509) and native cache behaviour under [#510](https://github.com/Chain-Frost/ryan-tools/issues/510). |

## Windows cache verification · 23 December 2026

On main `ad5e597a`, [Windows Python 3.15](https://github.com/Chain-Frost/ryan-tools/actions/runs/51108013873)
rejected cache hits. Branch `fix/po-cache-windows-verification` checks the opened identity, size and
modification time against the path and compares change times within each metadata API. A different
handle change-time origin reproduces the failure without changing the file. Linux Python 3.12 passed
29 focused cache, wave and progress tests, including file substitution and changes during reads.
See PR checks for Windows evidence. Keep mapped and UNC qualification separate under #510.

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

The [processor guide](../../ryan_library/processors/tuflow/README.md#compare-cache-policies-and-preview-cleanup)
compares the waveform and native `load_results` cache modes, identifies entries
for cleanup and shows how to reuse loaded wave observations across analyses.

A local Linux CPython 3.12 run used 12 synthetic files of 32 stations, three measurements
and 1,441 times each (19,247,421 CSV bytes). Each wave phase ran two reviews per file.
Native phases included loading complete processor frames and hashing the results for parity.
The benchmark ran each phase in a fresh subprocess and sampled RSS every 50 ms.

| Case | Time (s) | Peak sampled RSS (MiB) |
| --- | ---: | ---: |
| Wave CSV reload per review | 4.917 | 124.3 |
| Wave load once and review twice | 3.623 | 122.9 |
| Wave cache first fill | 4.506 | 135.6 |
| Wave verified cache hit | 3.017 | 133.2 |
| Wave CSV, two selected stations over hours 2–6 | 0.991 | 118.1 |
| Wave verified cache hit, same selection | 0.108 | 130.8 |
| Native cache off | 8.431 | 241.5 |
| Native cache first fill | 15.584 | 290.3 |
| Native read-only hits | 2.751 | 433.9 |
| Native auto after one source changed | 3.535 | 428.8 |
| Native off after one source changed | 12.315 | 240.8 |

Wave and native parity held in their respective comparisons. The shared cache grew
from 6,483,293 to 6,840,355 bytes after changing one source and loading native results.
Wave entries used 2,554,250 bytes. Warm native loads were faster and used more RSS in
this run. Windows and production SMB timings remain open under #510 and #518.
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

### PO collection memory study (#523)

Run `python -m repo-scripts.benchmarks.benchmark_tuflow_cache_reuse --restore-study` from the
repository root with psutil installed. Each case starts a new Python process. The two warm reads
share the same verified files and use opposite run orders in consecutive repeats. The previous
decoder uses pandas on each verified temporary file. The revised PO decoder reads and converts
one table without Arrow worker threads, then reuses repeated Python-backed location labels within
that table. Thread settings for other consumers and checksum verification are unchanged.

Local Linux CPython 3.12 with pandas 2.2.3 and PyArrow 27, 32 stations and 1,441 timestamps per file.
Each cell reports load seconds / peak sampled process RSS in MiB. Timings here exclude digest
calculation. The sampler covers digesting as well as loading. These measurements are independent
of the earlier end-to-end timings above.

| Files | Repeat | Direct | First fill | Previous warm | Revised warm |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 1 | 2.114 / 171.1 | 4.342 / 224.1 | 1.297 / 274.4 | 2.869 / 190.4 |
| 3 | 2 | 2.593 / 172.6 | 3.548 / 223.1 | 1.149 / 265.4 | 1.062 / 201.9 |
| 12 | 1 | 14.037 / 242.6 | 16.094 / 307.6 | 2.248 / 427.5 | 2.566 / 276.9 |
| 12 | 2 | 7.565 / 242.2 | 15.310 / 291.8 | 1.814 / 430.9 | 1.969 / 280.4 |

Within each repeat the data, index, column names and dtypes, health and rejection count digests agreed.
The 12-file frames occupied 90.3 MiB by shallow pandas accounting. Both warm reads retained 50.7 MiB
in the Arrow pool. These measures overlap and exclude some Python object costs. In one original
138,336-row table, 32 distinct location labels occupied 138,336 separate Python string objects.
The revised reader shares repeated labels and keeps the column editable. Nulls, pandas attributes
and nullable string storage have targeted regression checks.

In both 12-file repeats warm peak RSS fell by about 35% at a cost of 0.16–0.32 s per warm load.
Direct loading still used less peak memory. Prefer direct loading for one-off work or tight memory
budgets. For repeated analyses, reuse loaded observations before considering a disk cache. This
experiment does not establish a universal size cutoff, a hard memory bound or SMB performance.
Changes to processor code invalidate native snapshot identities. Repopulate in auto mode before
using readonly with a newer build.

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

## RT20–23 worked checks

Use the generated demo above. All limits here are synthetic examples. These experimental checks leave
control files and source data unchanged. The [PO guide](../TUFLOW_PO_PLACEMENT.md) covers line placement
and audits. See [cache behaviour](../../ryan_library/processors/tuflow/README.md) before enabling reuse.

### Compare hydrographs and model revisions

```powershell
$tools = "ryan-scripts/TUFLOW-python"
python "$tools/po_and_timeseries/review_flood_waves.py" --po demo/later_PO.csv --baseline-po demo/pulse_PO.csv --threshold 2 --rate-limit 4 --max-gap-h 1 --output demo/revisions.json --end-limit-m3s 0.1 --reach A B --peak-limit-m3s 1 --volume-limit-m3 500 --similar-within 0 --no-pause
```

A now arrives, peaks and recedes one hour later. B has no timing change. Both revised stations carry
14,400 m³ and have identical samples. The example declares A upstream and B downstream. The reach
comparison reports zero differences. Supply each real pair explicitly with another `--reach`.

- Revision changes are current minus baseline. Match the event, datum, thresholds, units and model clock
  independently. Observation start and end must agree. Sampling inside the window may differ. Reported
  peak timing excludes ties and boundary peaks. An unobserved crossing remains unknown. Total duration
  changes use observed support only. Exit 2 includes missing or invalid stations on either side.
- Select Flow or Q in m³/s for volumes. Net volume uses linear integration over the actual time intervals.
  Forward volume splits a reversal at its zero crossing. Peak differences compare signed maxima, which
  may occur at different times. Reach flags use absolute differences strictly above the supplied limits.
  Tributaries, storage and routing can all explain these changes. No mass balance is inferred.
- The end check flags absolute final flow above the chosen limit. Consider baseflow, tides, reverse flow
  and final peak timing before extending a run. A low terminal sample cannot rule out another wave.
- Similarity requires agreement within the absolute tolerance at every sample and a range greater than
  the tolerance for each trace. The pair search grows quadratically. Review location purpose before
  considering removal. Incomplete series stop the optional flow and similarity calculations.

The RT22 replay compared the pre-change CSV parser against the revised loader for all 171 station
series, preserving labels, signed values, missing samples and timestamps. Selecting one location and
an interior window in each of 125 measurement groups matched the corresponding source slice.
Across 33 Flow/Q traces, integrated net volumes agreed with SciPy trapezoidal integration within
1e-6 m³ absolute or 1e-11 relative tolerance. An illustrative end limit of 0.1 m³/s flagged 31 of 33.
That result illustrates the need to choose site-specific limits before interpreting the screen.

### Compare declared paths and neighbouring temporal patterns

Use only distinct, consistently oriented paths over the same model window and a complete expected
pattern roster for each paired location. The following Python example uses two synthetic independent
flow paths. In the revision example above the same labels demonstrate a different, in-series interpretation.

```python
from pathlib import Path
from ryan_library.functions.tuflow.flood_wave import load_po_wave_measurement
from ryan_library.functions.tuflow.flow_comparison import compare_paths, discharge_summary, pattern_disagreement

def volumes(name: str):
    data = load_po_wave_measurement(Path("demo") / name, "Flow")
    return discharge_summary(data, max_gap_h=1, end_limit_m3s=0.1)

print(compare_paths(volumes("pulse_PO.csv"), volumes("later_PO.csv"), active_above_m3=100))
print(pattern_disagreement({"p1": 2, "p2": 1, "p3": 2}, {"p1": 1, "p2": 3, "p3": 2},
                           expected=["p1", "p2", "p3"]))
```

Both branches tie for largest forward volume in both files despite the changed timing. The path check
reports newly active and lost branches as well as all leaders, with strict activation above the limit.
It screens supplied crossings only. In the pattern example both comparable pairs reverse ordering.
One pair ties at the first station and is excluded. A completely tied population yields no discordance
fraction. Match duration, probability, scenario and storm identifiers before attributing differences
to catchment response.

### Place and audit a section

Run these commands with the generated project and PyTuflow mesh support. The first writes the candidate
used alongside a manual line in the second. The second previews the audit. The third publishes the evidence to a new folder.

```powershell
python "$tools/po_and_timeseries/place_2d_po.py" --config demo/placement.toml --write --no-pause
python "$tools/po_and_timeseries/place_2d_po.py" --audit --config demo/audit.toml --no-pause
python "$tools/po_and_timeseries/place_2d_po.py" --audit --config demo/audit.toml --write --no-pause
```

The west-to-east line is 50 m long. The northward unit discharge of 2 m²/s gives a signed flux of
+100 m³/s at each of 0, 1 and 2 model hours. The synthetic manual line runs east to west on a parallel
section. It gives −100 m³/s at the same times and triggers review. The audit preserves both vertex
orders and uses coincident sampled vectors and depths.
Use a matched native PO run to check the solver's actual cell-side selection and discharge.

### Resolution experiment

Run `python -m pytest -q tests/benchmarks/test_section_resolution.py`. A 10 m wide, 1 m deep section
contains a central 2 m strip moving at 6 m/s. The remaining width moves at 1 m/s. The analytical
flux is 20 m³/s. With two 5 m faces sampled at their centres the model representation misses the
strip and gives 10 m³/s at both 1 m and 0.25 m probe spacing. Ten 1 m faces recover 20 m³/s in
this aligned case. The example's three-face review threshold flags the coarse profiles. It cannot
establish convergence. Compare a refined run and check the sensitivity of nearby sections before
drawing a conclusion about mesh adequacy.

### Reproduce a consolidated spatial review

Run the checkerboard command above first to create demo/checks. Then run the following commands once.

```powershell
python "$tools/raster_processing/review_hydraulic_grids.py" --inputs demo/second_checker.tif --mode checkerboard --limit 1 --unit m --output-folder demo/checks2
python "$tools/raster_processing/review_hydraulic_grids.py" --inputs demo/checks/review.tif demo/checks2/review.tif --time-steps 1 2 --time-unit h --mode spatial --terrain demo/revised.tif m 0.5 --wet demo/depth.tif demo/seeds.tif m 0.1 --output-folder demo/spatial
```

Open `demo/spatial/findings.gpkg`. The disconnected wet group covers 400 m². The persistent and
single-occurrence flags each occupy one 100 m² anchor cell. The terrain rise also occupies one
cell. Mapped area determines review order. It does not establish severity or cause.

Use exactly aligned rasters with a projected CRS. Check model event, quantity, units and common elevation
datum before screening. Connected cells share an edge. Individual passes read full rasters into memory
for global connectivity. A clipped review changes the wet connectivity boundary.

| Review | Preparation and interpretation |
| --- | --- |
| Anomaly groups and persistence | Pass `review.tif` outputs from the same diagnostic, limit and units. Valid diagnostics are extrema, difference, checkerboard and gradient. Group polygons cover flagged anchor cells across the supplied grids. The original checkerboard or gradient `flags.gpkg` retains the window or edge geometry. Supply increasing timestep values and their unit for multiple grids. For time snapshots, review comparable output times at each anchor. For runs with different solver timesteps, supply the timestep size and compare the same result statistic. |
| Timestep evidence | The raster reports flag count, valid-grid count, peak absolute score and class for each anchor. A persistent cell has complete support and flags in every supplied grid by default. Use `--minimum-occurrences` to test persistence at a smaller count of at least two. Classes are 0 for complete support without a flag, 1 for one occurrence, 2 for repeated below the persistence count, 3 for persistent and 4 for incomplete support. A single review yields occurrence classes without a persistence claim. Occurrence counts describe the supplied sample times or timestep sizes. |
| Wet areas | Supply nonnegative depth values with explicit zero or below-threshold dry cells where known. Mask unknown values. The aligned reference raster is dimensionless and uses 1 for nominated wet-network seed cells, 0 for known non-seed cells and NoData for unknown seed support. Supply at least one seed on modelled depth strictly above the wet threshold. |
| Wet connectivity evidence | In `wet_class`, 0 is observed below or at the threshold, 1 is connected to a supplied wet seed, 2 is disconnected and 3 is uncertain. An observed wet component is uncertain if unknown depths or unknown reference cells could connect it to the reference, or if a route could leave the raster boundary. NoData depth remains NoData in the raster. The package maps disconnected and uncertain groups for ponding review. Check seed coverage, structures and surveyed drainage when interpreting a group. |
| Terrain evidence | Supply the elevation raster, its unit and a strictly exceeded rise limit. The row and column bands give the height above the higher of the two opposite neighbours on each axis, floored at zero. Missing neighbours make that axis unavailable. Either supported axis can flag a group. With a wet review, the feature evidence counts flagged terrain cells on or edge-adjacent to disconnected wet cells. Check the surface, model structures and profiles at each candidate crest before interpreting the local rise as an obstruction. |

Open `findings.gpkg` and `spatial.tif` in QGIS. Filter the `findings` layer by `kind` and `status`,
then use `group_id` to locate cells in the corresponding group band. Rank uses descending footprint
cell count across the selected analyses, with ties by kind and group identifier. The projected cell area
and peak statistic with its unit are included for inspection. The loaded layers can overlap, and the
rank represents inspection order by mapped footprint. The per-feature `evidence` field holds class
counts or contextual observations. `evidence.json` records sources, units, thresholds, class definitions,
timestep labels and band names. The directory must be new.

The two prepared checkerboards yield one persistent group and one single-occurrence group. The depth
control has a connected seven-cell strip and a disconnected four-cell pool. The revised terrain flags one crest. Substituting ground.tif in a new output folder
provides the no-crest control. The focused tests add a two-sided ridge, incomplete support, a tile
boundary and paths across missing wet coverage. The raster screening is experimental. Project
acceptance requires comparison with a modeller's known cases, terrain and network evidence, and the
target QGIS environment under [#509](https://github.com/Chain-Frost/ryan-tools/issues/509).

### Verify rendered evidence with QGIS

After producing both `demo/audit_bundle` and `demo/spatial`, use a Python interpreter configured for
QGIS with its GDAL and OGR providers. For a headless host set `QT_QPA_PLATFORM=offscreen`.
Run from the repository root against the current generator outputs.

```powershell
python repo-scripts/benchmarks/check_hydraulic_qgis.py demo
```

This reads the evidence in QGIS, loads the audit style, checks mapped area, CRS, line order and
six signed flux observations, and renders the evidence raster, findings and PO lines in memory.
The rendered line image must include both the blue screened line and orange review line.
The check does not edit the project or require a TUFLOW licence. Project-specific findings
and native discharge still require independent comparison under #509 and IMP #99.

### Verify concurrent PO cache writers

Run `python -m pytest -q tests/functions/tuflow/test_po_measurement_cache.py` from the checkout.
The process test starts two fresh Python workers with a shared temporary cache and verifies the
single published entry from a third process. The separate thread test synchronises the two CSV
reads before publication. To repeat on approved scratch storage, set the process-local temporary
directory variables before starting pytest. Check the actual pytest temporary root in its header.
Use independent runs on NTFS, a mapped share and UNC. Never set pytest's destructive
`--basetemp` option to an existing project folder. Keep #510 open until share behaviour, locked
entries, read traffic and latency are recorded on representative inputs.

## Review boundary

Focused Linux tests, Ruff, strict Pyright and a verification wheel build are the local gates. The PR carries
the final counts. Keep this work experimental until a modeller reviews a common-datum alignment, concurrent
speed and level data, actual PO sampling, QGIS rendering and manual GIS comparisons. No solver runs are
needed for the included exercises. Do not infer cause, immunity between modelled events or design suitability.
