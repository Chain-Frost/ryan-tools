# Native ASC_to_ASC-style raster operations

The maintained Python implementation covers a deliberate subset of TUFLOW's
ASC_to_ASC value-raster operations. Normal Python workflows do not require or
launch `asc_to_asc.exe`. A specific executable build can be supplied to
`run_asc_to_asc_job()` when producing an independent comparison raster.
Operation names and source-output terminology follow the
[official TUFLOW ASC_to_ASC documentation](https://wiki.tuflow.com/ASC_to_ASC).

## Responsibility split

| Module | Responsibility |
| --- | --- |
| `ryan_library/functions/tuflow/asc_to_asc_raster_operations.py` | Windowed Rasterio calculations, alignment validation, NoData policies and safe output replacement |
| `ryan_library/functions/tuflow/asc_to_asc_runner.py` | Execute one native job or explicitly launch one ASC_to_ASC comparison job |
| `ryan_library/functions/tuflow/raster_performance.py` | Per-process cache/chunk/thread settings, memory admission estimates and phase timings |
| `ryan_library/functions/tuflow/tuflow_result_naming.py` | Parse, replace, format and validate TUFLOW result filename components |
| `ryan_library/orchestrators/tuflow/asc_to_asc_batch.py` | Coordinate native jobs in a bounded process pool and report dashboard progress |

## Supported operation mapping

| ASC_to_ASC operation | Native implementation | Important differences |
| --- | --- | --- |
| `-max` | `compute_max()` | Writes the value raster only; no `_src` raster or legend |
| `-dif` / `-diff` | `compute_diff()` | Supports `-change` and `-nowetdry`; `combine_wd` is a Python-only extension |
| `-statMean` | `compute_stat("mean", ...)` | Closest-source value is the Python default; arithmetic and ASC_to_ASC-compatible selection remain selectable |
| `-statMedian` | `compute_stat("median", ...)` | Uses ASC_to_ASC's upper median for even contributor counts |
| `-statMin` | `compute_stat("min", ...)` | Writes value and source outputs |
| `-statMax` | `compute_stat("max", ...)` | Writes value and source outputs |

`-statFrac`, `-statRank` and `-statAll` are intentionally not implemented.

## Mean-value methods

`closest_source` is the default. The numeric mean is calculated using the
selected NoData policy, then the nearest policy-adjusted contributing value is
written. Equal-distance ties select the higher value. With the `zero` NoData
policy, substituted zeroes are eligible values.

`arithmetic` writes the numeric arithmetic mean directly.

`asc_to_asc` writes the numeric arithmetic mean and selects the lowest
contributing source value at or above it, matching the executable's value and
source outputs. Use it with the executable-compatible NoData policy when
running parity comparisons.

The generic `compute_stat()` and `RasterOperationJob` APIs retain
`closest_source` as their general-purpose default. The maintained
mean-then-maximum workflow defaults to `asc_to_asc` and exposes
`--mean-value-method {asc_to_asc,closest_source,arithmetic}`. Its editable
`MEAN_VALUE_METHOD` wrapper setting provides the same choice without CLI
arguments.

The mean and median wrappers also accept `--statistic`, `--representative`,
and `--critical-ranking`. These settings choose the calculated value, the
original input used for provenance, and the value ranked across durations.
For example, `--statistic median --representative upper_middle
--critical-ranking representative` writes the arithmetic median and an
upper-middle companion for each duration, then takes the maximum of the
companion rasters. Explicit policies write to their own policy-named
directories. They support row normalization and the same incomplete-bin
controls as the legacy presets.

## Incomplete temporal-pattern bins

The mean-then-maximum and median-then-maximum wrappers require the configured
`EXPECTED_TPS` (TP01–TP10 by default) in each discovered model/scenario/AEP/
duration/result-type bin. Zero-byte files are ignored as missing TP inputs,
including when every file in a discovered bin is empty. Duplicate TP IDs and
TP IDs outside `EXPECTED_TPS` are errors in every mode.

`ALLOW_INCOMPLETE_TP_BINS = False` is the shipped setting. Complete bins can
still produce their mean or median, but any incomplete bin withholds its
model/scenario/AEP/result-type maximum. Unaffected maximum groups can finish;
the overall run returns exit code 1 to report the incomplete result. With
`STRICT_INCOMPLETE_GROUPS = True` or `--strict`, incompleteness stops the run
before either processing stage.

To deliberately process incomplete bins, edit the setting in **either** wrapper:

```python
ALLOW_INCOMPLETE_TP_BINS = True
```

Or override it for one run:

```powershell
python run_asc_to_asc_mean_then_maximum.py --allow-incomplete-tp-bins --no-pause
python run_asc_to_asc_median_then_maximum.py --allow-incomplete-tp-bins --no-pause
```

`--no-allow-incomplete-tp-bins` overrides an edited `True` setting. The override
cannot be combined with strict mode; use `--no-strict` when a copied wrapper
has strict mode enabled. `--dry-run` previews the same grouping and warnings
without writing rasters, and returns a nonzero status when the selected mode
cannot produce the requested complete results.

Under the override, each nonempty bin uses only its available inputs. For
example, TP values 2, 4 and 12 produce a mean of 6 and an upper median of 4;
the seven missing TP files are not seven zero-valued inputs. Existing NoData
cell policies still apply inside the available rasters. Warnings identify
the model, directory, AEP, duration, result type, available/missing TPs and
zero-byte paths. Source legends contain only the original rasters actually
used, and source IDs and cell counts remain valid for unequal bin sizes.

A bin with no nonempty inputs is omitted with an explicit warning even under
the override; if no usable statistic jobs remain, the run fails. Corrupt
nonempty rasters, grid-alignment errors and processing failures still stop the
maximum stage. Missing durations with no discovered files cannot be inferred
from `EXPECTED_TPS`: this option checks discovered TP bins, not an expected
duration schedule. The override does not change output filenames or rebuild
behaviour, so use a separate `OUTPUT_DIRECTORY_NAME` to retain earlier outputs.
Withheld maxima from a previous run are not deleted or treated as new results.

## Lossless row-direction normalization

Strict transform matching remains the default. The mean/median wrappers expose
`NORMALIZE_RASTER_ROW_DIRECTION = False` and
`--normalize-raster-row-direction` / `--no-normalize-raster-row-direction`.
Opting in presents compatible axis-aligned north-up and south-up inputs in a
canonical north-up orientation, including value and source output rasters.
The native library accepts `normalize_raster_row_direction=True` in
`compute_stat()`, `compute_max()` and `RasterOperationJob`.

The transform, data rows and independent mask rows are reversed together.
Each processing window maps to its corresponding original source window, so
no whole-raster read, resampling, or input modification is required. The
canonical transforms must match exactly, and incompatible dimensions, CRS,
rotation, shifted grids or resolutions remain errors. Original TP source IDs,
legend paths and cell counts are unchanged. Both TP statistics and duration
maxima receive the same setting through their job records, including spawned
workers and COG inputs.

## Direct maximum of all original runs

The maintained `run_asc_to_asc_maximum_searches.py` wrapper retains its
editable scenario/event/result templates and default `require_all` policy.
For #343, opt into the result-type-only preset and explicitly select zero:

```powershell
python run_asc_to_asc_maximum_searches.py --all-original-runs --input-root "C:\data\grids" --output-root "C:\data\maximum_candidate" --nodata-policy zero --dry-run --no-pause
```

Review the exact paths and counts, then omit `--dry-run` to execute. The
wrapper can run from a different drive from either root. It never stages,
copies or synchronizes input files. Editable settings are `WORKING_DIR`,
`OUTPUT_ROOT`, `ALL_ORIGINAL_RUNS`, `NODATA_POLICY` and the
`DIRECT_*_TEMPLATE` / `DIRECT_RESULT_TYPES` constants. The original-run preset
requires a distinct destination, defaults to recursive matching for
`d_Max`, `h_Max`, `d_HR_Max`, `h_HR_Max`, `V_Max`, and uses the shared
TUFLOW parser to require original AEP, duration and TP components.
It excludes the separate destination subtree, every configured output, and
non-original ensemble statistics/check/DEM files. An empty matched original
raster is an error. Select a root containing only the intended runs and check
the manifest; filename discovery does not establish simulation completion.

The five jobs use the same explicitly chosen policy, not elevation-specific
TP statistics defaults. Under zero, invalid cells contribute zero only when
at least one input is valid; all-invalid cells remain NoData. Under exclude,
the maximum uses only valid inputs and leaves all-invalid cells as NoData.
The default `require_all` policy requires valid values from every input.
Original-run jobs always use a NaN output sentinel so a finite result can
remain valid even if it equals another input's NoData sentinel. Configured
searches under `require_all` use the library default. The manifest records
the planned encoding policy for each job. The default can switch to NaN
if a valid result would be hidden by the inherited sentinel. Check the
completed band metadata for the actual encoding ([#483](https://github.com/Chain-Frost/ryan-tools/issues/483)). The workflow applies no
TP/duration grouping or implicit resampling. Row normalization is independently
opt-in, and all resource options from the ensemble wrappers are available.

Dry-run prints a complete selection and resource manifest without creating
a destination or other files. A real original-run execution writes a uniquely
named JSON selection manifest before starting the process pool; it describes
planned jobs, not a completion receipt. Existing output files may be replaced
by the normal safe raster publication mechanism: use a new output root for
acceptance runs. Discovery is exposed in the MCP workflow catalogue as
`tuflow_raster_direct_maximum`.

## Source rasters and legends

Every supported `compute_stat()` operation can write a source raster by passing
`write_source=True`; the general-purpose library default remains disabled. For
`result.tif`, the auxiliary outputs are `result_src.tif` and
`result_src_legend.csv`. Source IDs are 1-based and follow the caller-provided
input order. Each CSV row contains `source_id`, `source_file` (absolute original
input path), and `cell_count` (number of output cells assigned that ID).
Unused source IDs remain in the CSV with a count of zero. Counts exclude source
ID `0` (NoData), and their sum equals the number of valid source-ID cells.
Counts are accumulated per raster window, without loading entire grids into
memory. Per-result legend names avoid races and overwrites.

For minimum and maximum, the source identifies the first input supplying the
selected value, with the valid-zero preference described below. Median uses a
stable sort and selects the input at the upper-middle rank; duplicates retain
their input order, so the selected rank can identify a later equal contributor.
For `closest_source` and `arithmetic` means, provenance identifies the closest
policy-adjusted contributing value; an equal-distance tie selects the higher
value and then the first matching input. For `asc_to_asc` means, provenance
identifies the lowest contributing value at or above the arithmetic mean, then
the first matching input. Cells that are NoData in the value raster receive
source ID `0`, which is the source raster's NoData value.

The maintained mean-then-maximum and median-then-maximum wrappers enable source
rasters/legends by default; `--no-source` or `WRITE_SOURCE_RASTERS = False`
disables them, while `--source` explicitly enables them. Explicit
`source_output_file` and `source_legend_file` paths are also supported by the
library API. ASC_to_ASC's counter-intuitive `-src` switch suppresses source
output rather than enabling it.

The configurable maximum-search wrapper also supports `--source`,
`--no-source`, and the editable `WRITE_SOURCE_RASTERS` setting. Source output
is disabled in the maintained generic wrapper by default and can be enabled in
project copies that require per-cell maximum provenance. Input globs exclude
the planned source rasters for all configured searches, including reruns with
`--no-source`.

For the mean-then-maximum and median-then-maximum workflows, source output is
propagated through both stages. Per-duration statistic source rasters identify
the original temporal-pattern rasters. The maximum stage composes its
intermediate selection with those source rasters, so the final source IDs and
CSV legend point directly to the original temporal-pattern rasters rather than
the generated mean or median files. It reads each selected duration's source
IDs alongside its value window and writes the final original-input IDs
directly. A separate full-raster source rewrite is no longer required. The
maximum ranks the stored intermediate statistic or representative values
using their written precision.

The median wrapper optionally writes QGIS duration styles with `--style-source`
(or `STYLE_SOURCE_RASTERS = True`). Source output must remain enabled. Each
adjacent QML groups contiguous original-source IDs by storm duration using the
workflow's filename parser. Duration and TP can appear in either order. It hides
NoData ID 0 and uses repeatable colours controlled by `--style-seed` /
`SOURCE_STYLE_RANDOM_SEED`. Styling is disabled by default. Only the planned
median and maximum source outputs produced by the current run are styled.
When incomplete bins withhold maxima, available outputs are still styled and
the workflow returns status 1. No output-directory scan is performed. Existing QML files, including links, are
refused before raster processing; exclusive creation also protects against a
file appearing later. A dry run creates no styles. A styling failure returns
status 1 and may leave completed rasters and earlier new styles for inspection.
QML structure is checked synthetically; visual readback in QGIS remains a
separate application acceptance step.

Both workflows currently recalculate their prepared outputs when run; they do
not yet expose a force/rebuild switch or validate existing outputs for an
incremental skip.

## GeoTIFF compression

Native GeoTIFF value rasters and auxiliary source rasters use the repository's
shared TUFLOW creation profile by default: `COMPRESS=DEFLATE`, `PREDICTOR=2`,
and `BIGTIFF=IF_SAFER`. Native operations use an explicit `NUM_THREADS`
allowance from their execution options rather than each worker requesting all
CPUs. A direct library call defaults to one thread; the maintained ensemble
workflows divide the detected logical CPU budget across workers. This also applies when
flattening the final maximum-of-means/medians source IDs: the input raster's
`meta` does not include its compression creation options, so these are applied
again explicitly rather than silently writing a large uncompressed source TIFF.
Source ID rasters use `uint8` (up to 255 inputs), `uint16` (up to 65,535),
or `uint32` for larger source counts, with ID 0 reserved for NoData. Reducing
the integer width and enabling lossless compression changes storage only, not
source selection, georeferencing, IDs, or legend `cell_count` values.
Explicit `-co NAME=VALUE` creation options override value-raster defaults
when another lossless profile is required.

## Performance controls and diagnosis

The maintained mean/median-then-maximum wrappers expose the following editable
settings and matching CLI flags. Memory quantities are MiB (1,048,576 bytes).
Source rasters and legends remain enabled by default.

| Editable setting | CLI flag | Default and meaning |
| --- | --- | --- |
| `GDAL_CACHE_MB` | `--cache-mb` | `128`: decoded GDAL block cache per worker; passed to Rasterio in bytes |
| `CHUNK_MEMORY_MB` | `--chunk-mb` | `256`: estimated NumPy working memory per processing window |
| `TOTAL_MEMORY_BUDGET_MB` | `--memory-budget-mb` | `None`: use 75% of currently available RAM to admit workers |
| `GDAL_THREADS` | `--gdal-threads` | `None`: divide available logical CPUs across active workers, subject to the memory estimate |
| `VSI_CACHE_MB` | `--vsi-cache-mb` | `0`: additional raw per-input file caching disabled; account for every input when enabled |
| `REPORT_PHASE_TIMINGS` | `--report-phases` / `--no-report-phases` | `True`: log phase times and the effective resource plan |

`--workers` remains a requested upper limit. Each stage limits its worker count
using job count, CPU availability and the memory estimate. The estimate includes
the decoded cache, chunk workspace, optional per-input file caches, 128 MiB
process overhead and 8 MiB per GDAL thread. Nested source rasters count as inputs
in the maximum stage. This is an admission estimate, **not an OS-enforced RSS
limit**: library/driver buffers and actual workload memory can vary. A budget
that cannot fit one worker fails before the workflow starts producing outputs.

For a twelve-worker run, start with the defaults and collect the phase report:

```powershell
python run_asc_to_asc_mean_then_maximum.py --workers 12 --report-phases --no-pause
```

The initial report records effective workers, cache/chunk budgets and threads.
Each completed job reports dimensions, input block shape, window count and time
spent reading values, reading independent masks, calculating values, selecting
and counting sources, composing original-input provenance, writing, and closing
the rasters. Close time includes deferred output compression/flush. Stage phase
totals are **summed worker wall times**, which can exceed elapsed batch time when
jobs overlap; the elapsed stage duration is reported separately. These
workflows print their progress and timing reports to the console; redirect or
capture console output to retain the report.

Windows follow input blocks where the memory budget permits; striped input
retains full-width row windows when possible. Values and necessary masks are
read together. Only GDAL all-valid and NoData-only masks are skipped because
their validity can be derived from the values; independent masks remain in use.
Mean and median reuse a preallocated Float64 stack, while extrema stream through
inputs. Output compression, source IDs, NoData rules and reduction semantics are
preserved. With `--no-source`, arithmetic and ASC_to_ASC means also skip source
selection; `closest_source` still needs that selection to calculate its value.

For reproducible synthetic comparisons, see the
[source-enabled raster benchmark](../repo-scripts/benchmarks/README.md#source-enabled-raster-statistics)
and the [implementation work record](work/2026-11-18-raster-ensemble-performance.md).

## NoData policies

These policies are explicit Python workflow behaviour and do not universally
replicate ASC_to_ASC:

- `require_all`: output NoData unless every input cell is valid.
- `zero`: treat invalid inputs as zero if at least one input cell is valid at
  that location. Where **all** contributing inputs are invalid, preserve
  NoData and source ID `0`. This distinguishes outside-model coverage from
  a dry temporal pattern in an otherwise valid ensemble cell. For minimum
  and maximum, when substituted zero ties an originally valid zero, retain
  the valid contributor's source ID rather than selecting an all-NoData
  duration and losing final flattened provenance.
- `exclude`: calculate from valid contributors and output NoData only when all
  contributors are NoData.

The ensemble wrapper selects `zero` for `d_HR_Max` and `V_Max`, and `exclude`
for `h_Max` and `h_HR_Max`. Elevation results must not substitute zero.
Both the first-stage statistic and final duration maximum use the same policy.
Input validity uses Rasterio's band mask as well as the NoData sentinel and
finite-value check; an explicitly masked numeric value is not data. An entirely
dry area with NoData in *every* input cannot be distinguished from an
outside-model cell using result rasters alone and remains NoData.

For maximums, statistics, differences and wet/dry classifications, the value
raster normally keeps the first input's finite NoData sentinel (or `-9999` when
the input has no finite sentinel). The affected raster uses NaN for NoData if
the output type cannot represent that sentinel or GDAL's NoData mask would
classify a valid stored result as the sentinel. This preserves valid zeros,
other sentinel-valued results and the associated source IDs. Rasterio
and GDAL readers can use the reopened band mask or a NaN-aware NoData check.
Each output makes this choice independently, including the separate wet/dry
raster. Source-ID rasters always use ID `0` for NoData.

## Executable comparison

`run_asc_to_asc_job()` requires an executable only for that explicit call. It
can write the external result to a separate comparison path without changing
the native job definition:

```python
comparison = run_asc_to_asc_job(
    executable=Path(r"C:\TUFLOW\asc_to_asc.2024-06-AB\asc_to_asc_w64.exe"),
    job=job,
    output_file=Path("comparison.tif"),
)
```

Compare only operations and policies expected to have parity. Project-specific
NoData policies and closest-source mean selection may intentionally differ.

### Executable parity test

The optional integration test generates a fresh aligned GeoTIFF set in
pytest's temporary directory, runs `-statMean`, `-statMedian`, `-statMin` and
`-statMax` through both implementations, and compares values, validity masks,
alignment metadata and source IDs exactly. It also verifies that both legends
reference the generated input rasters. No generated comparison rasters are
stored in the repository.

The tests use `C:\TUFLOW\asc_to_asc.2024-06-AB\asc_to_asc_w64.exe` when
`ASC_TO_ASC_EXE` is unset. To select a different build, set the override before running:

```powershell
$env:ASC_TO_ASC_EXE = 'C:\TUFLOW\asc_to_asc.2024-06-AB\asc_to_asc_w64.exe'
python -m pytest tests/functions/tuflow/test_asc_to_asc_executable_parity.py -m slow
```

The tests skip when `ASC_TO_ASC_EXE` is unset and the default executable is missing.
An explicit override is always respected and fails clearly when it points to a missing file.

## Publishing related raster outputs

Use a separate output stem for each dataset. Projected ASCII grids include a
same-stem `.prj`. Repeating a run can reuse a byte-identical projection for an
existing grid. A conflicting projection stops publication, including when an
unreferenced grid would inherit it. Choose a new stem in this case. GeoTIFF
outputs leave same-stem projections alone.

Each operation closes and stages its rasters and optional CSV legend before
moving any outputs. The writer backs up prior files alongside the destinations,
including masks, PAM metadata and overviews. A failed move triggers reverse-order
rollback. If restoration fails, retain the hidden `.<filename>.<id>.old` files
and inspect the reported paths before restoring them. Backup deletion errors
after publication leave the new generation in place.

Use one writer and wait for it to finish before opening any member of the set.
The individual renames do not give atomic visibility across files or guarantee
recovery after a process crash, power loss or disconnected network share.
