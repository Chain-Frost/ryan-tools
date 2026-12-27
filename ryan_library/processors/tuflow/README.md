# TUFLOW processor development notes

This document describes the maintained processor infrastructure under `ryan_library.processors.tuflow`. Use it when
loading supported TUFLOW result formats, combining processed outputs or adding a processor-backed data type.

For copyable direct-use snippets, see the repository's [TUFLOW API examples](../../../examples/tuflow/README.md).

The authoritative data-type and suffix configuration is
[`../../classes/tuflow_results_validation_and_datatypes.json`](../../classes/tuflow_results_validation_and_datatypes.json).
That registry also contains raster classifications used for discovery; a configured suffix is processor-backed only
when its entry names a processor class.

## Choosing a TUFLOW result report

All 14 scripts below are in the [installed wrapper manifest](../../resources/mcp/installed_scripts.json)
and the [MCP catalogue](../../resources/mcp/workflows.json). Prefix each workflow ID below with `tuflow_`.
Use the [wrapper guide](../../../ryan-scripts/TUFLOW-python/README.md) for editable settings.
The table lists default inputs. A registered processor alone does not imply report support.

| Script | MCP ID suffix | Input and selection | Result | Output |
| --- | --- | --- | --- | --- |
| [combine_po_results.py](../../../ryan-scripts/TUFLOW-python/po_and_timeseries/combine_po_results.py) | `po_combine` | PO by location | Sorted time series | Selectable |
| [combine_pomm_results.py](../../../ryan-scripts/TUFLOW-python/po_and_timeseries/combine_pomm_results.py) | `pomm_combine` | POMM and RLL_Qmx by location | Combined source extrema | Selectable |
| [create_pomm_mean_peak_report.py](../../../ryan-scripts/TUFLOW-python/po_and_timeseries/create_pomm_mean_peak_report.py) | `pomm_mean_peaks` | POMM and RLL_Qmx by location and type | Observed peak nearest the TP mean for each duration, then largest representative | Excel |
| [create_pomm_median_peak_report.py](../../../ryan-scripts/TUFLOW-python/po_and_timeseries/create_pomm_median_peak_report.py) | `pomm_median_peaks` | POMM and RLL_Qmx by location and type | Upper-middle observed TP peak per duration, then largest representative | Excel |
| [calculate_po_closure_durations.py](../../../ryan-scripts/TUFLOW-python/po_and_timeseries/calculate_po_closure_durations.py) | `closure_durations` | PO by location and threshold | Sampled closure duration by default | Selectable plus raw CSV and compressed Parquet |
| [check_po_timeseries_peaks.py](../../../ryan-scripts/TUFLOW-python/po_and_timeseries/check_po_timeseries_peaks.py) | `timeseries_peak_check` | PO, Flow by default | Peak timing checks | Selectable |
| [check_timeseries_stability.py](../../../ryan-scripts/TUFLOW-python/po_and_timeseries/check_timeseries_stability.py) | `timeseries_stability` | PO and Q, datatype and location filters | Whole-record significant changes and flatness checks | Selectable |
| [combine_culvert_timeseries.py](../../../ryan-scripts/TUFLOW-python/culvert_results/combine_culvert_timeseries.py) | `culvert_timeseries` | Q, V, H, CF, Chan and EOF by channel | Time series with channel attributes and flow regimes | Selectable |
| [combine_culvert_maximums.py](../../../ryan-scripts/TUFLOW-python/culvert_results/combine_culvert_maximums.py) | `culvert_maximums` | Nmx, Cmx, Chan, ccA, RLL_Qmx and EOF by channel | Independent extrema and attributes | Selectable |
| [create_mean_culvert_peak_report.py](../../../ryan-scripts/TUFLOW-python/culvert_results/create_mean_culvert_peak_report.py) | `culvert_mean_peaks` | Same inputs as culvert maximums | Highest duration mean discharge by AEP and culvert | Excel |
| [create_median_culvert_peak_report.py](../../../ryan-scripts/TUFLOW-python/culvert_results/create_median_culvert_peak_report.py) | `culvert_median_peaks` | Same inputs as culvert maximums | Highest duration upper-middle discharge by AEP and culvert | Excel |
| [create_log_summary_report.py](../../../ryan-scripts/TUFLOW-python/log_processing/create_log_summary_report.py) | `log_summary` | TLF files under the selected root | Completed simulation summaries | Excel |
| [append_log_summary_to_master_workbook.py](../../../ryan-scripts/TUFLOW-python/log_processing/append_log_summary_to_master_workbook.py) | `log_summary_append_master` | TLF files and an existing master | New completed rows only | Updates the selected XLSX |
| [plot_water_level_profiles.py](../../../ryan-scripts/TUFLOW-python/po_and_timeseries/plot_water_level_profiles.py) | `water_level_profiles` | GeoPackage lines, terrain and selected AEP water-level rasters | Sampled profiles along lines | PNG per profile |

**Selectable** means `--export-mode excel`, `parquet` or `both`. For example, use the POMM
combination to export source rows to Parquet. The POMM peak wrappers produce workbooks.
Keep POMM Flow and RLL Q separate. POMM can use both signed extrema, whereas RLL_Qmx
provides only the reported signed maximum. Its magnitude cannot recover a missing minimum.

### Installed scripts without MCP workflows

Two other scripts in the [result audit](https://github.com/Chain-Frost/ryan-tools/issues/212)
are available from the wheel for direct use. Neither has a workflow ID.

| Script | Selection and result | Output and failure handling |
| --- | --- | --- |
| [plot_po_scenario_timeseries.py](../../../ryan-scripts/TUFLOW-python/po_and_timeseries/plot_po_scenario_timeseries.py) | PO CSVs or a verified plot cache. Select scenarios, locations and measurement types. Each location and measurement has its own time-series figure. | Interactive figures or PNGs. A failed CSV batch prevents cache publication. Cache mode checks the source inventory and settings before reading. |
| [generate_2d_po_label_list.py](../../../ryan-scripts/TUFLOW-python/po_and_timeseries/generate_2d_po_label_list.py) | Select a 2d_po GeoPackage and optionally a layer. Extract labels for a Python list. | Prints the list and creates an adjacent text file. Missing inputs, invalid layers and existing output files cause a nonzero exit. |

### Interpreting a run

- Combination, peak and closure reports skip valid empty selections. Check failures before
  consuming outputs. A failed PO or POMM combination withholds the report. An incomplete TP
  population can still yield a statistic from finite rows. Check the contributing count and
  population status against the expected runs.
- Peak timing and stability checks can retain malformed-input diagnostics in partial reports.
  A valid empty selection produces no report. A worker or export failure returns a nonzero exit.
- Log workflows can publish completed rows and still report failure when other logs fail.
  A batch with only incomplete runs skips publication. The master workflow updates an existing file.
- Profiles publish independently. Earlier PNGs may remain after a later profile fails.

See [#228](https://github.com/Chain-Frost/ryan-tools/issues/228) for fixture coverage,
[#236](https://github.com/Chain-Frost/ryan-tools/issues/236) for additional result families and
[#198](https://github.com/Chain-Frost/ryan-tools/issues/198) for dashboard outcomes.
Native container support must be checked separately for each consumer.

## Supported run identifiers and culvert maximums

**Every distinct simulation combined in a result workflow must have a unique full raw run code.** Model authors must
use filenames that encode the intended scenario, AEP, duration and temporal pattern (TP); the report tools do not
recover ambiguous names or reconcile collisions. For example, the supported filename parser recognises:

| File | Interpretation |
| --- | --- |
| `M11_01p_00120m_TP01_1d_Cmx.csv` | Full raw run code `M11_01p_00120m_TP01`; scenario `M11`; AEP `01p`; duration `00120m` (120 min); `TP01` |
| `M11_01p_00120m_TP02_1d_Cmx.csv` | A **different** simulation because the TP changed |
| `M11_01p_00180m_TP01_1d_Cmx.csv` | A **different** simulation because the duration changed |
| `M12_01p_00120m_TP01_1d_Cmx.csv` | A **different** scenario and simulation |

The companion `M11_01p_00120m_TP01_1d_Q.csv`, `_1d_V.csv`, `_1d_H.csv`, `_1d_Chan.csv`,
`_1d_Nmx.csv`, `_1d_Cmx.csv`, `_POMM.csv` and `.eof` products from that **same simulation** legitimately
share `M11_01p_00120m_TP01` before their respective suffixes. The
`TuflowStringParser.trim_run_code` grouping key is `M11` for these examples: it removes recognised AEP,
duration and TP components so related simulations can be grouped into an ensemble. It is **not** a unique simulation
identifier; the raw run code (`internalName` in processed tables) retains that role.
`ProcessorCollection.check_duplicates()` checks the combination of raw run code **and data type**.

The maintained 1D culvert reports assume the existing simple culvert convention: `Chan ID` identifies a culvert
channel, and the `_1d_Nmx.csv` node IDs `<Chan ID>.1` and `<Chan ID>.2` denote its upstream and downstream
ends respectively. `NmxProcessor` reshapes them to `US_h` and `DS_h`. The reports also use matching `Chan`
and `EOF` attributes. They do **not** implement arbitrary junctions, shared nodes, pits or general node-to-channel
network tracing; that wider scope is deferred in [#221](https://github.com/Chain-Frost/ryan-tools/issues/221).

**Maximum discharge (`Q`), velocity (`V`) and upstream/downstream water levels (`US_h`, `DS_h`) are
independent extrema within the selected simulation.** In particular, `CmxProcessor` preserves distinct Qmax and
Vmax records and their own `Time` values; `NmxProcessor` takes each reported end-node Hmax. The maxima need not
occur at the same timestep. A combined Maximums row or a selected governing/representative simulation identifies
which run supplied the reported values, **not** a simultaneous hydraulic state. No coincident-hydraulics extraction
or peak-time schema change is implied. See the [culvert-engine report interpretation](../../../docs/TUFLOW_CULVERT_ENGINES.md#maximums-workbook)
when using such maxima in a hydraulic check.

## Processor lifecycle

Create processors through `BaseProcessor.from_file()` so the filename parser, suffix registry and configured module
hint select the concrete class:

```python
from pathlib import Path

from ryan_library.processors.tuflow.base_processor import BaseProcessor

processor = BaseProcessor.from_file(Path("M11_01p_00120m_TP01_1d_Q.csv"))
processor.process()

if processor.processed:
    print(processor.df.head())
```

A successful processor must expose its processed rows through `processor.df` and set `processor.processed = True`.
Each maintained WP04 processor invocation resets old processed/raw frames,
success and filter state, and rejected-sample diagnostics. A valid no-match
selection reports SKIP; an existing PO location with wholly rejected
readings reports INVALID/FAIL even when its selected processed table
becomes empty. The source-header location evidence is retained through
collection filtering and copying, without fabricating a hydraulic value.

`input_health`, `rejected_samples` and `rejection_reasons` report
input validity separately from hydraulic significance. The documented
dry-level `-99999` and `**********` markers are excluded from
derived peaks while real zeros, signed flow/velocity and negative
level datums remain valid. `rejected_samples` counts rejected source
readings; POMM `all_missing_extrema` in `rejection_reasons` is a
separate derived unusable-row count and not another source sample.
The QA stability heuristic counts significant changes over the whole
record, not a rolling time interval.

PO location selection avoids expanding unrequested source columns into long rows, but retains whole-source
rejection counts and known location usability. With a location filter, `process_file` validates CSV
widths and reads PO data in batches targeting 262,144 fields. It retains the complete selected series,
including both structure levels when present. Direct `POProcessor.process()` calls retain the full diagnostic
table by default. PO peak/stability QA and location-filtered Q stability QA project requested series at
CSV ingestion. Q projection requires a single clock in the first or second column. In both QA paths,
record width and clock validation still cover the source. See [#229's work record](../../../docs/work/2026-11-08-wp11-fixture-benchmarks.md).

`processor.raw_df` may retain an intermediate input table for diagnostics; call `discard_raw_dataframe()` after it is
no longer needed.

`ProcessorCollection.add_processor()` adds a processor only when it is marked processed **and** its processed
DataFrame is non-empty. A processed-but-empty result is logged and skipped, as is an unprocessed object.

## Build and inspect a collection

```python
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection

collection = ProcessorCollection()
collection.add_processor(processor)

timeseries_collection = collection.get_processors_by_data_type(["Q", "H", "V", "CF"])
duplicates = collection.check_duplicates()
```

These inspection methods have different return types:

- `get_processors_by_data_type(...)` returns a new `ProcessorCollection` containing the matching processor objects.
- `check_duplicates()` returns `dict[tuple[str, str], list[BaseProcessor]]`, keyed by
  `(raw_run_code, data_type)`. Only keys with more than one processor are included.
- `copy()` returns a deep copy of the collection and its processors.

For example:

```python
for (run_code, data_type), processors in collection.check_duplicates().items():
    files = [item.file_name for item in processors]
    print(run_code, data_type, files)
```

## Combine processed outputs

Choose a combination method that matches the configured `processingParts.dataformat`:

| Format selector | Combination helper | Behavior |
| --- | --- | --- |
| `Timeseries` | `combine_1d_timeseries()` | Enriches time-series rows with matching `Chan`/`EOF` data, then groups by `internalName`, `Chan ID` and `Time` using maximum aggregation. |
| `Maximums`, `ccA` | `combine_1d_maximums()` | Merges matching EOF attributes, drops timing/path metadata and groups by `internalName` and `Chan ID`. |
| `PO` | `po_combine()` | Concatenates PO long-form rows and sorts by available run, location, type and time columns. |
| `POMM` | `pomm_combine()` | Concatenates processed POMM tables without additional grouping. |
| Any | `combine_raw()` | Concatenates every non-empty processed DataFrame without specialist grouping. |

Culvert peak reports use `combine_1d_maximums(keep_discharge_source=True)`
to retain the file and path supplying maximum Q for each run and channel.
The default omits these paths. Other fields keep their independent maxima.

`combine_1d_timeseries()` and `combine_1d_maximums()` automatically align truncated channel labels found in EOF
reports with full IDs from matching non-EOF results before combining. Call `align_eof_channel_ids()` explicitly when
the aligned IDs are also required in a raw export prepared before those combination methods.

The combination helpers use the shared DataFrame utilities to keep output schemas predictable:

- `reorder_long_columns()` moves file/path metadata to the right.
- `reorder_columns()` applies the domain-specific priority order used by grouped maximum and time-series outputs.
- `reset_categorical_ordering()` sorts category values and normalises missing values to `pd.NA`.

## Filter locations

`filter_locations(locations)` normalises the supplied identifiers, applies them to every processor and removes
processors whose DataFrames become empty. It returns the normalised `frozenset[str]` that was applied:

```python
applied_locations = collection.filter_locations(["Culvert_01", "Culvert_02"])
```

Repeated application of the same normalised filter is skipped by processors that already record it.
The filter uses `Location` when present, otherwise the first available identifier declared by the processor
(normally `Chan ID` for culvert results). It operates on processed rows, so Nmx upstream/downstream node IDs
have already been converted to their channel IDs. Matching is exact after trimming whitespace for comparison;
the retained identifier values, DataFrame types and numerical results are preserved. An empty selection applies
no additional filtering.

Before selecting rows, the collection aligns shortened EOF labels against its complete, unfiltered set of
channel references. Ambiguous labels remain literal. Once an EOF processor has been selected, later combination
or repeated filtering does not reinterpret its labels against a reduced reference set; removing a conflicting
channel must not make an ambiguous label appear unambiguous.

## Compact repeated path metadata

Large collections repeat file and path columns on every row. `compact_basic_info_columns()` replaces those columns in
each processor DataFrame with an integer `processor_id` and stores the corresponding lookup table on the collection:

```python
lookup = collection.compact_basic_info_columns()
combined = collection.combine_raw()
combined_with_paths = collection.attach_basic_info(df=combined, drop_id=True)
```

Use `build_basic_info_lookup()` when a lookup is needed without mutating processor DataFrames. `attach_basic_info()`
returns its input unchanged when no lookup or ID column is available.

To release retained raw input tables across the collection, call:

```python
discarded_count = collection.discard_raw_dataframes()
```

## Parquet-directory processor collection snapshots

A `ProcessorCollection` contains heterogeneous native TUFLOW processor
DataFrames; a normal one-table `.parquet` does not preserve their object state.
The **directory** dataset API writes independent standard Parquet files plus a
versioned **manifest.json**. The unpublished `.rtparquet` ZIP proposal is
superseded, not a supported file format.

```python
from pathlib import Path
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection

dataset = Path("processed_tuflow.parquetdir")
collection.to_parquet(dataset)  # No-clobber by default.
restored = ProcessorCollection.from_parquet(dataset)
selected = ProcessorCollection.from_parquet(
    dataset, data_types=["PO", "POMM"], locations=["Culvert_01"]
)
```

A fresh directory contains **manifest.json**, `processors/000000.parquet`,
etc., and optional `basic_info_lookup.parquet`. All data tables use normal
PyArrow/ZSTD Parquet. The manifest records member SHA-256/size, schema/index
and categorical/nullable fidelity, registry and processing-code digests,
factory class/run/AEP/TP/duration identity, path, source fingerprint, health,
filters and original location-presence evidence. Only trusted installed
native processor factory classes can be restored; original result CSV data
is never reparsed. Type/location selection avoids reading unrelated frames,
while complete collection loading remains RAM-resident.

**Publication:** a new dataset is staged and published with an atomic
directory no-clobber rename. `overwrite=True` instead writes an immutable
generation under `.versions/<generation>/` and atomically replaces only the
root **manifest.json**. Previous generations stay available to readers and
are not automatically deleted. Interrupted writes preserve the preceding
snapshot. Unsupported atomic filesystem operations fail closed; native
NTFS, UNC and mapped-SMB acceptance is still required. Linux pins
directory handles for generation publication and manifest updates; Windows
holds non-reparse-point directory handles without FILE_SHARE_DELETE, including
ancestors and the versions directory, to prevent a linked path swap.
Overwrite consent is rechecked after staging, and failed generation renames
release locks and clean only this invocation's owned staging files.

Source size/mtime_ns and optional GeoPackage WAL state are captured **before**
processing, never first at export. Freshness is checked before writing and
immediately before publication. An explicit historical/offline
`verify_sources=False` read or write preserves the original signature, and
still verifies loaded Parquet member hashes, native factory, registry and
processing-semantics identity. This bounded fingerprint does not detect a
replacement deliberately preserving size and timestamp; large source files
are not hashed by default.

A source-present, wholly rejected location cannot be represented as a
successful empty processor. The restore exposes `parquet_selection_diagnostics`
with `SELECTED` for retained data, `INVALID` for rejected source samples,
`ABSENT` for source IDs never present, and `FILTERED` for source IDs
excluded from the saved rows by an earlier selection. `FILTERED` describes
snapshot availability, not a hydraulic input-quality failure. For full 300-run timeseries collections, use
incremental partitioned Parquet and per-run reduction rather than a single
combined DataFrame. This API adds no PyTuflow readers, PyTables or HDF5.

## Processed data storage and retired HDF5 snapshot API

**Breaking change (8 November 2026):** `ProcessorCollection.to_hdf()` and
`ProcessorCollection.from_hdf()` no longer read or write HDF5. They raise
`NotImplementedError`. The error-raising migration notices remain **through
31 March 2027** and may be removed from **1 April 2027**. The optional
`ryan-tools[cache]` extra and PyTables dependency are removed.

The last **published PyPI release containing these HDF5 methods** is
[`ryan-tools==26.11.8.3`](https://pypi.org/project/ryan-tools/26.11.8.3/). To use that historical API in a
separate environment:

```powershell
python -m pip install "ryan-tools==26.11.8.3"
```

The older HDF5 implementation has known categorical/nullable DataFrame
round-trip limitations; its availability does not guarantee that every
historical snapshot can be restored.

**Parquet supports two distinct workflows.** For an individual processed table,
use `DataFrame.to_parquet()` and `pandas.read_parquet()`; this preserves the
table, not its processor objects. To export and restore a complete native
`ProcessorCollection`, use `ProcessorCollection.to_parquet(directory)` and
`ProcessorCollection.from_parquet(directory)` with the versioned-manifest
Parquet directory format documented above. Existing HDF5 snapshots are
**not automatically converted**; the retired HDF5 API is separate.

## MCP inspection and advanced queries

The MCP server exposes bounded, read-only processor queries through `inspect_tuflow_result` and
`inspect_tuflow_collection`. They support location/entity selection, collection data-type selection, numeric bounds on
the processed `Time` column and capped samples. `Time` normally represents simulation hours; filename duration remains
separate metadata from `parse_tuflow_filename`.

Agents that need richer grouping, joins, specialised collection combinations or domain-specific query logic should
read the `ryan-tools://guidance/tuflow-processors` MCP resource and use `BaseProcessor.from_file` and
`ProcessorCollection` directly in Python. This keeps the MCP tool surface stable while exposing the authoritative
processor factory, collection methods, registry and source locations. Processing is read-only until an export or write
method is explicitly called.

## Reporting-location point levels

The factory now accepts `*_RLP_H.csv` and `*_RLP_Hmx.csv` for source-provided reporting **points**. These are
not arbitrary network nodes, reporting lines or reporting regions. The two source products remain separate:

| Suffix | Output schema | Interpretation |
| --- | --- | --- |
| `_RLP_H.csv` | `Time`, `Location`, `Type`, `Value`, `AbsValue` | One level sample per point and simulation-hour timestamp. A requested location is selected before CSV columns are materialised. |
| `_RLP_Hmx.csv` | `Location`, `Type`, `Hmax`, `Time Hmax`, `dHmax`, `Time dHmax`, `Q` | TUFLOW-supplied summary with its own value/time associations; not recomputed independent maxima. |

The source units remain those of the original model (in the pinned metric EG02 examples, levels are metres,
simulation time is hours). The CSV readers keep printed numerical precision in float64 and treat documented
`-99999`, `**********` and empty samples as missing, never as hydraulic extrema. Do not infer a coincident
structure flow from `Q` or `dHmax`. The original source value `dHmax` may itself reflect a dry sentinel;
retaining the field is not an engineering validity endorsement.

Use the existing protected exporter to produce separate time-series and supplied-summary sheets:

```python
from pathlib import Path

from ryan_library.orchestrators.tuflow.reporting_points import main_processing

success = main_processing(
    paths_to_process=[Path("TUFLOW/results/EG02/plot/csv")],
    include_data_types=["RLP_H", "RLP_Hmx"],
    locations_to_include=["RL_01"],
    export_mode="both",
    use_live_dashboard=False,
)
```

This is a Python API rather than a newly supported copied CLI wrapper. Outputs are published under the current
working directory, and existing report files are not replaced. The generic MCP result-inspection tools can
inspect both registered types without a new endpoint. `RLP_H` is PO-shaped, but not automatically added to
a combined PO batch, so no alternate input is silently counted as an additional ensemble event.

The selected scope is tracked in [WP12's living record](../../../docs/work/2026-11-08-wp12-hu-hd-coverage.md);
other reporting lines/regions, structure SQ/SHmx, 2D split equivalents and general networks are not included.

## Reporting-location lines and regions

The registered source products keep TUFLOW's geometry and measurement categories distinct:

- `*_RLL_Q.csv`: signed reporting-**line** flow histories (not a reconstructed channel network). The
  existing `*_RLL_Qmx.csv` processor supplies source Qmax/time and its separate dQ/time fields.
- `*_RLR_Vol.csv`: reporting-**region** volume histories. `*_RLR_Volmx.csv` supplies source
  maximum volume and change data with separate times and associated `H`.

`Time` in history outputs is simulation hours. Source flow and volume units are retained
(m³/s and m³ in the metric EG02 fixtures), with float64 conversion of the printed CSV values.
`-99999` and `**********` are missing in the new readers, while valid negative values and
zero are preserved. The pre-existing line Qmx source `H` still carries its original missing
sentinel until the common validity work in #219 is accepted.

```python
from pathlib import Path

from ryan_library.orchestrators.tuflow.reporting_lines import (
    main_processing as report_lines,
)
from ryan_library.orchestrators.tuflow.reporting_regions import (
    main_processing as report_regions,
)

csv_path = Path("TUFLOW/results/EG02/plot/csv")
report_lines(
    paths_to_process=[csv_path],
    locations_to_include=["RL_03"],
    export_mode="both",
    use_live_dashboard=False,
)
report_regions(
    paths_to_process=[csv_path],
    locations_to_include=["RL_06"],
    export_mode="both",
    use_live_dashboard=False,
)
```

Each maintained Python workflow uses the existing discovery/processor/collection pipeline and
protected exporter, with separate history and source-summary sheets and matching Parquet
products. When a paired history or source-summary product is missing for a processed
run, the exporter emits a per-run **WARNING** naming its expected CSV suffix and
still publishes the available data; missing, invalid or location-filtered
companions must not be silently reported as a complete pair.
They do **not** insert the line/region output into POMM extrema or the PO
median/mean ensemble, and there is no implied coincident maximum-flow state.
The generic read-only MCP inspection interfaces work through the shared registry.
See [WP12's record](../../../docs/work/2026-11-08-wp12-hu-hd-coverage.md) for native acceptance and unsupported formats.

## ccA SQLite source safety and copy costs

ccA GeoPackage reads copy the database and any applicable WAL to invocation-owned
local scratch before opening SQLite. The source is never opened with SQLite;
SQLite may create its index/sidecars only in scratch. A rollback journal,
incomplete WAL/SHM pair, unavailable source or unstable copy is refused.

Detected source changes allow up to **three fresh copy attempts** with 50 ms and
100 ms delays. Every attempt repeats the unchanged source identity, size, mtime
and journal checks. Rejected copies are deleted before the next attempt. This
bounds copying to three attempts, not wall-clock time on an unresponsive share.
A continuously changing source still fails explicitly; close/checkpoint its
writer and retry after it stabilises. No immutable or writable-source fallback
is used. A successful copy can predate later committed writes.

Scratch needs at least database plus WAL bytes, with additional space for SQLite
runtime sidecars. Retries can transfer up to three times that volume. The earlier
synthetic native probe copied 67,637,904 bytes in 0.026-0.057 seconds; this is not a
multi-GB production benchmark. Stat signatures are not distributed locks or content
checksums: same-metadata rewrites, unsupported network locking and SQLite
journal_mode=OFF are outside this acceptance. Cross-host concurrent SQLite WAL
use on a network filesystem is not qualified. See the
[WP05 record](../../../docs/work/2026-11-08-wp05-processor-storage.md) for evidence.

## Add a processor-backed data type

### 1. Choose the appropriate base class

- Extend `TimeSeriesProcessor` for a time series that uses the shared read, clean and melt pipeline. Implement
  `process_timeseries_raw_dataframe()`, update `self.df` in place and return the appropriate `ProcessorStatus`. For a
  simple time series with one numeric value column, reuse `_normalise_value_dataframe()` where applicable.
- Extend `MaxDataProcessor` for maximums or ccA-style tables. Use the shared maximums reader, reshape the data and add
  common run metadata before applying configured output transformations.
- Extend `BaseProcessor` directly for a specialised layout that does not fit either shared pipeline.

Keep processor modules focused on one supported format. Reusable parsing and transformation logic belongs in
`ryan_library.functions` when it is not specific to processor state.

### 2. Register the type

Add an entry to `ryan_library/classes/tuflow_results_validation_and_datatypes.json` with:

- `processor`: concrete processor class name;
- `suffixes`: every filename suffix that identifies the type;
- `output_columns`: final column-to-dtype mapping;
- optional `expected_column_units`: canonical schema units for homogeneous numeric columns;
- optional `expected_measurement_units` and `measurement_unit_columns`: units keyed by exact `Type` for mixed
  measurement columns (for example PO `Value` and POMM `Max`);
- `processingParts.dataformat`: selector used by collection combination helpers;
- `processingParts.module`: optional relative subpackage or absolute module hint used to find the processor class;
- `processingParts.columns_to_use` or `expected_in_header`: input selection and validation where required.

These units are schema expectations for SI/model-hour workflows, not evidence that an individual file declares
or uses those units. For example, `processor.expected_unit("Q")` returns `"m³/s"` for 1D Q, while
`processor.expected_unit("Value", measurement="V")` returns `"m/s"` for PO. Unknown labels return
`None`; no inference or rescaling is performed. The original `Type` remains unchanged.
The registry is available to reconstructed processors from Parquet, so no additional per-row categorical column,
DataFrame attrs or cache table schema is required. Changing the registry digest intentionally invalidates old
processor snapshots under the existing cache identity rules. Combined frames are not automatically unit-qualified;
source declarations and mixed-source validation remain under #542. Explicit model-hour headers from 1D and
reporting-location time series, and supported PO headers, are captured separately in
`processor.source_column_units` and preserved once per source in the Parquet manifest. A bare `Time` does not
establish a declared unit. Known non-hour or unsupported explicit time declarations are rejected; numerical values
are not rescaled. Other source measurement declarations remain unqualified.

Do not duplicate the suffix list in a wrapper. Load it through `SuffixesConfig` so filename parsing, discovery and the
processor factory use one source of truth.

### 3. Implement and validate the lifecycle

Before marking processing successful:

- validate required headers and columns;
- reshape into the configured output schema;
- remove or report malformed rows deliberately;
- add common filename/run metadata unless the format intentionally omits it;
- apply configured output transformations;
- run the processor's data validation;
- set `self.processed = True` only when the processed result is valid.

Failure paths should log enough file and column context to diagnose the input, clear `self.df` to an empty DataFrame
and leave `self.processed = False`. This prevents invalid or partial results from being added to a collection.

### 4. Validate a processor change

Follow the repository [development guide](../../../docs/DEVELOPMENT_GUIDE.md#validation-by-change-type). For a
processor change this normally includes Ruff formatting, strict Pyright on modified files, focused tests or a
representative smoke check, and a package build. Use synthetic fixtures when project result files cannot be shared.

If the new processor type has recurring agent-facing value, verify that the generic MCP inspection tools handle it and
update their guidance or focused coverage as needed. Do not add a separate MCP endpoint for each basic processor.

## Structure crossing history and upstream-level-state outputs (#236)

The factory recognises `_SQ.csv` as source-computed **total structure crossing
flow**, distinct from the 2D-only `_2d_QS.csv` and PO structure flow.
It selects structure columns before wide-to-long expansion.

The separate `_SHmx.csv` is the **state at maximum upstream water level**,
not a discharge-maximum table. `Q Below`, `Q Above`, `Q Total`,
`A Below`, `A Above`, `A Total`, `V Below`, `V Above`,
`V Combined`, `h U/S`, `h D/S`, `dh` and `Time` are source
values. They are never recomputed as coincident 1D independent extrema.
The new readers preserve printed float64 precision, signed/zero numbers
and null values for `-99999`, `**********` and empty cells.

```python
from pathlib import Path
from ryan_library.orchestrators.tuflow.structure_results import main_processing

main_processing(
    paths_to_process=[Path("TUFLOW/results/EG02/plot/csv")],
    include_data_types=["SQ", "SHmx"],
    locations_to_include=["FC01.1_R"],
    export_mode="both",
    use_live_dashboard=False,
)
```

A protected workbook/Parquet export keeps histories and supplied upstream
level states in separate sheets. The two product types remain distinct in
`ProcessorCollection` and read-only MCP inspection. The full #236 format
backlog and native-scale acceptance remain open.

## Split 2D CSV, loss coefficients and node mass-balance histories (#236)

The registered `_2d_H.csv`, `_2d_Q.csv` and `_2d_V.csv` readers
retain location, simulation hours and source H/Q/V measurements in the
existing PO-shaped `Time/Location/Type/Value/AbsValue` schema, using the
same metric labels as the combined `_PO.csv`. They have a separate
`SplitPO` dataformat and a dedicated `split_2d_results.main_processing`
workflow: **do not ingest the complete PO and its split equivalents as
two independent ensemble observations**. Structure HU/HD/QS remain under
the separate #237 investigation.

`_1d_L.csv` is available via `LProcessor` and
`culvert_losses.main_processing`. Values are **dimensionless coefficients**,
not head loss in metres. Preserve `Entry LC`, `Additional LC`, `Exit LC`
for channels and `LC` for nodes/pits as distinct `Type` fields. Select
channel/pit columns before reading the full time-series values. This does not
infer channel connectivity.

`_1d_TSMB.csv` is available via `TSMBProcessor` and
`node_mass_balance_history.main_processing`. It preserves source node
IDs and timestamps; it is **not** a replacement for node summary
`_1d_MB.csv` or model/domain `_MB.csv` products.

All readers retain source float64 precision, signed and zero values and
reserved no-data as missing; the protected exporters use separate
workbooks/Parquet files and do not modify input results.

## Model/domain and cumulative node mass balance (#236)

The `_MB.csv`, `_MB1D.csv` and `_MB_HPC.csv` formats use **separate**
model/domain histories and keep their original named metrics in `Type`,
original simulation hours in `Time` and their source scope in `Location`.
For example, `Q ME (%)` and `Cum ME (%)` are source percentage fields,
not hydraulic flows; `nRS_NaNs`, `iStep` and `dtTarget` are retained as
HPC diagnostic fields where present. No automatic engineering acceptance
threshold is invented. Call `model_mass_balance.main_processing` on the
model result directory. Discovery distinguishes the canonical registry suffix
`_1d_MB.csv` from `_MB.csv` before input availability checks; an
unrequested node summary cannot invalidate a model-only export.

The node `_1d_MB.csv` prelude is **not** an ordinary wide time-series
header. `MBNodeProcessor` explicitly reads its source-provided
`Cum %ME`, `Cum VE`, `Cum VQ` summary rows and node identifiers
without treating the subsequent source `Time` rows as part of that
summary. Call `node_mass_balance_summary.main_processing`. The existing
`_1d_TSMB.csv` adapter is a distinct node history in
`node_mass_balance_history.main_processing`.

## Optional native time-series containers: held for parity validation

Native TUFLOW time-series NetCDF and dedicated GPKG have **not** been
registered as generic `BaseProcessor` readers. The pinned PyTuflow public
TPC interface has CSV/NetCDF/GPKG dispatch and genuine [NetCDF fixtures](https://github.com/Chain-Frost/PyTuflow/tree/0121101650fd8e931af8d09cadb23bd43f6fefbd/tests/nc_ts)
and [GPKG fixtures](https://github.com/Chain-Frost/PyTuflow/tree/0121101650fd8e931af8d09cadb23bd43f6fefbd/tests/tpc_gpkg), whereas the selected ryan-tools example
corpus has CSV-only TPC inventories. A [current pinned-reader qualification](../../../docs/work/2026-11-08-wp12-hu-hd-coverage.md#2026-12-20-current-huhd-reader-and-native-container-qualification) verified authentic native reads but identified eager materialisation, mismatched native fixture values and a NetCDF absolute-reference epoch defect. Native adoption must preserve TPC
association, location and measurement selection before materialisation,
float precision, no-data, model units/reference time, and exact
CSV-native numerical/report parity. Dedicated GPKG is not the legacy
`*_Results.gpkg` TS layer (which can be time-thinned); structure-group
support must not be inferred. Benchmark selected reads and RSS/disk I/O
under #229 before claiming a performance benefit. No dependency repin,
new TPC parser or unsupported native format claim is made here.

## File-count bounded PO export and sampled closure summaries (#229)

For many PO CSV runs, the serial bounded path retains one processed file at
a time instead of combining every retained time series in a large DataFrame.
The existing selected-location parsing and source-health checks still apply;
each CSV is fully validated, so this does not cap individual-file memory or
promise a reduction in bytes scanned.

```python
from pathlib import Path

from ryan_library.orchestrators.tuflow.bounded_po import (
    build_sampled_po_closure_tables,
    export_po_parquet,
)

roots = [Path("TUFLOW/results")]
locations = ["A", "B"]

partitions = export_po_parquet(roots, "selected_po.parquetdir", locations=locations)
observations, summary = build_sampled_po_closure_tables(
    roots, [0.0, 1.0, 2.0], measurement_type="Q", locations=locations
)
```

The partition export uses the existing version-2 processor bundle manifest,
source/member checksums and atomic no-overwrite directory publication. Each
input file gets one Zstandard-compressed Parquet member; no combined full
series is constructed. A failed input, interrupted generation or changed
source prevents publication. A valid selection without retained PO rows
raises rather than publishing an empty directory. Read individual members
for bounded data inspection (see the manifest for identity and schema).
`ProcessorCollection.from_parquet` restores the full selected collection and
is not a bounded reader for a large dataset.

The separate sampled closure API reduces each file using the existing strict
sample-count-above-threshold and timestep rules. It batches complete
locations after parsing, so temporary reduction frames can be smaller
while a location with many samples stays together. It then applies the exact
TP/duration summary to the complete reduced population. Its thresholds
must be finite; negative and zero values are valid. It refuses duplicate
event groups across source files and does not implement chronological
intervals, annualisation or a median of partition medians. The ordinary
parallel reports and their output names/options are unchanged. Both bounded
APIs are directly callable from Python; request a smaller location selection
if a single source CSV is too large. The compact observations, summary and
manifest still grow with the number of retained events.

### Load once for multiple reports

Use the public Python entry point to retain one native `ProcessorCollection`.
Choose a trusted local cache outside the input tree for repeated analysis.

```python
from pathlib import Path
from ryan_library.tuflow import load_results

results = load_results(
    [Path("results")],
    ["Cmx", "Nmx", "Chan", "EOF"],
    cache_mode="auto",
    cache_directory=Path("analysis-cache"),
)
results.align_eof_channel_ids()
maximums = results.combine_1d_maximums()
raw = results.combine_raw()
```

The serial loader discovers inputs each time and uses the same input failure rules
as the report workflows. It raises with the source path and available rejection
details when an input or a selected location has only rejected data. A valid empty
discovery or a filter that matches no locations returns an empty collection.
Location selection happens after loading, so changing the selection reuses complete
source tables. Use `BaseProcessor.from_file()` and `process()` to inspect raw parser
diagnostics. Partially usable inputs retain their diagnostic rows and counts.

| Mode | Behaviour |
| --- | --- |
| `off` (default) | Parse originals and leave the cache untouched. |
| `auto` | Verify and reuse existing entries. Parse and save missing entries. |
| `refresh` | Reprocess current files and publish new versions. |
| `readonly` | Require verified snapshots for every current source. Never write. |

The `tuflow-v1` folder stores one native bundle per input identity. Keys include
the working directory, parser and registry versions, source path, size and nanosecond
modification time, plus GeoPackage WAL metadata. Changes that preserve source
metadata require `refresh`. Source files must remain available. Old snapshots are
retained. Cache reads check member integrity and processing compatibility, and raise
on corrupt snapshots. The loader shares one processing identity across all sources
and checks for code or registry changes at the end of the load. Use the normal
parallel workflows for large first-time imports. Measure end-to-end time on
representative storage before enabling reuse in a production workflow.

### Reuse PO waveform measurements

Use a wave measurement when you need the source clock, signed sample values,
and per-station waveform diagnostics for one named measurement. Load once to
compare thresholds, references or rate flags against the same observations.

```python
from pathlib import Path
from ryan_library.functions.tuflow.flood_wave import (
    load_po_wave_measurement,
    review_loaded_po_wave,
)

observations = load_po_wave_measurement(
    Path("results/Run_01p_00060m_TP01_PO.csv"),
    "Flow",
    locations=["Gauge A", "Gauge B"],
    start_h=2,
    end_h=8,
)
for threshold in (10, 20):
    report = review_loaded_po_wave(
        observations,
        threshold=threshold,
        max_gap_h=0.1,
        rate_limit=15,
        reference="Gauge A",
    )
```

Measurement spelling is case-insensitive after trimming. Requested station names
match exactly after trimming, retain header order and must all exist. PO waveform
loads validate all original row widths, the whole clock and the headers of the
requested measurement, including ambiguous station names outside the selection.
The inclusive hour window keeps observed samples and requires at least one sample.
Review intervals that intersect the selected endpoints can be censored. The window
has no added boundary samples. The CSV path projects the requested columns during
parsing and slices the values before numeric conversion. It still reads the whole
CSV. A cache hit validates and loads the complete measurement before slicing.

### Compare cache policies and preview cleanup

Both APIs start with caching disabled. For compatibility, passing `cache_dir`
to a waveform call opts into `auto` unless `cache_mode` is supplied. Wave cache
files and `tuflow-v1` native snapshots can share one trusted cache root.

| Policy | PO waveform measurements | Native result collections |
| --- | --- | --- |
| Identity | SHA-256 of the complete CSV, normalized measurement and cache version | Path, size, nanosecond mtime, GeoPackage WAL metadata, working directory, registry and processing semantics |
| `off` | Read projected CSV data | Parse complete native processors |
| `auto` | Use verified entries, populate misses, and parse CSV when an existing entry is unusable | Use verified snapshots, populate misses, and raise on invalid snapshots |
| `refresh` | Parse the CSV and retain an existing verified file for the same immutable identity | Reprocess originals and publish a new generation |
| `readonly` | Require a verified hit for the current CSV content | Require verified snapshots for all current source identities |

Wave entries retain the full source time axis and station series for one
measurement. The native cache holds complete processor tables and input-health
evidence. Their stored data remains separate. A same-size rewrite with preserved
mtime changes the wave key. Use native `refresh` after that kind of rewrite.
Wave analysis always runs against the current settings, including on hits.

Call `inspect_tuflow_cache` to preview paths, sizes and source identities. When
ready to clean up, close active readers and writers and pass only the selected
preview entries to `remove_tuflow_cache_entries`. Use the original working
directory to locate native entries, whose keys include that directory.
The preview checks ownership metadata and layout. A normal cache read verifies
payload integrity. Cleanup excludes linked paths, unrecognized files or layouts,
and entries changed since preview. If damaged metadata makes ownership unknown,
the entry is excluded.

```python
from pathlib import Path
from ryan_library.tuflow_cache import inspect_tuflow_cache, remove_tuflow_cache_entries

cache = Path("analysis-cache")
preview = inspect_tuflow_cache(cache)
for entry in preview:
    print(entry.kind, entry.size_bytes, entry.path)

# After reviewing the paths, pass only the entries you intend to remove.
```

[Cache regression tests](../../../tests/processors/tuflow/test_cache_reuse.py)
cover the shared root, content and metadata invalidation, read-only failures,
projection and cleanup. The [synthetic reuse benchmark](../../../repo-scripts/benchmarks/benchmark_tuflow_cache_reuse.py)
compares result parity, wall time, sampled RSS and cache growth. Run it from
the repository root with `python -m repo-scripts.benchmarks.benchmark_tuflow_cache_reuse`.
