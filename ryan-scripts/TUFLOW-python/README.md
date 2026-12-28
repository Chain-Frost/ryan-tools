# TUFLOW Python wrappers

This folder contains maintained, library-backed wrappers, maintained
standalone utilities, and older historical scripts. All maintained entry
points follow the [shared script principles](../README.md#shared-principles-for-maintained-scripts-and-wrappers).
Library-backed wrappers additionally follow
[`WRAPPER_STANDARD.md`](../WRAPPER_STANDARD.md). A useful self-contained
script need not be migrated into a wrapper or an orchestrator merely to remain
maintained; historical/versioned snapshots retain their intentional behaviour.
The TUFLOW runner and its command TXT exports target Windows.

The `gis_processing/apply_qgis_styles_to_results.py` wrapper leaves `1d_ccA`
layers, including those inside `Results1D.gpkg`, to the built-in styling in
the TUFLOW QGIS plugin. It does not style these layers by default.

## Choosing a storm or raster statistic

The POMM and culvert peak scripts, sampled PO and RORB closures, interval
annualisation, RORB peaks and both temporal-pattern raster scripts accept the
same three independent settings. The script name chooses a preset. Use all three
settings to make a comparison independent of that preset.

| Editable setting | CLI | Choices |
| --- | --- | --- |
| `STATISTIC` | `--statistic` | `mean`, `median`, `median_lower`, `median_upper` |
| `REPRESENTATIVE` | `--representative` | `none`, `nearest_lower`, `nearest_upper`, `at_or_below`, `at_or_above`, `lower_middle`, `upper_middle` |
| `CRITICAL_RANKING` | `--critical-ranking` | `statistic`, `representative` |

Edit the top of the copied script with enums or the equivalent quoted strings.
A CLI argument overrides the corresponding setting. Python `None` inherits
the preset. The string `"none"` explicitly disables event selection. In that
case use statistic ranking. Explicit representative ranking requires a run.

```python
STATISTIC = params.STAT.MEDIAN  # "median"
REPRESENTATIVE = params.REP.NEAREST_LOWER  # "nearest_lower"
CRITICAL_RANKING = params.RANK.STATISTIC  # "statistic"
```

```powershell
python create_pomm_mean_peak_report.py --statistic median --representative nearest_lower --critical-ranking statistic --no-pause
python create_median_culvert_peak_report.py --statistic mean --representative at_or_above --critical-ranking representative --no-pause
```

### Worked example — from ten peaks to one critical duration

Use one location, one frequency and comparable model runs. Each temporal pattern
(TP) supplies one peak discharge. The columns below are sorted by discharge,
so TP03 is the lowest response even though its pattern number is three.

| Ascending rank | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| TP | 03 | 07 | 01 | 09 | 04 | 08 | 02 | 10 | 05 | 06 |
| 60-minute peak (m³/s) | 0 | 1 | 2 | 3 | **4** | **8** | 9 | 10 | 11 | 32 |

**1. What is the calculated response for this duration?** Choose `statistic`.
The zero contributes to the mean. The high peak of 32 pulls the mean above
the conventional median.

| Statistic | Calculation | Peak (m³/s) |
| --- | --- | ---: |
| `mean` | Sum of 80 divided by 10 | 8 |
| `median` | Average of the fifth and sixth peaks, (4 + 8) / 2 | 6 |
| `median_lower` | Fifth peak | 4 |
| `median_upper` | Sixth peak | 8 |

**2. Which actual run should supply the associated results?** Choose
`representative`. No run produced the median of 6 m³/s. The choices below
use that target. Selecting a run leaves the calculated median at 6.

| Representative | How the run is chosen | Observed peak (m³/s) | TP |
| --- | --- | ---: | --- |
| `none` | Report only the calculated response | — | — |
| `nearest_lower` | Closest, breaking equal distances down | 4 | TP04 |
| `nearest_upper` | Closest, breaking equal distances up | 8 | TP08 |
| `at_or_below` | Highest peak no greater than the target | 4 | TP04 |
| `at_or_above` | Lowest peak no less than the target | 8 | TP08 |
| `lower_middle` | Fifth in ascending order, regardless of target | 4 | TP04 |
| `upper_middle` | Sixth in ascending order, regardless of target | 8 | TP08 |

For a **different mean of 6.5 m³/s**, with the same neighbouring peaks of
4 and 8, both nearest rules choose 8. It is 1.5 away, while 4 is 2.5 away.
`at_or_below` still chooses 4 and `at_or_above` chooses 8. Use a directional
rule if the selected response must stay on one side of the target.

For example, selecting TP08 by discharge identifies the hydrograph to inspect.
When reporting adopted culvert velocity and upstream and downstream levels,
take them from TP08 too. Independently calculated field statistics can come
from different runs. A response above the target discharge does not guarantee
a higher velocity or water level.

**3. Which storm duration governs?** Choose `critical_ranking`. Repeat
the calculation for each duration using `median` and `nearest_lower`.
The other three duration summaries below are illustrative.

| Duration (min) | Calculated median (m³/s) | Adopted peak (m³/s) |
| ---: | ---: | ---: |
| 30 | 4.5 | 4.2 |
| 60 | **6.0** | 4.0 |
| 90 | 5.8 | **5.7** |
| 120 | 5.0 | 4.8 |

- `statistic` selects **60 minutes** because 6.0 is the highest median.
  Its adopted run produced 4.0 m³/s.
- `representative` selects **90 minutes** because 5.7 is the highest
  adopted peak. Its calculated median is 5.8 m³/s.

Use statistic ranking when the calculated response should determine the
critical duration independently of the spacing between observed peaks. Use
representative ranking when the actual selected event should govern. It
requires a representative. Record both values and the rule used.

### Example combinations

| Purpose | Statistic | Representative | Critical ranking |
| --- | --- | --- | --- |
| Conventional median and upper tie break | `median` | `nearest_upper` | `statistic` |
| Traditional sixth of ten | `median_upper` | `upper_middle` | `statistic` |
| Mean with a run at or above it | `mean` | `at_or_above` | `statistic` |
| Mean only, without a run | `mean` | `none` | `statistic` |

### Check the temporal patterns in a peak report

Set `EXPECTED_TPS` in a copied POMM or culvert mean or median script, or pass the full
study list after `--expected-tps`. For example, a three-pattern study could use

```sh
python create_pomm_mean_peak_report.py --expected-tps TP01 TP02 TP03 --no-pause
```

In Python, pass `expected_tps=["TP01", "TP02", "TP03"]` to the peak selection or
comparison function. This list supplies the expected count for POMM mean coverage.
Without it, a matching file count alone leaves membership `UNCHECKED`. Each duration
reports observed rows (`count_total`), finite contributors (`count_TP` for POMM or
`count` for culverts) and distinct IDs (`count_distinct_TP`). A repeated TP09 in place
of TP10 gives ten rows and nine IDs. The report flags the duplicate even without a
schedule and identifies the missing TP10 with a ten-pattern schedule.
Membership and selected peaks use the text TP label first and the numeric
TP identifier when the label is missing. A supplied schedule is listed in
the POMM mean coverage dictionary alongside its expected count.

Review `tp_membership_warning` on each duration before adopting a result. On critical
sheets `tp_membership_status` describes the selected duration, while `tp_coverage_status`
and `tp_coverage_warning` cover all durations in the same group. Warnings
retain observations for investigation. Use separate run variants for intentional
replicates. `MATCHED` confirms IDs only. Check `tp_population_status` for unusable
hydraulic values and use the POMM `PopulationPlan` to check full runs and sources.
All three Excel paths store identifiers as literal text and verify staged summary
sheets before publication.

### Compare named selections in one peak report

Use [the culvert peak wrapper](culvert_results/create_mean_culvert_peak_report.py) or [the POMM peak wrapper](po_and_timeseries/create_pomm_mean_peak_report.py)
to compare multiple choices from the same discovered files. For example:

```sh
python create_pomm_mean_peak_report.py --selection mean_above mean at_or_above representative --selection midpoint median none statistic --selection lower median_lower lower_middle statistic --selection upper median_upper upper_middle statistic --no-pause
```

Repeat `--selection NAME STATISTIC REPRESENTATIVE RANKING` to add a row to the
comparison. For a copied wrapper, put the same four fields in each tuple of
`PEAK_SELECTIONS`, such as `("midpoint", "median", "none", "statistic")`.
Use unique names. CLI selections replace the editable list. A single-selection
CLI option selects the original report mode and cannot be combined with
`--selection` on the same command. An empty editable list uses the original preset.

The wrapper loads data once and creates one timestamped comparison workbook.
Read `selections` for the definitions, `aep-duration` for the calculation of each
bin and `critical-duration` for the winner within each selection. Use
`selection_name` to link rows. The adopted peak and event identify an actual run
when one is requested. The ranking column records the value that governs the
duration. Population counts record which observations contributed. The raw peak
table can be included once with the wrapper's existing raw-output setting.

POMM mean, single-policy and named comparison workbooks record the expected
storm count and standard duration schedule in `data-dictionary`. Check those
settings before comparing coverage. The PO peak and stability, POMM, culvert
peak and closure workbooks preserve imported labels such as `001`, `=1+1` and
`#N/A` as literal text. Parquet and large-table fallback remain available
where the workflow offers them.

For a loaded DataFrame, call `compare_culvert_peaks` from
`ryan_library.functions.tuflow.culvert_peaks` or
`compare_pomm_peaks` from `ryan_library.functions.tuflow.pomm_utils`.
Both take the loaded DataFrame and a mapping of names to `ensemble_settings.Policy`
objects. Each result exposes `policy`, `durations` and `critical` without writing
any files. Use the same combined maximums or POMM schema as the respective
single-policy API.

### Export four statistics in one Python run

For a comparison independent of the culvert and POMM report schemas, reuse the
same validated input groups in Python. This example writes one CSV
with four statistics × four durations. Each row includes the actual TP if
selected, both scores and a flag for each way of choosing the duration.
The flags retain ties. No hydraulic model is run.

These synthetic rows reproduce the four-duration table above. The keys are
minutes. Each list is in **TP01 through TP10 order**, so the index returned
by the calculation maps back to the original TP. For real results keep the
source IDs alongside the values and check group identity and completeness
before calculating. Use a new output filename for each comparison.

```python
import csv
from pathlib import Path

from ryan_library.functions import ensemble_settings as params

peaks = {
    30: [2, 8, 0, 4.2, 11, 32, 1, 4.8, 3, 10],
    60: [2, 9, 0, 4, 11, 32, 1, 8, 3, 10],
    90: [2, 8, 0, 5.7, 11, 32, 1, 5.9, 3, 10],
    120: [2, 8, 0, 4.8, 11, 32, 1, 5.2, 3, 10],
}
with Path("peak-comparison.csv").open("x", newline="", encoding="utf-8") as output:
    writer = csv.writer(output)
    writer.writerow(
        [
            "statistic",
            "duration_min",
            "calculated_m3s",
            "representative",
            "tp",
            "adopted_m3s",
            "critical_by_statistic",
            "critical_by_representative",
        ]
    )
    for stat in params.STAT:
        policy = params.Policy(stat, params.REP.NEAREST_LOWER, params.RANK.STATISTIC)
        bins = {minutes: policy.summarise(values) for minutes, values in peaks.items()}
        max_stat = max(row.value for row in bins.values())
        max_event = max(row.ranking_value("representative") for row in bins.values())
        for minutes, row in bins.items():
            writer.writerow(
                [
                    stat.value,
                    minutes,
                    row.value,
                    policy.representative.value,
                    f"TP{row.index + 1:02d}",
                    row.selected_value,
                    row.value == max_stat,
                    row.selected_value == max_event,
                ]
            )
```

The example always selects a run. For a statistics-only comparison use
`params.REP.NONE`, omit the TP and adopted columns, and calculate only the
statistic flag. For large rasters use the existing windowed raster workflow
with separate output folders per configuration.

### Reading the outputs

Custom peak workbooks use selection sheets with separate statistic, adopted
event and ranking values. The culvert's adopted velocity and levels come from
the same run as the adopted discharge. Sampled closure summaries distinguish
`Central_Value` from the observed `Closest_Value`. Interval annualisation uses
the calculated closure at the winning duration, even if a representative
determined the winner. The complete cohort and interval policy remain required.

For custom rasters each duration has a statistic grid and, when requested,
a representative value grid. The final maximum is the winning ranking value.
A source ID describes the representative, which can differ from the statistic.
The three choices appear in the output folder name. Choosing `none` suppresses
representative rasters and their sources.

### Existing presets and aliases

**Median reports.** POMM, culvert, sampled PO closure and raster median scripts
default to `upper_middle`, the sixth of ten ascending responses. `lower_middle`
takes the fifth. With nine responses both take the fifth. This preserves a real
source event or cell. Averaging the middle pair could produce a value with no
matching run. In the PO script leave `MEDIAN_RANK = None` to use the sampled
default or to run interval mode.

**Mean peak reports.** Choose the actual run and the critical duration separately.
Both POMM and culvert reports include zeroes in the arithmetic mean.

| Setting | Choices and effect |
| --- | --- |
| `MEAN_REPRESENTATIVE` or `--mean-representative` | `params.MEAN.NEAREST_LOWER` (default) and `nearest_upper` select the nearest response, breaking equal distances down or up. `at_or_below` and `at_or_above` restrict the search to one side. |
| `CRITICAL_RANKING` or `--critical-ranking` | `params.RANK.STATISTIC` ranks the calculated mean (culvert default). `params.RANK.REPRESENTATIVE` ranks the selected run (POMM default). |

For example, peaks of 0 and 8 at 60 minutes have mean 4 and a default
representative of 0. Peaks of 3 and 3 at 120 minutes have mean and representative
3. Ranking by mean selects 60 minutes. Ranking by representative selects
120 minutes. Choosing `nearest_upper` adopts 8 for the first duration.
With peaks of 0, 1 and 8, the mean is 3. Both nearest rules choose 1, while
`at_or_above` chooses 8.

**Interval closure annualisation.** Configure the interval policy and annualisation
options first. `TP_STATISTIC` or `--tp-statistic` overrides the configured statistic.
`mean` and `median` calculate values without adopting a TP (median averages an
even middle pair). `median_lower` and `median_upper` adopt a ranked TP.
`upper_median` remains an alias. Complete cohorts are still required.

**Raster mean.** `MEAN_VALUE_METHOD` or `--mean-value-method` controls both the
output value and the source ID. For cell values 0, 4, 8 and 10, `asc_to_asc`
(default) writes the mean 5.5 and identifies source 8, the lowest value at or
above the mean. `arithmetic` writes 5.5 and identifies the nearest source 4.
`closest_source` writes 4 and identifies that source. Nearest ties favour the
higher value. Lower-middle median products use separate `TPMedianLower` names.

## Raster source provenance

The configurable maximum wrapper accepts `--source` / `--no-source`; its
editable `WRITE_SOURCE_RASTERS` default is false. The maintained median wrapper
also accepts `--style-source` to create adjacent QGIS duration styles from the
original-input legends. Styling is opt-in, refuses existing QML files and only
uses outputs planned by that run. See the
[native raster operation guide](../../docs/ASC_TO_ASC_NATIVE_OPERATIONS.md)
for source selection, NoData and partial-failure behaviour.

## Input checker reports

The simulation runner reports matching input findings once across runs, with
affected run numbers shown as ranges where possible. Each warning gives the TCF,
command-list source, owning control file and line, parsed model command, input
reference and lookup details. For a finding affecting one run, it also shows
that run's event/scenario flags and command-list line. The statistics and
`check_tuflow_inputs.py --report` CSV retain the individual findings.
Paths within each run's working directory are shown relative to that directory.
Launch commands, export destinations, CSV-history locations and configured-file
warnings also use paths relative to the runner working directory where possible.
External paths remain absolute. CSV history similarly displays TCF paths
relative to each run's working directory when they lie within it, without
changing the absolute subprocess arguments or Resume identity.
During normal execution, input checking is advisory and runs in a daemon
thread alongside model launches; its findings do not block launches.
`--preflight-only` waits for checking, returns failure for input issues and
never launches TUFLOW. If advisory checking is unfinished at shutdown, the
runner reports it as incomplete rather than waiting or claiming success.
The live dashboard retains an `Input checks` status (Running, Passed, Issues
or Incomplete). At console level INFO or SUCCESS, a completed clean check
prints `Input check passed for N/N runs.` above the live table. Findings are
WARNING messages. Runner log output uses time, level and the message, without
internal function names; single-line source locations show one line number.

The library's default serial logger also supports the live dashboard in older copied
runner wrappers. Launch/completion messages must pass through Rich's redirected stdout
to avoid leaving partial panels in terminal scrollback. See the
[logging guide](../../docs/LOGGING.md#live-dashboards-and-copied-wrappers).
Library upgrades apply to the next Python process, not an active batch. For future
unattended runs, `--no-live-dashboard` selects ordinary console logging.
Use [`--compact`](#agent-results) to suppress both the dashboard and the run list.
Each launch log line groups flags that change across the selected plan first,
then shows constant flags together in dim text. This includes constant event
flags and changing scenario flags. Columns stay aligned within each group;
a flag omitted in some runs counts as changing. All flags remain on each line.
The startup CUDA mapping identifies GPU models once; launch lines use only
the assigned `-puN` switches (or `Auto`). Completion lines show elapsed process
runtime as `HH:MM:SS` and the last observed model clock in hours. Unknown model
time is `Model --`; launch failures without a process show `Runtime --`.
Delayed completion messages retain the recorded finish time and that run's
own log observation. The process exit code still determines success.
The dashboard shows varying event/scenario values in separate `e1`...`e9` and
`s1`...`s9` columns alongside the original run number. Values shared by all
proposed runs of a TCF appear once on a `Common:` line below its heading instead
of in repeated columns. The TCF appears once as the heading of its own boxed
run list, with no repeated `Model` column. Batches using multiple
TCFs have separate boxes; repeated basenames include their relative/full paths
to distinguish them. This is presentation grouping only: launch order is unchanged.
`LIVE_MAX_ROWS` remains a global task-row limit across all boxes, and short terminals
may show fewer rows to accommodate headings. Active runs take precedence over
recent completed rows; queued runs remain counted in the batch summary.
Visible runs appear newest first by run number within each TCF box: for example,
active run 604 is followed by completed runs 603, 602, down to 595. Parallel runs
keep this numeric order even when they finish out of order; an older active run
remains selected and appears below newer visible runs. The box containing the
newest visible run appears first. Before any run starts, the queued preview keeps
the original launch order.
Event/scenario values and details stay on one line and use ellipses in narrow
terminals so wrapped cells cannot hide a lower model's active rows.
The `GPU` column shows the group actually assigned at launch, such as `-pu0` or
`-pu0 -pu1`, and retains it after completion. `Auto` means TUFLOW chooses placement;
queued rows say `Pending`, and launch failures say `Not launched`. The dashboard
footer keeps the effective batch flags visible, for example `Batch: -b -t`.
GPU switches embedded in `BATCH_COMMANDS` are excluded because runtime GPU groups
control launches; the startup settings still show the configured value and warning.

GPU names are discovered once for each executing batch using the read-only CUDA driver API.
Startup prints the local launch-environment mapping, for example `-pu0 (NVIDIA GeForce RTX 3090)`;
configured-slot alerts retain the full labels, while task rows show only the assigned
`-puN` identifiers. Identical model names include a PCI bus
identifier where available. Missing drivers or failed discovery leave `name unknown` and do not change
scheduling. Export and preflight do not query hardware. `-puN` uses TUFLOW/CUDA order, which can differ
from NVIDIA `nvidia-smi` and Windows display indexes. The inherited `CUDA_VISIBLE_DEVICES` and
`CUDA_DEVICE_ORDER` affect this mapping; external processes may have different environments.
Older TUFLOW builds may enumerate differently: verify their `.hpc.tlf` device list.
See [TUFLOW's device-selection guidance](https://wiki.tuflow.com/Configure_CUDA_device_selection).

## Live simulation progress

The runner adds `End (h)`, `Model (h)` and `%` to the active run table. These are
simulation hours; `Elapsed` is the real elapsed process time. Percent is
`100 * (model - start) / (end - start)`, so warm-up periods with negative start
times and runs starting after zero are handled correctly. Unknown values are `--`.
The process exit code remains the source of `OK`/`FAIL` and CSV continuation;
reaching the end time in a log never marks a process successful.

The existing `Detail` field also shows the observed run phase: `Initialising`,
`Solving` or `Writing results`. Phase follows records from the current invocation;
the final-writing phase is retained when an older HPC timestep is observed.
It does not add another dashboard column or change the process status.

`SHOW_PROGRESS_DIAGNOSTICS = True` adds compact diagnostic values in the same
field: the latest complete HPC table's `dt` in seconds, and the signed final
cumulative mass error from an explicit `Final Cumulative ME` summary in the main
TLF. These are sampled observations, not estimates. Missing or invalid values
are omitted. A live `CE` value or HPC `Eff` value is not substituted for either
diagnostic. Final mass error is retained with the process exit detail when it
has been observed, including when the process fails.
Set `SHOW_PROGRESS_DIAGNOSTICS = False` or pass `--no-progress-diagnostics` to
hide these two values while retaining phase; `--progress-diagnostics` enables
them explicitly. No ETA or estimated time remaining is calculated.

`MONITOR_PROGRESS = True` enables an advisory background worker when the live
dashboard is enabled. `PROGRESS_POLL_INTERVAL_SECONDS = 10.0` controls the log
read cadence independently of `LIVE_REFRESH_PER_SECOND`. Both can be overridden
with `--monitor-progress` / `--no-monitor-progress` and `--progress-poll-interval`.
Increase the polling interval for a slow network share. Disabling the dashboard
also disables progress observation. Export-only, preflight-only and a fully
completed Resume do not start the monitor.

For each launched run, PyTUFLOW resolves its selected TCF context and supplies
the log folder and output name. Appending `.tlf` preserves decimal points in
names such as `01.0p` without depending on suffix handling in the parser's
`tlf_path()` convenience method. This uses the immutable contributor-fork
PR #63 source selected by the repository installers; it has not been accepted
as an upstream release. TCFs are cached within the monitoring worker and
deferred file resolution avoids repeating GIS input inventory scans. Unresolved
or unsupported predictions produce a warning and leave progress unknown.

The monitor reads bounded header/tail windows of the predicted `.tlf` and its
`.hpc.tlf` companion, skipping unchanged files. It reads model `SIM` / output
times and HPC step-table times, never `Clock` or `CPU` elapsed times. The furthest
verified model time from either source is shown; the companion's final recorded
step can be earlier than the main log's final output. Complete numeric model
start/end times from the TLF take precedence over numeric TCF predictions.
Absolute-date control times are not presented as numeric hours without an
observed hour-based TLF value.

On Windows, log handles request read access with
`FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE`. They open existing files
only and allow compatible writers to continue appending, including writers that
close and reopen the log. The monitor takes no exclusive or byte-range lock, does not use
memory mapping and closes each handle immediately after its bounded read. A
sharing/access error skips the sample; retry occurs at the next normal poll,
without a wait-for-unlock loop. See Microsoft's
[CreateFileW sharing contract](https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilew).
Delete sharing allows a compatible rename of the open source file. It does not
make every replacement operation compatible: legacy Windows `MoveFileExW`
(used by Python `os.replace`) rejects an existing open destination, even with
permissive sharing. Replacement works after the sample's read handle closes.
See the [Windows rename rules](https://learn.microsoft.com/en-us/openspecs/windows_protocols/ms-fsa/87f86c9b-6c2a-4803-84b7-131a74a434fa).
No file reader can guarantee zero storage/network latency or compatibility with
an exclusive writer or every replacement API. Validate the actual solver and SMB
environment using the linked handoff; the scheduler never waits on this I/O.

Log observations must belong to the current invocation. Old, unchanged logs
remain unverified while the new process initializes. Missing logs, sharing
violations, partial writes, replacement and truncation are tolerated. When
concurrent runs predict the same output log, progress is suppressed for the
affected invocations because the writer cannot be attributed safely. A stale
sample shows its log age in `Detail`; this is an observation age, not a stall
diagnosis. Completed rows retain their last observation, which may precede the
final timestep if the process finishes between polls.

All prediction and file reads take place in one daemon worker. The scheduler
does not wait for it before launches, completion callbacks or shutdown. Optional
monitoring cannot change GPU assignments, execution order, exit codes or Resume.
The [local validation handoff](../../docs/TUFLOW_RUNNER_PROGRESS_HANDOFF.md)
records the required Windows/SMB and live-solver checks and supported fixture evidence.

With the default detailed output at `INFO`, startup prints the settings and the complete
deduplicated simulation plan, including every run's flags, TCF and source location.

The startup advisory reports explicitly declared SGS ON/OFF, target distance or
precedence of SGS Sample Frequency, and whether a Quadtree Control File (including
Single Level) is declared for each unique planned TCF. It reads only the TCF and
ordinary direct Read File inclusions in order. Conditional declarations,
unresolved variables and unreadable or recursive inclusions are reported as
UNKNOWN where they can affect the result. It does not verify the declared QCF
contents or calculate an automatic SGS sampling distance; the solver TLF is
authoritative. Advisory inspection errors do not prevent execution. The advisory
limits total include visits and bytes read per TCF. If a limit is reached,
affected declarations are reported as unknown unless a later declaration
establishes their value.
This preview is before Resume filtering and does not assign GPU slots; the subsequent
Resume summary identifies how many runs are pending or already successful. The
current wrapper also prints its effective operation, continuation, export, input-check,
logging, pause and follow-up controls after CLI overrides. Use console level `SUCCESS`
to suppress that detailed preview. A complete startup inspection that finds no other
local TUFLOW models logs `No other running local TUFLOW models detected.` at `SUCCESS`;
unknown assignments and incomplete inspection remain warnings.

[`model_management/check_tuflow_inputs.py`](model_management/check_tuflow_inputs.py)
checks every supported model input (including selected GeoPackage layers and
boundary CSV headers), without running TUFLOW. Its terminal report separates the
run plan, control files, input-check totals, numbered issues and final result.
Console paths inside `WORKING_DIR` are shortened relative to that directory;
external paths remain absolute and JSON manifest paths remain absolute.
The script wall time includes library startup, argument parsing, run planning,
input checks and report writing; phase timings describe input-check work only.
Literal `!` characters are ignored everywhere in imported command text and
reported by source line because planned runs and outputs may be wrong after
that lossy interpretation. Configure the straightforward editable settings
near the top: `TCF`, `RUN_FILES`, `WORKING_DIR`, `CONFIGURATION_DIR`,
`REPORT_CSV`, `PLAN_ONLY`, `PLAN_JSON`, `INPUT_SYNTAX`,
`INPUT_ENCODING`, `IO_WORKERS`, `MAX_DIRECTORY_ENTRIES` and
`PAUSE_ON_FINISH`. There is no mandatory `DEFAULT_` prefix or separate
GeoPackage-layer switch.

The initial `RUN_FILES` points to `run_tuflow_simulations.txt` beside the
checker. For a versioned runner, change it to its generated TXT, for example
`(Path("model_v2.txt"),)`, or use `--runs model_v2.txt`.
To create a **new** issues CSV, set `REPORT_CSV = Path("issues.csv")` or pass
`--report issues.csv`; `None` means terminal output only. Existing reports
are never overwritten. Use `--plan-only` for plan inspection without model
file reads, and `--plan-report plan.json` for optional new manifest output.
Command sources selected by `RUN_FILES` or `--runs` are relative to
`WORKING_DIR` (terminal cwd when `None`), even if the invoking terminal
is in another directory. Absolute command-file paths are used unchanged.
A relative configured TCF uses `CONFIGURATION_DIR` (wrapper folder when both
directory settings are `None`).
See the [input-preflight guide](../../docs/TUFLOW_INPUT_PREFLIGHT.md) for supported
BAT/text syntax, multiple TCFs, installation and validation boundaries.

## Simulation runner inputs and launch settings

Use the installed **`tuflow-runner`** command from the model folder. It works
without a project script. The same interface is available through
`python -m model_management.run_tuflow_simulations` and the editable
[`run_tuflow_simulations.py`](model_management/run_tuflow_simulations.py).
All three use the same planner, scheduler and Resume history format.

### Preview, check and run

The shipped default previews the complete deduplicated batch **before Resume**.
A preview writes no files, takes no history lock and never scans GPUs or launches a
solver. It can include a missing TCF with a warning. Use strict preflight to check
actual inputs. From PowerShell in the project folder, preview two events
under two scenarios with

```powershell
tuflow-runner --tcf "runs/Model_~e1~_~s1~.tcf" --e1 Q20 Q100 --s1 EXG DES --gpu 0 1 --dry-run --compact --json
```

The four runs are Q20/EXG, Q20/DES, Q100/EXG and Q100/DES. Use `--e1` through
`--e9` for events and `--s1` through `--s9` for scenarios. Each key accepts one
or more values. Quote a single value containing spaces, as in `--s1 "Wet Season" Dry`.
Repeating a key appends values in order. Existing `--var e1=Q20` and
`--run-variable e1=Q20` arguments still work. Each distinct key adds another
dimension to the combinations. The first key varies slowest unless you set
`--priority-order`, for example `--priority-order "s1 e1"`.

A TCF without placeholders can run once with no variables. Use repeated
`--input-file` for an ordered list of specific combinations. The commands
below are separate alternatives.

```powershell
tuflow-runner --input-file first.bat --input-file extra.txt --dry-run --compact --json
$selection = @('--tcf', 'runs/Model_~e1~_~s1~.tcf', '--e1', 'Q20', 'Q100', '--s1', 'EXG', 'DES', '--batch-name', 'Model_v03')
tuflow-runner @selection --preflight-only --preflight-report reports/findings.csv --compact --json
tuflow-runner @selection --export-only
```

Preflight reports require a new path. Export refreshes the batch TXT. To combine
imported and generated selections, use `--mode both` with `--input-file`, `--tcf`
and the required event and scenario options. Imported selections come first.
Supply engine switches as `--batch-commands="-b -t"`.

### Serial, parallel and multi-GPU runs

**Spaces separate independent simulations. Commas group GPUs for one simulation.**
Each group can run one simulation at a time. The GPU selection sets the maximum
concurrency and leaves the event and scenario combinations unchanged.

| CLI option | Maximum simultaneous simulations | GPU assignment per simulation |
| --- | ---: | --- |
| `--gpu 0` | 1 | GPU 0, the shipped default |
| `--gpu 0 1` | 2 | One on GPU 0 and another on GPU 1 |
| `--gpu "0,1"` | 1 | GPUs 0 and 1 together |
| `--gpu "0,1" "2,3"` | 2 | GPUs 0 and 1 together, and GPUs 2 and 3 together |
| `--gpu auto` | 1 | No explicit GPU switches, leaving placement to TUFLOW |

To preview a single TUFLOW HPC simulation using both GPUs, run

```powershell
tuflow-runner --tcf "runs/Model_~e1~_~s1~.tcf" --e1 Q20 --s1 EXG --gpu "0,1" --dry-run --compact --json
```

The preview shows `"gpu_slots":[["-pu0","-pu1"]]`. At launch the runner passes
both switches to the same process, as described in the
[TUFLOW HPC manual](https://docs.tuflow.com/classic-hpc/manual/2026.0/HardwareCommands-2.html).
If you select several events, they run one at a time on the pair.
With `--gpu 0 1`, a single pending simulation uses just one available GPU.
`--gpu 0 --gpu 1` is equivalent to `--gpu 0 1`. Specify each GPU only once,
omit spaces within a group and use `auto` alone.

**Launching TUFLOW may consume licences and overwrite model outputs.** Check the
selection, solver path, output locations and batch name first. Only launch after
approval. Repeating the same command resumes the same batch.

```powershell
tuflow-runner @selection --solver-exe 'C:\TUFLOW\tuflow-2026.3\TUFLOW_iSP_w64.exe' --gpu 0 1 --run-simulations --compact --json
```

### Agent results

Choose the amount of detail independently of the batch operation.

| Options | Output |
| --- | --- |
| `--compact --json` | One JSON summary for an agent, with counts, GPU slots, diagnostics and sample failures |
| `--compact` | Short text summary, sample failures and relevant file paths |
| `--json` | One detailed JSON object including all ordered `runs` |
| `--no-live-dashboard` | Ordinary console logging, including the run list at the default log level |

For a copied wrapper set `COMPACT_OUTPUT = True` to prefer the summary.
Use `--no-compact` to restore detail for one invocation. Both compact and JSON
output disable banners, interactive pauses, the dashboard and live TLF polling.
Compact mode also suppresses routine logs, even at `INFO`, and discards solver
and follow-up stdout. Child stderr remains visible. With detailed JSON, child
stdout also goes to stderr. Keep stderr separate when parsing JSON.

Compact JSON replaces the input lists with `input_file_count` and
`variable_counts`. It omits `runs` and includes up to five `failure_examples`
in completion order with original indices, flags and exit details. It samples
up to five runner warnings or errors of up to 500 characters each.
`failures_omitted` and `diagnostics_omitted` give the remaining counts.
CSV history, exports, input checks, scheduling and Resume are unchanged.

To inspect every planned command, save a detailed preview. For completed
processes, read the CSV at `history_path` without relaunching the batch.

```powershell
tuflow-runner @selection --dry-run --no-compact --json > plan.json
```

Both JSON formats use schema version 1.

- Check `exit_code` first. A zero means the requested operation succeeded.
  A preview success says nothing about solver or hydraulic validity. A failure
  returns 1. Argument syntax errors return 2 with a short JSON error.
- Read `operation`, `mode`, `working_directory`, `solver_exe`, `gpu_slots` and
  `history_path`. Output paths describe configured destinations and can be
  present before files exist. Use a unique `--batch-name` for each model version.
- Inspect `planned`, `duplicates_dropped`, `skipped`, `succeeded`, `failed`,
  `unobserved`, `interrupted`, `preflight_passed` and `advisory_status`.
  A missing or incomplete check gives no all-clear. In detailed JSON, the first 20 warning/error
  messages (up to 1,000 characters each) accompany `diagnostic_count`.
- In detailed JSON, `runs` stays in original plan order. Each row gives `run_index`, `run_key`,
  `tcf`, `flags`, planned arguments and source lines. Match `run_key` to the CSV.
  Observed outcomes add PID, actual GPU flags, timestamps, return code and error.
  Status distinguishes `planned`, `skipped`, `succeeded`, `failed`, `launch_error`
  and `unobserved`. Check for a still-running solver before retrying an interrupted batch.

### Editable project copies

Copy the current wrapper with `ryan-scripts copy TUFLOW-python/model_management/run_tuflow_simulations.py .`
and the matching installed package. **Leave both `RUN_VARIABLES_RAW` and
`INPUT_FILES` at `None` for CLI selections.** Supplying a TCF or run list on the
command line while either saved selection is populated fails before side effects.
The CLI never rewrites a Python file. Logging and other operational overrides
can still be used with an edited selection.

To work entirely from a saved script, set `TCF` and e.g.
`RUN_VARIABLES_RAW = {"e1": "Q20 Q100", "s1": "EXG"}`, or set
`MODE = params.SRC.TEXTFILES` and `INPUT_FILES = ["first.bat", "extra.txt"]`.
For text files, `TCF` and `RUN_VARIABLES_RAW` can also be omitted. A configured
TCF constrains imported commands. Change `OPERATION` from `params.OP.PLAN`
to `params.OP.RUN` only when ready to launch.

The [CLI support module](../../ryan_library/cli/tuflow_runner.py) resolves settings,
logging, the launch-only Ctrl+C handler and optional Python follow-up. The
[workflow](../../ryan_library/orchestrators/tuflow/simulation_workflow.py) coordinates
planning, TXT export, preflight, CSV continuation and cleanup. The
[simulation runner](../../ryan_library/orchestrators/tuflow/simulation_runner.py)
owns scheduling, GPU assignment and progress. Python callers can pass
`RunnerSettings` and `WorkflowControls` to `run_simulation_workflow()`.
Specify `operation=OP.PLAN` explicitly for a library preview. The library
retains its existing run default. The returned `WorkflowOutcome` includes the
full plan, operation result and exit code.

The startup settings print `RUN_VARIABLES` as a Python-style dictionary with
one event/scenario entry per line, preserving input order and values. The
runner colours log levels and message text, including green SUCCESS messages.
Copied wrappers need version `2026-11-03.3` or newer for this console format.
Settings matching current library defaults are grey; changed values and required
paths are cyan. The baseline includes `-b`, LOW priority, minimized windows,
automatic GPU placement and a two-second launch cooldown; it does not change when
you edit the wrapper. `WAIT_TIME_AFTER_RUN` (overridden by `--launch-delay`)
enforces **both** a minimum gap between TUFLOW process starts (globally across
GPU slots) **and** a cooldown after the scheduler observes a run ending,
whether successfully or unsuccessfully. A failed `Popen` attempt also starts
the cooldown. A completion can extend an existing deadline; no new queued
run starts before the most recent cooldown expires. Active runs continue in
parallel, and initial launches into different GPU slots are still spaced.
`WAIT_TIME_AFTER_RUN = 0` disables these cooldowns without changing the
number of configured GPU slots. Waiting is interruptible and does not add a
cooldown when no more launches remain. The effective setting is logged before
execution. Run controls compare against plan/resume, export and input checks
enabled, INFO logging, pause enabled and no follow-up script.

On interruption, the wrapper prints `Batch interrupted.` when `NEXT_RUN_FILE`
is `None`. It mentions that a follow-up was not started only when one was
configured. An interrupted batch never starts the follow-up.

`LIVE_MAX_ROWS = 10` limits the runner dashboard to at most ten task rows
at once, without reducing the number of runs planned or executed. It is
editable or can be overridden using `--live-max-rows N` (positive integer).

`PRIORITY_ORDER` affects only generated combinations: flags listed first vary
more slowly in the Cartesian product. It never reorders imported BAT/TXT
selections. Imported commands retain the order they appear in each source, and
multiple `INPUT_FILES` are consumed in the listed order. Duplicate effective
selections retain only their first occurrence. In `BOTH` mode, imported
selections precede generated combinations.

The dashboard computes its event/scenario layout once from the complete proposed
plan, before Resume filtering. Within each TCF containing multiple runs, flags
present with exactly the same value in every proposed run move to the
`Common:` line (for example, `e4=PMP | s1=EXG`). Other present flags retain
their columns in event-then-scenario order, with missing values blank. The
layout stays fixed throughout the batch, even when only one pending run remains.
If two TCFs in the proposed plan share a filename, their headings include a
directory qualifier. The remaining heading keeps its qualifier when Resume
skips every run of the other TCF.
Very narrow terminals may ellipsize the common line; the full run selections
remain in the startup plan preview, exported commands and execution history.
Launch arguments, ordering and Resume identity are unchanged.

The shipped `OPERATION = params.OP.PLAN` previews the full selection.
Use `--run-simulations` or deliberately edit the copied script to launch. The default
`CONTINUATION_MODE = params.CONT.RESUME` skips recorded successful runs.
To export editable command TXT without launching, set
`OPERATION = params.OP.EXPORT_ONLY` (or raw `"export_only"`) or pass
`--export-only`. To check inputs without launching, use
`OPERATION = params.OP.PREFLIGHT_ONLY` or `--preflight-only`.
`--run-simulations` explicitly selects execution regardless of the editable
operation setting. CLI arguments override editable values.

The wrapper imports its `StrEnum` choices through `params`, including
`params.OP.RUN`, `params.SRC.TEXTFILES`, `params.CONT.RESUME` and
`params.PRIO.LOW` and `params.LOG.INFO`. Equivalent raw strings are accepted and validated.

Generated list entries intentionally have leading and trailing whitespace
stripped before warnings and deduplication. For example, `[" Wet ", "Wet"]`
selects `"Wet"` once and does not produce a space warning. Embedded spaces
remain part of the value. A whitespace-delimited raw string such as
`"01.0p 02.0p"` represents **two** values and does not warn merely because
of its separator. To supply one value containing an embedded space, use a
list such as `["Wet Season"]`.

After this normalization, individual `-eN` and `-sN` values containing a
space (`" "`) or underscore (`"_"`) trigger a **non-blocking warning**
identifying the flag and value. Imported quoted BAT/CMD/TXT values are
checked as parsed. The warnings do not further change values or block
export or execution.

The Python runner alone launches the configured `TUFLOW_EXE` via Python
subprocess argument lists. Imported BAT/CMD/TXT files are **never executed**,
nor are any START or other source commands replayed. Their supported syntax
is parsed only to obtain model TCF references and event/scenario selections.
Python exclusively controls the executable, child working directory,
`BATCH_COMMANDS`, GPU groups, concurrency and process priority. Imported
executables, shell directory changes, engine/GPU switches and START scheduling
cannot direct launches. First occurrences are kept; duplicate model selections
are discarded. For example, `BATCH_COMMANDS = "-b -t -nlc"` applies to
both generated and imported runs; an imported `-x` does not override it.

`GPU_DEVICES` sets the **maximum configured concurrency**; the GPU availability guard may temporarily reduce active slots: `"-pu1"` assigns one GPU
to one slot; `["-pu0", "-pu1"]` makes two simultaneous single-GPU slots;
`[["-pu0", "-pu1"], "-pu2"]` makes two slots, one using GPUs 0+1 and one
using GPU 2. Legacy nested tuples such as `(("-pu0",), ("-pu1",))`
still work. Each top-level entry is a concurrent slot; each nested list
or tuple is a group of GPUs assigned to that one slot. An empty `[]`, `()` or `None` uses one automatic-placement slot. There is no
`MAXIMUM_CONCURRENT`. GPU tokens must match `-puN` (N is a
nonnegative integer); malformed tokens such as `-pu0,1`, empty
groups and repeated GPU IDs are rejected before export or launch.
By default, `WAIT_FOR_AVAILABLE_GPU = True` checks other **local** TUFLOW
processes before assigning a configured GPU slot. If another run is using
one of that slot's GPUs, the slot is excluded until it becomes available;
other available configured slots continue launching. When all slots are
blocked, no queued model starts and the runner rechecks every
`GPU_CHECK_INTERVAL_SECONDS = 60.0` seconds. A completed owned child
also triggers a fresh check before another model is assigned. A group
such as `[["-pu0", "-pu1"]]` requires **both** GPUs to be free.

Each check runs the local CodeMeter WebAdmin summary request
(`http://127.0.0.1:22352`, half-second request timeout) **in parallel** with a
local TUFLOW process scan. The scan starts speculatively in a daemon thread; if
CodeMeter reports zero use, its result is discarded immediately without waiting.
Unavailable, incomplete or ambiguous CodeMeter responses likewise discard the
scan and continue with a warning. Only confirmed active licence usage permits
the scan result to block an occupied GPU. No allocation-detail or event-history
requests are made. This assumes licensed runs; licence-free/tutorial runs are
not protected when CodeMeter reports zero usage.

The complete optional check has a **two-second budget**, including worker startup
and CodeMeter. Both tasks run inside an owned hidden Python subprocess. The
parent enforces a 1.9-second worker timeout and reserves 0.1 seconds for
termination and cleanup. Unfinished inspection is killed and reaped; partial
results are discarded and launches continue with a warning. The daemon thread
cannot outlive its owning subprocess. Busy machines may therefore continue
without verified GPU occupancy.

After the runner successfully launches a solver on a GPU group, that group
remains **claimed for the entire batch**, including gaps between consecutive
runs. It is not re-inspected when a child exits. Only groups never claimed by
this batch remain subject to external occupancy checks (for example, GPUs
initially occupied by another TUFLOW process). Once every configured group is
claimed, the runner stops all optional CodeMeter/GPU checks and clears any
previous GPU inspection warning from its dashboard. This is a scheduling
reservation, not an operating-system GPU lock: third-party processes should
not start on a batch-claimed GPU during inter-run gaps.

If the CodeMeter check fails, open `http://127.0.0.1:22352` to check WebAdmin.
On Windows, open Services (`services.msc`) and start **CmWebAdmin** if stopped;
its exact service name is **CmWebAdmin.exe**. Set its Startup type to **Automatic**
if WebAdmin should start after reboot. This is separate from the CodeMeter licence
runtime service. The warning includes these steps; launches continue without trusting the
speculative GPU scan while usage is unverified.

Process inspection uses running TUFLOW process command lines (`-puN`) and excludes
children already tracked by this runner. Before comparing ordinals, it requires exact matching
`CUDA_VISIBLE_DEVICES` and `CUDA_DEVICE_ORDER` settings in the external and runner environments.
Different settings or denied environment access make the assignment unknown and produce a warning;
computation continues without a verified availability check. the guard never assumes an unreadable environment uses defaults. It does not translate
ordinals across different CUDA environments. Unrelated environment values are never logged. CodeMeter licence allocations
do not reliably identify the local GPU number; this is **GPU occupancy**
protection, not a guarantee that a separate CodeMeter licence is available.
Unknown GPU assignments, incomplete inspection or inspection failures warn and continue.
Only confirmed overlapping assignments block a slot. A failed helper must not stall computation;
continuing under uncertainty can share a GPU or cause a solver failure. The dashboard shows a yellow
`GPU INSPECTION WARNING - CONTINUING` alert and keeps unknown availability explicit. Ctrl+C interrupts the wait. To revert to warning-only startup
inspection use `WAIT_FOR_AVAILABLE_GPU = False` or
`--no-wait-for-available-gpu`. Override the polling interval with
`--gpu-check-interval 60` (positive seconds). Automatic placement
(`GPU_DEVICES = []`) cannot be mapped to a specific GPU: the runner warns
and retains the original one-slot behaviour. Export-only and preflight-only
do not perform this waiting or polling.

When a configured group becomes unavailable, the runner emits one prominent
`ERROR` for that state transition. It reports confirmed external PIDs where
known, distinguishes unknown/incomplete/query-failure states, shows whether
other groups can continue and gives the next check interval. Identical polling
results produce only lower-severity status updates. The live dashboard keeps a
red alert panel above its normal summary and task rows until the restriction
clears; recovery emits a `SUCCESS` message. GPU restrictions do not mark a
simulation failed. See the licensed two-GPU procedure, benchmark and measured
CodeMeter limitations in
[`docs/TUFLOW_GPU_CODEMETER_VALIDATION.md`](../../docs/TUFLOW_GPU_CODEMETER_VALIDATION.md).

The wrapper rejects malformed settings with explicit names and examples:
unsupported enum choices, invalid path types/extensions, blank or
malformed event/scenario values, duplicate GPU IDs, invalid booleans,
non-finite/out-of-range numeric settings and invalid process priorities.
It also checks every `~eN~` or `~sN~` TCF filename placeholder against
selected event/scenario flags, including **imported BAT/TXT runs**.
Valid extra flags not present in the TCF name are allowed.

A TCF must be provided through `TCF` or the imported BAT/TXT selection.
Missing physical TCF files do **not** stop planning or export, but produce
warnings. The configured `TUFLOW_EXE` and optional `NEXT_RUN_FILE` also
produce warnings if absent. The solver is a hard requirement only for
execution that needs it; preflight-only and export-only do not require
the solver. Missing input files selected for BAT/TXT parsing remain hard
errors. Strict preflight checks referenced model inputs and fails on
unresolved files; normal-run background checking remains advisory.

Path settings `WORKING_DIR`, `TCF`, `TUFLOW_EXE` and
`NEXT_RUN_FILE` accept ordinary raw strings (for example,
`r"Q:\Project\TUFLOW"`) or `Path` values, and
`INPUT_FILES` accepts a single path or a list/tuple of paths
(for example, `["runs1.bat", "runs2.txt"]`). They are converted to
`Path` objects at the wrapper boundary. Input TCF, executable,
BAT/TXT and follow-up paths retain their existing relative-to-
`WORKING_DIR` semantics; nothing resolves mapped drives or UNC
aliases.

The sole runner input-check switch is `CHECK_INPUTS` (`True`/`False`),
overridden by `--preflight` or `--no-preflight`. `True` performs all
supported advisory checks, including selected GeoPackage layers and boundary
CSV headers. Failures are reported while launching; they do not block the
solver. Strict `--preflight-only` always checks those inputs and never launches.
There is no separate GeoPackage-layer toggle in the runner.

Both the checker and runner capture inherited environment variables before
reading BAT/text files. Each source file then has independent SET and directory
state. Set Python `TCF = None` when imported commands intentionally select
multiple TCFs. If Python supplies a TCF, every active imported TCF must match it;
conflicts stop planning before output or execution.

The Python runner and its generated TXT support UNC working directories.
Generated and imported paths compare consistently when they contain `..`;
comparison is lexical and does not resolve drive mappings or filesystem links.

## TXT command export

The installed command uses the invocation directory unless `--working-directory`
is supplied. Its output stem is `tuflow_runner` and TXT export is opt-in through
`--export` or `--export-only`. A copied script defaults to its own directory
and refreshes `<runner-name>.txt` beside itself during runs and preflight.
For either interface, `--batch-name` places TXT and CSV in the working directory
using the specified stem. Use a plain name such as `Site_03` without directories.
The TXT contains editable Windows batch syntax, including shared `TUFLOW_EXE`,
`BCMD` and TCF variables. Its extension prevents accidental batch execution
by double-clicking. The preview always disables export.

The export contains the complete deduplicated plan, including completed runs, and
is refreshed even when Resume has no remaining work. There are no timestamped
exports, automatic backup files or per-invocation directories. If manually
editing an export, copy it to a separately named input before another invocation
refreshes the generated file.

The complete export is rendered and reparsed before the destination is replaced.
A failed render leaves the existing export intact. Imported command sources,
model control files, the Python wrapper and execution history are protected,
including filesystem aliases. If an imported source is also the export target,
disable export with `EXPORT_COMMANDS = False` (or `--no-export`)
when running, or copy the input to a different filename. Export-only always
writes the selected TXT and refuses a conflict.

`--export-only` prepares the text without launching TUFLOW, inspecting GPUs,
creating execution history or requiring the unused PyTUFLOW validation stack.
An explicit Python `BATCH_COMMANDS` GPU switch is retained in the exported
`BCMD`; actual runner launches use `GPU_DEVICES`. Export does not predict or
assign runtime GPU slots.

## Runner CSV continuation

The execution-history CSV uses the same output stem and directory as the TXT,
with `_runs.csv` appended, even when TXT export is disabled. Use one name per
project and model version. For example, `--batch-name Site_03` uses
`Site_03_runs.csv` under the working directory. With no explicit batch name,
a copied wrapper retains its existing adjacent history. The CSV is an append-only START / FINISH
/ RESET log of observed process outcomes. No saved run manifest or additional
session directory is required. Each `recorded_at` value uses the local computer's
timezone and includes its UTC offset; existing timezone-aware UTC rows remain valid.
New CSVs place operator-facing fields first: timestamp, event, outcome,
return code, PID, error, **run arguments**, then **TCF path**. Working directory,
executable, run key, attempt ID and schema metadata follow. The `tcf` field and
the explicit TCF argument in `arguments` use paths relative to that run's
`working_directory` when contained there. The working directory stays absolute
as the reference point, and TCF paths outside it (including other drives or
UNC shares) remain absolute. These formatting changes do not affect the actual
TUFLOW launch, model identity or Resume matching. Existing CSVs retain their
original header/column order and complete earlier records without rewriting
the append-only history; new appended records use readable TCF paths, even
when an older column order is retained.

**Resume is the default.** The runner regenerates the full current plan and
selects its launch queue using the CSV:

| Latest recorded state for the current configuration | Resume action |
| --- | --- |
| Observed successful finish | Skip this occurrence for this invocation. |
| Failed finish | Queue another attempt. |
| Start without an observed finish | Queue another attempt. |
| No previous attempt | Queue the run. |

The unique selected plan and previous CSV rows remain intact. For a 400-run batch with the
first 100 successful, the next 3 failed and the rest unstarted, Resume queues
runs 101 through 400 in their original order. If later runs also succeeded,
those are skipped too; original run numbers can therefore have gaps. Input
preflight and dashboard presentation preserve those original identities.

Set `CONTINUATION_MODE = params.CONT.ALL` (or raw `"all"`) or pass `--run-mode all` to append a RESET row and
run every occurrence again. Previous history is retained. Changing model-file contents
is not detected; use Run all when prior successes should be disregarded.
The identity uses the **TCF filename** (case-insensitive on Windows) and effective
event/scenario, engine and model-option switches, excluding runtime GPU placement.
The TCF directory, Python working directory, executable location and source
command file are diagnostic CSV fields, **not** part of the completion key.
No mapped-drive/UNC resolution or cross-project path matching is performed for
Resume. TCF filenames are expected to be unique within the versioned runner's
project. A test-only `-t` run remains distinct from a full simulation.

The Resume key uses the path-independent `tuflow-logical-v2` identity.
Old pre-release `v1` records, if the **same wrapper filename** is reused, remain
in its CSV but do not match v2: previous successes may be queued again. New
versioned wrapper filenames naturally have separate CSVs. Changing ignored
source engine/GPU switches does not change the key; changing effective Python
`BATCH_COMMANDS` switches still can.

Stop the previous batch before resuming. A missing FINISH row does not establish
whether an old process is still alive or failed; Resume does not scan to recover
it. Only an incomplete trailing CSV fragment is repaired. Incompatible formats
or earlier corruption produce an error rather than an implicit migration.

Actual execution first checks that the Python-configured solver exists. A
missing executable fails before changing the CSV completion baseline. Export-only
and preflight-only do not require a solver installation. The solver path and
working directory come exclusively from Python for execution, but they are not
part of the new v2 Resume identity.

Reexecuted models use their current configured output locations and may overwrite
existing solver outputs. This feature resumes the set of simulations; it does
not use TUFLOW's solver checkpoint restart. An already-complete Resume performs
no GPU scan or launch and retains any explicitly configured follow-up policy.

The [integration work record](../../docs/work/2026-10-23-tuflow-runner-model-checks.md)
records delivery and current validation.

## Maintained wrappers

The maintained wrappers delegate processing to `ryan_library` orchestrators and
keep editable project paths, globs, filters, output modes and thresholds near
the top of each file. This includes the log-summary, POMM/PO combination,
culvert reporting, time-series checking, result styling and ASC_to_ASC search
wrappers.

The experimental [grouped raster statistics](../unsorted-python/run_grouped_asc_to_asc_statistics.py) and
[Python raster calculations](../unsorted-python/run_python_raster_calculations.py) entry points have returned to
`unsorted-python`; they are not maintained TUFLOW
wrappers, packaged scripts or MCP workflows. The maintained native implementation's supported command mapping, NoData
policies, closest-source mean, upper median and optional executable-comparison boundary are documented in
[`../../docs/ASC_TO_ASC_NATIVE_OPERATIONS.md`](../../docs/ASC_TO_ASC_NATIVE_OPERATIONS.md).

`raster_processing/run_asc_to_asc_mean_then_maximum.py` and
`raster_processing/run_asc_to_asc_median_then_maximum.py` share one generic
statistic-then-maximum orchestrator. They aggregate temporal patterns for each
duration, then take the maximum across durations. Source rasters and CSV legends
are enabled by default, with `--no-source` to disable them. Each source legend
includes the original input path and `cell_count`, the number of raster cells
assigned that source ID. The final legend resolves directly to the original
temporal-pattern rasters. All-NoData cells stay NoData; for depth/velocity,
partial NoData contributes zero only where another input is valid.
The mean wrapper defaults to ASC_to_ASC selection: its value raster contains
the arithmetic mean and its source identifies the lowest contributing TP value
at or above the mean. `MEAN_VALUE_METHOD` or `--mean-value-method` can instead
select the closest contributing value or retain the arithmetic mean with
closest-source provenance. Median uses the upper middle contributing value
when the TP count is even.

Both wrappers expose cache/chunk memory, a total worker-memory budget, GDAL
threads, optional file caching and phase reports as editable settings and CLI
flags. `--workers` is an upper limit; the workflow coordinates CPU and memory
budgets across processes. Phase reporting is enabled by default and separates
reading, masks, calculation, sources, provenance, writing and final close/flush.
The final source IDs are written during the maximum calculation, avoiding the
previous second source-raster pass. See
[performance controls and diagnosis](../../docs/ASC_TO_ASC_NATIVE_OPERATIONS.md#performance-controls-and-diagnosis)
for defaults, units and timing interpretation.

Both wrappers ship `ALLOW_INCOMPLETE_TP_BINS = False`. Incomplete TP bins,
including zero-byte inputs, withhold their affected final maximum and cause
exit code 1; complete statistics and unaffected maxima can still finish.
Set the constant to `True` or pass `--allow-incomplete-tp-bins` to process
available non-empty TPs with explicit warnings. Missing files are not filled
with zeroes. `--no-allow-incomplete-tp-bins` restores the complete-bin requirement
when the constant was edited. Strict mode and this override are incompatible;
duplicate/unexpected TP IDs and raster-processing errors remain errors.
See [incomplete TP bin behaviour](../../docs/ASC_TO_ASC_NATIVE_OPERATIONS.md#incomplete-temporal-pattern-bins)
for empty-bin handling, dry runs and examples.

[`plot_water_level_profiles.py`](po_and_timeseries/plot_water_level_profiles.py) creates terrain
and TUFLOW water-level profile PNGs along GeoPackage lines.  CLI arguments can override paths and profile settings. The workflow validates CRS metadata and
requires exactly one result raster for every requested AEP. Missing CRS metadata
is inferred from any tagged profile or raster input; when every input is
untagged, their source coordinates are assumed to already align.
The default masked-bilinear sampler returns NoData only when the profile
station's containing raster cell is NoData; adjacent NoData cells are excluded
and the remaining interpolation weights are renormalised.
Profile PNGs are rendered into unique, invocation-owned files in the destination
directory, then published only after successful rendering. Set `OVERWRITE_EXISTING = False` or
`--no-overwrite-existing` to prevent replacement even if an output appears
after preflight. Existing case-only filename aliases are also rejected.
Explicit overwrite replaces the requested output only after rendering.
If atomic no-overwrite publication is unsupported by a filesystem, the operation
fails without publishing a partial PNG. Profiles publish independently: if a
later profile fails, earlier completed PNGs remain.

Only the single-layer GeoPackage renamer,
[`gis_processing/rename_geopackage_layer_to_filename.py`](gis_processing/rename_geopackage_layer_to_filename.py),
prints GeoPackage paths relative to its scan root (the copied script's folder,
or an explicitly configured target directory). Nested files retain their
relative subfolder names; full paths are still used for file operations.
Green denotes a successful layer rename, yellow a skipped file (already
correct or multiple layers), and red a failed inspection or rename.

## Supported result naming and maximums

Before combining results, give **each distinct simulation a unique full run code** with its intended
scenario, AEP, duration and TP. Companion `Q`/`V`/`H`/`Cmx`/`Nmx`/`Chan`/`EOF` files from a
single run intentionally share that code; `trim_runcode` groups an ensemble and must not identify distinct
simulations. The four 1D culvert reports use culvert `.1`/`.2` end nodes, not arbitrary networks.
Reported peak flow, velocity and upstream/downstream water levels are **independent maxima** and may occur
at different simulation times. The precise filename example, supported assumptions and report-column
interpretation are in the [processor contract](../../ryan_library/processors/tuflow/README.md#supported-run-identifiers-and-culvert-maximums).

## PO timeseries QA dashboards

[check_po_timeseries_peaks.py](po_and_timeseries/check_po_timeseries_peaks.py) and
[check_timeseries_stability.py](po_and_timeseries/check_timeseries_stability.py)
support the shared Rich dashboard for interactive CSV batches, with editable
`USE_LIVE_DASHBOARD`, `LIVE_REFRESH_PER_SECOND` and `LIVE_MAX_ROWS`
and CLI overrides. The dashboard shows short, single-line CSV filenames with
ellipsis for long names, plus asynchronous input file sizes; the complete
source paths remain in diagnostics and reports. Child-process logs use the
configured console level (e.g. INFO does not show DEBUG). Malformed CSV inputs
are reported individually with their full path and recorded diagnostic reason,
and the partial report retains those diagnostic rows. `--no-live-dashboard`
retains ordinary logging without changing file selection, result calculations
or export formats.
Use `--paths-to-process` to select one or more input roots, with relative paths
based on `WORKING_DIR`. A missing or non-directory root fails the scan, including
when other roots are valid. Stability accepts `PO`, `Q`, and `all` for
`--result-types`. An unsupported family fails discovery.
With no required locations, a valid scan with no matching files is a successful skip without output.

To check a known PO schedule, set `REQUIRED_PO_LOCATIONS` in either wrapper,
pass `required_po_locations` to its processing API, or supply the names on the command line.

```powershell
python check_po_timeseries_peaks.py --paths-to-process "D:\Results" --required-po-locations Pulse Shake Rise --no-live-dashboard --no-pause
python check_timeseries_stability.py --paths-to-process "D:\Results" --result-types PO --required-po-locations Pulse Shake Rise --no-live-dashboard --no-pause
```

Each selected PO CSV must contain every required name after the data type and
location filters. Apply the same case settings as the location filter. A missing
site fails the batch and appears in the diagnostics. No matching PO file also
fails when names are required. Q files cannot satisfy a PO requirement.
The default empty list preserves discovery-only checks. Use the approved plan
to identify missing runs and to group files with different location schedules.
A check for a site alone does not establish that every intended quantity exists there.

Worker or exporter failures are logged, marked FAILED, and give nonzero exit
without claiming a completed report. Existing output collisions remain protected
by the shared exporter. Headless use adds `--no-pause`; do not confuse console
pausing with live-render enablement.

The PO peak-timing and timeseries-stability checks support `--dry-run` to
count matching files without reading result tables or creating reports.
Stability preview honours `--result-types`. Measurement and location filters
apply during analysis, after the files are opened.

```powershell
python .\check_timeseries_stability.py --working-directory "C:\Model\results" --result-types PO Q --dry-run --json
```

`--json` also works for a normal analysis. It sends one summary to stdout with
the wrapper and library versions, input roots, discovered and completed file
counts, failure count, published report paths, and exit status. Console
diagnostics go to stderr. The editable `DRY_RUN` and `JSON_SUMMARY` settings
default to false and can be overridden with `--no-dry-run` and `--no-json`.

## PO/POMM failed-input reporting and cache safety

PO and POMM combinations refuse export when any discovered input fails or its
processing outcome is missing. The shared worker pipeline logs every failed CSV
with its full source path and available input-health/rejection reason. The
closure-duration and POMM mean/median reports print a full-path failure
summary before returning failure. Successfully filtered-out files remain skips.
The combination dashboard keeps names and details to a single ellipsized line
with source sizes (including serial fallback), without hiding the complete
diagnostics in the console.

The project-specific [plot_po_scenario_timeseries.py](po_and_timeseries/plot_po_scenario_timeseries.py) uses the editable
`CONSOLE_LOG_LEVEL` (default `INFO`) and refuses to publish a partial
Parquet cache after any CSV processing error. It prints the failed paths.
Its cache manifest continues to cover the complete source inventory.

For a paired comparison, set `EXPECTED_RUNS` to the exact `internalName` values
from the run plan. Additional runs are allowed, so narrow the input folder or
`INTERNAL_NAME_FILTER` when necessary. With the default `None`, an entirely
absent run cannot be inferred. Set `PLOT_LOCATIONS` and `MEASUREMENT_TYPES`
explicitly for required figures. The plotter checks the requested location and
measurement coverage across selected runs before writing figures. An incomplete
selection requires investigation, even if an earlier PNG exists.

Colour identifies AEP. Read the line pattern, markers and full run label to
separate scenarios with the same colour. A water-level value of `-99999`
creates a gap at its original time. The legend reports the dry count. Signed
flow values are retained. Rebuild caches from the previous script version in a
fresh location before switching back to Parquet input.

## POMM peak and closure-duration dashboards

[create_pomm_mean_peak_report.py](po_and_timeseries/create_pomm_mean_peak_report.py),
[create_pomm_median_peak_report.py](po_and_timeseries/create_pomm_median_peak_report.py)
and [calculate_po_closure_durations.py](po_and_timeseries/calculate_po_closure_durations.py)
also expose editable `USE_LIVE_DASHBOARD`, `LIVE_REFRESH_PER_SECOND`,
`LIVE_MAX_ROWS` and standard `--live-dashboard` / `--no-live-dashboard`
flags. The renderer remains active through aggregation and protected report
publication. An empty report is SKIPPED (exit 0); a processing/export
exception is FAILED (nonzero exit). Existing mean/median selection, closure
duration mathematics, filenames and raw CSV/Parquet sidecars are unchanged.

Each discovered CSV gets a row with its processing outcome and asynchronously
collected file size. Files excluded by a location filter can produce a valid
skip. A failed or missing file outcome blocks report publication and the
console retains the full source diagnostics. The workflow status is reported
after aggregation and export.

Sampled closure reports count samples strictly above each finite threshold and
multiply by the first printed timestep in hours. The regular and bounded
reducers require a strictly increasing, uniformly spaced clock. They allow
one unit of six-decimal PO rounding (0.000001 h) in the spread of gaps
and the departure from a uniform clock, subject to floating-point precision
and a half-step cap. Duplicate, reversed or irregular samples in a supplied
event produce an `UNUSABLE` observation with unknown duration. The CSV
processor can reject corrupt timestamps earlier. A regular clock alone
cannot detect uniformly omitted samples or missing endpoints. Use the
interval workflow with an explicit maximum gap for irregular observations.

## Culvert, PO and POMM result dashboards

The six maintained result wrappers under `culvert_results` and `po_and_timeseries` use the
[shared dashboard standard](../../docs/DASHBOARDS.md) for substantial interactive batches:
[combine_culvert_maximums.py](culvert_results/combine_culvert_maximums.py), [combine_culvert_timeseries.py](culvert_results/combine_culvert_timeseries.py),
[create_mean_culvert_peak_report.py](culvert_results/create_mean_culvert_peak_report.py), [create_median_culvert_peak_report.py](culvert_results/create_median_culvert_peak_report.py),
[combine_po_results.py](po_and_timeseries/combine_po_results.py) and [combine_pomm_results.py](po_and_timeseries/combine_pomm_results.py).

Each has editable `USE_LIVE_DASHBOARD`, `LIVE_REFRESH_PER_SECOND`,
`LIVE_MAX_ROWS`, `CONSOLE_LOG_LEVEL`, `PAUSE_ON_FINISH` and optional
`LOG_FILE`/`FILE_LOG_LEVEL`. CLI switches override relevant values including
`--live-dashboard`, `--no-live-dashboard` and `--no-pause`. Interactive pausing
is enabled by the editable `PAUSE_ON_FINISH = True` default; `--no-pause` disables
it, and redirected/headless runs do not wait. A separate `--pause` flag is not needed.
A `CONSOLE_LOG_LEVEL` of `None` chooses SUCCESS for dashboard runs and INFO
for ordinary logging; an explicit level is respected. Dashboards default to
enabled with ten visible rows. File logging defaults to INFO; explicitly select
DEBUG for detailed diagnostics independently of the concise console level.

The dashboard follows discovery, processing, aggregation and export. Successful
input parsing does not mean a workbook has been written; a processing failure
or export exception cannot produce a successful final report state. Normal
no-result cases are reported as skipped. The wrapper exits nonzero on processing
failures; export errors retain an actionable exception and nonzero exit. The
display uses optional file completion counts, timeseries/maximums rows, or
AEP-duration and critical groups as appropriate. It does **not** show an
estimated byte-read rate or label stat metadata as measured bytes read.
The established full-list serial fallback for recoverable pool failures and
the processor raw-DataFrame cleanup are unchanged.

Relative `PATHS_TO_PROCESS`, `--paths-to-process`, output and log paths use
`WORKING_DIR` (or the effective `--working-directory`) as their base,
**before** the process changes directory. Mapped drive, UNC and symlink
spellings are preserved by `Path.absolute()`; no `resolve()` is used merely
for display. The four culvert wrappers expose editable
`LOCATIONS_TO_INCLUDE`; PO/POMM continue to expose the same filter.
For culvert results, use channel IDs such as
`LOCATIONS_TO_INCLUDE: list[str] = ["C01", "C02"]`; an empty list includes every
channel. The selection applies to processed channel rows in maximums, timeseries,
mean and median reports, including their raw sheets. Nmx node IDs are reshaped
before selection, and shortened EOF labels are aligned using all available
channel references before any are removed. Ambiguous EOF labels are never
reassigned merely because a filter removes one of their possible matches.
The mean and median report output directory is the absolute effective
working directory. Maximums and timeseries optionally expose
`OUTPUT_DIR`/`--output-directory` while preserving the default output
location. PO/POMM continue to export into the working directory.

Output names, Excel sheets, gzip Parquet, mean/upper-median mathematics,
PO sorting and POMM raw-combine semantics are unchanged.
Use a copied wrapper with a matching installed `ryan-tools` wheel; a
repository-root `PYTHONPATH` workaround is not supported. For a headless run:

```powershell
py -3.14 .\culvert_results\combine_culvert_maximums.py --working-directory "Q:\Model\results" --no-live-dashboard --no-pause
py -3.14 .\po_and_timeseries\combine_pomm_results.py --working-directory "Q:\Model\results" --export-mode both --no-pause
```

### Preview and machine-readable combination results

The culvert maximums, culvert timeseries, PO and POMM combination scripts
support editable `DRY_RUN` and `JSON_SUMMARY` settings, both disabled by
default. `--dry-run` checks the configured directories and counts files
using the same suffix selection as a real run. Location filters are applied
when reading result tables during a real run. Preview opens no result
tables and creates no report directories, reports or log files. Relative
input roots, culvert export destinations and logs use the configured working
directory as their base. The PO and POMM scripts export to that directory.
Path spelling through links and mapped drives is preserved.

```powershell
python .\combine_po_results.py --working-directory C:\Model --paths-to-process results --dry-run --json
python .\combine_po_results.py --working-directory C:\Model --paths-to-process results --export-mode both --json
```

`--json` writes one summary to stdout and disables dashboards, banners and
pauses. Console diagnostics go to stderr, with a default level of WARNING
unless configured explicitly. The summary includes the workflow and version,
effective configuration, elapsed time, discovered and completed file counts,
failure counts, up to 20 failed-input diagnostics, and the paths actually
published. Preview and valid empty runs exit 0. Failed discovery, processing
or publication exits 1 and includes an error in the summary. A configured
file log remains independent during a real run. `--no-dry-run` and `--no-json`
override edited defaults.

## Append to an existing master TUFLOW log workbook

[append_log_summary_to_master_workbook.py](log_processing/append_log_summary_to_master_workbook.py)
requires an explicitly selected, existing `.xlsx` workbook: edit `MASTER_WORKBOOK`
or supply `--master-workbook`. The default `WORKING_DIR = None` searches the
current directory. Select `--working-directory` to scan a different result root;
relative workbook paths use that effective working directory.

The script skips rows already represented in the master, retains the dashboard
through workbook publication and returns a nonzero exit for failed parsing,
partial batches and failed saving. An incomplete-only batch with no completed
new logs is SKIPPED without changing the workbook. A partial batch can append
the successfully completed rows but still exits nonzero; check diagnostics.

Saving uses a temporary sibling `.xlsx` and replaces the master only after
successful writing. The master is intentionally modified, so keep a separate
backup. The script refuses `.xlsm` rather than remove macros. It also refuses
symbolic- or hard-linked workbook files, rather than silently replacing the
link with a detached workbook. Mapped drive and UNC parent directories are
not rejected merely because they are mapped paths. On Windows, a disposable
same-directory calibration must distinguish genuine one-name and two-name
hardlinks before the master can be replaced. Shares that cannot enumerate
hardlinks reliably are **unsupported for master append** and fail before
publication, even if ordinary file IDs or link counts appear valid. The tested
SMB server has this limitation; use an unlinked local NTFS workbook instead.
An exclusive `.master.xlsx.writing` claim covers discovery through publication
and prevents cooperating writers losing rows. A crash can leave the claim;
check its owner before removing it manually. External editors do not honor
this claim; close Excel before appending. `PAUSE_ON_FINISH` is editable; `--no-pause` prevents
interactive waiting. For an unattended invocation:

```powershell
py -3.14 .\log_processing\append_log_summary_to_master_workbook.py --master-workbook "D:\Hydraulics\master.xlsx" --working-directory "D:\Hydraulics\results" --no-live-dashboard --no-pause
```

## Wrapper folders

| Folder | Purpose |
| --- | --- |
| `culvert_results` | Combine and summarise TUFLOW culvert maximum and time-series results. |
| `gis_processing` | Process GeoPackage layers, network layers and QGIS result styles. |
| `log_processing` | Parse TUFLOW logs and maintain log-summary workbooks. |
| `model_management` | Launch simulations and collect or clean model result files. |
| `po_and_timeseries` | Process PO and POMM outputs, check time series and plot profiles. |
| `raster_processing` | Run ASC_to_ASC and native-Python raster calculations. |

Only imports needed to construct or annotate those editable values, such as
`Path` and `Literal`, appear before the settings. Operational third-party and
`ryan_library` imports follow the editable block so users see configuration
before implementation wiring.

Each maintained wrapper embeds a `WRAPPER_VERSION` that remains available when
the file is copied into a job folder. At both the start and end of processing it
prints:

```python
print_wrapper_banner(wrapper_file=Path(__file__), wrapper_version=WRAPPER_VERSION)
```

The closing call sets `leading_blank_line=True` so the completion banner is
visually separated from processing output without repeating three statements
in every wrapper.

The wrapper version identifies the copied entry-point file; the separately
installed `ryan-tools` version identifies the shared implementation.
Interactive completion uses `pause_console()`, which collects unreachable
Python objects immediately before waiting. Redirected/headless runs do not
pause, and `--no-pause` explicitly disables the wait for automation.

## Shared command-line arguments

Common `argparse` declarations live in
`ryan_library.functions.wrapper_utils` so wrappers do not repeat boilerplate:

| Helper | Arguments added |
| --- | --- |
| `add_execution_cli_arguments()` | `--working-directory`, `--console-log-level`, `--no-pause` |
| `add_filter_cli_arguments()` | `--data-types`, `--locations` |
| `add_live_dashboard_cli_arguments()` | Dashboard enable/disable, refresh rate and maximum rows |
| `add_common_cli_arguments()` | All three groups above |
| `add_export_mode_cli_argument()` | `--export-mode {excel,parquet,both}` |

`parse_common_cli_arguments()` converts the resulting `argparse.Namespace` to
the typed `CommonWrapperOptions` object. A wrapper should select only the groups
its workflow supports, then declare specialised options locally. For example,
ASC_to_ASC worker, dry-run and strictness options remain in those wrappers
because their meaning and help text are workflow-specific.

Run any maintained wrapper with `--help` for its current arguments. For a
headless invocation, include `--no-pause`:

```powershell
py -3.14 .\log_processing\create_log_summary_report.py --working-directory "D:\Model\results" --no-pause
py -3.14 .\po_and_timeseries\combine_pomm_results.py --export-mode parquet --no-pause
```

## TUFLOW log-summary diagnostic fields and optional HPC observations

The maintained [log-summary wrapper](log_processing/create_log_summary_report.py) extracts
typed final-summary warning/CHECK, 1D-negative-depth and HPC repeat/NaN counters
from the **main TLF** by default. Quadtree ZC/ZU/ZV/ZH mesh counts are also
reported when explicitly present. Missing source fields stay empty; quadtree
ZC cells must not be interpreted as HPC active 2D cells.

The wrapper constant `INCLUDE_HPC_COMPANION_METRICS = False` controls a
separate, **opt-in** full read of conventional, same-folder
`<run-code>.hpc.tlf` companions. Set it to `True` only when extra read
traffic is acceptable for that dataset/network location. From Python use
`process_log_file(path, include_hpc_companion_metrics=True)` or
`TLFProcessor(file_path=path).process(include_hpc_companion_metrics=True)`.
Normal discovery still creates exactly one report row for each main TLF;
HPC companions do not become standalone runs.

When opted in, the report gives companion path/status, explicitly reported
**active 2D**, **sealed-wall** and separately labelled **groundwater active**
and **groundwater sealed-wall** populations (when present), the number of sampled `iStep` records and
`HPC_nWet_Observed_Max`. This is a **maximum over logged samples**, not a
guaranteed whole-run/per-timestep maximum. A successful main TLF alone
does not prove the companion history is complete. Companion status is
`missing`, `observed`, `incomplete`, `changed_during_read`,
`multiple_domains` or `unreadable`; `observed` does not mean a
complete timestep series. The reader uses bounded lines, skips partial
last records, performs a non-exclusive read and checks for file changes.
It never sums multiple-domain populations, invents zero-valued missing
counts or touches unrelated `.hpc.dt.csv` or mass-balance files.

Each field and its units are documented in the
[data dictionary](../../ryan_library/classes/column_definitions.json).
Windows/SMB active-writer I/O performance has not been benchmarked; the
opt-in default must remain disabled until that acceptance is available.

## Check recent TUFLOW user activity

[`log_processing/check_tuflow_user_activity.py`](log_processing/check_tuflow_user_activity.py) is a read-only,
library-backed utility that checks each user folder below `%ProgramData%\TUFLOW\log`. It identifies distinct
simulation starts, including overlapping runs, instead of relying on the latest event for each user. The default
lookback is 24 hours, and the maximum searchable history is seven days (`--recent-hours 168`).

For Python callers, `ryan_library.functions.tuflow.activity_logs` reads individual licence logs, TLF files and
TSF progress. Use `build_activity_report` from `ryan_library.orchestrators.tuflow.tuflow_user_activity` for
cross-user matching and optional CodeMeter lookup. Pass that snapshot to
`ryan_library.functions.tuflow.activity_report.render_activity_report` to format it again without reading the
files or querying CodeMeter. Existing imports through the orchestrator continue to work.

```powershell
py -3.14 .\ryan-scripts\TUFLOW-python\log_processing\check_tuflow_user_activity.py
py -3.14 .\ryan-scripts\TUFLOW-python\log_processing\check_tuflow_user_activity.py --recent-hours 48
```

For each start, the utility reads the quoted `.tlf` with the maintained TUFLOW parser. A valid completion footer is
labelled `COMPLETED`; an accessible TLF without that footer is `POSSIBLY RUNNING`; missing or inaccessible TLFs remain
`UNKNOWN`. Global-log `Interrupted` and `UNSTABLE` records are recorded as **distinct terminal states**, not
successful completions or potentially active runs, even if the TLF remains incomplete. A separate terminations table
shows their status and any recorded elapsed runtime. Each TLF is assessed independently, so one model finishing does
not imply that another model owned by the same user has stopped. The tables include the computer, licence seat and parsed GPU device IDs. The simulation-starts
table displays both AGE (elapsed time since the run started) and RUNTIME (the measured duration of a completed run).
RUNTIME comes from its matching completion event where available, otherwise the completed TLF; interrupted or
unstable runs show their reported terminal elapsed time if one was logged; still-running runs show `-`.
Matching completions retain their own runtime column, and a final details section prints the full inferred TUFLOW
project folder and TLF path. Use `--log-root` to inspect a non-default copy of the licence-log tree.

### Model progress for running simulations

For a run matched to an active CodeMeter allocation, or identified as possibly running by its TLF when CodeMeter
is unavailable, the report reads the companion **`.tsf`** summary beside its `.tlf`. Both the
**ACTIVE CODEMETER TUFLOW PROCESSES** and **SELECTED SIMULATION STARTS** tables display:

- **SIM TIME** — last reported simulation time, in model hours (e.g. `21.500h`).
- **SIM END** — configured simulation end time, in model hours (e.g. `48.000h`).
- **PROGRESS** — percentage complete reported by TUFLOW (e.g. `44.8%`).

These are *simulated* hours, not actual hours elapsed or a prediction of the wall-clock finish time. The values are
a read-only snapshot of the last TSF update, not a continuously advancing clock. If the TSF is missing, incomplete,
contains invalid time values, belongs to a different model or predates the start, the cells show `-`.
Completions, interruptions and unstable runs never show active model progress, even if an old TSF still says
`Started`. No TCF parsing or guessed simulation end time is used.

The default console report shows active simulations, every start since the oldest active simulation, and two earlier
starts as context. It shows the matching completed/interrupted/unstable terminal records and paths only. If no active simulation can be matched,
it shows the three latest starts. A run may predate the usual 24-hour window; the utility checks available logs
up to seven days back to find its start and predecessors. `POSSIBLY RUNNING` from a TLF is not proof of an active
CodeMeter allocation. Use `--all-history` to restore the full output for the configured `--recent-hours` period.

The `MODEL` column displays the full filename rather than truncating it at 48 characters. The project folder and
TLF paths in the final section can be opened from terminal hyperlinks. Windows Terminal receives OSC 8 links
automatically where supported; VS Code's terminal can usually Ctrl+click the plain Windows paths through its native
file-link detection. Use `--hyperlinks` to force OSC 8 links, or `--no-hyperlinks` to print plain paths.
GPU cells explicitly show TUFLOW switches, for example `-pu1 (NVIDIA GeForce RTX 3080)`.
Names come only from that simulation's companion `.hpc.tlf` device header, never from the current
computer's hardware or CodeMeter allocation counts. Missing, unreadable, conflicting or stale
companions retain `-puN (name unknown)`. The companion must have been updated since the recorded simulation start. If the start timestamp
is missing, companion and main TLF modification times must be within two minutes instead. The report retains each record's machine alongside the GPU label.

The report prints inferred log and TLF activity first, followed by active CodeMeter processes, and finishes with the
authoritative current CodeMeter licence-utilisation table.
Redirected output and other non-OSC terminals get plain readable paths by default.

By default, the wrapper also reads local CodeMeter WebAdmin at `http://localhost:22352`. It reports current TUFLOW
product utilisation, each active user's process ID, first and last access, licence allocation handles, recent
no-more-licences events, and the recent simulation whose start time most closely matches each active process. Known
TUFLOW product codes are 20 (Local), 21 (Local Threads), 22 (Local Multiple Domains), and 26 (Local GPU). Any product
code not recognised by the Python mapping is shown as a warning instead of being silently guessed. Use
`--no-codemeter` when WebAdmin is unavailable or `--codemeter-url` to select another local endpoint.

CodeMeter quantities, allocations, and denial events are filtered to TUFLOW Firm Code `101139`. The report
uses a live WebAdmin snapshot and the existing event log; **CodeMeter License Tracking does not need to be
activated**, and this utility creates no tracking database or background service. Events older than WebAdmin's
retained history may not be available.

The reusable Python function `fetch_codemeter_snapshot()` also accepts `firm_code`, `product_codes`, and
`product_names` for other vendors. Product codes are scoped by firm; when different firms share a product code,
unattributable quantity rows are suppressed with a warning rather than reported against the wrong vendor.

## POMM peak wrapper migration

### Supported peak inputs

The mean and median POMM peak reports accept `POMM` and `RLL_Qmx` by default and
retain both source types in the raw POMM worksheet. Reporting-location line
maximums retain their source `file`, `Chan ID`, signed `Q` (`Qmax`) and
`Type = Q`; the common `Location` field is derived from `Chan ID`.
POMM `Type = Flow` remains distinct from RLL `Type = Q`, so the reporting
groups are not silently merged.

For RLL, `AbsMax = abs(Qmax)` and `SignedAbsMax = Qmax`. This is the magnitude
of the **reported signed maximum**, not a reconstructed absolute extremum
across the entire time series. Unlike POMM `AbsMax`, which uses both the
reported time-series maximum and minimum, an RLL file cannot supply an
unreported negative minimum. Peak reports retain that measurement distinction;
they must not be interpreted as proving the two input quantities have
identical sampling semantics.

The [native POMM/Cmx and UNC receipt](https://github.com/Chain-Frost/ryan-tools/pull/267#issuecomment-6711270903) and [RLL follow-up](https://github.com/Chain-Frost/ryan-tools/pull/267#issuecomment-6717348747) retain the accepted boundaries: real RLL hydraulic values were tested with synthetic TP/duration labels; authentic original RLL TP/duration provenance remained unverified and was accepted as a limitation, not as a passing native test.

### Finite TP populations, counts and source provenance

POMM median and mean statistics rank only finite hydraulic values; valid zero
values are retained. Each duration's `count_TP` is the number of finite
contributing observations, not the size of the raw bin; `count_TP_aep` is
their sum across durations, and `count_duration` is the number of duration
bins with at least one finite observation. The separate unusable-TP/bin
counts and `tp_population_status` (`OK`, `PARTIAL`, `UNUSABLE`) disclose
observed invalid values. They do not infer unobserved runs or processing
failures absent from the input inventory. All-invalid bins cannot govern a
peak statistic.

For ten finite TP records the median is the sixth sorted record (upper-middle
rule), not the arithmetic midpoint of ranks five and six. The mean
representative is the *observed* event closest to the arithmetic mean, and
the final mean peak chooses the largest of these duration-level representative
values. The default selects the lower value at a midpoint, including a
midpoint that rounds onto one of two adjacent floating-point values.
Equal values use TP identifier, run name, filename and available source
paths in order. Identical keys retain input order.
The selected `mean_TP`, `mean_Duration`, `mean_PeakFlow`,
`mean_internalName` and `mean_file` all come from the same input row.
Median `internalName` and `file` likewise refer to the upper-middle
selected event. A final peak table preserves the contributing event count
rather than overwriting it with the number of duration bins.

Culvert discharge reports also require finite `Q`; a geometry-only
`Height` field cannot become the governing peak metric. Duration-level
culvert `count` represents finite-Q contributing observations,
`count_total` the observed input rows and `count_unusable` their difference.
The selected run supplies independent maxima for flow, velocity and water
levels. They can occur at different timesteps. When source records are
available, `adopted_discharge_file` and `adopted_discharge_path` identify
the file supplying the run's maximum Q. Other fields may come from
complementary files. For equal maximum Q within a run and channel, the
first source path in lexical order supplies the discharge reference.

### Mean peak coverage findings

`po_and_timeseries/create_pomm_mean_peak_report.py` adds coverage findings to `aep-mean-max`,
independently for each AEP, PO location, result type and run/scenario. Existing peak selection is unchanged.
The new columns show the minimum and maximum tested duration in minutes, the sampled duration list,
missing intermediate durations, and separate warnings for:

- A selected peak sourced from the shortest or longest tested duration (both when only one was tested).
- Any duration bin with a sampled input count (finite contributors **plus** known non-finite samples) other than `EXPECTED_TP_COUNT` records (default 10), including non-winning bins.
- Any duration bin with known non-finite samples, reported separately in `hydraulic_population_warning`; complete sampled input coverage does not imply complete valid hydraulic observations.
- Missing standard durations between the tested bounds, unrecognised duration labels or non-standard durations.

`findings_status` is `WARNING` if any check fires, otherwise `OK`. These are coverage findings, not a
model-validity assessment. The expected TP coverage check counts observed records, while `count_TP` in the statistic tables counts only **finite contributing values**. The separate unusable counts and warning keep invalid values visible. Neither count proves that all temporal-pattern identities are distinct.
For example, sampling 30, 60 and 120 minutes reports gaps at 45 and 90 minutes. Durations outside the
sampled bounds are not labelled missing; the boundary warning identifies a potentially truncated peak search.

The editable `STANDARD_DURATIONS_MINUTES` uses the
[ARR Storm Generator duration sequence](https://help-innovyze.atlassian.net/wiki/spaces/arr2016/pages/14614606/Editing+the+Properties+of+ARR+Storms).
Some listed durations are optional in downloaded ARR datasets: adopt the study's intended sequence explicitly
when it differs. The effective schedule and expected ensemble size are recorded in the workbook data dictionary.
Library callers can pass `standard_durations` and `expected_tp_count` to `export_mean_peak_report`,
`save_peak_report_mean` or `find_aep_mean_max`. Updated wrappers require the matching updated library package.

The maintained mean and median POMM peak wrappers use
`ryan_library.orchestrators.tuflow.pomm_max_items` directly. The deprecated
`PommPeakWrapperDefaults`, `PeakReportExporter` and `run_pomm_peak_report_wrapper`
helpers were removed from `ryan_library.functions.wrapper_utils` on 18 October
2026. Older copied wrappers using these helpers must be replaced by maintained
versions under `ryan-scripts/TUFLOW-python` before upgrading.

## Verify converted FLT/ASC output rasters

The tool reports the embedded wrapper revision and the installed `ryan-tools`
package version at startup and completion. It also displays total source data
size, overall file-count progress, processed source volume, active source and
GeoTIFF sizes, and the current comparison. Live counters track verified matches,
CRS warnings, newly created TIFFs, and excluded files. Non-interactive output
reports each file's relative path, sizes, result, and whether its GeoTIFF was
created in the current run. The completion summary distinguishes verified
existing GeoTIFFs from newly generated and verified GeoTIFFs. Batch sizes are
on-disk source file sizes, **not bytes actually read or written**. Use
`--no-pause` for scheduled or unattended execution.


Use [`model_management/verify_converted_tuflow_rasters.py`](model_management/verify_converted_tuflow_rasters.py)
to optionally **convert -> verify -> delete** legacy TUFLOW `.flt` / `.asc` outputs in a single run.
Existing same-stem `.tif` / `.tiff` files are checked rather than overwritten. With
`--convert-missing`, any absent GeoTIFF is generated via the existing
`ryan_library.functions.gdal.raster_processing.translate_to_geotiff()` using the
lossless `tuflow`/DEFLATE profile, without creating unnecessary overviews.
The independent Rasterio comparison runs before any source deletion.
This standalone utility uses Rasterio and NumPy (both included in the project dependencies).
It reuses `ryan_library.functions.file_verification` for file snapshots and
symlink/junction checks. Its semantic raster comparison remains local: only
valid-cell values and NoData-mask locations must agree, not NoData sentinel
values or entire decoded byte sequences.

- Recursively searches below `ROOT_DIR` (default: current working directory).
  By default the TIF must be in the same directory. Set `TIF_ROOT_DIR` or `--tif-root`
  when converted GeoTIFFs are in a parallel folder tree with the same relative directory layout.
  With `--convert-missing`, missing child directories in an existing TIFF root are created as needed.
- **Optional creation:** `--convert-missing` (or `CONVERT_MISSING = True`) converts
  only when neither `.tif` nor `.tiff` is found; existing/stale/mismatching TIFFs
  are never overwritten, and ambiguous counterparts block conversion. GDAL writes
  into a temporary sibling file before publishing a completed TIFF, with
  exclusive-create fallback for network filesystems that cannot create hard links.
  Conversion failures and exact-comparison failures leave the source intact.
- Compares width, height, band count, **exact grid origin, cell dimensions and full
  geotransform**, NoData validity masks and every valid cell without any tolerance
  or resampling. Raster band scale/offset metadata must also match, because it
  changes the interpretation of stored pixel values. Different NoData sentinels
  are allowed only when their invalid cells coincide. These grid and pixel
  properties are critical, non-regenerable content.
- **If the source declares a CRS, the GeoTIFF must declare the same CRS.** For example,
  source EPSG:28350 and GeoTIFF EPSG:28351 is a blocking mismatch. Strict CRS
  equality is intentional: OGC:CRS84 in a source PRJ versus EPSG:4326 in a GeoTIFF
  also fails (axis-order differences are not ignored). A GeoTIFF without
  CRS when its source declares one is also a blocking mismatch. If the *source*
  lacks CRS metadata (common in legacy FLT/ASC outputs without PRJ files), matching
  pixels and geometry remain eligible under `MATCH_CRS_UNVERIFIED`, with a warning
  that the spatial reference cannot be independently verified.
- Computed statistics tags and regenerable auxiliary-statistics sidecars are
  **not compared** and cannot invalidate matching pixel and grid content. The tool
  deliberately does not require byte-identical FLT/ASC and TIFF files.
- The GeoTIFF must have a **strictly newer modification timestamp** than the source;
  for FLT files also newer than the paired `.hdr` header when scheduled for deletion.
- Paths are converted to non-resolving absolute paths, not `resolve()`, and are rejected if
  any component is a symbolic link or Windows directory junction. Nested linked folders are
  not scanned and linked paths are rechecked before deletion.
- Uses chunked raster reads and a Rich progress indicator, not binary file hashes.
- Creates non-overwriting `tuflow_raster_conversion_delete_candidates.csv`,
  `tuflow_raster_conversion_errors.csv`, and `tuflow_raster_conversion_warnings.csv`
  in the source root. Missing-CRS cases appear in the warning CSV and are clearly marked
  in the deletion candidates (status and warning columns), **not** in the errors CSV.
  True mismatches are excluded and listed in the errors CSV. No per-raster placeholders.
- **Default is validation only.** Use `--convert-missing --delete` to convert,
  verify and clean up in one invocation. Add `--delete` or set `DELETE_FILES = True`,
  then type exactly `DELETE` to remove confirmed matches. Before each removal it checks
  source, GeoTIFF and associated header size and modification timestamps again.
  This protects against ordinary changes, but does not lock files against concurrent writes.
- For verified FLT files, the associated `.hdr` is included by default. The `.prj`,
  `.aux.xml` and other sidecars are retained, as they can contain reusable metadata.
  Set `DELETE_FLT_HEADERS = False` to retain FLT headers.

Example from PowerShell (run verification before considering deletion):

```powershell
py -3.14 .\ryan-scripts\TUFLOW-python\model_management\verify_converted_tuflow_rasters.py --root "D:\Models\results"
py -3.14 .\ryan-scripts\TUFLOW-python\model_management\verify_converted_tuflow_rasters.py --root "D:\Models\results" --convert-missing --delete
```

Check the candidate list, back up the source rasters and make sure model/QGIS references have
been updated to use the GeoTIFFs. The tool does not modify references, nor does it delete
unmatched files. This is an exact-value/georeferencing check rather than a guarantee that the
converted files preserve every possible GDAL metadata tag.

## Duplicate check-file cleanup

`model_management/delete_duplicate_check_files.py` removes byte-identical files within TUFLOW
folders named `check` or `checks` (case-insensitive), retaining one copy per unique content group. Run from the intended result/model root
or change `ROOT_DIR` in the script.

- **Three run modes (set the constants at the top of the Python script):**
  1. **Fresh scan, default:** `RESTORE_FROM_MANIFEST = False`, `APPLY_PROPOSAL_MANIFEST = False`.
     Discover `check`/`checks` files, hash only duplicate-sized candidates, and create a proposal CSV
     and TXT report. `DRY_RUN = True` creates evidence but deletes nothing. With the default
     `DRY_RUN = False`, deletion still requires typing `DELETE`.
  2. **Apply a saved proposal:** set `APPLY_PROPOSAL_MANIFEST = True` and change
     `PROPOSAL_MANIFEST_FILE` to the **exact path of the existing proposal**, including any numbered
     suffix (e.g. `duplicate_files_proposed_2026-10-28_001.csv`). This skips all folder scanning and
     SHA-256 hashing, checks listed paths, filenames, sizes and *original scan modification times*,
     then creates a new report and requests `DELETE` (unless `DRY_RUN = True`). The original content
     hashes are **trusted, not reverified**; timestamp/size checks are not equivalent to rehashing.
     Never apply a proposal that is untrusted or was prepared while files were being modified.
     Multiple proposal rows referring to the same retained copy must agree on its content hash,
     size, suffix and modification time; contradictory rows are rejected before any deletion.
     The enhanced proposal format is required; old six-column proposal CSVs must be regenerated.
  3. **Restore deleted files:** set `RESTORE_FROM_MANIFEST = True` and `MANIFEST_FILE` to the
     corresponding dated recovery CSV. With `DRY_RUN = False`, type `RESTORE`; existing files
     are never overwritten.

  **Do not enable both apply and restore mode at once.** The script refuses to run when both
  switches are `True`, before reading manifests or changing files. Reset both switches to
  `False` before a fresh scan.
- Fresh scans also compare eligible `.gpkg` pairs whose filenames share the same stem after replacing one unambiguous
  `TPnn` token and removing a trailing `_Check` filename suffix. Layer names must carry those exact filename-derived
  prefixes; all remaining layer names must map one-to-one. The read-only comparison checks SQLite schema and CRS
  metadata, non-layer metadata, typed row multisets (including `NULL`s and repeated rows), and geometry values after
  validating GeoPackage geometry headers and normalizing WKB byte order. Valid `gpkg_contents.last_change` timestamps
  and RTree internal node storage are the only exclusions. Unsupported content, ambiguous names, SQLite sidecars or
  comparison errors are reported as unproven. Cleanly closed WAL-mode databases are also refused before SQLite opens
  them; compare quiescent rollback-journal files only. Unsupported geometry dimensions are refused rather than
  silently dropping ordinates. These matches appear in a separate report section and never enter
  deletion proposals, placeholders, apply or restore workflows. Rows stream in batches to a temporary disk-backed
  index to bound memory; large files and network paths may take substantial time.
- **Default `COMPARE_ACROSS_CHECK_FOLDERS = True`:** keep one copy of each content group across all scanned
  folders. With `False`, keep one representative in each check folder instead.
- **Default `INCLUDE_RASTER_FILES = True`:** GeoTIFFs and auxiliary files are included. Set `False` to
  exclude them. Identical bytes do **not** mean the original file paths are safe to remove: linked QGIS
  projects or scripts may stop finding their inputs.
- Report, proposal and recovery-manifest filenames default to the **local run date** in `YYYY-MM-DD`
  format, for example `duplicate_files_to_delete_2026-10-28.txt`,
  `duplicate_files_proposed_2026-10-28.csv` and `duplicate_files_manifest_2026-10-28.csv`.
  Existing proposal/report names are never overwritten: same-day reruns use numbered filenames
  (for example `duplicate_files_proposed_2026-10-28_001.csv`). Review the keep/delete choices
  before confirming. The three output path constants can still be edited to use custom filenames.
- The console and TXT report show the **total size of all scanned check-folder files**,
  **proposed deletion size in decimal GB and percent of that total**, and **estimated GB and percent
  remaining**. The saved proposal also stores the original scan total, so apply mode reports the
  same baseline without scanning everything again. After deletion, the console **and the
  run's TXT report** record the actual deleted file count/bytes/GB, skipped or failed counts,
  and corresponding remaining estimate. Failed/skipped deletions are not counted as removed.
  Here, 1 GB means 1,000,000,000 bytes.
- A confirmed run writes its dated recovery manifest **before deletion**, recording original
  filenames, retained paths, hashes and outcomes. It refuses deletion if that manifest already
  exists; archive it or choose another recovery filename before another same-day deletion run.
  Restoring from an earlier day requires pointing `MANIFEST_FILE` at that run's saved CSV.
  If the script is interrupted during deletion, the recovery manifest retains `pending`
  records. Restore mode recovers missing originals from eligible `pending` or `deleted`
  rows and never replaces an existing file. The completed manifest records `failed`
  for skipped deletions; these are not restore candidates.
- Each affected check folder gets one `.DUPLICATE_REMOVED.txt` placeholder per unique deleted
  content group, including groups whose kept copy is **in the same folder**. It lists every original
  deleted filename and the location of the retained file.
- During SHA-256 candidate scanning, `SHOW_HASH_PROGRESS = True` displays a Rich live progress bar with
  **bytes hashed / total candidate bytes**, percentage, throughput, ETA and files completed. The current
  filename is shown while it is being read, including for individual multi-gigabyte files. The
  update frequency is set by `HASH_PROGRESS_REFRESH_PER_SECOND` (default 2). The progress view uses
  the same Rich terminal approach as the repo's other dashboards, not a separate GUI window.
  The total counts only files requiring content hashes (equal extension and size), not every
  discovered file. Redirected/headless execution prints the completion summary without live frames.
  `rich` is included in the repo requirements; copied standalone scripts also need it installed.
- Set `SHOW_HASH_PROGRESS = False` to disable the live display.
- The script reuses `ryan_library.functions.file_verification.hash_file()` for streaming
  SHA-256, with the existing 1 MiB chunks, per-chunk Rich callback and hexadecimal
  manifests unchanged. Final metadata checks also reject symlink/junction paths.
- SHA-256 reads candidate contents **once** during grouping. Deletion checks existence, size and
  modification time of both paths, rechecking the retained path before each unlink. It does **not**
  hash file content again. Run only on static/inactive results; metadata checks are not file locks.
- Restoration copies verified retained content back to missing original paths and requires
  the recovery manifest (not the proposal). The restore workflow hashes the retained file to
  verify content. The saved-proposal apply workflow skips hashing by design.

Verify first on a disposable copy of model results, particularly on network drives.

## Crop an ordered TGC terrain stack

Active `Read Grid Zpts` commands must be in the root TGC. Terrain commands
loaded through `Read File` includes are rejected before planning or writing
outputs; publishing patched include hierarchies is not supported.

[`crop_tgc_terrains.py`](crop_tgc_terrains.py) creates smaller copies of the
`Read Grid Zpts` rasters active for one scenario. PyTUFLOW evaluates the TGC's
scenario scopes and preserves command order; the script does not implement a
second TUFLOW conditional parser and intentionally accepts only one `-s1`
scenario value.

Terrain cropping requires the deferred `InputRunState.file_references` API.
Follow the [environment setup](../../docs/ENVIRONMENTS.md#install-for-repository-development)
to install the [pinned PyTUFLOW wheel](../../repo-scripts/pytuflow-requirement.txt)
and verify its [source and wheel provenance](../../repo-scripts/wheels/pytuflow/14b4bc08fe016c1f5af28be49954008a56d23e64/provenance.json).
Builds with the same version can expose different APIs. The crop stops before
planning or writing if the installed parser lacks the required capability.

The supplied analysis box is a hard outer limit. Within it, later terrain reads
have precedence. Lower layers retain their uniquely required area plus the
default 50 m seam allowance, leaving deliberate overlap around dataset edges
without retaining deep redundant overlap. Source elevations stay on their
native grids and are not reprojected or resampled. Optional `|` polygon masks
participate in coverage planning and remain on the corresponding patched TGC
commands.

The default is plan-only. `--write` creates new losslessly compressed rasters
using the shared ryan-tools `tuflow` GeoTIFF profile: DEFLATE, predictor 2,
conservative strips, GDAL threading and BigTIFF when safer. It also creates a
new `_SCENARIO_cropped.tgc` beside the source TGC, a JSON manifest,
and a `terrain_coverage_qa.gpkg` for review in QGIS. The QA GeoPackage
contains original raster footprints, per-layer valid coverage within the
analysis bounds, clipped-out portions, the requested minimum coverage extent,
observed final clipped extent, remaining coverage gaps and any valid coverage
lost during trimming. All valid-coverage comparisons use the **planning-grid
resolution**, so they are not proof of exact native-resolution equivalence.
Written-raster QA retains each original polygon clip, including where native
pixels cross planning-cell boundaries. It refuses to overwrite any destination
and never edits original rasters or TGCs.

```powershell
py -3.14 .\ryan-scripts\TUFLOW-python\crop_tgc_terrains.py `
  --tgc "Q:\Project\TUFLOW\model\GEOM_01.tgc" `
  --scenario EXG `
  --bounds 700000 7400000 750000 7450000 `
  --crs EPSG:28350 `
  --buffer 50 `
  --output-dir "Q:\Project\TUFLOW\terrain\cropped_EXG" `
  --write --no-pause
```

The planning grid controls coverage-mask precision only; it does not change
terrain resolution. Review the manifest and compare a TUFLOW `DEM_Z` check
against the original stack before replacing a production TGC reference.

## Result-wrapper path and label-output safety

Result dashboard wrappers expand `~` before joining relative inputs, logs and
output folders to `WORKING_DIR`. Invalid dashboard settings return exit 1 before
changing directory. PO peak, stability and closure wrappers also make the working
directory absolute before changing into it, so a relative `--working-directory`
is applied only once. Their editable `PAUSE_ON_FINISH` is overridden by `--no-pause`.

[`generate_2d_po_label_list.py`](po_and_timeseries/generate_2d_po_label_list.py)
requires a GeoPackage CLI argument or an edited `HARDCODED_GPKG_PATH` (default
`None`). `--layer` overrides editable `LAYER`; `--version` reports the script
version. It opens SQLite read-only and creates the adjacent `.txt` exclusively.
An existing text file is preserved and returns an error; move or rename it before
requesting another export. It does not pause and needs no dashboard for this
single-dataset operation.

The [audit backlog](../../docs/audits/2026-10-22-script-remediation-backlog.md#issue-180-continuation--2026-11-04)
tracks remaining shared exporter/discovery defects and dashboard adoption.
The shared exporter fix addresses #194; discovery outcomes and the remaining
dashboard adoption issues are tracked separately.

## Report output protection

Shared Excel/Parquet/CSV exports refuse existing report destinations, including
same-minute generated filenames and sanitized sheet-name collisions. All files
are staged before publication; writer failures produce no completed reports. A
later publication failure retains and identifies any reports already published,
and the wrapper returns failure. Choose another output directory/name or move
previous reports before rerunning. Publication uses Windows no-replace rename or POSIX hard links; unsupported filesystems fail closed. See the
[shared output contract](../../ryan_library/functions/excel_export.md) and
[#194 work record](../../docs/work/2026-11-04-result-export-safety-194.md).

The default sampled closure-duration mode retains its legacy raw
`<timestamp>_durex.csv` and `<timestamp>_durex.parquet.gzip` tables.
`EXPORT_MODE` / `--export-mode` chooses the formatted Excel/Parquet report
formats; it does not disable those raw outputs. Summary calculation completes
before any file is staged. Raw tables and formatted reports share one
preflight and publication batch, so an existing raw or report filename stops
the entire export before writing, and a writer failure publishes no new files.
Existing formatted report names are unchanged.

For interval closure reports, set `PO_PARQUET_SNAPSHOT` or pass
`--po-parquet-snapshot` to use a trusted PO collection snapshot directory from
`ryan_library.orchestrators.tuflow.bounded_po.export_po_parquet` or
`ProcessorCollection.to_parquet()`. Keep the original source files and the
snapshot's source path columns for freshness verification and report provenance.
A relative snapshot path is interpreted from `WORKING_DIR` / `--working-directory`.
Leave `PATHS_TO_PROCESS` empty when using a snapshot.

```powershell
python calculate_po_closure_durations.py --po-parquet-snapshot .\model.parquetdir --closure-method linear --thresholds 50 --max-gap-hours 0.05 --policy-description "Project closure criterion" --no-pause
```

Set the threshold and supported gap for the specific project. Interval and
annualisation checks apply to the snapshot's saved PO events. A location filter
can narrow the saved population, and annualisation still requires its complete
declared cohort.

## Depth-filtered velocity for maps

Run `python raster_processing/mask_velocity_by_depth.py "D:\Results" --depth-threshold 0.05` on original TUFLOW grids. Each top-level `*_V_Max.tif` requires its matching `*_d_HR_Max.tif`. The new `*_V_Max_display.tif` is a separate display product. Repoint existing QGIS layers to this file and style band 1 with transparent zero. Retain any existing low-velocity style rule or supply an explicit minimum with `--velocity-threshold` in m/s (default 0). The depth setting is in metres.

| Band 2 | Band 1 (m/s) | Meaning |
| --- | --- | --- |
| 1 | Source velocity | Meets both thresholds, including equality |
| 2 | Valid zero | Below minimum depth, regardless of speed |
| 3 | Valid zero | Meets depth threshold, below minimum speed |
| NoData | NoData | Missing velocity or no valid contributing depth |

Depth uses the maximum class across valid contributing fine cells. Numeric NoData, invalid mask cells and non-finite values do not contribute. With the default speed threshold, a genuine zero in deep water is class 1. Both bands use NaN for NoData. Never assign zero as NoData. Use the original grids for calculations.

The script leaves originals and sidecars in place. If a legacy `*_V_Max_original.tif` exists, verify the original and its masks before copying the correct inputs to a clean folder. The script refuses that ambiguous pair. To regenerate from current inputs, use `--overwrite` only on recognised display products without sidecars. Keep old products separate after failures. On POSIX, first publication requires hard-link support on the destination filesystem.
