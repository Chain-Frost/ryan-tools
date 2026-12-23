# RORB Python scripts

The RORB folder contains standalone or library-backed utilities for RORB storm data, hydrographs, calibration, and model results. Scripts retain their individual input/output contracts. See the [script selection guide](../README.md).

## Ensemble plotting

[plot_ensemble_results.py](plot_ensemble_results.py) reduces each selected
run to a peak and, optionally, the span from first to last exceedance.
Supply a stable `RunID` for independent runs with the same model, location,
method, climate, AEP, duration and temporal pattern. Existing single-run
groups without that column remain supported. Missing grouping values,
blank run identifiers and repeated times within a group are rejected before
plotting. Without identifiers, independent runs with disjoint clocks cannot
be distinguished. The closure span includes gaps between exceedances.

## Peak summaries and hydrographs

Both scripts accept the [three independent settings](../TUFLOW-python/README.md#choosing-a-storm-or-raster-statistic).
The [worked peak example and one-run CSV comparison](../TUFLOW-python/README.md#choosing-a-storm-or-raster-statistic)
show why the duration with the largest median can differ from the one with the largest adopted event.
For example, run `python rorb-peaks_v2.py --statistic mean --representative upper_middle --critical-ranking statistic`.
The standalone script uses local `STAT`, `REP` and `RANK` enums or the same text as the library.
Explicit settings in the peak CSV report finite and excluded counts, separate calculated and adopted values,
and all tied critical durations per file, site and printed frequency. The original peak CSV layout applies
when using only the legacy preset. For sampled closures the highest ranking value governs. The calculated
closure hours and selected TP hours are separate fields. Choosing `none` leaves TP fields blank.

By default both peak and sampled closure summaries choose an actual event to keep the
response and temporal pattern together. Use `--median-rank lower_middle` to
override the upper-middle default for one run. Odd groups have one middle event.
In [RORB-find-closure-durations.py](RORB-find-closure-durations.py) set
`MEDIAN_RANK = params.MIDDLE.LOWER_MIDDLE` or `"lower_middle"` to persist the
choice. The rank can change which duration governs.

```powershell
python rorb-peaks_v2.py --median-rank lower_middle
python RORB-find-closure-durations.py --median-rank lower_middle --no-pause
```

Supply at least one finite flow threshold. The closure script calculates the summary before staging
all four files together. It refuses an existing destination, including same-minute TUFLOW
`_durex` outputs. Use a separate folder or retry in a new minute. A staging failure publishes
nothing. If publication stops after a file has been published, the diagnostic lists completed
files to retain. Treat that timestamp as incomplete, even if another writer supplied a
missing file. The gzip Parquet result omits the DataFrame index.

The normal Ryan Tools installation includes PyRORB. Both scripts use its
[readers](../../ryan_library/functions/RORB/README.md) for recognised RORBWin reports.
The reader limit is 32 MiB per file. Check the diagnostics and file counts when combining
runs. An invalid run table or hydrograph data series is skipped as a unit so that a missing
row cannot silently change a median or a plotted series.

- [rorb-peaks_v2.py](rorb-peaks_v2.py) scans beneath its own folder and writes
  `processed_output.csv` there. PyRORB reads native batch summaries. Ryan Tools groups by
  printed duration and frequency, keeping EY and percent labels distinct. For each site
  it selects the upper middle peak and its temporal pattern (sixth in ascending order
  for ten patterns) by default. Set `MEDIAN_RANK = MIDDLE.LOWER_MIDDLE` or
  `"lower_middle"` to take the fifth instead. The script defines its own enum
  so a copied file still works with pandas alone. Missing
  routing parameters stay absent. Extracts without the batch banner still use the
  historical fixed marker and double-space layout.
- [hydrograph_extract_rorb_csv.py](hydrograph_extract_rorb_csv.py) uses the PyRORB
  hydrograph records directly because the closure-analysis adapter drops `Inc`.
  It preserves each source increment and time in hours. Filename filters, series selection,
  Excel export and plotting remain local. The historical two-line project preambles and
  nonstandard headings still use pandas. Use `--input-directory PATH --no-pause` for
  a headless run with the configured selections.

Copies run without PyRORB use the older parsing rules and lack the native reader checks.
Use the normal installation for validated inputs.

## RORB command-line calibration

[rorb_calibrate.py](rorb_calibrate.py) is a maintained **standalone, locally validated prototype** generalised from an older Pilgangoora parameter-sweep script. It requires a locally installed and licensed version of RORB_CMD.exe; RORB_CMD is **not** distributed with ryan-tools. The original project .catg/.stm files and results are not committed.

The installed-format parser and historic Pilgangoora output were validated locally on 2026-10-21. The retained report
explicitly labels `Hyd001` as calculated and `Hyd002` as actual at the Turner River gauging station, and the retained
storm file contains the corresponding measured `TurnerRvr-Flow` hydrograph. This provenance is specific to that input;
other projects must still verify their own labels and source data. On 2026-11-28, the installed Windows CMD 6.44
successfully reproduced all seven archived hydrographs and all 289 printed time/increment rows exactly. The first
single-case attempt exposed report placement beside the catchment input; a corrected single-case validation passed
after staging inputs per run. See the [acceptance record](../../docs/work/2026-10-21-rorb-calibration.md).
The #145 baseline has passed hosted checks and independent review and is merged. Subsequent changes require their own integrated-head qualification.

When explicitly enabled, it generates a Cartesian product of **Kc × IL × CL/RoC**, writes an isolated RORB .par per combination, launches RORB_CMD, parses the returned labelled hydrograph table, and ranks successful simulations by *correctly calculated* RMSE. It also reports NSE, signed mean bias, modelled/observed peak flows and peak times, and optional PyHMA scores and hydrograph PNGs.

### Editable settings and execution permission

Every operational input and default is exposed near the top of the script. Leave
`INSPECT_OUTPUT` and `SCORE_OUTPUT` unset for calibration; set one for the corresponding
offline mode. Choose either `OBS_COLUMN` or `OBSERVED_CSV` for comparison. Explicit CLI
mode and observation-source selections replace the corresponding editable choice.
Use `--calibrate` to override an editable report mode.

Calibration defaults to read-only preflight, even with valid input paths and
hydrograph labels. Launching RORB_CMD requires `--execute` or an intentional
edit of `EXECUTE = True`. `--no-execute` overrides that edit; `--dry-run` always
takes precedence over execution and prevents result writes. `--no-dry-run`,
`--no-plots` and `--no-hma` explicitly override their editable defaults.
Archived scoring never launches RORB and may write new results unless dry-run is
selected. The script is always noninteractive; `--no-pause` is retained for
CLI compatibility.

### Score archived output without running RORB_CMD

When command-line execution is blocked (for example by Windows application control), the original `.out` can
still be analysed using the **same scoring function** as a newly generated run. This requires no executable and
no `.catg` or `.stm` input. For the independently verified *Pilgangoora* 15/10/5 report only, the local
hydrograph summary identifies `Hyd001` as calculated and `Hyd002` as observed:

```powershell
py -3.14 .\ryan-scripts\RORB-python\rorb_calibrate.py `
    --score-output "Q:\model\historic_case.out" `
    --sim-column Hyd001 --obs-column Hyd002 `
    --output "Q:\model\calibration_review" --plots --no-pause
```

Replace the example output and input paths with local paths, and **do not reuse those column assumptions on
unverified models**. This creates a separate timestamped `archived_*` folder containing `metrics.csv` and
`hydrograph.png` (with `--plots`). Invalid columns or mismatched observation timestamps are rejected before
creating output folders. The archived single-case values reported by local validation are RMSE **95.12064 m³/s**,
MSE **9047.93614 (m³/s)²**, modelled peak **467.856 m³/s** at **5.75 h** and observed peak
**101.09 m³/s** at **11.5 h**. Use these as regression references, allowing for the archived report's numerical
precision. RORB_CMD executable output and working-directory behaviour are **not** validated by offline scoring.

For an external reference instead of a hydrograph column, replace `--obs-column` with
`--observed-csv "Q:\model\gauge.csv"` (columns `Time,Flow` by default), and explicitly confirm the time
reference and flow units. No automatic interpolation, resampling or unit conversion occurs.

### Local verification sequence

From the repository root, using the normal Python 3.14 installation:

1. Inspect the retained historic RORB output. This is read-only and does not invoke RORB:

   ```powershell
   py -3.14 .\ryan-scripts\RORB-python\rorb_calibrate.py --inspect-output "Q:\model\old_run.out"
   ```

2. Examine the original .par, .out, RORB_CMD version/manual and .catg/.stm to confirm the calculated/observed hydrograph mapping. **Hyd001 and Hyd002 are not automatically treated as modelled and observed.** The user or local agent must independently establish which series represents observed discharge (or export measured flow to a separate CSV).

3. Check the executable and inputs without running any simulation or writing files:

   ```powershell
   py -3.14 .\ryan-scripts\RORB-python\rorb_calibrate.py --catg "Q:\model\catchment.catg" --stm "Q:\model\event.stm" --rorb "Q:\tools\RORB_CMD.exe" --dry-run --no-pause
   ```

4. After verifying the columns, start with **one** combination and **one** worker:

   ```powershell
   py -3.14 .\ryan-scripts\RORB-python\rorb_calibrate.py --catg "Q:\model\catchment.catg" --stm "Q:\model\event.stm" --rorb "Q:\tools\RORB_CMD.exe" --kc 15 --il 10 --continuing 5 --sim-column Hyd001 --obs-column Hyd002 --workers 1 --execute --plots --no-pause
   ```

   **Column names above are illustrative, not verified as modelled versus observed.** Substitute the labels established in step 2. If the real observed flow is not a RORB output column, use an independently validated `--observed-csv` with matching Time and Flow values instead of `--obs-column`.

5. Review the generated parameter file, standard-output/error logs, discovered .out, extracted times and hydrograph plots against the archived results before expanding the sweep. The script expects exactly **one** .out file in each isolated run folder. If the installed RORB_CMD writes elsewhere or produces a different table layout, capture those results and amend the adapter rather than silently picking a file/column.

The input files are read from their existing paths, using `Path.absolute()` rather than dereferencing network-drive/junction paths. After execution opt-in, each fresh per-run directory receives byte-preserved `catchment.catg` and `storm.stm` copies. Its PAR uses those short relative names: the observed CMD build writes reports beside the catchment, so referencing shared original inputs would break output isolation. Dry-run and default preflight create no copies or result folders. RORB runs execute from the per-run directories under the configured `--output` parent (default: `rorb_calibration`); a timestamped batch folder prevents overwriting existing results. Each run contains the staged inputs, .par, RORB .out and log files. The batch contains `results.csv`; failures are included with errors, and the process exits nonzero if any run fails.

### Larger sweep

```powershell
py -3.14 .\ryan-scripts\RORB-python\rorb_calibrate.py --catg "Q:\model\catchment.catg" --stm "Q:\model\event.stm" --rorb "Q:\tools\RORB_CMD.exe" --kc 15:20:5 --il 10:20:5 --continuing 5:10:5 --sim-column Hyd001 --observed-csv "Q:\model\gauged_flow.csv" --workers 1 --execute --plots --no-pause
```

Ranges are inclusive `start:end:step` or comma-separated values; use decimal numbers freely. The example explicitly authorises 12 combinations. The default maximum is 1,000 combinations. Multi-process RORB operation is **opt-in** via `--workers`; use one process until concurrency, licensing and file isolation are proven. When using external observed CSV, `--obs-time` and `--obs-flow` select the exact named columns and times must match RORB's numeric time values without interpolation. No automatic conversion of units or time references is performed.

Live trials generate their CMD parameter files with PyRORB's published serializer. Install `pyrorb` if running
a copied script outside a ryan-tools installation. Archived inspection and scoring adapt the canonical
`pyrorb.rorb_readers` records without reparsing numeric rows. The dependency remains the bare `pyrorb` requirement.
Set `--loss-model 2` for IL/RoC and supply a dimensionless runoff coefficient between 0 and 1 with `--continuing`.
For loss model 1, `--continuing` is a continuing loss in mm/h. Optional `--hma` invokes the installed `vendor.PyHMA` from ryan-tools; `--hma-window` (time increments) and `--hma-weight` control scoring. PyHMA is not required for the default RMSE/NSE workflow.

### Limitations and local acceptance

- **Bounded native interface acceptance.** Windows/Python 3.14.5, installed CMD 6.44 and one archived 15/10/5 case
  passed with local copied inputs, one worker, complete report/metric equality and an identical archive-scoring PNG.
  Direct mapped/UNC native inputs, parallel licensing and optional PyHMA scoring remain untested. This is a workflow
  reproduction, not a claim that the parameter combination is a satisfactory observed-flood calibration.
- A labelled RORB column cannot on its own establish provenance. The Pilgangoora source was independently established;
  do not transfer its `Hyd001`/`Hyd002` mapping to another model without equivalent source evidence.
- The canonical reader rejects absent or multiple hydrograph tables, malformed numeric rows, non-finite values,
  unrecognised boundaries and invalid full documents, including malformed interstation loss records. Its explicit
  bare-table API retains the supported lowercase `end` fragment terminator. Printed Inc/Time labels remain unchanged;
  the adapter also rejects distinct exact clocks that collapse to the same float at the scoring boundary. Unsupported
  layouts require a synthetic upstream regression case based on authenticated grammar, rather than fallback parsing.
- A separate observed CSV is supported only when its series and numerical time steps exactly align with the model. No interpolation, lag correction or unit conversion occurs.
- PyHMA scoring is optional and may need numerical and version validation for the local Python/RORB versions.
- Success in synthetic tests does **not** establish hydraulic validity or agreement with the historic calibrated outputs.

Tests: `py -3.14 -m pytest tests/test_rorb_calibrate.py -q` (from the repository root). The calibration script remains
repository-only. Published-wheel calibration adoption and its zero-launch archive acceptance are recorded under
[reader adoption #346](https://github.com/Chain-Frost/ryan-tools/issues/346) and
[custody replay #348](https://github.com/Chain-Frost/ryan-tools/issues/348); retain their exact artifact gates.

## TUFLOW rainfall CSV to RORB STM

Use [`tuflow_bc_to_rorb_stm.py`](tuflow_bc_to_rorb_stm.py) to convert **TUFLOW
STEPPED rainfall** (simulation hours and **mm per previous interval**) into a
single-pluviograph RORB `.stm` DESIGN storm. It supports one file or a
critical-storm-table batch; the maintained entry point delegates processing to
`ryan_library.functions.RORB.storm_files` and
`ryan_library.orchestrators.rorb.storm_conversion`.

### Usage

```powershell
py -3.14 tuflow_bc_to_rorb_stm.py "D:\TUFLOW_MLGD\bc_dbase\GD08\rf_inflow\GD08_RF_01.00p00120m.CSV" --column "TP07_2030_SSP3-7.0" --output-dir "D:\RORB\stm" --dry-run --no-pause

py -3.14 tuflow_bc_to_rorb_stm.py --critical-storms "D:\critical_storms.csv" --bc-database "D:\TUFLOW_MLGD\bc_dbase" --output-dir "D:\RORB\stm" --dry-run --no-pause
```

For the batch table, the required column headings are `Model`,
`TUFLOW_AEP`, `TUFLOW_Duration` and `TP`, for example
`GD08,01.00p,00120m,TP07`. **Incomplete rows fail batch validation by default**,
to avoid silently omitting design storms. Pass `--allow-incomplete` to skip
incomplete rows with explicit warnings; even with this option, a batch with
no valid jobs fails. Invalid complete rows also fail the entire batch.
Malformed tables (missing/duplicate headings or extra cells) are rejected.
No files are written if preflight validation fails. A filesystem failure during
writing may still leave earlier files; the tool does not provide transaction
rollback. By default existing STMs are not overwritten.

Default paths are relative to the supplied `--bc-database` and
`--output-dir` respectively:

- Input: `{model}/rf_inflow/{model}_RF_{aep}{duration}.CSV`
- Output: `{model}/Storm_{model}_{aep_normalised}_{duration_minutes}m_{tp_lower}.stm`
- Rainfall column: `{tp}_{climate_suffix}`

Use `--input-template`, `--output-template`, `--column-template` and
`--climate-suffix` to support other directory layouts and climate columns.
Template outputs must stay inside the output root. Both preflight and writing
follow symlinks and Windows junctions **only for physical containment checks**;
ordinary displayed paths retain their original drive/path spelling. A linked
output directory that redirects outside the configured root is rejected, as is
an STM output filename that is itself a symlink. The output root itself may be
a symlink or junction intentionally selected by the user. Avoid changing
directory links while a batch is writing; filesystem mutations are not
transactional or immune to concurrent link changes.

### Rainfall increment interpretation

The CSV's `t=0` row is a boundary placeholder: its rainfall must be zero and
it is **not** written into the RORB interval depths. For a TUFLOW input with
times `0,1,2` and depths `0,5,10`, the RORB block is:

```text
0,2
Pluviograph 1
5
10
-99
```

The `0,2` line means two rainfall increments from the burst start (not three
timestamp records). Dry intervals inside the storm are retained. The default
`--terminal-zero auto` policy strips one **extra zero timestep** only where
the rainfall filename's nominated duration is exactly one timestep shorter
than the CSV time range. If the storm intentionally extends beyond the nominal
duration, use `--terminal-zero keep`. Use `drop` to explicitly exclude one
final zero for non-standard filenames, only after reviewing the CSV. No other
rainfall values are silently removed. Inputs with negative depths, a nonzero
time-zero value, non-uniform steps or mismatched named durations are rejected.

### Import a PyRORB STEPPED export

Use the original CSV written by PyRORB's `export_tuflow_rainfall` with
`kind="gross"`. Its `Time_hours` header identifies elapsed hours and the
selected `Catchment_mm` or `Subarea_<label>_mm` column contains millimetres
assigned to the interval ending at each timestamp. Select a single column
whose rainfall is appropriate across the whole model. The converter applies
the same depth spatially everywhere in the RORB storm.

Verify gross rainfall against the source and export receipt before passing
`--gross-rainfall` (Python API `gross_rainfall=True`). Gross and excess
exports share the same headers. RORB applies the receiving model's configured
losses to the imported gross rainfall. Keep the source and receipt with the
approved event's AEP, duration, temporal pattern, climate scenario and loss
convention. Supply the event's model and output filename explicitly if the
source path and column do not provide them.

When a `Time_hours` CSV ends dry and its filename does not encode the storm
duration, compare the ending timestamp with the approved duration and check
`trailing_zero_added` on the export receipt. Use `--terminal-zero drop` for
an added dry tail or `--terminal-zero keep` for a dry last storm interval.
For example, the following command preflights a verified 60-minute gross
export with an added zero after the event.

```powershell
py -3.14 tuflow_bc_to_rorb_stm.py gross.csv --column Catchment_mm --gross-rainfall --terminal-zero drop --model-name QA --output-name Storm_QA_01p_60m_tp07.stm --dry-run --no-pause
```

Use the same column through `--column-template` in batch mode. Apply
`--gross-rainfall` only to a batch whose selected exports are verified gross.

### Simulation horizon

The default `--run-increments` is **200**, matching RORBwin 6.52's documented
simulation default. This **does not guarantee** the computed runoff hydrograph
recedes within that period. Increase it after checking the model runoff tail.
RORBwin 6.52 documents an **upper limit of 2,000 increments** for reading an
existing storm. The converter rejects run lengths beyond that limit and run
lengths shorter than the rainfall burst.

### Verification and limitations

- The generator supports **one rainfall burst, one pluviograph and uniform
  spatial rainfall**. More complex patterns and ARR data are not added
  implicitly.
- Regression tests assert the complete rainfall interval sequence and full
  generated STM text, not just total depth, to catch the historic off-by-one
  issue. The included fixture is synthetic. Both CLI modes have also been checked against an original public
  PyTuflow ARR rainfall export, including the depth in every interval. See the
  [validation record](../../docs/work/2026-11-28-rorb-storm-conversion.md) for the reference data and native acceptance status.
- Test a generated storm against a known RORBwin 6.52 reference model before
  relying on the output for design. Native execution of RORB is not part of
  the Python tests.
- Documentation sources: *RORB Version 6 User Manual* (Laurenson, Mein and
  Nathan, 2010), §3.2 p.28 and Table 5-2 pp.56–57; *RORBwin v6.52 release
  notes* §1.8 pp.29–30; *RORB_CMD documentation* (based on 6.31);
  [TUFLOW Classic/HPC 2026.0 §8.4.3.1.1](https://docs.tuflow.com/classic-hpc/manual/2026.0/TwoDBoundaries-2.html).


## RORB OUT to TUFLOW rainfall CSV

The historical [extract_rainfall-to-TUFLOW.py](extract_rainfall-to-TUFLOW.py) copied-script path
still supports the original no-argument editable row-range batch and `*_Rainfall.csv`
presentation output with source/row metadata. Its legacy initial-bin combination and
coercion of malformed numbers to zero are retained for compatibility only. **Do not use
those presentation CSVs as qualified TUFLOW STEPPED boundaries.**

For example, three printed subarea depths of 3, 0.25 and 1.25 mm starting at 0.250 h
with 0.125 h increments produce different clocks. The presentation combines the first
two values at 0.375 h and ends at 0.625 h. The boundary writes 3 mm at 0.375 h,
0.25 mm at 0.500 h and 1.25 mm at 0.625 h, then a zero at 0.750 h. PyRORB requires
a complete valid section for this export and rejects malformed depths.

For a new metric boundary, use the published PyRORB exporter explicitly with a release that provides
the canonical `pyrorb` import namespace and this API:

```powershell
python extract_rainfall-to-TUFLOW.py --boundary event.out event_boundary.csv --kind gross --column Catchment_mm
python -m pyrorb.tuflow_rainfall event.out event_boundary.csv --kind gross --column Catchment_mm
```

The copied script passes arguments to PyRORB unchanged. Repeat `--column Subarea_A_mm`
and other explicitly selected source columns for spatial rainfall; `--kind excess`
selects printed rainfall excess, not gross rainfall. Use `--section` for an explicitly
identified ambiguous kind and `--exact-step-hours` only with a caller-established source
clock that agrees with the complete printed OUT clock. See `--boundary --help`.

The boundary CSV has a single header `Time_hours` plus canonical depth columns, preserves
every printed interval on its right edge, adds the boundary zero anchor and a dry tail
where needed, and refuses overwrites. Printed report totals remain separate from the
sum of rounded interval depths. No native solver is launched; correct TUFLOW polygon/site
mapping and model/loss settings are still the caller's responsibility. The legacy
presentation workflow is intentionally not reimplemented using the stricter API because
its row selection, adjustment and output contract are different.

Python callers can use `pyrorb.tuflow_rainfall.export_tuflow_rainfall` directly.
The bounded native RORBwin/TUFLOW qualification is documented in
[PyRORB #249](https://github.com/Chain-Frost/pyrorb/issues/249#issuecomment-7241265594).
