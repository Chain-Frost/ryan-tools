# WP11 — fixture contracts and measured PO scalability

| Field | Value |
| --- | --- |
| Status | #228 closed. #229 resource scaling and #529 retained-cache refresh/active-reader qualification remain open |
| Owner | WP11 implementation / maintainer |
| Created | 2026-11-08 |
| Updated | 2026-12-26 |
| Next review | 2026-12-27 |
| Baseline | #251 feature branch fix/tlf-hyphenated-variables-239 at dc6d74455e092d3611b975f0fc3975a977578ecc |
| Tracking | [WP11 in #240](https://github.com/Chain-Frost/ryan-tools/issues/240), [fixtures #228](https://github.com/Chain-Frost/ryan-tools/issues/228), [scalability #229](https://github.com/Chain-Frost/ryan-tools/issues/229) |

## 2026-12-22 — RT7-A and C, selected PO and Q CSV reads

In [#497](https://github.com/Chain-Frost/ryan-tools/pull/497), `process_file` with selected PO locations checks record widths and
streams input batches. The full selected series and the current batch still consume memory.
Whole-source rejection counts, dry levels, output order, source locations and row offsets
remain part of the contract. Q stability checks now read only requested channels alongside
the descriptor and clock for standard headers. Direct processor diagnostics remain available.
This implements reader work assigned upstream by the
[Improvement Opportunities register](https://github.com/phantom-branch/improvement-opportunities/blob/main/docs/improvement-register/active-work-links.md)
under IMP-065 and IMP9-A/B. No additional engineering review tools are needed there.

Linux CPython 3.12.16 and pandas 2.2.3, 15,000 rows by 80 flow channels, selecting one channel,
produced exactly equal frames. Peak traced allocations during processing fell from 78,442,405
to 32,933,593 bytes. These are in-process allocation measurements, not RSS or network timings.
A second synthetic case used one run with 2,881 samples, 100 locations and Q/H/V, selecting 20
locations. Separate processes returned identical 172,860-row frames. Linux peak RSS was
195,268 KiB with full diagnostics and 157,176 KiB with batches. No SMB timing was measured.

The initial hosted run exposed a dashboard test that mocked a DataFrame for a nonexistent file.
Two tests now use real temporary CSVs to exercise the width check and batch reader.
140 focused checks passed, including four combined HU/HD fixture checks. The installed wheel
also matched all 181 EG02 timestamps and values per structure side with small batches.
50 focused checks passed separately under pandas 3.0.3. Ruff, strict Pyright,
logging policy and a verification wheel passed. Review hosted CI before merging.
Keep #229 open for unfiltered expansion, very long individual series and workstation SMB/RSS
checks below. The existing native reader gates in #236 and #237 remain unchanged.

## 2026-12-20 — Current PO processing and remaining checks

[#433](https://github.com/Chain-Frost/ryan-tools/pull/433) streams one PO source at a time.
[#441](https://github.com/Chain-Frost/ryan-tools/pull/441) batches sampled reductions after parsing.
The 65,536-row target keeps a location together even if it exceeds the target. The PO reader still
parses and expands the selected data for one whole file. Snapshot restoration loads the collection.

On a prebuilt 120,000-row frame with eight locations, the peak incremental allocation traced during
reduction fell from 16,744,581 to 8,962,103 bytes with identical results. This comparison excludes
CSV parsing and process-wide memory. Keep the original benchmark as historical evidence.

Follow the [workstation handoff](https://github.com/Chain-Frost/ryan-tools/issues/240#issuecomment-7888075592).
For #229, use the installed wheel on representative inputs with many locations and a single long
location. Record source dimensions, selected columns, peak process memory, time, dependency versions
and exact event and summary comparisons. On a disposable SMB destination, verify no overwrite,
cleanup after a late failure, and source freshness. Report results on #229 and #240. Preserve source
health checks before considering earlier filtering. #228 is closed. The older fixture planning
sections below describe previous milestones.

## 2026-12-20 follow-up — ensemble and flow regime report readback

The public POMM workflows now have numerical checks from discovered CSVs through workbook and Parquet readback.
Six synthetic runs span two durations. The checks distinguish zero flow, signed extrema, a fully dry water-level
event, a partially usable population and a deliberate location-filter skip. POMM flow and RLL Qmax share a
location label and retain separate groups. The mean and upper median select different governing flow runs,
and their workbook rows must retain the source run and file as well as duration and TP counts.

The bounded fixture manifest now covers the archived `EG02_013_1d_CF.csv`. Its paired Q/CF culvert export checks
181 samples with time in simulation hours for `FC01.1_R` in Excel and Parquet, including a blank CF code at zero discharge.
The workbook data dictionary describes CF as a categorical channel flow regime. See the
[report tests](../../tests/orchestrators/tuflow/test_fixture_report_invariants_228_236.py).

These are hosted parsing and report checks for [#228](https://github.com/Chain-Frost/ryan-tools/issues/228) and
[#236](https://github.com/Chain-Frost/ryan-tools/issues/236). Dedicated NetCDF/GPKG time-series consumer parity,
native filesystem acceptance and the remaining #228 format/version cases require separate evidence.

## #228 follow-up — enforce the bounded fixture contract in broad smoke testing

The first-stage fixture manifest lists eight explicit outcomes, including the reproduced
`EG01_007.tlf` false-negative. The broad `test_smoke_process_all_files` previously warned
rather than failed when a supported file was rejected, and accepted processed-but-empty
results. It now calls the same test-only assertion as the focused fixture gate and
requires every declared fixture to appear in registered discovery. Supported fixtures
must retain their expected rows, columns and independent pinned values; malformed,
empty and unsupported fixtures must not report processed/stale rows. Four synthetic
mutation cases exercise rejected, empty, misidentified or stale results.

This **does not** upgrade every registered file to supported status: unclassified inputs
still produce bounded diagnostics rather than speculative acceptance. Remaining #228
work includes modern/legacy/large/encoded/truncated fixture variants, wider POMM and
partial-ensemble report readback, explicit per-script capability/installed/MCP inventory
and applicable Windows acceptance. WP04 owns processor-level #219/#220/#223 changes.
#229's full-scale resource evaluation and optional Dask decision are explicitly deferred.

Validation at creation: Python 3.13 syntax checks of the changed sources only;
Windows 3.14 hosted fixture-data tests and strict type/lint checks are required on
the PR's final revision. No production, snapshot, fixture, solver or `main` changes.

## Delivery scope and ownership

This first WP11 delivery implements a bounded, executable support/fixture matrix and a deliberately safe reproducible
PO performance harness. It does **not** modify library processors, selection logic, plot code, raw data, dependency
pins, CI jobs or the current parent PR. Follow the [processor development contract](../../ryan_library/processors/tuflow/README.md)
and [benchmark usage guide](../../repo-scripts/benchmarks/README.md).

Fixture-contract cases are in tests/processors/tuflow/fixture_contract_wp11.json with four mutually exclusive outcomes:
**supported** (must process and provide independent expected rows/columns/values); **empty** (known empty source,
must not be counted as processed); **unsupported** (known outside a documented model/format convention, must not be
reported as successfully processed); and **malformed** (known bad or missing required records, reject safely).
Unlisted fixtures are not newly accepted or excluded by this bounded contract. The former broad robustness smoke check
still tolerates warnings for some unclassified failures; its complete replacement is open under #228.
Every manifest entry has a reason, exact basename, provenance from the pinned example-model or prior issue evidence.

The previously permissive TLF snapshot test now calls the actual production BaseProcessor for each main .tlf and
requires exact membership against the pinned snapshot. It does not regenerate an observed baseline, copy a separate
parser or silently ignore newly added files. This tests regression against pinned output, not independent proof that
all hydraulic fields are correct. The PO synthetic regression exercises real processor factory → per-location filter
→ ProcessorCollection.po_combine → ExcelExporter and file readback, including signed and zero discharge, hour timestamps,
variable identity and raw run-code preservation; optional Parquet also receives a source-value roundtrip.

## Bounded format/consumer matrix

| Product / consumer | Selected first-stage contract | Not demonstrated or separately owned |
| --- | --- | --- |
| Main TLF log, production log processor | Complete pinned main-log snapshot membership and expected numerical/status fields | Other header encodings/truncation, all workflow wrappers and independent source fidelity |
| 1D Q, H culvert files / public processors | Pinned EG11_001 Q/H result processing, field membership; channel and full run-code conventions | N1/N2 general network interpretation (issue #221), missing/invalid sample and lifecycle (WP04 #219/#223) |
| PO point-output CSV / processor, collection and exporter | Real two-line header, H/Q/V, hourly Time, independent numeric values and L001 location filtering | PO QA and processor error classification (WP04); plotting and distinct Parquet plot cache (WP10 #225) |
| POMM / selected TP summaries | Existing separate WP03 delivery within #251, source-specific maxima and TP provenance contract | Broader missing/dry populations and closure stats (WP09 #215) |
| Selected reporting points/lines/regions | WP12 _RLP_H/_RLP_Hmx, _RLL_Q, _RLR_Vol/_RLR_Volmx and their independent source times | Unselected SQ/SHmx and native container families; no claimed read-I/O or peak-RSS saving |
| GPKG/DBF ccA; EOF | Specific explicitly empty or missing-section examples remain unsupported/invalid | Blanket support for every suffix or all native formats (WP05 coordination) |
| Performance against caches and alternate libraries | No new cache or reader implementation in WP11 | HDF (WP05), plotting Parquet (WP10), Dask (defer until measured) |

Neither #228 nor #229 is complete. These matrix rows do not certify all data variants or consumers.

## Reproducible workload, outputs and safeguards

The full generator creates 5 AEPs × 6 durations × 10 TPs = **300 distinct runs** with **100 locations** and H/Q/V.
One-minute timestamps cover 0 through 2,880 inclusive, **2,881** samples. The corresponding tidy PO record totals are
**259,290,000** for all locations and **51,858,000** for the selected 20 locations.
Time, Value and AbsValue as three float64 columns represent only a theoretical numeric payload lower bound of
**6,222,960,000** and **1,244,592,000 bytes**, excluding pandas indices, object/category metadata, extra columns and
temporaries. Do not treat this as a safe peak-RAM allocation.

repo-scripts/benchmarks/benchmark_po_workload.py defaults to **two runs, six locations, 121 timestamps** and a two-location
selection. It generates real PO-style CSVs with deterministic values, zeros and signed discharge; uses actual POProcessor;
compares full versus selected and retained-series versus summary products for serial and process-pool execution. Summaries
retain one exact per-run absolute-peak row per location/variable, not an ensemble/closure statistic. The serial retained
series calls ProcessorCollection.po_combine; other cases are explicitly identified as pandas concat or DataFrame IPC.
The manifest records environment/pandas and the installed ryan-tools distribution identity, physical processor
import paths and source Git revision where available, actual generated/export bytes, planned retained-output disk
reservation, fixture-generation plus processing/aggregation/export/total wall time, row counts, and optionally 50ms
**sampled** parent/worker/combined RSS. After each measured export, the benchmark independently reads the generated
source CSV (not the POProcessor DataFrame), compares exact per-run/location/type absolute-peak values and timestamps
for summaries, selected keyed signed-value/time samples for retained series, and streams the CSV/Parquet export back
to check row counts, missing columns, duplicate keys and numerics. Validation time is recorded **outside** the measured
parse/aggregation/export stages, with an explicit per-case fidelity PASS or failure.
These samples are **not** OS-confirmed peak or working-set maxima. No controlled cold filesystem cache, UNC/SMB I/O
counter, selected-reader byte reduction, partitioned-memory baseline, optional Dask, exact peak-time parity or solver
run is claimed.

The full 300-run profile requires **both** PROFILE="full" and ALLOW_FULL_WORKLOAD=True and available disk. Before
generating fixtures, an intentionally conservative allocation includes wide input files and every enabled retained
summary/series export for both serial and parallel cases (512 estimated bytes per long row, plus safety factor).
Another free-space guard runs immediately before each individual export. Estimates do **not** guarantee actual
filesystem capacity; actual sizes and safe failure are still audited. Full-series cases whose three-column numeric
lower bound exceeds MAX_FULL_SERIES_NUMERIC_GIB are explicitly **NOT RUN**. The generated
source and report destinations are new and never silently overwritten. Full workload generation still requires an
independently approved RAM/disk/time budget; do not run it by default.

## Validation and delivery (2026-11-08)

Historical first-delivery isolated Linux scratch worktree (Python 3.13.5, **not** Windows 3.14):
- PASS: pytest -q tests/benchmarks/test_benchmark_po_workload.py — **7 passed** (exact 300-grid dimensions,
  inclusive timesteps, source values, zero/negative discharge, unique names, overwrite refusal, RAM gate, source-key
  export/peak-time validation with deliberately corrupted values/time, header drift and full retained-output disk budget).
- PASS: Python compilation of new script and tests, and JSON syntax validation of the fixture manifest.
- NOT RUN **at this historical stage**: pinned real processor fixtures, end-to-end benchmark, Ruff,
  strict Pyright, documentation checker, installed wheel, native Windows/SMB and CI. The container has no
  Python 3.14, source checkout, pinned test-data submodule or network Git remote; source files were authored on an
  isolated local scratch worktree and delivered through the GitHub connector into a **separate child branch**.
- No licensed engineering solver was executed. The synthetic generator tests are not representative end-to-end
  benchmark results and do not justify performance promises.

## Exact Windows 10 / Python 3.14 local-agent handoff

Use a **separate worktree at the exact child PR head**, initialise **only** tests/test_data, and use the repository's
normal Windows Python 3.14 environment, reduced CI configuration and accepted vendored PyTuflow wheel. Do not touch
main or the consolidation branch. Never initialise or inspect unsorted and never enable a solver or full 300-run profile.
Record Python, pandas, NumPy, psutil, PyArrow, pinned submodule SHA, OS and filesystem.

~~~powershell
git submodule update --init tests/test_data
py -3.14 -m pytest -q tests/benchmarks/test_benchmark_po_workload.py tests/processors/tuflow/test_fixture_contract_wp11.py tests/functions/test_parse_tlf_real_world.py
ruff check repo-scripts/benchmarks/benchmark_po_workload.py tests/benchmarks/test_benchmark_po_workload.py tests/processors/tuflow/test_fixture_contract_wp11.py tests/functions/test_parse_tlf_real_world.py
ruff format --check repo-scripts/benchmarks/benchmark_po_workload.py tests/benchmarks/test_benchmark_po_workload.py tests/processors/tuflow/test_fixture_contract_wp11.py tests/functions/test_parse_tlf_real_world.py
pyright --level error --pythonversion 3.14 repo-scripts/benchmarks/benchmark_po_workload.py tests/benchmarks/test_benchmark_po_workload.py tests/processors/tuflow/test_fixture_contract_wp11.py tests/functions/test_parse_tlf_real_world.py
py -3.14 repo-scripts/benchmarks/benchmark_po_workload.py
py -3.14 repo-scripts/check_documentation.py --links-only docs/work/2026-11-08-wp11-fixture-benchmarks.md repo-scripts/benchmarks/README.md docs/README.md docs/work/README.md
~~~

The benchmark writes to wp11-po-benchmark-output; choose an unused disposable local directory or safely remove only
owned outputs after review. Check the manifest per-case counts, numerical/time/provenance assertions, output bytes,
sampled RSS and first exception stack. Separately run the same **scaled** code against an installed wheel/copyable
wrapper only where relevant; distinguish source from wheel. Report failed, skipped and not-run cases exactly. If the
real TLF/PO suite disagrees with a pinned fixture, diagnose reader vs snapshot vs fixture—**do not rewrite the expected
snapshot to make it pass**. Do not run the multi-GB full profile or native UNC/SMB campaign without owner approval.

## Next action

1. Fix any exact-head hosted Windows Python3.14 formatter/typing/fixture incompatibilities, rerun only affected focused
   checks and preserve existing independently printed expectations.
2. Request/reconcile Codex review, post precise evidence to #240/#228/#229, and keep child PR draft until relevant gates
   are complete. Do not close either issue or integrate into #251 without explicit instruction.
3. With separate approval, collect representative full/selected native storage measurements; compare bounded pandas/
   partitioned Parquet with the baseline before deciding if Dask adds value. Coordinate PO validity with WP04, TP
   statistics with WP09, HDF with WP05, plot cache with WP10 and native PyTuflow data with WP12.


## Independent Windows acceptance — 2026-11-08

Original child head `6faa6a53cc272c3d9020a54056e5c8bf42f26604`; separate detached worktree.
Windows 10 19045, normal Python 3.14.6, pandas 3.0.5, NumPy 2.5.3, psutil 7.2.2, PyArrow 24.0.0;
NTFS. Only tests/test_data initialised, pinned d2dae3ecf9a7ed306e1340de54a8d12ca9f53f58.
Accepted PyTuflow 1.3.0 wheel from immutable source 887534ea8c15b80d185a38a7ead1d42ab42a7167
verified with repo-scripts/vendor_pytuflow_wheel.py, SHA256
4bfcd24734349f9e0dcf60776ee06a2e17953ac342f40e3611b0e2aae33b30e3; installed into an external
temporary target for these checks, without replacing the global environment.

Requested focused pytest: 18 passed, zero skips, including genuine fixtures and exact TLF snapshot
membership/values. No expectations or snapshots changed. Initial lint/format/Pyright failures were
confined to new benchmark/test code. Removed unnecessary pandas casts, typed the test observations,
narrowed PyArrow's incompletely typed batch boundary, expressed damaged-time test as a scalar update,
used yield from, formatted one assignment, and documented narrow complexity allowances to keep timed
stage guards and the independent validation pass together. Ruff and strict Pyright now pass.

Default invocation first used installed wheel 26.11.8.8 (its manifest reports that origin accurately).
Separate source-tree runs explicitly import this worktree, with accepted PyTuflow target, and copied
benchmark runs import installed 26.11.8.8 from site-packages outside checkout. Both CSV and Parquet:
eight cases each, all fidelity PASS (32 cases total across source and installed comparisons).
Two runs, six/all or two/selected locations, three variables, 121 timestamps; series counts
4,356/all and 1,452/selected; per-run peak counts 36/all and 12/selected. Actual generated input
54,082 bytes per run set; source independently checked values and exact peak times outside timing.
Manifests contain per-case output bytes, timing components and 50 ms sampled RSS. No speedup,
read-I/O reduction, true high-water RSS or controlled cold-cache claim is made. The full grid is
NOT RUN; full-grid dimension tests do not generate that workload. No native UNC/SMB campaign.

Evidence, copied runner and source/installed CSV/Parquet manifests: E:/Github/wp11-native-evidence/.
Publish scoped repairs and this record together, then verify final-head CI/review. #228/#229 remain
open and broader support/scalability acceptance remains incomplete. No solver, dependency-policy
change, snapshot rebaseline, parent/main merge or release.

## Parent reconciliation — 2026-11-08

Accepted native Windows source and installed-wheel evidence: [PR #285 report](https://github.com/Chain-Frost/ryan-tools/pull/285#issuecomment-6722107028), original child `c04e288b5b6ad9384081e4d17accfb0eeb30dd51`.
Reconciled with parent #251 `2a2530dd18f5d8e3146a911ab2ac2d9be01b401f`, preserving unrelated parent changes. In
`tests/functions/test_parse_tlf_real_world.py`, the WP11 public `BaseProcessor` and full pinned
snapshot membership gate remains strict; WP01 #231's **twelve explicitly listed** new diagnostic fields
and #224's `EG05_018.tlf` archived `Model_Start_Time=-72.0` are retained as the sole expected
extra-field allowances. All existing pinned fields must match and other unexpected keys fail.
No source snapshot or fixture expectations were rewritten.

The work indexes use entries distinct from the independent WP10 insertion to avoid overwriting
concurrent plotter documentation. Exact parent-reconciled head CI and review remain required.
The complete 300-run profile, cold-cache I/O, OS peak RSS, optional Dask, partitioned data and
SMB/UNC acceptance are **NOT RUN**. Both #228 and #229 remain open pending broader scoped work.

## WP10 parent adoption — 2026-11-08

The first-stage WP11 fixture and scaled benchmark implementation was rebased by a
non-force two-parent reconciliation from child `47e6bd31bcfab592a01aab6ebfff4aa2bf38c690` against draft
feature-parent #251 after accepted WP10 integration at `9e75568cf5ad09c50317043468fc5ea942ea172c`.
The parent contains reviewed WP09 closure and WP10 source-provenance plotting
changes, which are preserved exactly. WP11 edits only the existing nine
fixture/benchmark/documentation files; the two documentation indexes retain
all new WP09 and WP10 rows.

The independent Windows 10 native evidence applies to earlier WP11 functional
content; the reconciled head requires its own hosted Windows Python 3.14
CI and review before it is merged into draft #251. Neither the full 300-run
workload nor live SMB, peak-RSS, cold-cache, Dask or partitioned-output
engineering acceptance is claimed. #228/#229 remain open.


## RT2-F — 2026-12-02 performance implementation checkpoint (#229)

Refreshed baseline: `575409ad2a3f0be69ebdd052b54b8fd4aeec2480` (main), branch
`perf/issue229-tuflow-processing`. The historical POMM accumulated DataFrame reconstruction was already fixed on
main. This candidate instead bypasses a second duration grouping in the already duration-specific POMM group,
retains the shared deterministic finite-member/upper-middle/nearest-mean rules, and removes a redundant sort for
global numeric range. No closure algorithms, exporter publication or dependency changes.

- POProcessor still performs full-width source health validation: rejected counts and known usable/unusable
  locations historically cover the whole input, even when selecting one location. It now avoids an extra raw copy,
  creates long rows only for selected locations, retains original sorted row positions and numeric promotion, and
  keeps dry-level sentinel and source metadata semantics. A finite-numeric fast path avoids unnecessary
  rejection-string masks. Unselected columns must still be validated; this is not a claim of selected-only ingestion.
- Peak/stability QA already diagnoses selected series. Its two-row header identifies the required time and
  measurement/location columns before `read_csv(usecols=...)`; whole-source record-width and time checks remain.
  The default PO processor's full-source counts are not redefined as selected-only counts.
- The common processing API accepts an optional positive `max_workers` cap. In the non-dashboard path an
  explicitly capped pool processes ordered windows of at most twice the worker count. Default scheduling is
  unchanged pending comparative throughput measurements. The result collection still retains all successful
  frames; no bounded full-series export or memory-budget guarantee is implied.

### Limited parser-stage experiment (not full production validation)

Scratch reproduction of the changed parser/cleaning algorithms (not an imported repository checkout), Python
3.13.5, pandas 2.2.3, NumPy 2.3.5, Linux x86_64 container on AMD EPYC 9V74, five visible logical CPUs.
One deterministic 4,456,691-byte synthetic PO CSV: 100 locations, H/Q/V, 2,881 timestamps, selected every fifth
location in the 20-location case. Three alternating fresh-process repetitions; already-generated file, filesystem
cache uncontrolled, one serial process, no metadata attachment, IPC or export. RSS is Linux process high-water RSS
including interpreter and imported libraries, not aggregate multi-worker memory.

| Case | Median wall old / candidate (s) | Median parser stage old / candidate (s) | Peak RSS median old / candidate (MiB) |
| --- | ---: | ---: | ---: |
| 20 locations (172,860 rows) | 2.138 / 0.479 | 1.874 / 0.346 | 267.5 / 188.1 |
| 100 locations (864,300 rows) | 1.901 / 0.831 | 1.752 / 0.686 | 267.5 / 253.3 |

The scratch comparison asserted complete DataFrame values, dtypes, sorted index and order for both one-file
populations, plus five small mixed-source selection cases including dry, negative, zero, duplicate headers and
invalid observations. A separate scratch check compared full and projected two-row QA reads.
The measured wall-time factors (4.46x selected, 2.29x all) are confined to that reproduction; do not extrapolate
to production, the complete 300-run workload or Windows/SMB. No repository checkout, hosted test, native wheel,
POMM timing or aggregate/export qualification was performed in that experiment.

### Acceptance and next action

Run the repository's existing exact-source/wheel benchmark
(`python repo-scripts/benchmarks/benchmark_po_workload.py`) on separate baseline/candidate checkouts with matching
versions, inputs and settings. Retain both manifests, real-fixture regression results, and source identities.
Use focused PO processor, WP04 source health, POMM and QA checks and the bounded-pool regression in ordinary
Python 3.11 CI. Keep full workloads outside routine CI. The full workload requires deliberate disk/RAM approval
and the script's existing guards; report skipped cases rather than silently increasing limits.
Remaining: actual cold/warm cache and independent phase/IPC/CPU measurements, production full-series partitioned
aggregation/export with RT2-C, summary-only pre-expansion reductions for consumers requiring that product, and
optional alternative execution comparison. Coordinate closure integration with RT2-G (#92); do not sort chronological
intervals. Dask remains unadopted pending demonstrated benefit. No merge or release without RT2-A/#240.

## 2026-12-20: TLF version, truncation and retry fixture contracts (#228)

The public processor and log-summary tests exercise synthetic modern `Final Times` and 2016-era
`SIMULATION SUMMARY` footers with UTF-8 and Windows-1252 logs, both whole-file and >10 MiB
bounded-tail reads. The legacy fixture intentionally omits cumulative mass error rather than
inventing a zero; both formats preserve the emitted timing, run identity and signed model clocks.

Using actual disposable files (not mocked parser calls), the same processor is retried after
a complete log is replaced with a truncated footer, then removed, then restored. The dashboard
reports OK, SKIP, FAIL and OK respectively. A failed retry cannot retain earlier rows, and a
successful retry must reproduce the original output. No production parser, source snapshot,
dependency or calculation changes are required.

Linux CPython 3.12.16/pandas 2.2.3 source-overlay validation at main `2fa7e069`: the complete
metadata test module passed 41 cases (eight additional cases) in 24.50 s. The three key TLF
implementation modules were checked against their GitHub blob SHAs; the remainder of the
overlay is not a complete verified source checkout. Ruff format/lint and compilation passed.
Strict typing and complete pinned-source verification are delegated to hosted PR checks;
local Pyright is unavailable. No native Windows/SMB, licensed application or full-suite
qualification is claimed. Keep #228 open for remaining fixture and independent report-oracle work.

## 2026-12-20 — File-count bounded PO export and sampled reduction (#229)

The new `bounded_po` Python API processes one input CSV at a time using the
existing selected-location parser, retaining complete within-file source health.
`export_po_parquet` streams each processed frame into an existing-format sealed
Parquet directory; the shared stream writer stages each member and its source
fingerprint, rechecks hashes/source freshness, then atomically publishes the new
directory without overwriting. No combined full-series frame or central processor
collection is required. Failure or cancellation cleans the owned staging
directory and leaves existing outputs intact.

`build_sampled_po_closure_tables` reduces each input file before collecting
event-threshold records, rejects duplicate event groups across different inputs,
and uses the existing exact ensemble summary. Finite negative/zero thresholds
and threshold repetitions are preserved; NaN/infinity are refused. Legacy
parallel report defaults and chronological interval/annualisation workflows
remain unchanged. No alternative dependency or repeated performance benchmark
was added at maintainer direction. A single CSV is still fully parsed;
this is bounded file-count processing, not a fixed byte-budget or pre-expansion
summary calculation. Compact event tables and manifest memory continue to grow
with the population; full bundle restoration remains collection-based.

Fixture tests cover all/selected-location exact frame round trips, sampled
raw-and-summary equality, released previous processor references, late failure,
interruption, freshness, no-clobber, empty selection and duplicate/nonfinite
input refusal. See PR validation for exact test/environment receipts. Native
Windows/SMB acceptance and full-scale resource measurements are not claimed.

Linux CPython 3.12.16, NumPy 2.3.5 and Arrow 26.0.1: the focused suite
passed 77 tests with one existing platform-dependent skip on both pandas
2.2.3 and 3.0.3. Three heterogeneous snapshot tests initially failed under
pandas 2.2.3 before the fix, and reproduced unchanged on the verified main
wheel: shallow copying a DataFrame then assigning its column-axis name
mutated the original shared Index. Assigning a new axis corrects the shared
portable writer; an explicit source-axis invariance assertion now passes.
Ruff format/lint and compilation passed. The prior TLF test PR #424 is merged
and issue #228 is closed.
