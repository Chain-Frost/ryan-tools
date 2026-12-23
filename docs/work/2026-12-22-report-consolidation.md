# Report and configuration consolidation

| Field | Value |
| --- | --- |
| Status | Incremental adoption, with separate validation for each pull request |
| Owner | ChatGPT |
| Updated | 2026-12-23 |
| Next review | 2027-01-05 |
| Next action | Track remaining engineering evidence in #406, workflow adoption and performance measurements in #518, and PDF destination handling in #517. |

## Report checks, 2026-12-23

The work references below follow the RT24–RT26 engineering review. The parallel
[peak and input review](https://github.com/Chain-Frost/ryan-tools/pull/528)
uses separate numbering. Its shared selection, TP membership and single-sort
implementation covers RT24-B, RT25-C and RT26-A here.

- RT24-B and RT25-C. Keep lower and upper choices distinct at adjacent numeric
  midpoints. Resolve missing text TP labels from numeric IDs. Retain source
  paths when basenames coincide. Report the discharge source on culvert peaks,
  preserving independent maxima from other files in the same run.

- RT24-C. Validate RORB thresholds at both entry points, calculate before
  writing and stage the four raw outputs together. Preserve index-free gzip
  Parquet. Existing files are protected against same-minute and concurrent
  publication. A late publication error identifies any files already published.
- RT25-B. Store imported text literally in peak, PO stability and closure
  workbooks. Preserve Parquet and automatic fallback. Record common POMM
  coverage assumptions across policies. The engineering review, culvert
  audit, regional comparison and peak writers share streaming saved-cell checks.
  Each report retains its own tolerances and layout checks. Continue native
  workbook and project review under #406 and workflow adoption under #518.

## Delivered interfaces and review boundaries

- RT17-A/B and RT18-E. [Report workflows](https://github.com/Chain-Frost/ryan-tools/pull/516)
  share typed settings, relative path handling, report publication details and file outcomes.
  Sixteen TUFLOW operations have descriptive names. The GDAL operation is
  `generate_flood_extents`. Copied scripts can continue importing `main_processing`.
- RT17-C and RT18-B. The [TUFLOW guide](../../ryan-scripts/TUFLOW-python/README.md)
  explains how to compare named policies against the same culvert or POMM data.
  Preserve median presets and keep raster work coordinated with #356 and #119.
- RT17-D/E and RT18-D. [Engineering evidence](https://github.com/Chain-Frost/ryan-tools/pull/514)
  shares numeric checks, staged CSV publication, streamed file fingerprints and
  design criteria records. Crossing and floodway project readers share primitive
  field validation. Hydraulic bounds and result schemas remain domain-specific.
- RT17-F. Keep the PFS profile with its formation and chainage offsets, the RFFE
  replay script and RORB Opt2 with its distinct filename grammar and exported columns.
  In a synthetic CAD comparison, two unit squares with gap 0.08 and tolerance 0.05
  joined during serial buffering but remained separate with chunk-local buffering.
  Retain both behaviours pending representative acceptance. The two PDF utilities
  edit different layers, forms and pages. Track collision risk separately in #517.
- RT18-A. [Runner separation](https://github.com/Chain-Frost/ryan-tools/pull/511)
  merged at `49a539e1`. Keep subprocess supervision and cancellation together.
- RT18-C. [Reusable collections](https://github.com/Chain-Frost/ryan-tools/pull/515)
  use existing Parquet integrity and source checks. See the
  [cache modes](../../ryan_library/processors/tuflow/README.md).
  Metadata-preserving source edits need an explicit refresh.
- RT19-A through D. [Workflow discovery](https://github.com/Chain-Frost/ryan-tools/pull/512)
  merged at `481e949d`. Search and describe use the MCP catalogue. Four combination
  scripts provide read-only discovery and JSON output. Other scripts retain their
  existing options until their own workflows are qualified.

## RT24 and RT25 engineering review

- RT24-A/B and RT25-B. POMM and culvert reports share the scalar representative rule,
  preserve linked fields from the selected run and check TP identities independently of
  hydraulic availability. The [peak report guide](../../ryan-scripts/TUFLOW-python/README.md#check-the-temporal-patterns-in-a-peak-report)
  explains how to supply a schedule. Three durations and four named choices require three
  primary sorts per product, down from twelve.
- RT24-C/D. The culvert event, RFFE and regional readers check header uniqueness and row
  width before interpreting fields. Stage-storage and physical review rasters reject
  packed values and conflicting band units. Categorical transitions keep their own rules.
- RT24-E and RT25-C. Strict loading uses the report classifier before caching, on restore
  and after filtering. On ten synthetic POMM files, package identity reads fell from 517
  to 94 on both cold and warm loads. Source, journal and payload checks still run. Measure
  elapsed time and memory separately on representative workloads under #229.
- RT24-F. Peak workbooks keep identifiers as text and validate summary sheets before
  publication. Oversized single reports retain the existing CSV and Parquet fallback.
- RT25-A/D. Wheel verification checks the full first-party Python inventory and bytes.
  Preserve the importable runner and copied scripts. Source-only checks load normal
  pytest configuration. Hosted integration commands explicitly require project fixtures.

## Validation

Local focused checks covered 314 report and wrapper tests, 257 engineering checks
with four skips, 47 snapshot checks with one skip, 67 catalogue checks with two
skips, 14 configuration checks and 12 flood extent checks. The runner record owns
its separate evidence. A no-bump verification wheel was installed outside the
checkout for workflow discovery, copying the PO wrapper and a JSON preview.
Use the linked PR checks for Windows results. No cache performance claim or
licensed execution is inferred from the software checks.

## Follow-up under #518

The POMM input API re-exports the calculations in `pomm_statistics` and the
workbook writers in `pomm_report`. Both Parquet writers share staging cleanup
and fresh publication. The internal frame module owns pandas metadata and
category restoration. The manifest format remains version 2. Processor changes
invalidate existing cache keys, so plan for an initial refill.

The PO peak-timing and timeseries stability checks now share preview options and
JSON summaries with the four combination scripts. Preview counts files only.
Normal analysis checks required locations and reports any partial workbook
alongside the failure status. These flags extend existing commands without
adding a separate MCP operation.

A Linux Python 3.12 replay used copies of six PO and six POMM CSVs from the
Module 09 tutorial at test-data revision `b7fca698`. Loading took 2.99 s off,
2.96 s on fill, 1.58 s on warm auto and 1.31 s read-only. Advancing one PO
timestamp by two seconds took 1.44 s on auto and increased stored bytes from
280,567 to 306,631. All twelve native frames and both combined tables (3,258 PO
rows and 18 POMM rows) matched exactly, including a final uncached replay.
These single-process timings are illustrative. Retain opt-in caching pending
production memory, retention and SMB tests under #229. Coordinate raster work
with #356 and rainfall work with #500. Continue engineering evidence in #406.
