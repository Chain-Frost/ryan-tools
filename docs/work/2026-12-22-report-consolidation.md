# Report and configuration consolidation

| Field | Value |
| --- | --- |
| Status | Incremental adoption, with separate validation for each pull request |
| Owner | ChatGPT |
| Updated | 2026-12-22 |
| Next review | 2027-01-05 |
| Next action | Track remaining engineering evidence in #406, workflow adoption and performance measurements in #518, and PDF destination handling in #517. |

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

## Validation

Local focused checks covered 314 report and wrapper tests, 257 engineering checks
with four skips, 47 snapshot checks with one skip, 67 catalogue checks with two
skips, 14 configuration checks and 12 flood extent checks. The runner record owns
its separate evidence. A no-bump verification wheel was installed outside the
checkout for workflow discovery, copying the PO wrapper and a JSON preview.
Use the linked PR checks for Windows results. No cache performance claim or
licensed execution is inferred from the software checks.
