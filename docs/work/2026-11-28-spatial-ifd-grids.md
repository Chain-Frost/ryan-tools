# Spatial IFD rainfall grids

## Current delivery status — 2026-12-20

**Status:** Complete — bounded software and native-grid qualification.

**Next review:** — (bounded work complete; separate follow-ups remain in their owning records).

[#351](https://github.com/Chain-Frost/ryan-tools/pull/351) merged at `575409ad`; [main CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/46862622009) passed. The owner-accepted native-grid/catchment checks remain the boundary. #369 is open for provider semantics and access; production data admission is Datapack-owned. No new dataset acquisition is claimed.

The record below preserves the original implementation, testing and review history. Earlier statements such as “draft”, “no main merge”, planned review dates and then-current tasks are historical and superseded by this reconciliation; no new native test or release is asserted.

## Historical evidence (prior checkpoints)

| Field | Value |
| --- | --- |
| Status | Owner-accepted bounded delivery; native-grid and catchment qualification complete; final integration checks pending; provider follow-up #369 is non-blocking |
| Owner | Unassigned |
| Created | 2026-11-28 |
| Updated | 2026-12-01 |
| Next review | Final integration; provider follow-up #369 reviews 2026-12-12 or on provider response |
| Baseline | main 03b50c6fc332af93abdd5119159a5a593e9a3c86; branch feat/spatial-ifd-grid-cache; test-data b7fca6986abb870564452c6ed8f886461e2e8a10 |

## Outcome and scope

Provide reusable point-sampled rainfall-depth and relative-adjustment grids for hydrology workflows. Keep independent of nested storm PR [#350](https://github.com/Chain-Frost/ryan-tools/pull/350). No automatic ARF, climate adjustment, loss or RORB processing is performed.

The [ARR Data Hub API](https://data.arr-software.org/about) documents point GET requests with `type=json&AllIFDDatasets=1` and attributes BoM IFD material to the Commonwealth of Australia 2016, Bureau of Meteorology, CC BY 4.0. Preserve this attribution with derived outputs after confirming source identity. Recommended `BoMIFD` results can be regional or baseline-adjusted, so never substitute them for a BoM raster.

The existing `pytuflow.arr.api_client.ArrApiResponse.ifd_table` implementation on [PyTUFLOW master](https://github.com/TUFLOW-Support/PyTuflow/blob/master/pytuflow/arr/api_client.py) selects `RecIFD` by baseline and is not an unadjusted BoM source selector. Its recorded response fixtures establish the split-table structure (`index`, `columns`, `data`) and coordinate fields, but do not establish the exact AllIFDDatasets response path or its units independently. The released PyTUFLOW wheel may not contain that code. Use the narrowly scoped standard-library HTTPS transport and existing NumPy/rasterio rather than copying the ARR engine or adding dependencies.

## Current state

- `ryan_library.functions.hydrology.spatial_ifd`: explicit decimal-degree north-west cell centres, size/spacing, validated split-format tables, immutable SQLite raw responses, SHA-256, UTC retrieval timestamps, exact table paths, snapshot names, serial bounded network access, default cache-only mode, explicit new-point budget, restart and overlapping extent reuse, exact event lookup, depth and multiplier arrays, exclusive-create ESRI ASCII export.
- Cache identity is endpoint + canonical coordinate/request parameters + operator snapshot. All returned AEPs/durations are retained in the raw payload; no TTL or silent overwrite. The snapshot is a local namespace, not an upstream version. Re-run with the same snapshot after interruption; choose a new snapshot for a deliberate refresh. Cache corruption, missing source or event and coordinate mismatches fail closed. Use a local filesystem SQLite database and one downloader process per cache. Do not distribute raw response archives without checking data rights and project privacy.
- The public 2026v1 point sample confirms the exact BoM source key and split-table schema. See the local acceptance evidence below for the units, baseline, JSON precision and unresolved datum/registration questions.
- Do not launch large API batches without confirming the service's acceptable request rate and bulk-access options. The budget limits new coordinates, not the number of HTTP retries. Prefer a licensed authoritative raster if available.
- Added GeoTIFF output with embedded native geographic CRS (GDA94 by default, WGS84 supported) and provenance tags; staged hard-link publication is atomic/no-clobber and fails closed on filesystems without hard-link support. Added single-band reference-raster import, exact grid registration comparison, explicit NoData reporting and error metrics. No automatic resampling or CRS conversion; missing CRS requires explicit GDA94 or WGS84 confirmation. Reference transform coordinates are represented to ten decimal places to remove binary floating-point noise.
- Added physical area-weighted mean using caller-provided areas (m²), plus geographic polygon/cell intersections and normalization via `spatial_ifd_catchments.catchment_weights`. Polygon holes, multipart and fractional cells use Shapely and PyProj areas on the grid's ellipsoid (GRS80 or WGS84). Approximate straight lon/lat boundaries with geodesic segments no longer than 0.001 degrees; require independent total-area closure at 1e-6 relative and complete catchment coverage. These are numerical controls, not scientific BoM parity tolerances. Input must already match the grid CRS. Vector layer import validates CRS and unions all valid polygon features; explicit layer selection is required for multi-layer files. Automatic reprojection and polygon-driven grid masking are not included. ASCII does not embed a CRS. Assign the appropriate datum on import after verifying it; never treat degrees as metres.
- Added experimental repository-only wrapper `ryan-scripts/hydrology-python/generate_spatial_ifd.py` with editable defaults, reference or explicit grid, explicit source keys, immutable cache namespace and offline-by-default behaviour. Multi-event extraction accepts duration/AEP lists (Cartesian product); use an existing output directory for multiple GeoTIFFs. A single reference raster is event-specific. Use `--catchment path.gpkg --catchment-layer name` to normalize each event to its own catchment mean (mutually exclusive with a fixed reference depth); multipliers cover the whole requested grid, not just the polygon. GeoTIFF includes reference depth and catchment area metadata. Cache inspection validates exact selected source/event tables and reports missing coordinates without fetching. Batch extraction checks all existing responses and the missing-point budget before the first new request, reads each cached point once, and commits each successful new point. Do not add to the installed/MCP catalogue before authentic source qualification and wrapper acceptance.

## Example (offline-first Python API)

```python
from decimal import Decimal
from pathlib import Path

from ryan_library.functions.hydrology.spatial_ifd import (
    GridSpec, IFDSource, PointCache, collect_grid, write_ascii_grid,
)

# Illustrative coordinates and dimensions. Establish the actual grid origin
# and registration from the reference BoM raster; do not assume alignment.
spec = GridSpec(Decimal("-23.0"), Decimal("119.0"), 2, 2, crs="EPSG:4326")
# Exact key observed for BoM 2016 in ARR Data Hub 2026v1.
# This example explicitly retains the previous WGS84 workflow.
source = IFDSource(("AllIFDDatasets", "BoM IFD Depths"), "project-source-v1", "EPSG:4326")
cache = PointCache(Path.home() / ".ryan-tools" / "spatial-ifd" / "cache.sqlite3")
# Default max_new_points=0 is offline. After confirming acceptable service use,
# explicitly set a small positive new-point budget to retrieve missing cells.
result = collect_grid(spec, source, cache, duration_min=60, aep_percent=1)
write_ascii_grid(Path("depth_1pct_60min.asc"), spec, result.depths_mm)
write_ascii_grid(Path("factor_1pct_60min.asc"), spec, result.multipliers(100.0))
```

The reference depth of 100 mm above is illustrative, not a catchment mean. For a catchment-normalized multiplier, calculate a physically area-weighted mean over the identical valid footprint first; an unweighted geographic raster mean is not equivalent.

## Next action and acceptance

1. Use the verified BoM 2016 table for point acquisition. For larger jobs, use the documented BoM extent download where suitable, or obtain a permitted bulk delivery or request rate from the provider. Any new missing/NoData policy needs genuine-response evidence.
2. Native BoM grids, the off-centre response, all 36 genuine native-centre responses and authentic Geofabric catchment are retained as original individual files in the approved [test-data fixture](https://github.com/Chain-Frost/ryan-tools-test-data/tree/b7fca6986abb870564452c6ed8f886461e2e8a10/hydrology/spatial-ifd-nsw-2026-12-01). All source hashes and 11,700 cell-event pairs independently verified. No new acquisition required.
3. The full-grid and cross-source catchment diagnostics are complete and the owner accepts the implementation within this tested scope. Track independent ARR scalar datum, sampling and raw rounding confirmation in [#369](https://github.com/Chain-Frost/ryan-tools/issues/369), without blocking the bounded software delivery. Do not declare provider-certified parity from the retrospective rounding diagnostic.
4. Authentic catchment weighting and normalization have passed independent numerical verification for both sources on Windows 3.11/3.14. Retain the experimental repository-only lifecycle and offline-first defaults; wider source/datum and live-transport qualification remain in #369. Reconcile the API with #350 without modifying its branch.
5. Owner authorized final review and integration of #351 on 2026-12-01, with #369 non-blocking. Obtain final-head required checks and review before merging. Main-push Python 3.11/3.14 and the existing protected release workflow remain required.

## Validation and delivery

- Synthetic regression tests included for restart, overlapping extent/event reuse, budget, snapshot separation, malformed/incorrect data, immutable cache, exact event lookup, raster orientation via rasterio and no overwrite.
- The initial container had no local checkout. The Windows validation below supersedes that environment limitation.
- The owner has authorized final review and integration; exact-head evidence below distinguishes completed checks and pending checks. Keep the existing protected main-push release gates.

## Validation and wrapper usage update (2026-11-28)

- First PR head `7de6950` failed [Ruff and whitespace](https://github.com/Chain-Frost/ryan-tools/actions/runs/46140063698/job/140963819391) on 11 deterministic findings; policy failed consequently and tests were skipped. Corrected those findings in the next batch. Head `b59428f` stopped at the installed-script inventory documentation guard: 163 tracked paths, 84 selected and 79 excluded. Updated the two index/register counts while retaining repository-only status. Head `dc2a05b` passed Ruff/whitespace and POSIX wrapper security; remaining jobs were running when the next feature batch was prepared. New-head results remain pending.
- An isolated Python 3.13.5 Linux prototype with a stub of the grid dataclass interface passed synthetic Rasterio GeoTIFF roundtrip, no-clobber, multiplier tags/values, physical weighted mean and NoData/error-metric checks. This is not a full repository or exact-head validation. The container cannot resolve GitHub or the Data Hub; direct `git ls-remote` and DNS checks failed. The documented point-query URL could not be retrieved using web access either. No authentic response was admitted.
- Example using the verified source path and an explicitly WGS84 project sampling origin. Coordinates are illustrative. Network access is disabled by default:

```powershell
python ryan-scripts/hydrology-python/generate_spatial_ifd.py --north-lat -23.0 --west-lon 119.0 --rows 2 --cols 2 --crs EPSG:4326 --request-crs EPSG:4326 --source-path AllIFDDatasets "BoM IFD Depths" --snapshot reference-v1 --duration-min 60 --aep-percent 1 --output candidate.tif --no-pause
```

The command assumes an existing cache. For a genuinely admitted, service-approved point batch, explicitly provide a small `--max-new-points` budget. For unknown source keys, inspect one raw genuine response rather than guessing. No parity assertion is emitted by the comparison.

## Batch and catchment API examples

```python
from ryan_library.functions.hydrology.spatial_ifd import IFDEvent, collect_grids, inspect_cache
from ryan_library.functions.hydrology.spatial_ifd_catchments import catchment_weights

events = (IFDEvent(60, 1), IFDEvent(120, 1), IFDEvent(120, 10))
coverage = inspect_cache(spec, source, cache, events)
grids = collect_grids(spec, source, cache, events)  # cache-only by default
# 'polygon' is a valid Shapely Polygon or MultiPolygon in spec.crs, fully inside spec.
weights = catchment_weights(spec, polygon)
mean_mm = weights.mean_depth(grids[0])
factors = weights.multipliers(grids[0])
```

For multiple events, supply e.g. `--duration-min 60 120 --aep-percent 1 10 --output existing_directory`. The batch returns every requested event only on complete acquisition; each GeoTIFF is published independently and an export failure can leave already published complete files. Never overwrite an existing file. `--inspect-cache` is network-free regardless of the supplied request budget. It does create the cache database if absent. No output is written in that mode. Use a new cache snapshot for intentional refresh. A snapshot does not guarantee uniform server revisions.

## Progress

### 2026-11-28

Established independent cache/grid foundation and synthetic test suite; production API schema, bulk access permission, source equivalence and full GIS workflow remain open. Existing rainfall-loss screening record is overdue; not part of this scope.

- Added multi-event collection, validated cache diagnostics and ellipsoidal catchment weighting. The isolated Python 3.13.5 numerical probe of a fractional rectangle and triangle found relative area-closure errors below 2e-9 using Shapely 2.1.2/PyProj 3.7.2. New regression tests are written. Head `dc2a05b` policy failed on one Pyright unknown-variable diagnostic in JSON mapping; other running jobs were cancelled by the new push. Head `dae814f` lint reported SIM102; corrected both in the following batch. Head `0449522` passed Ruff lint but failed formatting of three files; applied the exact formatter diff. Exact-head CI remains to be verified. Authentic source and owner BoM comparison are still required.

## Local acceptance on 2026-11-28

### ARR point source

- One [documented JSON point query](https://data.arr-software.org/?lon_coord=152.648&lat_coord=-29.573&type=json&AllIFDDatasets=1) returned HTTP 200 and `application/json` at 20:18:59 AWST (12:18:59 UTC). The 162,875-byte response has SHA-256 `ccbcf3a9a9966ce511d753d30ea175fa21e5f23aea17df67becf1213ed5cab68`. Retained the JSON, HTTP headers and companion HTML outside Git on the Windows validation machine in `E:/Github/ryan-tools-pr351-evidence`.
- Root `datahub_version` was `2026v1`. Numeric latitude and longitude in `input_data` matched the request, and `Centroid_Used` was `True Centroid`. The exact source was `layers["AllIFDDatasets"]["BoM IFD Depths"]`. It had numeric `index` (25 durations, 5?10,080 minutes), `columns` (13 AEPs, 63.2% to 0.05%) and `data` (25 rows of 13 positive finite depths in mm). The existing parser and immutable cache accepted the unmodified response.
- The same [HTML query](https://data.arr-software.org/?lon_coord=152.648&lat_coord=-29.573&AllIFDDatasets=1) labels the table version **2016** and baseline **1961?1990**. The [ARR source metadata](https://data.arr-software.org/ifd_general) identifies this as BoM's nominal native midpoint, and the [ARR attribution](https://data.arr-software.org/about) identifies the BoM Design Rainfall Data System and its CC BY 4.0 design rainfall depths. This selects the native BoM dataset without a regional envelope or climate adjustment. The JSON table itself contains no baseline, unit, per-dataset revision, raster CRS, or grid-registration fields. The HTML metadata's outbound BoM link embedded different coordinates from the submitted point and was not used as location evidence.
- JSON and ARR HTML differed at three of 325 entries, all in the 5-minute row (JSON 8.1, 9.0, 10.0 mm versus HTML 8.06, 8.96, 9.95 mm). Maximum difference was 0.05 mm for this sample. The [ARR changelog](https://data.arr-software.org/changelog) describes three-significant-figure rounding, but the JSON and HTML precision observed here differs for these values. Keep 0.05 mm as a sample observation. Establish comparison tolerance independently from both source products and their precision before cell-wise comparison.

### Bulk access and coordinates

- The [BoM Design Rainfall System extent workflow](https://www.bom.gov.au/water/designRainfalls/revised-ifd/?content=help) is an authoritative project-scale bulk source. A rectangular extent can contain up to [10,000 grid cells per request](https://www.bom.gov.au/water/designRainfalls/). Each probability ZIP contains ESRI ASCII depth grids in mm for the standard durations. The public site does not provide a whole-of-Australia download. [BoM's IFD FAQ](https://www.bom.gov.au/water/designRainfalls/ifd/ifd-faq.shtml) directs requests for specific-area grids to `ifdrevision@bom.gov.au` with coordinates.
- The public [ARR API instructions](https://data.arr-software.org/about) document point GET requests. The published ARR and BoM IFD guidance reviewed does not specify automated requests per second, concurrency, or a quota. The 10,000-cell BoM extent limit is a payload limit. Confirm any sustained automated acquisition with the respective operator via their published contact before bulk querying. The implementation's serial one-second pause and explicit point budget are local controls. No batch was sent to ARR or BoM during this validation.
- BoM's help specifies nearest-cell extraction at 0.025 degrees. [BoM's native grid description](https://www.bom.gov.au/water/designRainfalls/document/Jolly-Green-2017.pdf) identifies GDA94 for the IFD 2016 grid. The ARR JSON echoes the requested coordinates and does not report the actual sampled cell or datum. Verify the owner raster's CRS, header registration and ARR sampling relationship before comparison. The current wrapper accepts EPSG:4326 or explicit confirmation for CRS-less WGS84 input. Do not use `--assume-wgs84` to relabel a GDA94 reference.

### Windows and Git delivery

- Windows Python 3.14.6 on checkpoint `849b18f` plus this correction batch. The focused source suite passed 40 tests (17 spatial IFD and 23 script inventory), and strict Pyright, Ruff lint and format passed on all seven PR Python files. Fixed eight Shapely/PyProj/Fiona typing diagnostics and the missing experimental wrapper row that stopped checkpoint hosted tests. The wrapper stays repository-only and outside MCP.
- Built and verified a local wheel at the declared version `26.11.17.3` with `build_library.py --skip-pip --no-bump`. Installed it to a disposable target and verified the origin of all three spatial IFD modules outside the checkout. All 17 spatial IFD tests passed again against that target. The copied CLI passed help, offline cache inspection/miss, two-event export from the authentic cached point, reference-path comparison against its own generated raster, existing output rejection, and catchment normalization with a disposable WGS84 GeoPackage.
- GeoTIFF publication passed on the intended supported filesystem, local Windows NTFS on drive E. Rasterio reopened depth and multiplier outputs with the expected pixel values, EPSG:4326 transform and provenance tags. Existing output hash was preserved, and two competing publishers produced one intact winner with no staging remnants. Exercised both source and installed library. Network filesystems remain outside this validation.
- This correction batch advances draft [PR #351](https://github.com/Chain-Frost/ryan-tools/pull/351). Whole-grid numerical equivalence and engineering acceptance remain pending the owner-provided reference and authentic catchment geometry.

## Native GDA94 grid correction (owner direction, 2026-11-28)

The native BoM IFD 2016 raster uses GDA94 (EPSG:4283), as shown in [Jolly and Green (2017), Table 1, p. 2](https://www.bom.gov.au/water/designRainfalls/document/Jolly-Green-2017.pdf). New explicit sampling grids default to GDA94. Preserve native raster registration; a referenced raster supplies its embedded GDA94 or WGS84 CRS. For a CRS-less BoM ASCII raster, supply `--crs EPSG:4283` only after confirming the source. A conflicting declaration is rejected. The existing `--assume-wgs84` reference option remains available for actual WGS84 data. Existing WGS84 workflows must explicitly choose `--crs EPSG:4326` for explicit grid coordinates; do not relabel their earlier outputs.

The [ARR Data Hub documentation](https://data.arr-software.org/about) refers to WGS84 uploaded geographic shapes, but scalar coordinate requests have no datum parameter or explicit sampled-cell metadata. A GDA94 grid therefore requires an explicit `--request-crs EPSG:4283` or `--request-crs EPSG:4326` reflecting a confirmed or provisional operator decision. If different, transform individual native grid centres using PROJ, always longitude/latitude and no ballpark operation; never warp the rainfall raster. Record the assumed request datum, grid CRS and mapping in GeoTIFF tags. Exact HTTP query coordinates and the snapshot still identify raw response bytes; choose a new snapshot when changing the interpretation or source revision deliberately. Legacy WGS84-only sampling retains the previous request convention. Neither selecting GDA94 nor applying a coordinate transformation proves the ARR service samples the identical underlying BoM grid cell.

Catchment geometry must already use the grid CRS. GDA94 uses the GRS80 ellipsoid for intersection areas; WGS84 retains its earlier ellipsoid. Reference comparison requires matching dimensions, registration and CRS. Retain the previous source and numerical acceptance limits. Re-run the changed source/installed-wheel/CLI tests and confirm the actual native CRS/registration against the owner reference when supplied. No new live requests or bulk access authorised; no merge/release.

### Windows validation of the GDA94 correction (2026-11-28)

- Tested implementation commit `0be7790337ae0fafbff6f700405c3c4bfdb6ea8c` on Windows 10 with CPython 3.14.6. The focused source run had 63 passes and eight skips in the installed-script checks. All 21 spatial IFD tests passed, including native GDA94, WGS84 compatibility, aligned-reference and vector-CRS guards. Strict Pyright targeting Python 3.14 reported zero diagnostics on the seven changed Python files. Ruff lint and format passed on the same files.
- Rebuilt and verified wheel `ryan_tools-26.11.17.3-py3-none-any.whl` with `--skip-pip --no-bump`, SHA-256 `10abffdfc34fba5df76b6de58d52cbcf8c3b2619b9bcadfa25be9c611db65728`. All 21 spatial IFD tests passed against the disposable installation outside the checkout. The three spatial IFD modules resolved to that installation. The experimental wrapper was copied from the tested checkout.
- With four synthetic cache points and a zero network budget, the copied CLI produced GDA94 GeoTIFFs for both native GDA94 and PROJ-mapped WGS84 request coordinates. Rasterio reopened the outputs with EPSG:4283, the expected 2 ? 2 pixel values, 0.025? spacing and native centres, and matching grid/request CRS and mapping tags. Reference-led export preserved those values and registration. Explicit WGS84 grid geometry retained EPSG:4326 and the implicit WGS84 request convention. The CLI rejected a GDA94 grid without a request datum, a conflicting reference-CRS declaration, and a WGS84 catchment against the GDA94 grid. The focused tests also rejected cross-CRS numerical comparison.
- All seven [hosted checks](https://github.com/Chain-Frost/ryan-tools/actions/runs/46145677554) passed on the implementation commit. The Windows Python 3.11 job reported 3,502 passes, 16 skips and eight deselections, including all 21 spatial IFD tests. The Windows Python 3.14 evidence advances draft [PR #351](https://github.com/Chain-Frost/ryan-tools/pull/351) as a documentation update.
- The owner-provided BoM raster, its datum/registration, the ARR request-coordinate convention, numerical comparison and authentic catchment-geometry validation remain open. Next review is 2026-12-12 or receipt of the reference.

## Scientific acceptance protocol (2026-11-29; WP-F)

**Historical status at protocol freeze:** blocked on external inputs. The owner had not yet supplied the reference
raster or authentic catchment. No new point requests, reference comparisons or authentic geometry tests had been executed.
This protocol is established before seeing residuals. It supplements the existing experimental CLI
and comparison API; do not rewrite them or treat this protocol as evidence of successful parity.

### F1/F4 — source and coordinate controls

- [BoM's 2017 technical paper, Table 1 on p. 2](https://www.bom.gov.au/water/designRainfalls/document/Jolly-Green-2017.pdf)
  identifies the IFD 2016 native grid as GDA94 with 0.025-degree spacing and a national extent from
  110 to 155 degrees east and -44 to -9 degrees latitude. The table does not establish the corner/centre
  registration of an individual delivered extent. Read its original header.
- [BoM's coordinate caveat](https://www.bom.gov.au/water/designRainfalls/revised-ifd/?content=caveat)
  specifies nearest-grid-point extraction. [BoM extent guidance](https://www.bom.gov.au/water/designRainfalls/revised-ifd/?content=help)
  describes downloadable per-probability ZIPs of ASCII depths in mm for standard durations.
  [BoM's overview](https://www.bom.gov.au/water/designRainfalls/index.shtml) limits rectangular extent
  downloads to 10,000 cells and recommends three significant figures for engineering use.
  That is neither a statement of the stored ASCII precision nor permission for automated point batches.
- [ARR API documentation](https://data.arr-software.org/about) explicitly describes WGS84 shapefile
  handling, but does not declare the scalar GET datum, BoM raster registration or sampling algorithm.
  Request operator confirmation of the scalar datum, native grid origin, nearest-cell versus
  interpolation behaviour, ties and NoData handling for the BoM table. Do not infer these from the
  coordinate echo or the shapefile instructions. The [ARR changelog](https://data.arr-software.org/changelog)
  documents three-significant-figure presentation in 2026v1; the retained JSON/HTML differences
  mean presentation precision cannot be assumed for raw JSON.
- Select only the observed `AllIFDDatasets / BoM IFD Depths` table, BoM 2016 native 1961–1990
  baseline (see [ARR source metadata](https://data.arr-software.org/ifd_general)), exact tabulated
  duration in minutes and AEP in percent, depths in mm. Do not substitute the default regional,
  enveloped or climate-adjusted table. Verify the version in every accepted raw response; the
  immutable local snapshot does not pin upstream versions.
- Keep native EPSG:4283 registration and explicitly declare the ARR request-coordinate hypothesis.
  If testing EPSG:4326, map centres only with PROJ, record the operation and its accuracy/versions,
  and preserve EPSG:4283 on the raster. GDA94 and WGS84 hypotheses may select the same cells;
  matching values at centres alone cannot distinguish them. If needed, only with operator-approved
  access, preselect a small interior set of centre and opposite-side-of-boundary diagnostic points
  where adjacent native depths differ beyond quantisation. Use offsets that avoid exact ties and
  record expected cells before acquisition. Do not fit a shift to improve acceptance.
- Prefer the official extent download over constructing a raster through uncontrolled point requests.
  Retain serial, bounded, resumable collection, inspect cache first and agree any new-point budget
  with the service operator. No published numeric automated quota has been established.

### F2 — reference intake and frozen comparison criteria

Request one original BoM extent ZIP (prefer a 5-by-5 to 10-by-10 inland, nonconstant grid with
meaningful gradients and complete valid coverage) and its unchanged ASCII member(s), initially
120 minutes / 1% AEP; add 60 minutes / 1% AEP and another common probability if available on the
same footprint. A coastal/NoData case is a separate diagnostic. The 120-minute case distinguishes
depth from intensity. All events must overlap the actual ARR table, not merely the BoM event list.

Before requesting ARR values or inspecting residuals, record a private immutable intake manifest:

- Provider, original URL, download date/time, version and release, archive/member names and SHA-256,
  attribution and permissions; depth units, duration, AEP, native baseline and any processing.
- Original ASCII header including corner versus centre fields, dimensions, spacing and NoData,
  CRS evidence/sidecar, exact extent, raw decimal precision/storage precision and valid/masked counts.
  Record the affine and independent first/last centre coordinates. Confirm row zero is north;
  independently check representative interior and corner centres against the original header.
- Request CRS confirmation or explicitly provisional hypothesis, cache snapshot, approved request
  budget, selected events and preselected controls. Log raw JSON body hashes, UTC retrieval
  timestamps and exact request coordinates, ARR version and source table. Preserve original bytes;
  retain failed/nonconforming raw response bodies separately in private evidence if needed, without
  inserting them as successful cache records.
- **Freeze a precision-derived criterion before comparing values.** Use exact agreement subject
  only to documented source representation. When independently established as rounded-to-nearest
  increments, the per-cell bound is half the reference increment plus half the ARR increment plus
  a separately justified floating representation allowance (including the reader's actual dtype).
  For significant figures use the appropriate magnitude-dependent rounding intervals, taking care
  at powers of ten; for fixed decimal places use the declared decimal increment. Use exact decimal
  ASCII tokens for an independent check of any raster reader conversion. Record the rounding mode,
  units and allowance; if precision is unknown, report raw residuals as diagnostic only and leave
  acceptance blocked. Do not set a blanket percentage or 0.05 mm tolerance from observed errors.
  The previously recorded 0.05 mm JSON/HTML difference is not an ARR-versus-BoM bound.
- Require matching event, source, baseline, CRS, dimensions, spacing, centre registration and
  orientation; require every valid paired cell to pass the frozen precision criterion. Do not
  resample, interpolate, swap axes or apply a correction factor. Any systematic shift, mixed
  upstream version, unexplained bias or unsupported precision remains a scientific blocker.

Use the existing wrapper (private working directory; substitute authenticated reference and
unique snapshot; this example assumes confirmed native GDA94 reference and an explicitly
provisional GDA94 scalar hypothesis, not provider confirmation):

```powershell
python ryan-scripts/hydrology-python/generate_spatial_ifd.py --reference original_120min_01000aep.txt.asc --crs EPSG:4283 --request-crs EPSG:4283 --source-path AllIFDDatasets "BoM IFD Depths" --snapshot native-2016-acceptance-gda94 --cache private-cache.sqlite3 --duration-min 120 --aep-percent 1 --inspect-cache --no-pause
```

After approved bounded acquisition, repeat without `--inspect-cache` and with
`--max-new-points 0 --output candidate_120min.tif`. Use a distinct snapshot for any competing datum
hypothesis. The existing `compare_reference` returns compared-cell and reference-NoData counts,
signed mean bias (candidate minus reference), MAE, RMSE, maximum absolute and maximum absolute
percentage error. Independently reproduce those metrics using the raw reference values and
cached selected-event values. Also report signed/absolute mean percentage errors, per-cell
residuals with row, column and centre, number outside the frozen criterion, and separate
reference-valid/candidate-missing and reference-missing/candidate-valid counts. Inspect a
residual map and neighbouring cells for spatial offsets, without changing alignment.

The current API requires every candidate cell to be finite and positive; it excludes reference
NoData from numerical metrics and does not support an ARR missing-cell mask. Thus a successful
candidate has zero candidate-missing cells, and each reference NoData cell is an explicit
reference-missing/candidate-valid difference. If ARR refuses or lacks any point/event, the
collector fails closed; report unavailable cells separately, retain evidence, and do not
claim a complete-grid comparison or invent a fill value. A mask-aware workflow requires
genuine evidence and a separate bounded correction if needed.

### F3 — independent catchment acceptance

Obtain an authentic owner-approved polygon or multipolygon layer, its identity/hash and CRS,
with no project data committed. Prefer fractional boundaries, a hole and multiple parts across
the representative geometries; supplement missing topologies with synthetic controls, clearly
labelled. Use a complete native grid footprint and verify valid rainfall in every nonzero-area
cell. If a source is projected or differently referenced, retain the original and document a
separately verified transformation of a copy; never assign a different CRS to its coordinates.

- Independently derive every cell polygon from the original raster affine, intersect with the
  authentic geometry in its native geographic CRS, and independently measure areas (e.g. a
  densified GDA94-to-Australian-Albers EPSG:3577 equal-area calculation for GDA94; choose and
  document an equivalent appropriate ellipsoidal equal-area method for WGS84). Preserve holes
  and multipart features. Densify before projection, repeat with finer segmentation and
  demonstrate convergence well below the declared area tolerance. Do not reuse the production
  ellipsoidal-area function as the independent comparator.
- Before evaluating the production results, retain the existing relative total-area closure
  threshold of 1e-6. For the independent check require total and sum-of-cell area agreement
  within 1e-6 of the independent total, and the sum of absolute per-cell area differences
  within 1e-6 of that total (subject to demonstrated convergence of the independent method).
  Report the maximum individual area difference as well. These are proposed numerical
  verification criteria, not a change to the runtime area-closure control.
- Independently compute catchment mean depth as sum(area times depth) / sum(area) on the
  identical footprint. First compare using the same depth array, isolating the area algorithm;
  require mean relative agreement within 1e-6 and weighted mean of factors within 1e-12 of one.
  Then compare ARR versus BoM catchment mean and factors from their separate depth arrays,
  reporting absolute/relative differences and propagating the frozen per-cell depth bounds.
  Compare factors with a common denominator first, then their separately normalized
  denominators. Do not mistake normalization closure for rainfall equivalence.
- Exercise a deliberately truncated grid and verify rejection; verify that holes subtract area,
  parts add without overlap, zero-area intersections carry zero weight, and NoData touching
  positive weights cannot qualify. Report repeatability from the unchanged cache: zero new
  requests, identical values, metrics, means, factors and raw payload hashes. Do not require
  binary equality of unrelated file metadata. No ARF, climate adjustment or RORB integration.

### Delivery and next gate

Re-read main, #351 and coordination [#240](https://github.com/Chain-Frost/ryan-tools/issues/240)
when authentic data arrive. Main at this checkpoint is
`500feb7eca4389b3a32cbfda1cf90a1029b70a5c`; reviewed head is
`b6fa351a1bd405fdfab229d24f5f08ff7f7c209e`. [Exact-head hosted run](https://github.com/Chain-Frost/ryan-tools/actions/runs/46149339105)
has seven successful jobs (verified), and Codex recorded no findings at that head. Prior Windows
3.14 source/wheel/CLI evidence remains applicable to the unchanged numerical implementation;
no new Python execution or scientific measurements are claimed here.

Current main has advanced the shared documentation index, work register, installed-script inventory,
package metadata and wheel-smoke dependency requirements. GitHub reports a conflict; reconcile
all shared files/version with current main once, in the authentic scientific acceptance batch,
preserving unrelated changes. Do not trigger reconciliation-only hosted CI. Keep the wrapper
experimental and repository-only, keep scientific acceptance open, and do not merge or publish
without owner and integration-coordinator approval. Validate Python 3.11 first and qualify Python
3.14 before release, rerunning only affected prior acceptance. Record exact tested SHAs, reference
identities, tolerances, metrics and limitations. Next review remains 2026-12-12 or receipt of
reference data.

## Native fixture intake and offline regression (2026-12-01)

Owner-approved [test-data PR #5](https://github.com/Chain-Frost/ryan-tools-test-data/pull/5)
merged at `5c97b1b7bd898422b88a29d6109e2859084c1cf7`. At the initial intake checkpoint the parent `tests/test_data` gitlink pinned that revision.
The [fixture directory](https://github.com/Chain-Frost/ryan-tools-test-data/tree/5c97b1b7bd898422b88a29d6109e2859084c1cf7/hydrology/spatial-ifd-nsw-2026-12-01)
contains 522 original BoM ASCII grids, the original GDA94 PRJ, the original ARR 2026v1 JSON
and hash/provenance manifests. No source ZIP or converted raster is tracked.

- Both supplied archives passed CRC checks; all 262 smaller-archive members are byte-identical
  to the corresponding complete-archive members. All 523 extracted members and original
  JSON have matching Git blob identities. Original archive/member SHA-256s and source attribution
  are recorded in the fixture. Exact retrieval UTC is unavailable, not fabricated.
- Native extent: 6 rows by 6 columns; 0.025-degree spacing, EPSG:4283 (GDA94/GRS80).
  Actual edges west/east 152.575/152.725 and south/north -29.625/-29.475.
  The 29 durations by 18 AEP codes contain 18,792 positive depth tokens and no NoData.
  First and last native centres are (-29.4875, 152.5875) and (-29.6125, 152.7125).
- At the supplied ARR point (-29.573, 152.648), native cell row 3, column 2 (zero-based)
  is the untransformed-coordinate hypothesis. Its centre is (-29.5625, 152.6375).
  Across 325 common events, raw decimal comparisons gave 322 exact matches and three
  residuals of +0.04, +0.04 and +0.05 mm, all at 5 minutes. Bias and MAE were 0.0004 mm;
  RMSE 0.004187894642712677 mm; maximum relative error 0.5025125628140703%.
  AEP aliases 63.2/39.35/18.13 percent map explicitly to BoM filename codes
  63212/39347/18127. These are fixed diagnostic observations, not a new scientific
  acceptance tolerance. ARR scalar datum and raw rounding remain unconfirmed.
- Added `tests/functions/hydrology/test_spatial_ifd_native_fixtures.py` (Git blob
  `04664be18aa7a6b442b8f89eb3ca0b5977cb923d`). It checks hashes, all 522 original
  raster imports, raw decimal tokens versus GDAL representation, grid geometry,
  positive values/masks, and unchanged source bytes. The second test stores the
  genuine JSON at its exact supplied point and reopens SQLite to replay all 325
  events with a fetcher that fails the test if called. It verifies the exact
  independent raw-token residuals, refuses a misaligned raster comparison and
  proves that the off-centre point satisfies none of the 36 native-centre requests.
  The GDAL float32 allowance tests reader representation only.
- Isolated Linux CPython 3.13.5, NumPy 2.3.5, Rasterio 1.5.0 / GDAL 3.12.1:
  `python -m pytest -q --noconftest tests/functions/hydrology/test_spatial_ifd_native_fixtures.py`
  **2 passed in 0.62 s**. The isolated directory contained the two unchanged production
  modules with exact Git blobs `d7f28685a1a70fc0ecbcc4b8e9dfbc4c31988276` and
  `f0e974a986cdc53b8df10a9b14173f0bdd5ff148`; the local member manifest and
  fixture data matched the merged test-data identities. This was not a full checkout,
  full repository test, Windows run or installed-wheel qualification.
- Reconcile current main `4ae2b9d94d8d7089b40ff2e832f8ed06f3096333` in this test-adoption batch,
  preserving all current package/dependency and unrelated workflow changes. The script inventory
  becomes 168 tracked, 84 selected and 84 excluded; the experimental wrapper remains outside
  wheel/MCP selection. Git clone was unavailable (container DNS); the GitHub connector
  delivered the checked tree. Ruff and strict Pyright were unavailable locally; obtain hosted
  Python 3.11 and policy results on the integrated head. No new scientific acquisition,
  production algorithm change, release or merge of #351 was performed.

Next scientific gate: confirm datum, sampling and precision assumptions before a bounded
36-point native-centre comparison. Obtain authentic catchment geometry and use the independent
area/normalization protocol above. The reference raster is no longer a blocker; full-grid and
catchment acceptance remain open. No new network requests or inferred permission.

### Integrated-head preflight correction

[Run 46543612838](https://github.com/Chain-Frost/ryan-tools/actions/runs/46543612838) at
`0fc0bcc179ec5422c1a9a00e043994ef7776f106` passed script inventory (168/84),
accepted-wheel verification and patch whitespace. Ruff reported PT018 in the new test's
combined row/column assertion; Policy and expensive jobs did not execute their checks.
Split the assertion without changing its meaning. Repeated the same isolated exact-source
fixture run: **2 passed in 0.72 s**, corrected test Git blob
`e88f86960e8d40a56164101a698db0d499b49ba5`. Fresh integrated-head hosted results are required;
this is not a Windows or complete-repository test pass.

### Independent native-depth weighting and remaining acquisition gates (2026-12-01)

The original merged test-data revision remains unchanged. Added
`tests/functions/hydrology/test_spatial_ifd_native_weights.py` (Git blob
`fe617b78aaa919a7e7f840c9b0983ab945d3a9ed`). This is a synthetic rectilinear
multipart polygon with a hole, on the authentic GDA94 BoM grid. It is not an
actual delineated catchment, and no ARR responses have been fabricated.
The independent reference uses interval intersections of the known rectangle
bounds and the closed-form GRS80 surface integral: with eccentricity e,
u = sin(latitude), the primitive is
u / (2 * (1 - e² * u²)) + atanh(e * u) / (2 * e).
Multiply the primitive difference by a² * (1 - e²) and longitude span in radians.
Subtract the hole and add the disconnected part. This comparator does not use
production polygon clipping or geodesic area calls. Use the predeclared area
and mean tolerances (1e-6 relative) and normalization closure (1e-12 absolute).
The test also rejects incomplete extent and a nonpositive depth in a positively
weighted cell. The independent reference geometry is synthetic throughout.

| Quantity | Observed on Linux |
| --- | ---: |
| Independent total area (m²) | 108154696.99931443 |
| Production total area (m²) | 108154697.00004834 |
| Production covered area (m²) | 108154697.00001103 |
| Nonzero intersection cells | 28 |
| Independent area closure relative error | 1.38e-16 |
| Production area closure relative error | 3.45e-13 |
| Sum absolute cell-area differences / independent total | 3.63e-11 |
| Maximum cell-area difference (m²) | 0.001221 |
| Maximum relative mean-depth difference, 10 events | 2.23e-13 |
| Maximum weighted multiplier mean error | 2.23e-16 |

Events are 10, 60, 120, 360 and 1440 minutes at 1% and 10% AEP.
For the 120-minute 1% event the independent catchment mean was
94.18951191972681 mm and production 94.18951191972745 mm.
These results verify the numerical algorithm on the constructed geometry with
real rainfall gradients; they do not qualify authentic geometry, full-grid
ARR equivalence, or any hydrological model.

**Validation:** exact Git blob identities of all three production modules were
verified locally (spatial_ifd `d7f28685a1a70fc0ecbcc4b8e9dfbc4c31988276`,
spatial_ifd_rasters `f0e974a986cdc53b8df10a9b14173f0bdd5ff148`,
spatial_ifd_catchments `e37a9b566eb49be587e5d313b2802dce5a1070bb`).
Isolated Linux CPython 3.13.5 / NumPy 2.3.5 / Rasterio 1.5.0 / Shapely 2.1.2 /
PyProj 3.7.2 / Fiona 1.10.1:
`python -m pytest -q --noconftest tests/functions/hydrology/test_spatial_ifd_native_fixtures.py tests/functions/hydrology/test_spatial_ifd_native_weights.py`
**3 passed in 0.79 s**. This is exact-source portable verification, not
full-repository or Windows/installed-wheel qualification.

The [previous Python CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/46543911377)
on `5ee56fc09b58074126449b752157b80af81af709` passed Ruff/whitespace and POSIX wrapper security, but failed in
three distinct root causes: strict Pyright rejected the NumPy float32 scalar
as assert_allclose rtol; Windows GIS setup downloaded an invalid 431-byte
Fiona wheel; installed package smoke failed because main still imported
runoff_routing after PyRORB 26.12.1.1 removed that namespace. The aggregate
hosted and MCP checks consequently failed. The rtol correction converts the
same machine epsilon to Python float (test blob
`ccf9e48272acada993426077c04e8649e505ecda`); it does not alter the tolerance.
[TUFLOW input validation](https://github.com/Chain-Frost/ryan-tools/actions/runs/46543911497)
passed all three jobs. Canonical namespace repair has now been integrated in
[PR #365](https://github.com/Chain-Frost/ryan-tools/pull/365), main
`03b50c6fc332af93abdd5119159a5a593e9a3c86`. Preserve that fix, bare pyrorb dependency,
and current package metadata. Reconcile the script inventory to 169 tracked,
85 selected, 84 excluded; the experimental spatial wrapper remains excluded.
No change to GIS bootstrap policy; reassess the wheel download on the new head.
The new full CI result is pending; do not count historical passes as current.

**Provider evidence and acquisition:** the [ARR API documentation](https://data.arr-software.org/about)
permits point GET requests but does not specify the scalar datum or an
automated batch rate. The [2026v1 changelog](https://data.arr-software.org/changelog)
describes three significant figures for IFD output; the retained JSON/BoM
five-minute differences prevent treating that general statement as a proven
raw JSON quantization rule. Keep precision-derived acceptance criteria
independent; no 0.05 mm blanket tolerance. The first native-centre URL
(https://data.arr-software.org/?lat_coord=-29.4875&lon_coord=152.5875&type=json&AllIFDDatasets=1)
was inaccessible through the web retrieval surface and direct container curl
failed DNS resolution (exit 6). No new response admitted. Do not retry
the other 35 points from the disconnected environment.

The full native-centre coordinates are the Cartesian product of the six
latitudes -29.4875, -29.5125, -29.5375, -29.5625, -29.5875, -29.6125 and
six longitudes 152.5875, 152.6125, 152.6375, 152.6625, 152.6875, 152.7125.
Use the exact source path, one immutable snapshot, and 36 new-point maximum
for this one provisional untransformed GDA94 hypothesis only after the
operator confirms acceptable acquisition. The existing wrapper can capture
all events in the raw payload while selecting only 120 min / 1% for the
initial CLI check. Start with --inspect-cache and a zero budget, then an
explicit approved budget; preserve the raw responses and SHA-256/retrieval
records. Compare all 25 by 13 common events from the cached captures
with the correct AEP aliases, exact source version and original decimal
tokens; do not round the results to force agreement. Centre matches alone
do not resolve the datum. No live HTTP in the regression suite.

For an authentic geometry, the Bureau's
[Geofabric Surface Catchments](https://www.bom.gov.au/water/geofabric/about.shtml)
is a suitable public source (V3.3, CC BY 4.0). The catalogue identifies the
AHGFCatchment layer at
https://hosting.wsapi.cloud.bom.gov.au/arcgis/rest/services/ahgf/Geofabric_V3x_All_Products/MapServer/34.
Direct DNS resolution failed and web metadata/query retrieval failed.
Obtain an intact polygon fully covered by the native grid rather than
clipping a larger basin into a false catchment. Retain provider identifier,
source CRS and provenance, transform a copy explicitly if required, and
run the independent equal-area convergence protocol. Authentic geometry,
operator confirmation and 36 centre responses remain external dependencies.
No scientific acceptance or merge/release of #351 is claimed.

## Windows native acceptance on the authentic Geofabric catchment (2026-12-01)

Implementation head `e2a4e1a43c99f9ec9fe3af9322e345605558b1fe` passed all ten GitHub
checks. The test-data pin is unchanged. On Windows, the three focused native fixture
and weights tests passed on Python 3.11.16 and 3.14.6. These are source-checkout runs.

**ARR preflight.** The supplied [request manifest](evidence/spatial-ifd/arr_native_centre_requests.csv)
contains 36 unique positions in the expected row-major order. Every row, column,
coordinate and URL was checked against the native origin and spacing. The wrapper
ran with explicit EPSG:4283 grid and provisional request CRS, the recorded exact source
path, snapshot `native-2016-acceptance-gda94`, 120 min / 1% AEP, default local cache,
`--inspect-cache --max-new-points 0 --no-pause`. Result: 0 cached, 36 missing, zero
point requests. The [API instructions](https://data.arr-software.org/about) describe
point GETs and WGS84 for uploaded files. The [changelog](https://data.arr-software.org/changelog)
reports three significant figures. Neither establishes a permissible automated interval,
scalar datum or table-specific raw JSON quantization for this comparison. All 11,700
centre/event residuals remain unevaluated. Retain the F2 precision protocol above:
exact decimal diagnostics until both increments and rounding conventions are evidenced.
Do not infer a tolerance from the off-centre point. Next review 2026-12-12 or upon
receipt of an approved interval and provider conventions.

**Catchment acquisition.** The Digital Atlas [Geofabric Surface Hydrology Network V3.3
item](https://www.arcgis.com/home/item.html?id=cffa074a84f042dfa910fa9049a786e0)
provides BoM's lowest-level stream-segment catchments. Attribution © Commonwealth
of Australia (Bureau of Meteorology) 2022, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
Queried layer 1 for features contained in the 6 × 6 grid envelope (input EPSG:4283),
ordered by descending AlbersArea then ascending OBJECTID, and selected the largest.
The returned entire polygon has HydroID 26775986, OBJECTID 1981208, NCB_ID 3098071.
It is valid and strictly inside the reference extent. Both unmodified Esri JSON responses
were retrieved 2026-12-01 UTC, with `outFields=*`, `returnGeometry=true`, `f=json` and
`objectIds=1981208` at the [layer query endpoint](https://services-ap1.arcgis.com/ypkPEy1AmwPKGNNv/arcgis/rest/services/Geofabric_Surface_Hydrology_Network/FeatureServer/1/query).

| Response | Request | SHA-256 |
| --- | --- | --- |
| [Service CRS](https://github.com/Chain-Frost/ryan-tools-test-data/blob/b7fca6986abb870564452c6ed8f886461e2e8a10/hydrology/spatial-ifd-nsw-2026-12-01/catchment-26775986/ahgf-26775986.json) | default, EPSG:3857 | ad7dc6dbe153ac54fd84854aa568474abf21ca2b999bb3146d64c56700bf7c18 |
| [Reference CRS](https://github.com/Chain-Frost/ryan-tools-test-data/blob/b7fca6986abb870564452c6ed8f886461e2e8a10/hydrology/spatial-ifd-nsw-2026-12-01/catchment-26775986/ahgf-26775986-gda94.json) | outSR=4283 | 8c377b295735cdce5c5955b3f5df459d35d9f80a19da876d6fe5ceb726e65907 |

The inverse Web Mercator and inverse **GDA94 to WGS 84 (2)** operations reproduced
all 329 GDA94 ring positions within 1.97e-12 degrees of the service output. The default
local operation (1) differs. Calculations used the service-returned GDA94 copy.

**Independent BoM verification.** Each original raster affine defines the cell boxes.
Intersect them with the polygon in GDA94 and segmentize the intersections and whole
polygon at 0.0001 then 0.00005 degrees before projection into Australian Albers
(EPSG:3577). Use projected planar area and independently sum depth × area / area
over the footprint. Both implementations used identical BoM depths for each comparison;
the independent ASCII reader verified the raster reader's float32 conversion. The
existing off-centre ARR table supplied the 25 durations and 13 AEP labels only.
The Windows results below use the precision and area criteria in F3 above.

| Quantity | Result across both Python versions |
| --- | ---: |
| Independent catchment area | 7,167,168.17373 m² |
| Production whole / covered area | 7,167,168.17339 / 7,167,168.17293 m² |
| Positive-weight cells | 5 |
| Refinement change, maximum of total and summed absolute cell differences / total | < 2.31e-11 |
| Sum absolute production vs independent cell differences / total | < 1.79e-8 |
| Maximum cell-area difference | < 0.057 m² |
| Common events passing the 1e-6 mean and factor criteria | 325/325 |
| Production factors normalized with production weights, maximum absolute closure | 4.45e-16 or less |
| 120 min / 1% AEP independent and production mean | 94.308098334893 / 94.308098332596 mm |

Each method's own weighted factors close within 1e-12. A supplemental check applying
independent weights to production factors reaches 2.24e-10, above 1e-12; it includes
the measured differences between area methods. Retain this result alongside both
mean series. A second run on each interpreter with PROJ networking off and Python
socket connections/DNS disabled reproduced the event CSV hashes of its first run.

| Python | Per-cell areas | Event means and factor closure |
| --- | --- | --- |
| 3.11.16 | [36 cells](evidence/spatial-ifd/wpf-areas-3.11.16.csv) | [325 events](evidence/spatial-ifd/wpf-events-3.11.16.csv) |
| 3.14.6 | [36 cells](evidence/spatial-ifd/wpf-areas-3.14.6.csv) | [325 events](evidence/spatial-ifd/wpf-events-3.14.6.csv) |

BoM-only catchment verification is complete. ARR-centre capture, raw precision
qualification, full-grid residuals, cross-source catchment factors and their offline
replay remain open on #351 and #240.

## Approved 36-centre acquisition and offline replay (2026-12-01)

All 36 approved native-centre requests returned ARR **2026v1**. The [capture
manifest](https://github.com/Chain-Frost/ryan-tools-test-data/blob/b7fca6986abb870564452c6ed8f886461e2e8a10/hydrology/spatial-ifd-nsw-2026-12-01/arr-native-centres/arr-native-captures.csv) records the source URL,
request coordinates, archive member, version, byte count, SHA-256, retrieval and cache
insertion UTC. The original raw ZIP at acquisition commit `e5cba1a79408ff042824e626ec7153a3070e088c` was verified and extracted into [individual original JSON files](https://github.com/Chain-Frost/ryan-tools-test-data/tree/b7fca6986abb870564452c6ed8f886461e2e8a10/hydrology/spatial-ifd-nsw-2026-12-01/arr-native-centres) under test-data PR #6. Original archive SHA-256 was
`7a6818278db1f9fe28cd993afbd932f208524eefbb030f477656e71438f37002`.
First receipt 06:19:30 UTC, final cache admission 06:27:11 UTC. The first receipt time
comes from the HTTP Date and local download time. Subsequent times are the UTC cache
timestamps recorded immediately after response validation. BoM design rainfall depths
© Commonwealth of Australia 2016, Bureau of Meteorology. Other ARR source data
© Commonwealth of Australia (Geoscience Australia). The raw data carry their source
attribution. The CSV comparisons are derived works. [ARR attribution](https://data.arr-software.org/about),
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), [BoM disclaimer](https://www.bom.gov.au/disclaimer).

The existing wrapper inspected the same snapshot at zero budget (0/36 cached).
Its standard-library HTTP client received 403 on the first centre. A curl GET of the
same documented URL succeeded. The existing PointCache and collect_grids fetcher
interface admitted that first response and collected subsequent points serially using
the same URL, 60-second timeout and 8 MiB response limit. After 14 cached points
the service returned 429. Collection paused for 75 seconds, then waited 12 seconds
before each of the remaining 22 requests. All succeeded. These are observed run
conditions under this approval; the public API specifies no standing batch quota.
The unmodified wrapper then compared the 120-minute, 1% reference with
`--max-new-points 0` and reported 36 cached, 0 fetched, 0 NoData.

**Coordinates and precision.** The exact scalar inputs and response echoes agree at
four decimals at every centre. The published [map client](https://data.arr-software.org/static/js/datahub.js?v51)
rounds dragged marker coordinates to three decimal places and leaves manually entered
coordinates intact when recentering. Direct GET bypasses that UI rounding. All comparisons
use untransformed GDA94 native centre numbers. The provider's backend scalar datum and
sampling convention remain unconfirmed. F2 above froze exact-decimal comparison with
no numerical allowance until source quantization is independently documented. No
numerical pass band was estimated from these results.

**Cell comparison.** Only `AllIFDDatasets / BoM IFD Depths` was read, using the
native BoM baseline, 25 durations and 13 common AEPs. Preserved aliases are 63.2,
39.35 and 18.13% mapped to ASCII codes 63212, 39347 and 18127. All 11,700 pairs
were valid. Both asymmetric missing counts were zero. Of the 325 events, 322 agreed
exactly in every cell. The remaining 92 cell differences all occur at five minutes.

| AEP | Exact cells / 36 | ARR minus BoM catchment mean, mm (decimal depths) |
| ---: | ---: | ---: |
| 63.2% | 2 | +0.0284942674 |
| 50% | 4 | +0.0330176224 |
| 39.35% | 10 | +0.0389403099 |

Across all pairs: signed bias +0.000082906 mm, MAE 0.000245299 mm, RMSE 0.002988582 mm,
signed range −0.05 to +0.05 mm, maximum absolute relative difference 0.62112%.
A retrospective calculation using decimal nearest-tenth rounding with ties to even
reproduced **11,700/11,700** JSON values from the ASCII tokens. Half-up rounding missed
five ties. This constrains the observed behaviour in this population. It does not
independently establish the upstream algorithm or extend the preregistered criterion.
The [2026v1 changelog](https://data.arr-software.org/changelog) describes three
significant figures and does not explain these raw JSON ties.

Counts of nonexact events per cell, west to east, northern row first:

```text
2 3 3 3 1 2
3 2 3 3 3 2
3 3 3 3 1 2
3 3 3 3 2 2
3 3 3 3 2 2
3 3 3 2 2 2
```

There were 11,608/11,700 exact matches at the native alignment. Pairing each centre
with its west, east, north or south BoM neighbour produced 2,065, 2,071, 2,832 and
2,831 exact matches, respectively, in 9,750 overlapping pairs per direction. The
native alignment was retained.

**Catchment and replay.** For each source and event, verified the production
mean and normalized factors against independent EPSG:3577 weights on HydroID
26775986, and verified weighted closure within 1e-12 using each source's production
weights. Independent mean and factor relative errors met the existing 1e-6 limits.
Using original decimal depth pairs and the retained independent areas, the maximum
absolute difference between sources was 0.03894031 mm in catchment mean and
0.00969212 in a contributing cell's factor. For 120 minutes / 1% the source tokens
match everywhere. The wrapper reports up to 0.000003052 mm from the raster reader's
float32 conversion. The CSVs retain both numerical paths.

Each Windows interpreter (3.11.16 and 3.14.6) unpacked and SHA-verified all 36 responses,
built a fresh SQLite cache, and called collect_grids for all 325 events at zero budget.
Python socket connect and DNS were disabled and PROJ networking was off. All produced
grids reported 36 cached, zero fetched. Compared production grid depths to independently
parsed JSON tokens and raster values to independently parsed ASCII tokens cast to
float32. Production bias, MAE, RMSE and maximum absolute residuals agreed within
the observed raster conversion error plus 1e-12 mm. The exact cell CSV was byte-identical
across interpreters. The independently projected areas differ slightly by environment;
the maximum cross-version difference in an independent event mean was 4e-12 mm.

- [All 11,700 decimal cell pairs and signed residuals](evidence/spatial-ifd/native-cell-residuals.csv)
- [All 325 event metrics and catchment means](evidence/spatial-ifd/native-event-summary.csv)
- [Both sources' normalized factors in all five contributing cells for every event](evidence/spatial-ifd/native-catchment-factors.csv)

These CSVs are the 3.14.6 receipts. The decimal mean and factor columns use original
source tokens and the retained independently projected cell areas. The other mean and
factor columns reproduce the production and reference-reader paths.

**Disposition:** acquisition, cross-source comparison, authentic catchment and both
offline Windows replays are complete. No repeat download is needed. Formal scientific
equivalence remains open pending independent confirmation of the scalar datum, sampling
and source precision rules, followed by application of F2 to the archived values.
Keep the 92 exact-decimal differences visible. Next review 2026-12-12 or on provider response.

## Complete fixture adoption and permanent regression (2026-12-01)

[Data-only PR #6](https://github.com/Chain-Frost/ryan-tools-test-data/pull/6) merged at
`b7fca6986abb870564452c6ed8f886461e2e8a10`. The independent [hosted extraction and verification](https://github.com/Chain-Frost/ryan-tools-test-data/actions/runs/46591682038)
passed on Python 3.11. It verified the original archive SHA-256 and CRC, all 36
original member hashes/byte lengths, exact request coordinates, source axes and
version, both original catchment response hashes/CRS and all 11,700 cell-event
pairs against the retained BoM ASCII tokens and existing decimal comparison CSV.
Independent counts and metrics reproduced 11,608 exact pairs, 92 differences
confined to five minutes, max 0.05 mm and RMSE 0.002988582261143891 mm.
The [intake receipt](https://github.com/Chain-Frost/ryan-tools-test-data/blob/b7fca6986abb870564452c6ed8f886461e2e8a10/hydrology/spatial-ifd-nsw-2026-12-01/arr-native-centres/independent-intake.json)
also independently reproduced the retrospective nearest-tenth diagnostic. No new
ARR queries or source transformations. A shallow hosted checkout initially failed
to switch to the data-only base after successful source verification; fetching
the exact base fixed publication. Only original data/provenance and documentation
are merged into data main; no acquisition or extraction workflow is included.

The parent now pins the merged data revision. Removed the duplicate source ZIP,
capture manifest and both raw Geofabric JSON files from the parent branch tip;
historical evidence and original archive identity remain in Git history. Keep
derived comparison CSVs and accepted area/mean receipts here. Permanent offline
regression now exercises all 36 genuine point responses and 325 events, exact
source residuals and the authentic catchment on both depth arrays. The new
regression requires integrated CI; no new test pass or formal provider
equivalence is asserted by this commit. Scientific gate remains limited to
provider scalar datum, sampling and raw precision confirmation.

[Initial integrated run 46592315783](https://github.com/Chain-Frost/ryan-tools/actions/runs/46592315783) passed inventory and patch whitespace but stopped at Ruff FURB157 on the new test's integer Decimal constructor. Corrected that constructor and formatted the function signature; no numerical acceptance change. Requalification pending.

Run 46592485791 passed Ruff lint, inventory and whitespace; the formatter requested one additional blank line before the native-capture constants. Applied the exact requested formatting without changing test behavior. Requalification pending.

## Owner acceptance and integration disposition (2026-12-01)

The owner accepted the previous engineering assessment and authorized final review and integration of
[#351](https://github.com/Chain-Frost/ryan-tools/pull/351). The assessed implementation preserves
all original rainfall values. Of 11,700 raw-token pairs, 11,608 agree exactly; the remaining 92
differences occur only at five minutes for 63.2%, 50% and 39.35% AEP. Maximum absolute and relative
cell differences are 0.05 mm and 0.621118%; RMSE is 0.002988582 mm. The largest catchment mean
difference is 0.03894031 mm (0.391186%); all events of 10 minutes or longer match at original
source precision. Independent area and factor checks and both Windows offline replays passed.
The maximum contributing-cell normalized factor difference is 0.00969212 dimensionless. No
simulated flood-peak impact was evaluated.

Accept the bounded implementation for practical engineering use within the tested population.
The observed differences are consistent with source rounding. Preserve the exact residual
diagnostic; the retrospective nearest-tenth ties-to-even match is not a provider-certified
rounding rule. Do not add corrective rounding or an arbitrary tolerance. Datum and sampling
near native cell boundaries, broader population coverage, raw precision and live-request
reliability remain separate follow-up [#369](https://github.com/Chain-Frost/ryan-tools/issues/369).
The recorded Windows live acquisition required an injected fetcher following a standard-library
HTTP 403, and later encountered HTTP 429. Offline replay is qualified; do not claim universal
live transport qualification or a standing approved batch quota. The experimental wrapper
remains repository-only, not selected for installed-script/MCP promotion. No ARF, climate,
loss, RORB or hydraulic acceptance added.

**Final implementation qualification:** exact head `20a0a18c9203cee809e19082966e2a34a289b08d`
passed all seven [Python CI jobs](https://github.com/Chain-Frost/ryan-tools/actions/runs/46592609431)
and all three [TUFLOW input validation jobs](https://github.com/Chain-Frost/ryan-tools/actions/runs/46592609412).
Hosted Windows Python 3.11 reported 3,740 passed, 17 skipped and eight deselected, including the
new full native-population/catchment offline regression. Strict policy, package, Ruff/format,
POSIX security and MCP smoke passed. The four runtime/wrapper blobs and three original
test modules are byte-identical to the independently clean-reviewed `b6fa351a` candidate;
new native fixture regressions and receipts were qualified on the integrated head.
The merged fixture pin remains `b7fca6986abb870564452c6ed8f886461e2e8a10`.
Only documentation disposition changes in this final batch. Final integrated-head review,
required checks and authorized main merge remain to be verified. Main-push/release gates
are not waived. No additional point acquisition or native numerical replay is required.


## WA acquisition ownership (2026-12-05)

The WA-wide acquisition plan in [#370](https://github.com/Chain-Frost/ryan-tools/pull/370) is complete.
[PMP Datapack #17](https://github.com/Chain-Frost/pmp-datapack/issues/17) is the authoritative record for
further acquisition, preparation, provenance and distribution. The existing
[historical acquisition evidence](https://github.com/Chain-Frost/ryan-tools/tree/29e526f6e133885ebead8ced5420b65ff167ac6a/docs/work/evidence/wa-ifd)
remains commit-pinned in that issue; do not duplicate it in Ryan Tools.
National ARR temporal-pattern preparation and the coverage audit are recorded in Datapack.
WA-wide BoM rainfall data have not been acquired; provider conventions and permitted access remain under
[#369](https://github.com/Chain-Frost/ryan-tools/issues/369). Ryan Tools owns consumer software, not the production
data inventory. This handoff does not admit or publish any dataset.
