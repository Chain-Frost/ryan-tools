# TUFLOW rainfall and loss input audit: 18 November 2026

## Current delivery status — 2026-12-20

**Status:** Merged bounded software; engineering acceptance open.

**Next review:** 2027-01-03 or when the specified evidence or owner decision becomes available.

#326/#355 were delivered through [#365](https://github.com/Chain-Frost/ryan-tools/pull/365) at `03b50c6f`; [main CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/46544564604) passed. #323 and #324 retain owner context, SGS and spatial/hydraulic acceptance; #319 remains separate. [#536](https://github.com/Chain-Frost/ryan-tools/issues/536) owns verified generation-metadata association, without double-applying adjustments. Do not infer design-run pruning or new actual project evidence.

The record below preserves the original implementation, testing and review history. Earlier statements such as “draft”, “no main merge”, planned review dates and then-current tasks are historical and superseded by this reconciliation; no new native test or release is asserted.

## Historical evidence (prior checkpoints)

- Issues: [#323](https://github.com/Chain-Frost/ryan-tools/issues/323) base,
  [#324](https://github.com/Chain-Frost/ryan-tools/issues/324) stacked material × soil grouping.
- Current delivery: source-only initial implementation in a draft PR; no
  merge or TUFLOW execution authorised.
- Initial implementation: inert BAT/TXT plan reuse, selected TCF contexts,
  BC-adjusted RF series totals, material/soil definition inventories,
  factor-only grouping and non-overwriting JSON.
- Known limitations: no certified effective rainfall after RF GIS/global
  adjustments, no native TUFLOW validation, no verified spatial activity
  without paired model-cell check grids; nonzero status on unresolved runs.
- Validation: synthetic Python tests for defined data and factor grouping.
  Windows Python 3.14, installed wheel, native model/SMB and PyTUFLOW
  integration checks not performed in this environment.
- Next: review source, validate against genuine model data; complete #324
  on a stacked PR; identify required public PyTUFLOW APIs for unresolved
  rainfall factors and native check-grid verification. Keep #319 separate.
- Next review: 2026-11-23.

## Stacked #324 checkpoint

- Streamed, aligned check-grid co-location of material/soil IDs; optional
  active-cell mask, explicit target run index for multi-run plans.
- Normalize loss-relevant material and soil properties and collapse neutral
  dimensions, including nonzero imperviousness influence when coupled.
- Raw observed pairs, source rasters and loss group counts exposed in terminal
  and optional JSON; independent check-grid/run provenance not claimed.
- Six focused portable synthetic tests pass together. No Windows Python 3.14,
  native check-grid, wheel or independent TUFLOW acceptance yet.
- The extension is stacked on base #323, remains draft pending review.

- Direct native TUFLOW `_grd_check` GIS reader added to stacked #324 (Code/Material/Soil_ID); synthetic GeoPackage tests cover active/inactive and absent soils. Default optional material IL/CL and imperviousness corrected against TUFLOW 2026.3 documentation.

## 18 November: code-review corrections

- Replaced unsupported PyTUFLOW run-context `get_inputs` and GIS path
  `gis_attributes` usage with supported recursive `find_input` and managed
  `GISAttributes` reads.
- Fail closed for headerless materials with unrecognised schemas, malformed
  BC adjustments, unresolved TS1 group metadata, nonfinite/partial soil
  parameters, and incomplete/conflicting RF factor inventories.
- Added shared finite method-specific soil validation for the base and stacked
  spatial grouping code. Explicitly active raster cells with absent material
  or soil IDs now raise rather than disappearing from group counts.
- Keep source-only engineering qualifications separate from the required
  exact-head Python 3.14 CI, installed-PyTUFLOW/API and native TUFLOW evidence.

## 29 November 2026: main reconciliation

- #327 was merged into parent #326 at `3b7e3d92c265e0a6cd87c03da90e48e0ca37fa8e`; its check-grid grouping is retained.
- Reconcile main `500feb7eca4389b3a32cbfda1cf90a1029b70a5c`, retain the 1.3.1 wheel at upstream 0121101 and Python 3.11 compatibility. Shared inventory: 167 files / 85 selected / 82 excluded.
- Historical exact-head Python CI run 44239500524 succeeded; review threads resolved. Fresh CI, strict Pyright, package/copied wrapper and native evidence are pending.
- Add BC/GIS provenance, ordered adjusted rainfall series and validated time coordinates. Effective spatial and global rainfall remain unresolved.
- Next review: 2026-12-06. Validate authentic saved models and check-grid/run pairing. Additional #324 work remains stacked on #326. No merge to main or release.

## #324 follow-up: ordered assignment and footprint evidence

The earlier #327 child is retained in #326. A new stacked child adds ordered, pre-resolved active-cell membership grouping, winning command provenance, optional aligned rainfall-footprint masking and more conservative soil signatures. It intentionally leaves actual cell-centre/conditional assignment resolution and native run identity open. Synthetic regressions cover overlap precedence, footprint selection, incomplete assignments and loss signatures. Native TUFLOW 2026 qualification remains separate under #319. No model run or pruning is authorised by this work.

## 30 November 2026: owner acceptance and follow-up

- [#323 receipt](https://github.com/Chain-Frost/ryan-tools/issues/323#issuecomment-7265840776): three owner SMB contexts matched retained TLF series (46, 20, 26 ordinates, maximum 0.00004991 mm); four audit runs took 9.97–14.74 s with uncontrolled caches. Controlled native BC totals and global/polygon factors matched to 0.000040 mm. Second owner context failure remains unresolved without a minimal reproducer.
- [#324 receipt](https://github.com/Chain-Frost/ryan-tools/issues/324#issuecomment-7265840773): native controlled regular-grid reconstruction matched five observed pairs, 64 active cells / 56 RF footprint cells, on installed #355 21b6deb8 under Python 3.11 and 3.14. Owner SGS spatial acceptance remains open.
- [#322 receipt](https://github.com/Chain-Frost/ryan-tools/issues/322#issuecomment-7265840774): #332 ff2bb34c passed 44 matched-source ARR comparisons on both Python endpoints. Alternate BoM export 522 cells passed; the exact original #317 file is unavailable.
- [#319 receipt](https://github.com/Chain-Frost/ryan-tools/issues/319#issuecomment-7265840791): 42/42 stepped materials fractional-depth cases matched within 0.01 mm; two exceeded frozen 0.065 m³ volume limit. Smoothing and ponded-soil behaviour differ. Do not claim general hydraulic equivalence or design-run pruning acceptance. Retain the raw owner evidence locally.
- Follow-up software: handle pinned-reader fractional integer BC results without changing input data; retain explicit NONE method; support native single-layer Soil_ID_L1 and _grd_check_R names without guessing multilayer behaviour. Current exact-head CI/review and targeted native recheck remain required. No main merge or release authorized.

## 1 December 2026: qualified source and installed acceptance handoff

[#326 `20259a9a`](https://github.com/Chain-Frost/ryan-tools/pull/326) and [#355 `c0b4c38a`](https://github.com/Chain-Frost/ryan-tools/pull/355) passed all seven hosted checks and independent exact-head review. Hosted Python 3.11: 3,649 and 3,658 passes respectively, 17 documented skips and eight deselections each. [Owner installed receipt](https://github.com/Chain-Frost/ryan-tools/issues/240#issuecomment-7276544706) used the hash-verified repository PyTUFLOW 1.3.1 wheel with pandas 3.1.1 on Windows 3.11.16 and 3.14.6. Eight invocations covered 24 context checks with unchanged inputs. Integer BC multiplication yielded 6.0, 8.4 and 8.4 mm, maximum ordinate residual 4.45e-16 mm. NONE is defined. Automatic and explicit stock Check.gpkg selection matched five material-soil pairs over 64 active cells (12, 16, 4, 16, 16); prior 56-cell footprint evidence retained. Exit 1 deliberately exposes unresolved spatial findings. No repeat native simulations. [Final WP-C handoff](https://github.com/Chain-Frost/ryan-tools/issues/240#issuecomment-7277285049).

The coordinator incorporates the qualified stack without changing its implementation or tests. Keep #323 second owner-context IndexError, #324 production SGS/multilayer/Quadtree limitations, #317 original named BoM export and #319 volume-closure/smoothed/ponded/pruning gates open. Do not replace the accepted PyTUFLOW pin or claim general hydraulic equivalence. New integrated-head checks and owner main-merge approval required.
