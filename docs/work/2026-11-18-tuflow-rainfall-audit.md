# TUFLOW rainfall and loss input audit: 18 November 2026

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
