# RT18-D: engineering evidence reuse

Tracking: [#518](https://github.com/Chain-Frost/ryan-tools/issues/518), [#406](https://github.com/Chain-Frost/ryan-tools/issues/406).

Prepared using ChatGPT Instant, not a high-thinking model. This is a source-review decision record, not engineering qualification.

## Existing contracts

- `processors/tuflow/base_processor.py`: source identity and fingerprint, parsed run code, entity filters, input health, rejected samples, processed frames and categorical source metadata. Leave the processor hierarchy unchanged.
- `processors/tuflow/_parquet_frames.py`: categorical restoration and loss checks. Retain the existing persistence contract.
- `functions/tuflow/peak_comparison.py`: `PeakSelectionResult` retains the policy and duration/critical tables; the workbook records coverage assumptions, population and ranking interpretation. No new universal result class is justified by this consumer.
- `functions/hydrology/regional_comparison.py`: `Comparison` retains catchment, method, native ARI, source locator, flow in m3/s, numerical inputs, references, interpolation factor and warnings. `COMPARISON_ONLY` is not design acceptance.
- `orchestrators/hydrology/regional_batch.py`: `BatchRow` retains the outcome or error; its summary is a projection, not the complete calculation trace. Check the existing detailed workbook and project manifest before adding any missing fields.
- `classes/column_definitions.py`: reuse the existing column registry and Excel exporter for report descriptions.

## Adoption rule

Follow the [engineering calculation standard](../ENGINEERING_CALCULATION_STANDARD.md). Identify a concrete missing item at a consumer boundary before changing code. Prefer carrying existing evidence forward, not recomputing it. Keep source identity, native event notation, units, warnings and failure reasons intact. Store shared metadata once where practical; use categorical columns for repeated tabular text only where beneficial. Do not introduce a second serializer or mandatory generic result wrapper.

## Remaining checks

Trace regional summary and detailed exports against Comparison, including held rows and source ARI; inspect culvert calculation outputs and publication manifests for actual evidence loss. Add focused regression tests for any confirmed gap. Preserve existing public schemas unless an explicit migration is justified. Native engineering acceptance remains separate. No executable repository tests or production performance measurements are claimed by this record.
