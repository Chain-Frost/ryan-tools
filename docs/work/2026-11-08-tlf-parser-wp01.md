# WP01 — TLF parser metadata reliability and diagnostics

## Current delivery status — 2026-12-20

**Status:** Merged parser metadata; optional HPC native/SMB gate remains.

**Next review:** 2027-01-03 or when the specified evidence or owner decision becomes available.

#251 merged to main at `23fca34f`; [main CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/42549217862) passed and #239/#224/#231 are closed completed. Keep optional HPC companion scanning disabled by default and do not claim native share/active-writer performance qualification.

The record below preserves the original implementation, testing and review history. Earlier statements such as “draft”, “no main merge”, planned review dates and then-current tasks are historical and superseded by this reconciliation; no new native test or release is asserted.

## Historical evidence (prior checkpoints)

| Field | Value |
| --- | --- |
| Status | #239/#224/#231 implemented; staging into draft #251 for combined validation, with native HPC/SMB acceptance still open |
| Owner | ChatGPT (WP01), for maintainer review |
| Created / updated | 2026-11-08 |
| Next review | 2026-11-15 |
| Starting baseline | `main@5ad632cc9a17b302ad3f4f2b55315a1e2e8d1d51` |
| Allocation | [#240 WP01](https://github.com/Chain-Frost/ryan-tools/issues/240) |
| Requirements | [#239](https://github.com/Chain-Frost/ryan-tools/issues/239), [#224](https://github.com/Chain-Frost/ryan-tools/issues/224), [#231](https://github.com/Chain-Frost/ryan-tools/issues/231) |
| Delivery | [#251](https://github.com/Chain-Frost/ryan-tools/pull/251) (#239 and WP02 integration), [#259](https://github.com/Chain-Frost/ryan-tools/pull/259) (#224), [#263](https://github.com/Chain-Frost/ryan-tools/pull/263) (#231) |

## Scope and implementation

Keep shared TLF metadata parsing in
`ryan_library/functions/parse_tlf.py`; TLFProcessor, log summary and
activity reporting must share existing parsers. Do not duplicate PyTuflow/TPC
or existing mass-balance product readers; do not modify model naming,
unique-run semantics or the failure-state contract in #195/#223.

### Stage 1 — #239 (PR #251)

- Parse hyphen-separated names such as `IL-PEBBLE` while preserving ordinary
  and underscore variable names and excluding event/scenario placeholder keys.
- Keep malformed assignment warnings.
- Assert parser, TLFProcessor and public log-summary paths.
- The combined #251 parent now also includes independently reviewed WP02
  documentation from #234/#98. Its current documented integration intention
  is **one eventual squash merge into main** after other stacked work is
  reviewed and incorporated. Do not re-introduce duplicate WP02 changes.

### Stage 2 — #224 (PR #259, stacked on #251)

- Validate complete signed/exponent tokens for model times, runtime/CPU and
  final mass error; reject malformed and non-finite values without accepting
  prefixes. Do not equate absence of mass error with solver failure.
- Preserve control filenames containing multiple dots, spaces, forward or
  back slashes, UNC/relative/bare paths, and explicit redirect suffixes.
  ECF and BC Event File metadata remain stems, while TEF values from opened
  .tef files retain the full basename and extension, matching the archived
  source-specific contract. TGC/TBC/BC_dbase remain basenames with extension.
- Accept abbreviated/numeric month timestamps and optional seconds.
- Decode UTF-8/Windows-1252 per complete line, either side of the 10 MiB
  boundary. Large-log headers stream; the tail reads at most 30 KB/100 lines
  and discards an arbitrary partial line at seek boundaries.
- The first full Python CI run found three regressions: two synthetic
  large-log footer-path expectations and an ECF redirect suffix in an
  archived real TLF. All three have been corrected in the #259 branch;
  rerun exact-head tests to validate, do not accept the earlier failing run.
- Merge of concurrent #251 WP02 documentation was recorded as a normal
  two-parent commit in #259; no unrelated history discarded.

### Stage 3 — #231 (PR #263, stacked on #259)

- Parse typed integer main-TLF final-summary WARNING, CHECK,
  1D-negative-depth, HPC-repeat/NaN and quadtree ZC/ZU/ZV/ZH metrics;
  unknown remains missing, not zero.
- Add optional same-folder, same-run-code `*.hpc.tlf` companion scan:
  explicit default **off** in the maintained log-summary wrapper; Python
  callers can opt in per call. Reads complete bounded lines without
  exclusive locks or a competing result/TPC reader.
- Record explicitly labelled active-2D/sealed-wall and groundwater
  active/sealed-wall counts separately; groundwater-labelled HPC allocations do
  not establish the number of cells with groundwater flow. Do not sum
  duplicate/multiple-domain counts.
- Label `HPC_nWet_Observed_Max` as the maximum **among sampled rows**,
  alongside sample count; it does not establish a full-solver timestep
  maximum. Include companion status and expected path for provenance,
  incomplete/truncated or changed inputs. Companion absence never discards
  the original completed-run row.
- Regression tests exercise the pinned two Module 11 HPC logs with their
  exact active-cell/sampled-nWet counts, EG15/EG01 main-TLF counters, missing
  companions, zero observations, truncation and multi-domain ambiguity.
  New fields and units are in `column_definitions.json`, with guidance in
  `ryan-scripts/TUFLOW-python/README.md`.
- The initial Ruff failures (complexity and redundant prefix tests) were
  addressed by splitting the companion reader into smaller helpers.
  Exact-head hosted CI still determines acceptance.

## Merge and acceptance gates

1. The #259 and #263 implementation is staged for incorporation in the draft #251 feature branch; retain both prior PRs as review records. This authorises **no merge to main**. The final intended delivery remains one separately authorised squash of #251.
2. Confirm **the integrated #251 exact-head** Fast PR checks and Python CI, including
   Ruff/format/strict Pyright, hosted Python 3.14 tests, package and
   installed/script smoke. No inference from older green commits.
3. Validate installed/copied-wrapper behavior headlessly and on native
   Windows for real-data parser changes; benchmark optional HPC streaming on
   an SMB/UNC share and with an active writer before enabling it broadly.
4. Existing archived-output fixtures are not licensed solver re-runs;
   sampled HPC maxima and model-size counts are evidence, not automatic
   engineering acceptance thresholds.
5. No release, new solver run, production file changes, dependency repin,
   unrelated refactor or main merge are authorised by this record.

## Next action

Confirm final combined #251 exact-head Windows CI and a fresh Codex review, then reconcile the linked WP01 PRs and issues. #263's earlier hosted test failure was caused by passing the optional keyword even while disabled, violating a dashboard parser mock; preserve the default call signature. Keep optional HPC companion scanning off until native share-performance/active-writer acceptance is recorded.
