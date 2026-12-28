# TUFLOW STEPPED rainfall to RORB direct-depth STM

| Field | Value |
| --- | --- |
| Status | Canonical converter handoff merged/released; matched RORBwin 6.52 reference and recession remain open (#349) |
| Owner | #118 maintainer |
| Updated | 2026-12-21 |
| Next review | 2027-01-04 |
| Delivery | [PR #118](https://github.com/Chain-Frost/ryan-tools/pull/118), branch `fix/rorb-stm-rainfall-and-library-integration`. Merged into main as `5a237cb94841dfff250b30a376451c26680440c8`. Public conversion evidence uses reconciled implementation `97122284`. |

## 2026-12-21 · PyRORB time column

[Issue #473](https://github.com/Chain-Frost/ryan-tools/issues/473) closed completed for the CSV handoff from PyRORB. Native matched reference remains #349.
The controlled example uses four 15-minute intervals with gross depths 0, 5, 0 and 3 mm. Check the
entire sequence including the zero anchor and exporter tail. An 8 mm total alone cannot detect a timing shift.
[Native comparison #349](https://github.com/Chain-Frost/ryan-tools/issues/349) still requires the matched project
run and full recession. Retain original exports and event metadata.

## 2026-12-03 delivery reconciliation

The canonical producer integration [#365](https://github.com/Chain-Frost/ryan-tools/pull/365) merged on
1 December and the current [ryan-tools v26.12.2.1](https://github.com/Chain-Frost/ryan-tools/releases/tag/v26.12.2.1)
tags reviewed main `575409ad2a3f0be69ebdd052b54b8fd4aeec2480`. The prior #364 installed-consumer evidence
covers PyRORB 26.12.1.1; subsequent PyRORB v26.12.2.1 is published, not freshly replayed in this review.
No second STM writer or repeat of the checked public conversion is needed. The single uniform rainfall
direct-depth DESIGN scope remains bounded.

[#349](https://github.com/Chain-Frost/ryan-tools/issues/349) is still open: choose a matching approved
export/catchment and actual RORBwin 6.52 reference, compare single/batch output and every intended interval,
then compare native site hydrographs, peak/time, gross depth, clock and full recession at the same effective
parameters. The default horizon is not proof of recession; keep limited or unavailable evidence unverified.
Do not substitute CMD/PyRORB for the matched 6.52 reference or repeat previously accepted archive tests.
See the [RORB generation/validation handoff](2026-11-05-rorb-readers-mcp.md#2026-12-03-model-generation-and-validation-handoff).
This is a documentation-only issue/PR/release review, not fresh native acceptance.

## Public producer data

Used the original [PyTuflow ARR 60-minute export](https://github.com/TUFLOW-Support/PyTuflow/blob/f2b1ec8e80d6ddf02fdd49c409eda5a3fca2687f/docs/assets/tables/SEQ_CatchmentA_RF_01p60m.csv)
and its [preburst/climate companion](https://github.com/TUFLOW-Support/PyTuflow/blob/f2b1ec8e80d6ddf02fdd49c409eda5a3fca2687f/docs/assets/tables/SEQ_CatchmentA_CC_RF_01p60m.csv).
Both were read unedited in disposable local folders on Windows 10 / Python 3.14.6.

- The single-file CLI selected TP07. The critical-storm table selected `SEQ_CatchmentA,01p,060m,TP07` with input
  template `{model}_RF_{aep}{duration_minutes}m.csv` and column template `{tp}`. Both used model title `Public`.
  Both produced byte-identical `Storm_SEQ_CatchmentA_01p_60m_tp07.stm` files. Dry runs created no output directories.
- Compared all 12 interval depths against the source column under the existing ten-significant-digit writer policy.
  The zero-time placeholder and the extra dry row at 1.0833333333333333 h were omitted. The retained five-minute
  intervals end at 1 h. The STM declares timestep 0.08333333333 h and horizon 200 increments. The first and last
  depths are 11.63423749 and 8.431672118 mm. Source total 105.0021434385885957 mm, written total 105.002143431 mm.
  The largest absolute change from formatting one depth was 0.000000004083378 mm.
- On the 2.5-hour series in the companion file, automatic mode rejected the mismatch with the 60-minute filename.
  Explicitly dropping the verified extra terminal zero retained all 30 intervals, including all 18 dry TP07 bins.
  The TP07_2050_SSP2 series retained 30 intervals totalling 127.0319071127 mm.
- Repeating both modes refused existing outputs and preserved their bytes. A batch with a valid row followed by
  an invalid TP produced no output. An output template escaping the root was also refused.
- The independent public [TUFLOW M06 tutorial](https://wiki.tuflow.com/Tutorial_M06) has a different input contract:
  its rainfall station file uses a plain `time` header and prints the ten-minute clock as 0.17, 0.33, 0.50, etc.
  The existing converter rejects its header. The successful tests above used original PyTuflow exports.

## Verification and outstanding work

The converter, orchestration and script-inventory tests passed locally (58 passed, six skipped).
The reconciled branch needed the two new repository-only paths added to the per-file inventory ledger.
The PR holds hosted results for the final commit. No script installation or MCP selection changed.

[PyRORB #252](https://github.com/Chain-Frost/pyrorb/pull/252) at `fbe0e3c9` passed all 24 direct-STM tests in
an isolated Python 3.14.6 wheel installation outside the checkout. The installed codec read and round-tripped the
public outputs above. For the 12-bin example, canonical text matched after normalizing Windows line endings.

The installed RORBwin 6.52 executable is available. A matched native reference for these public rainfall inputs was
unavailable, so peak flow, peak time, recession and adequacy of the 200-increment horizon await a paired native run.
Retain the existing writer until a qualified released wheel contains the direct-depth API, then repeat producer and
installed-wrapper checks under #346. [Consumer tracking #346](https://github.com/Chain-Frost/ryan-tools/issues/346)

## Released-codec adoption — 2026-11-29

The bounded [paired public RORBwin comparison](https://github.com/Chain-Frost/ryan-tools/issues/349#issuecomment-7239183411)
matched 201 printed discharges, but flow was still receding at 200 increments.
The archived project comparison and adequate recession horizon remain open in #349; do not repeat the public run.

[PyRORB 26.11.29.2](https://pypi.org/project/pyrorb/26.11.29.2/) publishes
`runoff_routing.rorb_model.DirectDepthStorm` and `runoff_routing.rorb_codec.serialize_direct_design_stm`.
The [release receipt](https://github.com/Chain-Frost/pyrorb/issues/213#issuecomment-7253378168)
records public wheel SHA-256 `9b0c993fb1515ac4bcd6ac0639ff92fae8901dd6adda531e10dd485537a0eedf`
and 93 installed-wheel tests. The consumer switches only the serialization boundary, keeping the ten-significant-digit
depth/timestep policy before Decimal construction. Scientific-notation spelling can differ without changing values.
A missing writer API produces an actionable upgrade error; no fallback serializer or version pin is introduced.
Existing CSV preparation, naming, zero handling, preflight and publication are unchanged.

Candidate regression checks cover ordinary full text, rounded/exponent tokens, exact interval totals and clocks,
typed validation and old-wheel API absence. Consumer CI, independent review, installed-wheel and public producer
replay remain to be recorded against this candidate. No new native launch or release is claimed.

### Canonical namespace preparation — 2026-11-30

[#352](https://github.com/Chain-Frost/ryan-tools/pull/352) passed exact-head hosted and installed replay on 26.11.29.2 ([WP-D receipt](https://github.com/Chain-Frost/ryan-tools/issues/240#issuecomment-7258166694)). The combined cutover now calls `pyrorb.rorb_model.DirectDepthStorm` and `pyrorb.rorb_codec.serialize_direct_design_stm`. Historical 26.11.29.2 paths above are deliberately retained as evidence, not current usage guidance. Final source/installed qualification requires the published canonical namespace wheel; #349 remains open.
