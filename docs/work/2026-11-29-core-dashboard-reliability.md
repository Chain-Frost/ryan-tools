# Core utilities, archive and dashboard reliability

## Current delivery status — 2026-12-20

**Status:** Complete — qualified Phase 2 delivery.

**Next review:** — (bounded work complete; separate follow-ups remain in their owning records).

[PR #387](https://github.com/Chain-Frost/ryan-tools/pull/387) merged to main at `3c97400c`; [main CI](https://github.com/Chain-Frost/ryan-tools/actions/runs/50569686631) passed. The #363 native VS Code correction and earlier source merges are retained; #341 closed. Remaining report-dashboard acceptance is tracked separately under #198; no native replay is implied.

The record below preserves the original implementation, testing and review history. Earlier statements such as “draft”, “no main merge”, planned review dates and then-current tasks are historical and superseded by this reconciliation; no new native test or release is asserted.

## Historical evidence (prior checkpoints)

## RT2-C native terminal correction

On 2026-12-03 the original #363 head `0cf9ba281cbec6aaa65d5d307b9b3d858d9c1545`
passed report and exit parity in Windows 10 VS Code 1.147.0. The live PO case
retained pieces of its transient frame in the terminal buffer after exit.
The log summary cleared its live frame and retained INFO, WARNING, ERROR
and independent file logging as intended.

The PO workflow now uses the existing parent console relay, drains queued
console lines before Rich exits and clears the final transient frame.
The 65 focused tests passed on CPython 3.11.16 and 3.14.6. Ruff, strict
changed-file Pyright and Loguru policy passed. The rebuilt wheel is
`ryan_tools-26.12.3.1-py3-none-any.whl` with SHA-256
`ebf06619d94d2ef2aff03318ac9606e5756a49dd52ecb56cc7d91942cc255833`.
The corrected native receipt, exact-head review and hosted checks are
tracked on #363. Next review is 2026-12-06. RT2-A coordinates integration.

## Original work and lineage

**Status:** Active — implementation candidate; hosted and native acceptance pending.
**Updated:** 2026-11-29. **Next review:** 2026-12-06.
**Owner:** WP-B assignment agent / integration coordinator.
**Scope:** [#308](https://github.com/Chain-Frost/ryan-tools/pull/308),
[#310](https://github.com/Chain-Frost/ryan-tools/pull/310),
[#341](https://github.com/Chain-Frost/ryan-tools/issues/341);
coordination [#198](https://github.com/Chain-Frost/ryan-tools/issues/198) and
[#240](https://github.com/Chain-Frost/ryan-tools/issues/240).

- B1: `c16b0b62` passed six hosted jobs (43180696615); removed defective
  default console filter verified and outdated P1 thread resolved. Fresh
  independent review and real VS Code Windows terminal acceptance remain.
- B2: `d3b68ecd` corrects the three lint findings and two format locations
  from 43383464409 and 46273760296. Previous native share/ACL/split-archive
  evidence remains applicable; final-head CI and review required.
  Intermediate tree publication error at `c258fd4` was restored at
  `904bcd0`; verified final tree comparison before subsequent push.
- B3: opt-in persistent failed rows in existing dashboard, bounded selection
  and omitted count, per-run JSONL file with full path/reason/index; malformed
  rows and fatal-error behavior retained. Added spawned-worker and renderer
  regressions. No hydraulic calculation change. Candidate not yet validated.
- Base main `500feb7eca4389b3a32cbfda1cf90a1029b70a5c`; branch `fix/po-peak-failure-visibility-341`.
  Keep #308 and #310 histories; #341 changes renderer selection/note, #308
  changes constructor/exit and logging. Integrate #308 before #341, #310
  independently, and confirm Agent E runner behavior. No main merge or publish.
- Next: verify Python 3.11 hosted Ruff/format, strict Pyright, focused and
  installed-wheel/copied-wrapper validation; fresh independent review.
  Native Windows VS Code #308 and combined acceptance remain external.
  Python 3.14 must pass before release.

2026-11-29: #308 exact-head independent review completed without findings.
#310 annotation-only follow-up `ae8ee19b` fixes strict Pyright's deprecated
Iterator overload of contextmanager. #354 initial preflight rejected main
complexity and two test lint findings; extracted the process-pool loop and
corrected the tests, adding compact rendering for short terminals. Initial
Codex review on `9bf0162b` completed without findings; subsequent review
identified regression expectations for transported worker exceptions and
matching spawn contexts. Both corrected at `ec29e37d`. Latest review reports
40 focused passes with TERM=xterm, with the synthetic terminal case failing
under TERM=dumb; set TERM explicitly in the follow-up test. Final-head CI
and review remain required. #310 strict typing corrections and test-only
private-helper suppression are complete at `6260158f`; exact-head Codex
review has no findings, and run 46275214417 passed Ruff/POSIX preflight,
with remaining jobs pending. #341 implementation PR is #354. Agent E
coordination is recorded on #311 and #240; native acceptance remains open.

## Formal source PR merge receipts (2026-12-01)

### PR #308

Owner-directed formal GitHub merge of [#308](https://github.com/Chain-Frost/ryan-tools/pull/308) into [#363](https://github.com/Chain-Frost/ryan-tools/pull/363). Original qualified source `c16b0b62fba0905e7f889d1ae10e73664d2b5899` is already an actual ancestor of the integration head `7a43e27f09897c1dfbde15354eeac9a44eb13a4f` (behind=0). The original console relay, transient-frame cleanup and independent file logging are retained in the combined dashboard candidate; preserve the existing #354 failure persistence. [Original acceptance](https://github.com/Chain-Frost/ryan-tools/pull/308#issuecomment-7259274226), [combined CI 46343433396](https://github.com/Chain-Frost/ryan-tools/actions/runs/46343433396) and clean independent review remain applicable to unchanged code. Native Windows VS Code observation and reconciliation with main remain outstanding. #310 is already delivered through #365. This documentation-only lineage receipt enables the formal squash merge; it is not a waiver of acceptance or authorization for main merge or release.

### PR #354

Owner-directed formal GitHub merge of [#354](https://github.com/Chain-Frost/ryan-tools/pull/354) into [#363](https://github.com/Chain-Frost/ryan-tools/pull/363). Original qualified head `6883ea5f3b0ee30c5df0ac6550578da3c5a75a27` is an actual ancestor of the combined integration candidate. Preserve the persistent bounded failure display, complete JSONL diagnostics, worker input identity, nonzero failure exits and separate hydraulic QA findings. [Source CI 46275594555](https://github.com/Chain-Frost/ryan-tools/actions/runs/46275594555), [source review and acceptance](https://github.com/Chain-Frost/ryan-tools/pull/354#issuecomment-7259275077), and [combined CI 46343433396](https://github.com/Chain-Frost/ryan-tools/actions/runs/46343433396) remain applicable to unchanged runtime and test blobs. The formal merge changes only this work record; #341 remains open until combined Windows VS Code terminal acceptance and delivery. Reconcile #363 with current main and requalify before an authorized main merge or release. #359 remains separate.
