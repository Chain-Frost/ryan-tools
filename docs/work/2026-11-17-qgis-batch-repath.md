# QGIS batch drive-prefix replacement and resource delivery

| Field | Value |
| --- | --- |
| Status | Native resource checks passed in bounded scope; final published pins pending |
| Owner | Unassigned |
| Created | 2026-11-17 |
| Updated | 2026-12-05 |
| Next review | 2026-12-08 |
| Branch | `feat/qgis-batch-repath` |
| Parent PR | [ryan-tools #371](https://github.com/Chain-Frost/ryan-tools/pull/371) |
| Worktree | `C:/Codex-local/ryan-tools-qgis-repath` |
| Baseline | Current main `03b50c6f`; merged without rewriting existing repather history |

## Outcome and scope

Deliver the existing maintained standalone
[`replace_qgis_project_paths.py`](../../ryan-scripts/other/replace_qgis_project_paths.py)
with folder/selected-project modes, preview by default and separate repaired QGS/QGZ
copies. Preserve companion QGD files and ZIP attachments/comments. Original
projects and existing outputs are protected. Incomplete new copies can remain
after I/O failures and are reported explicitly.

The user authorized resource and plugin submodules in the same parent PR. Keep
independent repositories and publish their changes before pinning them:

- [qgis-resources #8](https://github.com/Chain-Frost/qgis-resources/pull/8):
  `5579228613ded10592cb4b12dc2d588bb9b3b8b2`, loaded/active FLT-to-COG scripts.
  These deliberately assign source EPSG:28350 and may change PRJ sidecars; native
  QGIS 4/GDAL and Windows/UNC acceptance remain pending. Separate from ryan-tools #368.
- [excel-resources #1](https://github.com/Chain-Frost/excel-resources/pull/1):
  `f03af8154050feb9ce987861a9034a1e99f737c6`, ARR Data Hub 2026 workbook via LFS.
  Excel recalculation and engineering/formula acceptance remain pending.
- [QGIS-TUFLOW-Plugin #1](https://github.com/Chain-Frost/QGIS-TUFLOW-Plugin/pull/1):
  register the existing clean checkout as an optional submodule at already
  published `bef11d6b194e26af8dc3f4fccbb806a1c3da3c92`. No plugin code changed.
- Keep main's test-data pin `4535ff86`; the user's checkout at `f3c49e8` is an
  older ancestor and must not remove the accepted RORB corpus.

Repather stays repository-only, outside the wheel and MCP catalogue. MCP
discovery was assessed: selected project XML repair remains a reviewed CLI
operation with broad XML replacement, not a newly exposed agent tool. No
library or package metadata changes; no wheel build required. No submodule
merge or parent merge is authorized by this delivery.

## Validation and delivery

2026-12-01, Windows / normal Python 3.14.4:

- Repather Ruff 0.16.6 lint and format pass.
- Disposable source-executed smoke passes: QGS preview/write and exact drive
  replacements, companion QGD preservation, unchanged original hashes, existing
  output refusal, QGZ attachments/comment preservation, active QGD journal and
  missing-input refusal. No private project was opened or modified.
- Both changed resource scripts pass Ruff lint/format, Python 3.12 grammar and
  compilation. QGIS MCP execution was unavailable; no native acceptance claimed.
- Workbook OOXML ZIP integrity passes: six worksheets, zero external workbook
  links, zero embedded VBA projects; SHA256
  `60290c8ee32096139598ca734a098a08e3af1f4b6a17ae100f97eeb82812fa1c`,
  67,445 bytes. Staged LFS pointer and successful upload match.
- Local Pyright is unavailable: Node execution fails with Windows access denied.
  Require final-head hosted validation; do not count this as a pass.
- Repository documentation checker passes for all seven default READMEs and
  central-index coverage; explicit links-only checks pass for six changed documents.
  The checker was executed from source piped through cmd to avoid silent empty
  Python entry-point reads.
- Focused script-inventory pytest collection is unavailable locally: file reads
  fail with bad-file-descriptor errors. Require hosted inventory coverage.
- Resource commits are pushed and separate review PRs are open. Parent PR #371
  is published from the reused repather branch; this final delivery record is
  committed/pushed with it. QGIS resource #8 exact-head hosted checks pass; parent
  final-head CI remains pending. No older repather PR was found across all
  historical PR pages/head lookup.
- Original W: worktree, dirty resource checkouts, cache files and nested plugin
  remain intact; raster/DXF/project settings are outside this parent change.

## Next action

Review parent PR #371 and its final-head hosted checks together with all
linked resource and plugin PRs. Record later CI results in the PR description
when no source correction is needed. Complete native
QGIS and Excel acceptance before treating those resource workflows as qualified.

## Historical evidence

2026-11-17 validation recorded mapped/UNC and encoded/file URL replacements,
selection/recursion, source preservation and QGS/QGZ/QGD checks. That earlier
record also noted a 279-replacement preview of the supplied P: project. These
are historical receipts, not rerun or expanded during this delivery.

## Native resource acceptance — 2026-12-05

- Parent `5a88202152c1c71e7ea05f671158809fd7d0bf96` had all seven hosted checks
  green. The previous disposable repather acceptance was retained.
- QGIS 4.4.0-Auckland, GDAL 3.13.3 and Python 3.12.16 on Windows 10 build 19045
  passed native NTFS/mapped SMB/UNC checks for the active and loaded FLT tools
  from [qgis-resources #8](https://github.com/Chain-Frost/qgis-resources/pull/8)
  `5579228613ded10592cb4b12dc2d588bb9b3b8b2`. Both tested script blobs match the
  ones on stacked #9. These tools deliberately assign EPSG:28350 to a disposable
  EPSG:32750 FLT via its PRJ, while each 600×600 FLT/HDR stayed byte-identical.
  Both workflows preserved affine, values, mask, renderer, layer ID and order
  through explicit QGZ save/reopen. Resulting LZW COGs each had an internal
  overview. Active converted one of two layers and loaded converted both. The
  input FLT hashes were
  `f5466c79fea3ea2bc7f00064af60ccd6a7b89cd56cddfe14d2916492a01ca75c` and
  `bc8f09b815c7737b462ce3f1cb311506f6a03a6c48aaa684d2d718bd9de3edb9`.
  The selected converter retained its separate read-only preview and
  source-preserving contract in #368 and resource #9. Both active and loaded
  also passed on NTFS and mapped SMB inside isolated QGIS Desktop with Qt
  offscreen. The active desktop fixture gave the unconverted layer the project
  CRS to avoid a mixed-datum transformation prompt during reopen.
- Excel 16.0 build 20326 recalculated the original 67,445-byte workbook.
  No adjustment returned 522 errors/mismatches across 540 adjusted outputs.
  [Excel resource #1](https://github.com/Chain-Frost/excel-resources/pull/1)
  correction `ca91c227d61c8fa93fd7318bf82fcc83e30df8b2` sizes the unity-factor
  array from ten headers in `CCF!B8`. Corrected LFS SHA-256
  `bdf44cb7f377cc62a7df2d156ae40765e249e443a1a7432c14d21807e421e9d6`.
  Two ARR SSP/year selections and No adjustment each matched all 540 independent
  raw-depth × duration-factor comparisons and 96 formatted depth comparisons.
  Scope is the workbook's embedded example inputs and formula behavior.
- Existing gitlinks remain QGIS `5579228613ded10592cb4b12dc2d588bb9b3b8b2`,
  Excel `f03af8154050feb9ce987861a9034a1e99f737c6` and
  QGIS-TUFLOW-Plugin `bef11d6b194e26af8dc3f4fccbb806a1c3da3c92`. The Excel
  gitlink is still the failed original and remains a delivery blocker.
  The plugin pin was verified; prior contributor evidence was retained without
  claiming a fresh ARR extraction. Record final GitHub integration and exact
  accepted resource pins after owner-authorized resource merges.
