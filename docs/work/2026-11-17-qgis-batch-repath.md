# QGIS batch drive replacement

| Field | Value |
| --- | --- |
| Status | Package split reconciled; native Windows and QGIS replay pending |
| Owner | Maintainer |
| Updated | 2026-12-29 |
| Next review | 2027-01-03 |
| Delivery | [Ryan Tools #371](https://github.com/Chain-Frost/ryan-tools/pull/371), source head `294c9910701b606d337f8b4ec69945c5af05d16d` |

[The batch wrapper](../../ryan-scripts/other/replace_qgis_project_paths.py)
previews drive changes for explicit absolute layer sources in selected QGS/QGZ
projects. It uses Ryan Spatial's published project-source planner and writer,
with the same layer interpretation as the single-project wrapper. Batch
discovery, the Windows drive mapping and preview/write controls belong to
Ryan Tools. Write mode creates separate repaired copies and preserves the
originals and pre-existing outputs. QGS companions and QGZ attachment members
are copied. The shared writer serialises the edited XML and omits QGZ archive
comments. The batch wrapper remains repository-only.

## Evidence and remaining acceptance

The earlier Windows and disposable-project evidence applies to the legacy
all-XML replacement implementation. See the
[original work record](https://github.com/Chain-Frost/ryan-tools/blob/294c9910701b606d337f8b4ec69945c5af05d16d/docs/work/2026-11-17-qgis-batch-repath.md)
and [native receipt](https://github.com/Chain-Frost/ryan-tools/pull/371#issuecomment-7439065940)
for the recorded revisions and scope. QGIS resource conversion, workbook and
plugin delivery continue through their owning repositories.

Linux Python 3.13 verification passed 44 focused inventory, compatibility and
QGIS wrapper tests. The Windows drive-path test was skipped. The copied batch
wrapper passed both portable cases and CLI help from outside the checkout using
installed Ryan Tools 26.12.29.1 and Ryan Spatial 26.12.28.1. Ruff, strict
Pyright, Markdown links and Git whitespace checks passed.

Verify the copied batch wrapper against the installed packages on Windows,
including mapped paths, file URLs, an occupied output and QGS/QGZ reopen in
QGIS. Compare layer sources and attachments with an independent expected
result on representative project copies.
