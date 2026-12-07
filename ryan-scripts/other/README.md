# QGIS project utilities

Use `repair_qgis_project_paths.py` for source-only relocation, root mapping and
rebasing relative data references. Use `audit_qgis_projects.py` to inspect
sources and `compare_qgis_projects.py` to compare project structure.

## Whole-project drive replacement

`replace_qgis_project_paths.py` is a maintained standalone batch utility using
the Python standard library. No QGIS installation is required; an installed
`ryan-tools` package is optional for its version banner. It replaces matching
absolute drive prefixes throughout UTF-8 project XML, including datasource
strings, labels and custom properties. It preserves relative references and
does not move, read or rewrite referenced datasets. Choose source-only repair
when labels and other project text should remain unchanged.

Edit the top-level settings or override them with CLI arguments. Preview is the
default; `--write` creates separate `_repathed` copies beside each input.

```powershell
python ryan-scripts/other/replace_qgis_project_paths.py --working-directory "W:\Project\GIS" --old-drive Q: --new-drive W: --no-write --no-pause
python ryan-scripts/other/replace_qgis_project_paths.py --working-directory "W:\Project\GIS" --project Model.qgz --old-drive Q: --new-drive W: --write --no-pause
```

Discovery is nonrecursive unless `--recursive` is chosen; generated suffixes
are excluded from discovery. Explicit relative selections use the supplied
working directory, which is made absolute without dereferencing links. Mapped
drive and UNC directories are accepted; destination copies stay beside inputs.
`--no-write`, `--no-recursive` and `--no-pause` override enabled editable defaults.

Existing project/QGD outputs and output symlinks are refused. Exclusive creation
also refuses files appearing after discovery. Inputs, QGZ binary members,
archive comments and external QGD contents are preserved. Active QGD journal
files are refused; close QGIS before copying. XML is limited to 64 MiB and
exactly one QGS member is required in QGZ archives. No-match inputs create no
outputs. Failure returns status 1 and may leave incomplete new output copies
for inspection; no existing file is deleted to retry. Batch success returns 0.

The utility is repository-only, excluded from the wheel and MCP workflow
catalogue. Synthetic QGS/QGZ preservation and refusal checks live in
[`test_replace_qgis_project_paths.py`](../../tests/scripts/test_replace_qgis_project_paths.py).
Reopening representative copies in QGIS remains application acceptance.
See the [delivery record](../../docs/work/2026-12-07-raster-provenance-qgis.md).
