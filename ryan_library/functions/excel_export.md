# Report export safety

`ExcelExporter` is the shared Excel, Parquet and CSV exporter used by TUFLOW
result workflows and POMM report helpers. Existing Python call signatures,
timestamp names, sheet names, compression and data-dictionary options remain
supported.

## Output policy

An export never replaces an existing report. This includes explicit filenames,
generated names from an earlier run in the same minute, dangling symlinks and
case-insensitive filename matches. Choose another output directory or filename,
or move the previous reports before rerunning. There is no overwrite option.

The exporter validates the complete batch before creating output directories:
matching frame/sheet counts, unique sheet names and columns, valid Excel sheet
names, and distinct physical destinations. Parquet/CSV names are sanitized;
names such as `A/B` and `A B` collide and are rejected before writing.

All selected reports, including a single Excel workbook, are written to owned
temporary sibling files before publication begins. No final path is exposed by
a writer failure or interruption before publication. Staging files are removed
when their identity still matches; newly created output directories may remain
empty. Sibling files avoid the restrictive ACL of newly created temporary
directories on Windows shares.

Publication uses atomic no-replace rename on Windows or hard links on POSIX.
A file created concurrently at the destination is preserved. Unsupported
publication operations fail without a streaming-copy fallback; check support
on the intended mapped drive or UNC share before relying on this workflow. Local filesystem tests do not establish
live share compatibility. Parent directories must remain under the caller's
control during execution; this is not a sandbox against hostile directory
replacement.

A multi-file publication is not atomic as a group. If a later publication fails,
earlier completed reports remain. The raised exception and error log identify
those already-published paths. The exporter does not delete published reports
while handling an error. It emits final success messages only after the complete
batch is published.

## Raw tables accompanying reports

`ExcelExporter.export_dataframes(..., raw_exports=...)` accepts a sequence of
`RawTableExport` records containing an exact filename, a DataFrame and either
`"csv"` or `"parquet"`. These explicit outputs join the same destination checks,
staging and publication batch as the formatted reports. `export_mode` selects
the formatted reports; it does not disable explicitly supplied raw tables.
CSV omits the index, while raw Parquet retains pandas' default index
representation and uses the batch's `parquet_compression`. Existing report
Parquet files continue to omit the index. DataFrames are not copied to plan
these outputs.

The TUFLOW closure-duration workflow retains its legacy
`<timestamp>_durex.csv` and `<timestamp>_durex.parquet.gzip` outputs in every
mode, including `excel`. It computes the summary before staging anything,
then exports those two raw tables together with the selected formatted
reports. Existing formatted filenames are preserved. A collision or writer
failure anywhere in that combined batch cannot leave newly published raw
tables behind. Publication failures retain and identify earlier completed
files under the same partial-publication policy described above.

## Failure reporting

Parquet dependency, conversion and I/O failures propagate to callers, as do
Excel/CSV write and publication failures. This applies to `parquet`, `both` and
the automatic Parquet/CSV fallback for frames exceeding Excel limits. A failed
Parquet export cannot silently produce a successful workflow result.

TUFLOW wrappers translate these failures into exit code 1; workflows with the
shared dashboard show `FAILED`. Keyboard interruption propagates to the wrapper
and retains its interruption handling. Logging configuration remains owned by
the caller.

See the [TUFLOW wrapper guide](../../ryan-scripts/TUFLOW-python/README.md) and
[issue #194 work record](../../docs/work/2026-11-04-result-export-safety-194.md).
