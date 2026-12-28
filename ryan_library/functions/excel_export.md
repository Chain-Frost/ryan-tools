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

## Engineering workbooks

Use `WorkbookOptions` with either method on `ExcelExporter` to write literal
frame text and stage even a single workbook. The default path still allows
Excel to interpret formula and error strings. Choose the opt-in path for
project data. It preserves strings such as `=1+1`, `#N/A` and `001` in headers,
values and dictionary rows. Read identifiers as strings at ingestion. Numeric
cells stay numeric. CSV and Parquet content is unaffected.

```python
from pathlib import Path

import pandas as pd
from openpyxl import Workbook, load_workbook

from ryan_library.functions.excel_export import ExcelExporter, WorkbookOptions


def customise(book: Workbook) -> None:
    book["Flows"].freeze_panes = "B2"


def verify(path: Path) -> None:
    book = load_workbook(path, data_only=False)
    try:
        cell = book["Flows"]["A2"]
        if cell.data_type != "s" or cell.value != "001":
            msg = "Unexpected site identifier"
            raise ValueError(msg)
    finally:
        book.close()


ExcelExporter().save_to_excel(
    pd.DataFrame({"Site": ["001"], "Q": [0.0]}),
    sheet_name="Flows",
    file_name="flows.xlsx",
    include_data_dictionary=True,
    workbook_options=WorkbookOptions(customise=customise, verify=verify),
)
```

Pass a `ColumnMetadataRegistry` as `WorkbookOptions(registry=...)` with
`include_data_dictionary=True` for project definitions. The trusted customiser
runs once per populated workbook before saving. It can group columns, apply
styles and add charts. It must protect any cells it adds and leave saving to
the exporter. The optional verifier receives each closed, staged XLSX path.
Open it for reading only, check against the source records, close all handles
and raise an exception on disagreement. A false return value has no effect.
Neither callback should write external files. Failure of either callback
prevents publication of the entire staged batch. Domain-specific checks
remain the caller's responsibility.

For an independently established homogeneous column unit, declare
`ColumnDefinition("Q", "Discharge", "float", unit="m³/s")` in the project
registry. The optional `unit` data-dictionary column appears only when at
least one selected column definition specifies a unit. Other rows are blank.
Sheet-specific definitions override the complete base definition, including
the unit; an omitted unit remains unknown. Generated prefix definitions never
inherit units, and no unit is inferred from column names or descriptions.
This is report metadata, not source-unit validation or numerical conversion.
For columns combining quantities of different units, keep the measurement
discriminator and use a workflow-specific lookup rather than declaring one
fixed unit. The shipped default dictionary and data worksheets remain unchanged.

Use `literal_text=True` on either export method for imported identifiers.
Headers, data and dictionary strings such as `=1+1` and `#N/A` are stored as
text in Excel. Numeric and Boolean cells keep their types. This setting
also works with Parquet-only output and automatic oversize fallback.
Trusted workbook customisation can still add intentional formulas.

Workbook options require Excel output for every requested report by default.
Enable `allow_oversize_fallback` to keep the standard Parquet and CSV fallback
for oversized reports while using literal text and workbook callbacks for
reports that fit. Use `both` for companion Parquet files. Parquet-only mode
requires omitting workbook options.

POMM and culvert peak workbooks preserve literal identifiers in summaries and
optional raw sheets. The exporter reads back staged summary tables to verify
text, counts, measures and blanks before publishing. Preset and single-selection
reports retain oversize fallback. Named comparisons require XLSX output.

## Raw tables accompanying reports

`ExcelExporter.export_dataframes(..., raw_exports=...)` accepts a sequence of
`RawTableExport` records containing an exact filename, a DataFrame and either
`"csv"` or `"parquet"`. These explicit outputs join the same destination checks,
staging and publication batch as the formatted reports. `export_mode` selects
the formatted reports; it does not disable explicitly supplied raw tables.
CSV omits the index, while raw Parquet retains pandas' default index
representation and uses the batch's `parquet_compression`. Pass `parquet_index=False`
on a raw table to omit its index, as in RORB closure exports. Existing report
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
