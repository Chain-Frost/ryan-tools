# RORB reading and inspection

The batch/CSV readers and direct-depth DESIGN STM exporter use the canonical PyRORB APIs.
If Ryan Tools reports an older or incomplete PyRORB installation, run `python -m pip install --upgrade pyrorb`
with the Python interpreter that runs Ryan Tools. The unconstrained dependency can leave a previously installed
PyRORB in place during a Ryan Tools upgrade.

Use `read_rorb_file(Path(path))` from `ryan_library.functions.RORB.readers` for read-only, source-preserving inspection.
It does not run RORB, follow file references or write outputs. Input is limited to 32 MiB by default; Python callers can
explicitly select a larger `max_bytes`. Decoding tries strict UTF-8 then strict CP1252 with a diagnostic; pass `encoding`
when the source encoding is known. Original decoded lines, source path, encoding and SHA-256 are retained. The
canonical `read_rorb_bytes(data, path=...)` entry point uses the identical parser for an in-memory
snapshot, and `document.original_bytes` / `document.size_bytes` retain byte-exact CRLF, BOM and
encoding. The `Section.source_tokens` rows preserve raw printed numeric tokens (including
Fortran-D exponent forms and trailing zeros); `section.source_decimal(row, column)` provides
their exact finite Decimal values. The existing floating-point `section.rows` values are only
convenience views.

```python
from pathlib import Path
from ryan_library.functions.RORB.readers import read_rorb_file

document = read_rorb_file(Path(r"Q:\model\catchment_batch.out"))
print(document.kind, document.status, document.diagnostics)
runs = document.section("runs")
if document.status != "invalid" and runs.valid:
    print(runs.rows[:5])
```

## Interpretation and completeness

| Status | Meaning |
| --- | --- |
| `unsupported` | No supported format structure; filename extension is insufficient evidence. Raw lines remain available. |
| `invalid` | A supported structure contains errors. Retained rows are diagnostic evidence, not valid engineering results. |
| `partial` | Recognized sections can be inspected, but whole-file interpretation or completeness is not established. |
| `ok` | All records in the supported layout were interpreted; this does not validate the model or executable capabilities. |

Each section has its own `valid` and `completeness` values. Rows retain 1-based source line numbers. Diagnostics have
codes, severity, messages and line numbers where applicable. An invalid record never silently becomes a successful
shorter series. Missing and inapplicable parameters are not replaced with zero or a default runoff coefficient.
The complete decoded text is available through `document.lines`, including unsupported records.

## Supported scope

| Kind | Sections and limits |
| --- | --- |
| `batch_output` | Observed RORBWin 6.45/6.52 run-table structure, labelled metadata, parameters, peak/site descriptions and representative-hydrograph references. Requires a recognized table terminator. Percent and EY frequency kinds remain distinct; durations normalize to hours with original value/unit retained. Repeated run numbers across different patterns are allowed; duplicate composite records are errors. Other layouts may be unsupported or invalid. |
| `hydrograph_csv` | Signature and reference preamble, unique `Inc`, `Time (hrs)` and labelled hydrograph columns. Finite values, complete row widths, contiguous increments and increasing times are checked. Source times and increments are preserved. CSV EOF alone cannot prove that a simulation is complete, so status remains partial. |
| `standard_output` | Labelled metadata/parameters, site mappings, numeric hydrograph summaries and simple subarea rainfall/rainfall-excess tables. Reported calculation increments check hydrograph completeness when present. Both characterised 0..N and CMD 6.44 1..N+1 origins are accepted and retained explicitly as `section.increment_origin`; clocks are never renumbered. A RORBWin banner alone cannot establish engine identity. When a time increment is reported, successive hydrograph times must agree within the printed precision of both the time records and the reported increment. Comparisons use exact source decimals to avoid floating-point tolerance errors; contradictions invalidate the section without changing the source times. Multiple summaries are retained separately but marked invalid for unambiguous analysis until scoped mapping is supported. Routing instructions, other input data and unsupported rainfall layouts remain raw. |
| `cmd_parameters` | Column-11 layout described by the installed `RORB_CMD-documentation_V2.pdf`: one BEGIN/END block, labelled paths, lumped/distributed routing, documented output/loss flags and one rainfall burst. Other loss flags, multiple bursts or additional records are partial; malformed records are invalid. |
| `saved_settings` | Observed ARR2016 ensemble saved-settings structure corroborated by 6.45 and 6.52 examples. Returns reference and parameter-pair candidates with `active=None`. Conditional flags and active loss-model interpretation are not validated. Do not use the candidate pairs as active configuration. Other saved-settings layouts remain unsupported. |

The installed CMD V2 document and example were inspected locally; they are not redistributed. The document describes a
specific console implementation based on RORBWin 6.31. CMD files can differ, and executable features can differ from the
desktop application. The [Storm Injector integration documentation](https://csse.com.au/storminjector_online_help/prepare-model-runs.html)
also describes CMD-specific behavior. **A parsed parameter file is not an engine compatibility check.** No executable
is invoked, no executable version is inferred from a parameter file, and unsupported options are not guessed.

## File associations and comparisons

`associate_batch_csvs(document)` from `ryan_library.functions.RORB.associations` checks at most 500 batch rows by default;
Python callers can explicitly raise `max_runs`. The established closure workflow checks its full run table. MCP retains
the 500-row ceiling. It checks
only two observed same-directory filename conventions: batch-stem-prefixed and unprefixed event filenames. It preserves
leading filename spaces. A unique candidate must have a valid signature/table, corresponding output filename in its
preamble, matching site labels and peaks within printed-number rounding tolerance. Results distinguish `corroborated`,
`missing`, `ambiguous` and `mismatch`; no recursive search or arbitrary first-match selection occurs.

Corroboration is not proof of model validity, physical file identity or time origin. A declared output reference may be
stale after a folder move; the check compares its filename and does not follow it. Use `compare_output_csv(output, csv)`
with explicitly selected documents to compare increments, site-labelled flows and times. The supplied 6.45 example has
identical flows but CSV times one hour later than the standard output. The function reports that mismatch without
correcting either source.

## Existing DataFrame callers

`parse_batch_output` and `read_hydrograph_csv` remain in `read_rorb_files.py`, backed by the strict readers. This is an
intentional validation tightening: malformed/unsupported input raises `ValueError`, and file access failures propagate;
callers must handle those failures instead of relying on an empty DataFrame. Batch CSV paths are null when not
corroborated, with a `csv_status` column. Missing or inapplicable IL/CL/ROC/kc/m values are null. The closure orchestrator
rejects missing CSV associations before generating hydrograph jobs, so it cannot silently analyze only the remaining
files. It also raises when a CSV has fewer than two time records or cannot supply uniform, positive time steps; it does
not silently omit that run from closure statistics. CSV DataFrame output still omits `Inc`; use the document API to
retain it. Private filename-construction and row
parsing helpers were replaced by the validated public API.

The two existing closure metrics are unchanged: `analyze_hydrograph` counts above-threshold samples times timestep;
`calculate_closure_times` measures the first-to-last exceedance span, including intervening gaps. Neither is exposed as
an interchangeable MCP metric.

## MCP and follow-up work

`inspect_rorb_file` returns bounded metadata, diagnostics and section counts. Request a section and row page for data;
`section="raw"` inspects numbered source text. Explicit `resolve_csv=True` checks associations, and `comparison_path`
selects a counterpart for output/CSV comparison. See [MCP setup](../../../docs/MCP_SETUP.md).

Further saved-settings variants, CMD variants, scoped multi-block reports, additional rainfall layouts and storm/catchment
readers need documented examples and regression fixtures before semantic support is expanded. The
[work record](../../../docs/work/2026-11-05-rorb-readers-mcp.md) owns audit evidence, acceptance and delivery status.


## Canonical reader distribution

The six dependency-light reader modules are maintained in
[PyRORB](https://github.com/Chain-Frost/pyrorb/tree/main/src/pyrorb/rorb_readers).
Ryan-tools declares `pyrorb` as a required PyPI dependency without a version constraint.
Pip resolves a compatible published release. CI records the resolved wheel and checks reader API,
identity, provenance and original fixtures rather than requiring one fixed release.
The existing `ryan_library.functions.RORB` reader imports explicitly re-export the same
objects from `pyrorb.rorb_readers`; there is no second parser or fallback.
Pandas adapters, ensemble workflows and plotting remain here.

Consumers that need only the readers can install `pyrorb` from PyPI
on Python 3.11 or later and import `pyrorb.rorb_readers` directly.
The historical standalone `ryan-rorb-readers` packaging and publisher are superseded;
do not build or publish that distribution or install it alongside ryan-tools.
The original source remains in Git history. Reader changes and native Monte Carlo
grammar belong to [PyRORB #231](https://github.com/Chain-Frost/pyrorb/issues/231)
and [#232](https://github.com/Chain-Frost/pyrorb/issues/232), respectively.


The standard-output reader additionally exposes `reported_scalars` with original
family/unit labels, token, character offset and ordinal. These are **generic
reported fields**, not inferred site or physical-output bindings. Reports that
have an Inc/Time table and corroborating metadata but lack the exact RORBWin
banner can be inspected with a `missing_report_banner` diagnostic. Missing
program version and incomplete site descriptions remain unverified; they do not
rewrite the numeric table or establish an engine identity. Source/print
association and scalar comparison policy are consumer responsibilities.


## Explicit bare hydrograph-table admission

`read_rorb_table_bytes(data, ...)` is an **opt-in** source/evidence
inspection entry point for incomplete native capture fragments containing an
`Inc Time Hyd...` table but no version, banner, timestep or model metadata.
It delegates to `read_rorb_bytes` and the same `output_reader.read_output`
grammar; it never has a separate numeric parser. The returned
`kind="isolated_hydrograph_table"` and `unverified_table_source` diagnostic
mean the caller still owns source fingerprinting, expected site labels and
horizon. The usual `read_rorb_file`/bytes entry points remain fail-closed
for such bare sources. No bare report is assigned an executable identity.


### Explicit companion overrides

`batch_event_key(row)` returns the source-preserving five-part key
`(Run, duration_raw, duration_unit, aep_raw, TPat)`; **Run alone is never
unique**. For a caller-owned nonstandard or ambiguous companion, pass
`associate_batch_csvs(document, overrides={key: Path("explicit.csv")})`.
A relative path is rooted in the batch report's directory; no recursive search
or fallback happens for an explicitly overridden event. Every supplied key
must be present in the batch, every candidate still needs its signed report
reference and peak/site corroboration, and absent or inconsistent overrides
return explicit missing/mismatch rows. Default candidate selection, the
max-runs guard and upstream pandas wrappers retain their behaviour.


Standard `compare_output_csv` requires unambiguous **full site-column coverage** on both the ordinary output and its CSV. An absent/partial site-description legend or additional unmapped CSV hydrograph returns an explicit mismatch with `flows_match=False`; it is never reported as a successful empty comparison. This does not invalidate independently readable numeric tables or infer physical print sites.

## Review critical closure events

For a table of individual closure durations, use
`review_closure_events(observations, model="RORB")` from
`ryan_library.functions.pandas.median_calc`. Use `model="TUFLOW"` for
TUFLOW closure observations. This is an optional review table. Existing
summary schemas remain unchanged.

Keep the source event identifiers, path, location, threshold, AEP label,
duration and temporal pattern in the input. Only finite closure hours
contribute. Zero is a valid observation. The upper-middle observed event
represents each duration. The largest such value controls. The review
retains excluded observations with a reason and flags tied members,
duration representatives, tied critical durations and the selected event.
When duration values tie the first duration in the existing group order wins.
RORB retains original row order for equal values without secondary keys.
TUFLOW uses the existing text TP sort and separates run codes. Keep source
event labels unchanged. No probability conversion is required for grouping.

Compare the flagged event with the original summary before using a new
dataset. The function cannot reconstruct storms missing from the input.

## Reader test ownership

[PyRORB](https://github.com/Chain-Frost/pyrorb/tree/main/tests) owns the format grammar, the 6.45 manifest
audit and the full association checks for 490 and 640 events. Add parser regressions there. Ryan Tools tests
the published package through the six existing import paths, checks representative original reports and
preserves DataFrame errors, nulls, clocks, saved settings and workflow behaviour. Its dedicated reader
workflow checks out four public files at the pinned revision. The broader integration suite still uses
the test-data submodule, including a real 80-event batch for closure analysis.

## Shared rainfall and ensemble APIs

For a BoM design rainfall CSV, install `ryan-hydrology` with the shared
reader. Reading a table requires only the base package and Python. The table
retains the source bytes, units, frequency labels and SHA-256.

```python
from pathlib import Path

from ryan_hydrology.bom_ifd import read_bom_ifd_csv

table = read_bom_ifd_csv(Path("ifd.csv"))
event = table.probability("1% AEP")
depth_mm = table.depth_mm_at(30, event, convert_intensity=True)
```

Use a duration and label present in the file. For nested storms or loss
screening, install `ryan-hydrology[rainfall]`. Ryan Tools includes these
dependencies. The screening wrapper uses Hydrology's `read_bom_source`
adapter so it also works on previous releases. Existing PyRORB callers
can retain `pyrorb.bom_ifd`. On coordinated releases this compatibility
module exports the same functions and classes as Ryan Hydrology.

| Owner | Responsibility |
| --- | --- |
| [PyRORB](https://github.com/Chain-Frost/pyrorb) | RORB readers, prepared gross STEPPED boundaries, comparable RORB populations and event ties |
| [Ryan Core](https://github.com/Chain-Frost/ryan-core) | Generic unit conversion, numeric bounds, file fingerprints, staged publication and scalar ensemble statistics |
| [Ryan Hydrology](https://github.com/Chain-Frost/ryan-hydrology) | BoM CSV grammar, source evidence, exact depth conversion, nested storms, loss screening and sensitivity to leaving out a run |
| Ryan Tools | Installed workflows, gross rainfall confirmation, conversion to STM and compatibility imports |

An intensity in mm/h needs a duration to obtain an interval depth. In a
STEPPED CSV, the initial zero is an anchor. A final zero may be a physical
dry interval. Use the source clock and the terminal-zero policy in
[storm_files.py](storm_files.py) when converting the boundary back to STM.

A scalar representative and an adopted event are different outputs. For
five peaks of 0.1 and five of 0.2 m³/s, the engineering mean with
`nearest_upper` selects 0.1 under PyRORB's rounded midpoint comparison
and 0.2 under Core's standard arithmetic tie handling. PyRORB retains
all five tied candidates and leaves the event unselected. Neither
selection establishes RORBwin behaviour.

The [installed compatibility workflow](../../../.github/workflows/rorb-wheel-compatibility.yml)
runs the [shared hydrology probe](../../../repo-scripts/smoke_shared_hydrology.py)
after upgrading PyRORB. The probe supports upgrading Hydrology first while
an older PyRORB still has its own reader. Once `pyrorb.ryan_hydrology`
is available, it verifies reader identity, the absence of a reverse PyRORB
dependency, Core's `selection="rounded_midpoint"` policy and the PyRORB
adapters for gross boundaries and sensitivity review.

To require all those checks before release, install the coordinated wheels
together with the consumer wheel. Run the probe by absolute path from
outside the checkout with `--candidate`.
