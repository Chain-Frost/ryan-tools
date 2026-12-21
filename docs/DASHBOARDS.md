# Batch dashboard standard

Substantial interactive file, record, model or other item batches should normally use the shared dashboard.
A small standalone script need not use one. Routine per-item progress belongs in the display; warnings,
errors, interruptions and the final result must remain readable. Disabled dashboards retain useful normal
logging. This guide is the canonical contract for the shared implementation; wrapper settings and lifecycle
principles remain in [WRAPPER_STANDARD.md](../ryan-scripts/WRAPPER_STANDARD.md).

## Boundaries and imports

```python
from ryan_library.functions.live_dashboard import (
    LiveWorkflowDashboard,
    WorkflowColumn,
    WorkflowMetric,
    validate_dashboard_settings,
)
from ryan_library.functions.dashboard_workflow import (
    WorkflowItemOutcome,
    WorkflowRunReport,
    run_dashboard_workflow,
    run_dashboard_workflow_report,
)
from ryan_library.functions.loguru_helpers import setup_logger
```

`LiveWorkflowDashboard` owns display state, phases, rows, optional aggregate measures and the Rich
lifecycle. The workflow owns discovery, processing policy, resource handling, aggregation, export, and
what constitutes success. `run_dashboard_workflow_report` can run a generic serial or process-pool
batch; do not create a second renderer, global event bus or compulsory orchestrator. All rendering
and `on_outcome` callbacks run in the parent; worker requests and small start events are picklable.
Start notifications are best-effort, nonblocking and bounded: a busy parent can drop a
transient RUNNING event without losing a terminal result. Worker queue feeders do
not block on stale start notifications at pool shutdown.

## Persistent processing failures

A workflow can opt in to persistent failed task rows by calling
`set_failure_record_path(path)` after writing its complete failure record. This
reserves at most half the available rows (at least one) for failed tasks, without
expanding the recent-completion deque. The display reports omitted failures and
the record's absolute path, budgeting for wrapped paths at narrow terminal widths.
Other dashboards retain the default active/recent selection policy.

PO peak checking creates a unique `po_peak_failures_<id>.jsonl` in the report
output directory (or the current working directory when no output directory is
specified), only when an input actually fails. Each closed, flushed line records
the one-based task index, absolute file path and reason. The record persists in
live and disabled modes and is identified in the error/final summary. Valid
hydraulic QA warnings are not processing failures. Malformed rows still appear in
the partial engineering report; fatal worker errors still abort processing.
A record-write error is reported as a workflow failure rather than advertising
a nonexistent durable record.

## Configuration, phases and metrics

The constructor takes `title: str`, optional `subtitle: str = ""`, `enabled: bool = True`,
`refresh_per_second: float = 2.0`, `max_rows: int = 10`, optional
`columns: Sequence[WorkflowColumn] | None`, `transient: bool = True` and `screen: bool = False`.
Optional `group_by` and `group_label_key` metadata keys place related tasks in separate
panels while retaining a shared row limit and summary, as used by the TUFLOW runner.
Optional `group_shared_metadata` maps group identities to caller-established constant
metadata values. Matching metadata columns are replaced by one literal `Common:`
line below each group title, without changing the stored task metadata or row budget.
Callers must compute the values from the complete selection before creating the dashboard.
Supported workflow entry points default to `use_live_dashboard=True` and ten
visible rows. Explicit `False` and `--no-live-dashboard` disable the display;
redirected/non-terminal output remains plain text. File logging defaults to
`INFO`; explicitly choose `DEBUG` when collecting detailed diagnostics.
Optional `newest_first=True` displays selected started tasks in descending registration
order, as used for the runner's run numbers. Active tasks still take selection priority
over recent history; completion order does not change the displayed numeric order.
The initial queued preview keeps its original order. Grouped panels show descending
rows within each panel, with the panel containing the newest visible task first.
`validate_dashboard_settings(refresh_per_second=..., max_rows=...)` rejects zero, negative,
non-finite refresh values and non-positive/non-integer row counts. Validate effective editable
settings and CLI overrides before side effects; explicit `False` and `0` must not be replaced
using `or`. The renderer bounds visible task rows to both `max_rows` and terminal height,
retains at most `max_rows` completed entries and throttles routine redraws.

Use `set_tasks(labels, metadata=None, files=None)`, `mark_running(index=...)`,
`mark_finished(index=..., status=...)`, `set_phase("Processing")`,
`set_metrics([...])` and `finish(outcome=..., detail=...)`. Other meaningful phases include
Discovering, Aggregating and Exporting. Phase text is omitted until a caller sets it;
existing task-only consumers do not acquire a permanent Queued phase. Phase changes,
serial task starts and final batch counts render immediately. Routine parallel updates
remain throttled. Nested processing reuses the outer display so it stays open for export.
A finished input batch is **not** a finished report.
Do not announce SUCCESS before output writing completes. `finish` prints one durable summary
in dashboard mode; with redirected/unsupported-terminal output it is plain text with no
animated frames, ANSI or required input. `enabled=False` does not draw Live or print the
dashboard's final summary; the wrapper/workflow should log the result normally.

`WorkflowMetric(label: str, value: int | float | str | None = None, unit: str = "",
total: int | float | None = None, metadata: str = "")` is an optional aggregate. Pass
`set_metrics([])` to omit all optional measures; these are *not* mandatory file-count,
byte-count, percentage, rate or ETA fields. A workflow may choose workers, completed
runs, tiles, rows, groups, or its own units. `value=None` means unknown, not zero.
`total=None` is an unknown denominator even when the current value is zero. Totals
may be set later; no percentage is inferred. `metadata` on a metric is a short
qualification. Per-item `set_tasks(..., metadata=[...])` and metadata columns are
different from aggregates. The existing `set_extra_metrics(mapping)` and
`WorkflowColumn` interfaces remain available to established consumers.

File size is **not bytes read**. When size metadata is already available at no extra
storage cost, name the measure by its semantics: scheduled input size, known completed
input size, or successful input size. Track unknown sizes explicitly, avoid double
counting retried inputs, and never label a stat snapshot as throughput or instrumented
bytes read. Use numerical byte values and explicit decimal MB (1,000,000 bytes) or
binary MiB (1,048,576 bytes) consistently. No extra file-content reads or blocking
metadata sweeps are justified solely by optional presentation.

### File sizes

File-processing dashboards normally include a **Size** column. Supply one input
path per task through `set_tasks(..., files=paths)` or `set_task_files(paths)`;
the shared workflow executor attaches paths automatically for `Path` work items.
Never guess paths from display labels. A task processing multiple inputs may
supply a sequence of paths; its size is the sum of those input files, not the
output size or bytes read. Non-file workflows retain their existing columns.

The shared file-property reader uses one daemon thread and a bounded result
queue. Only enabled interactive dashboard contexts start it. The coordinator
consumes ready properties during refresh; workers never mutate Rich state.
Processing does not wait for metadata, and closing/replacing a dashboard signals
cancellation without joining a potentially stalled network `stat()` call.
An in-flight OS call cannot be interrupted, but its cancelled result is discarded
and no further requests are issued. Pending sizes remain blank; unavailable
properties display `unknown`, while a measured zero-byte file displays `0 B`.
Sizes use explicit binary units (`KiB`, `MiB`, etc.). No file contents are read
for these measurements. Refresh coordinators while waiting for long jobs so
properties can appear before processing finishes.

## Item outcomes, failures and cleanup

`run_dashboard_workflow_report(items=..., process_item=..., dashboard=..., pool_size=...,
status_for_result=..., detail_for_result=..., log_queue=None, worker_log_level=None,
max_start_events=None, poll_interval=0.1, on_outcome=None)` returns
`WorkflowRunReport[TResult]`, with one `WorkflowItemOutcome` for each completed input
in original one-based order. Each outcome contains `index`, `status` (OK, SKIP or FAIL),
`result`, `has_result`, and `error`. `has_result=True` distinguishes a legitimate
`None` result from a failed call with no return value. `report.results` preserves
all actual returned values in input order, including domain-specific SKIP/FAIL
results; `report.failures` selects failed outcomes. A worker exception is a FAIL
outcome with an error; a returned domain FAIL is still a result.

`on_outcome` executes in the parent once per completed item and is suitable for
updating inexpensive workflow-selected metrics. The callback must not assume
completion order matches input order. Aggregation and export remain the caller's
responsibility. Unexpected pool, transport, result-adapter callback and interruption exceptions
propagate after worker/queue/dashboard cleanup, rather than being logged and
turned into a successful partial list. In particular, `MaybeEncodingError` and
`OSError` raised by a pool's `ApplyResult.get()` reach the caller (including
the report API), preserving whole-list serial fallback decisions. Errors from
`status_for_result` or `detail_for_result` are caller faults, never converted
to failed item outcomes. A report with FAIL outcomes must not
be described as overall SUCCESS. An unfinished batch must not fabricate SKIP
or OK outcomes for pending items.

The existing `run_dashboard_workflow(...)` retains its **list return** for callers
that do not need a report. It now re-raises the first unexpected per-item
exception in input order rather than silently dropping that result, so existing
`OSError`/multiprocessing fallback policies remain reachable. Domain FAIL
results remain in the returned list; callers inspect their own statuses.
Use the report API when preserving detailed partial outcomes matters. Neither
API chooses retries or changes domain processing policy. Both accept `pool_size=1`
for serial execution. Workers must be importable under Windows spawn; keep
process-start work under guarded entry points.

## Logging and diagnostics

Use `setup_logger(console_log_level=..., log_file=..., file_log_level=...)`
as the existing single process-owner logging context. The listener independently
filters console and file sinks. Set a concise console level, normally
`SUCCESS` in dashboard mode, instead of forcing `worker_log_level="ERROR"`.
The log-summary reference chooses SUCCESS when enabled and INFO when disabled
unless the user explicitly selects a console level; explicit INFO/DEBUG is
never silently rewritten.
The default `worker_log_level=None` captures the lowest sink level (including
DEBUG when a DEBUG file sink is configured). An explicit worker override which
would drop a configured sink's records is rejected. Workers keep severity,
location and exception tracebacks; warning/error records remain visible
through the listener, during or after a live display. With an explicitly
selected INFO console level, the TUFLOW log summary keeps printing each
completed-file line above the dashboard. Its console format drops source
locations without affecting source-rich file logs. For an interactive
dashboard, the listener routes console messages back to the parent through
`console_in_parent=True`, so Rich clears/redraws around them instead of
receiving competing writes from a separate process. Logs are drained before
Rich exits. `clear_before_exit=True` blanks the final transient frame.
The PO peak check uses the same relay and cleanup in an interactive terminal
while keeping its full failure record and final status available.
Do not replay completed-file INFO records after the dashboard closes.

The parent is responsible for closing the dashboard and logging context, and
for displaying one truthful final status. Run ordinary reporting through all
phases even if item processing finishes; an export failure is FAILED and a
normal no-data run is SKIPPED. Do not treat a suppressed console INFO line
as a missing DEBUG file record. See [LOGGING.md](LOGGING.md) for sink formatting,
worker transport and full diagnostics.

## Reference and acceptance

See [create_log_summary_report.py](../ryan-scripts/TUFLOW-python/log_processing/create_log_summary_report.py)
and [tuflow_logsummary.py](../ryan_library/orchestrators/tuflow/tuflow_logsummary.py).
This reference uses optional Workers metrics, does not stat extra files for
display-only size columns, keeps its dashboard open through export, and returns
a failed outcome on partial processing or export failure. Its copied wrapper
exposes an optional DEBUG file log.

Run focused renderer/adapter tests, the real spawn harness and reference tests
with Python 3.14. Verify serial/on-off parity, warning/error console visibility,
DEBUG file details, interruption, bounded non-terminal output and
export-failure exit status. Native Windows and copied-installed-wheel acceptance
must be recorded separately from synthetic unit or hosted CI checks.
