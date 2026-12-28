# Logging guide

`ryan-tools` uses Loguru for maintained library-backed workflows. Top-level wrappers and orchestrators configure
logging; functions and processors emit records without adding or removing sinks.

## Choosing console detail

Use the lowest-volume level that still suits the person or system reading the output:

| Console level | Intended use | Visible records |
| --- | --- | --- |
| `DEBUG` | Developer diagnosis | Debug detail and all higher levels |
| `INFO` | Normal interactive use | Progress, completions, warnings and errors |
| `SUCCESS` | Concise AI/MCP or automation context | Completions, warnings and errors |
| `WARNING` | Exception-oriented monitoring | Warnings and errors only |

`SUCCESS` is the recommended low-context setting for an AI agent or MCP client. Loguru orders `SUCCESS` between
`INFO` and `WARNING`, so it naturally removes routine progress without hiding completion or failure signals.

File sinks default to `INFO` in shared helpers, supported workflows and maintained
scripts. Select `DEBUG` explicitly for detailed diagnosis; console and file
levels remain independent. For example, keep complete diagnostics outside the
AI context with an explicitly enabled DEBUG file sink:

```python
from loguru import logger

from ryan_library.functions.loguru_helpers import setup_logger

with setup_logger(
    console_log_level="SUCCESS",
    log_file="workflow-debug.log",
    file_log_level="DEBUG",
) as log_queue:
    # Pass log_queue to multiprocessing helpers.
    logger.info("Routine progress is retained only in the file.")
    logger.success("The workflow completed.")
```

Maintained wrappers that use the common CLI accept `--console-log-level SUCCESS`. This is preferable to truncating
captured output after execution because warnings and final status remain visible.

## Direct Python use

With Loguru's automatically installed stderr handler, imports and direct library calls show only `WARNING` and
higher for `ryan_library` records. A successful processor call or valid empty selection leaves the console clear
for the values you choose to print. The default applies only to the package's records on that handler. Caller-added
sinks keep their chosen levels and filters, and Loguru still honours an explicit `LOGURU_LEVEL` set before import.

To see progress, configure the shared serial helper before calling the processor. Select `"DEBUG"` as the console
level to see diagnostics there, or collect them independently in a file:

```python
from ryan_library.functions.loguru_helpers import configure_serial_logging

configure_serial_logging(console_log_level="INFO", log_file="processor-debug.log", file_log_level="DEBUG")
```

Configure your own Loguru sinks directly to retain control of existing caller-owned sinks. The serial and notebook
helpers intentionally replace the process's sinks when called.

## Dashboard sink policy

For substantial batches use the shared [dashboard contract](DASHBOARDS.md). The
rendered dashboard is a **console presentation** decision, not a reason to
discard worker records. Use `SUCCESS` for a concise dashboard console while
retaining independently configured `DEBUG` file logs. Call
`run_dashboard_workflow(..., worker_log_level=None)` (the default) so the
existing Loguru queue captures the least restrictive level required by any sink.
An explicit worker override that would discard records destined for a
configured sink is invalid. Worker warnings/errors and serialized tracebacks
remain visible through the logging listener. The TUFLOW log-summary workflow
uses `console_include_source=False` to omit source locations from its console
only; configured file logs preserve them. Explicit INFO console mode continues
printing completed-file progress above the dashboard. An interactive
log-summary dashboard sets `console_in_parent=True`, so the independent
Loguru listener forwards console messages to the parent for Rich's
cursor-aware rendering; worker messages and file logging are not suppressed.
A flush barrier ensures prior console lines have been written before phase
changes and transient shutdown. The opt-in `clear_before_exit` setting also
blanks the final Rich panel before shutdown.

Disabling the dashboard restores the caller's chosen ordinary console logging
level. A redirected terminal must not receive repeated Rich frames or ANSI
cursor controls. Report the whole workflow through aggregation/export and
emit one truthful final outcome, including failed/partial reports.

## Live dashboards and copied wrappers

The default stdout sink follows `sys.stdout` at each write. Configure serial logging
before entering a Rich `Live` dashboard as usual: Rich can then clear the live region,
print each message above it and redraw the table. Capturing `sys.stdout` directly when
adding a sink bypasses that later redirection and can leave repeated partial panels.
This default also supports older copied TUFLOW runners that do not supply a custom
`console_sink`. Explicit console writers and notebook stderr routing remain unchanged.

Installing a corrected library affects newly started Python processes; it does not
repair an already running dashboard or remove old terminal scrollback. Terminal
reconnection/reflow can still leave display artifacts. For a future unattended run,
the TUFLOW wrapper accepts `--no-live-dashboard` for ordinary logging.
Multiprocessing listeners normally have their own stdout. A workflow using
Rich Live can opt into `setup_logger(console_in_parent=True)` so the listener
queues formatted console messages to one parent writer. The parent writer
uses the current `sys.stdout` and Rich's redirected FileProxy, which serializes
each log line with live redraws. The worker-to-listener queue and file sink
remain unchanged; workflows not using this opt-in retain their previous
behaviour. When the dashboard is non-interactive, the TUFLOW log summary
keeps ordinary direct console output.

`LiveWorkflowDashboard` does not start Rich's background auto-refresh thread. Its
coordinator owns state updates and calls `refresh()` while polling; task updates
can also request an immediate refresh. The TUFLOW runner and generic dashboard
workflow already provide the polling refresh loop.

Background stdout/stderr messages can still trigger a Rich redraw. The dashboard
console therefore serializes the complete render and write, with the coordinator
entering that console context before calling Live. This keeps cursor measurements
and frame output together and maintains the same lock order during startup,
refresh and shutdown. Locking writes alone leaves a window for a worker's older
frame to overwrite a newer, differently sized frame. Warnings remain visible;
this does not add a polling delay or change the optional GPU-inspection budget.

The TUFLOW runner also enters `forward_standard_logging("pytuflow")` before
starting checks. PyTUFLOW otherwise captures stdout when first imported, which
can occur before Live redirects it. Those saved-stream writes bypass Rich and
leave stale frames even when all Rich rendering is serialized. The temporary
forwarder sends dependency records through the wrapper's current Loguru sinks,
preserves their logger threshold, and restores the named logger's previous
handlers, level and propagation on exit. It does not change the root logger.

## Jupyter notebooks

Notebook cells can be rerun many times. Use the notebook helper, which replaces existing sinks on every call instead
of accumulating duplicate outputs:

```python
from ryan_library.functions.tuflow.notebook_helpers import init_notebook_logging

init_notebook_logging(
    "SUCCESS",
    log_file="notebook-debug.log",
    file_log_level="DEBUG",
)
```

Call it again whenever the desired level changes. The notebook path is process-local and does not start a listener.
TUFLOW notebook workflows default to serial processing because Windows Jupyter kernels do not provide a reliable
`multiprocessing` entry-point guard. A caller may force parallel execution, but that remains environment-dependent.

Notebook workflow helpers return DataFrames or processor collections directly. An AI integration should inspect
those structured results rather than asking the logger to print complete tables.

## Message policy

- Prefer Loguru parameterized formatting for dynamic values at every level. It produces a fully rendered user-facing
  message while allowing Loguru to avoid message formatting when no configured sink accepts the record:

  ```python
  logger.info("Processing {} files from {}", file_count, source_dir)
  logger.success("Exported {} rows to {}", row_count, output_path)
  logger.exception("Processing failed for {}", input_path)
  ```

- Use a plain string for a static message. Eager f-strings are permitted for existing user-facing calls but are not
  required and provide no visibility benefit. Do not use eager f-strings, percent formatting or `str.format()` for
  `DEBUG` and `TRACE` calls.
- Parameterized formatting does not defer evaluation of Python expressions supplied as arguments. For an expensive
  diagnostic value, pass a callable through Loguru's explicit lazy mode:

  ```python
  logger.opt(lazy=True).debug("Frame profile: {}", lambda: calculate_profile(frame))
  ```

- Whether `SUCCESS` is displayed is controlled by the console or file sink level. Eagerly formatting a success message
  does not force it to be emitted.
- Put counts, paths, decisions, and final outcomes at user-facing levels.
- Use `INFO` for routine per-item progress or publication in bulk processing. Use `SUCCESS` for aggregate completion
  at the workflow boundary.
- Put row samples, DataFrame previews, query text, and other high-volume diagnostics at `DEBUG` or write them to an
  output artifact.
- Do not add or remove sinks in reusable functions or processors.
- Use `logger.opt(exception=True)` when a non-`exception()` method must include the active traceback; `exc_info=True`
  is a standard-library logging convention, not the Loguru API.

Run the formatting-policy check after changing logging calls:

```powershell
python repo-scripts/check_loguru_formatting.py
```

The check covers active repository-owned Loguru code and ignores modules using the standard-library
`logging.Logger` API. The obsolete `ryan_library/scripts` compatibility namespace was removed.

## Multiprocessing behaviour

`setup_logger()` starts one listener for the workflow and returns a queue carrying the lowest producer level required
by any sink. This allows an `INFO` or `SUCCESS` console to coexist with a `DEBUG` file without losing worker debug
records before they reach the file sink.

Use `worker_initializer` as the pool initializer and normally omit its level override:

```python
with setup_logger(console_log_level="INFO", log_file="detail.log") as log_queue:
    with context.Pool(
        processes=workers,
        initializer=worker_initializer,
        initargs=(log_queue,),
    ) as pool:
        pool.map(process_item, items)
        finish_worker_pool(pool, log_queue)
```

On successful completion, call `finish_worker_pool(pool, log_queue)` from the same
module as `setup_logger`. This lets workers flush their logging queues before the
pool context manager can terminate them, even after all task results have arrived.
During this drain, an unresponsive listener triggers a diagnostic and pool
termination instead of an indefinite feeder wait. A responsive listener can
continue draining; task processing itself has no added timeout.

An explicit worker level is reserved for workflows such as a live dashboard that intentionally suppress worker
messages. Nested multiprocessing logging contexts are rejected because Loguru configuration is process-global.
Shutdown is idempotent and drains the normal queue path before closing the listener. If the listener fails or
exceeds the shutdown timeout, a stderr diagnostic warns of possibly lost queued records.
Startup waits up to 30 seconds after process launch for the child to claim its pipe handles. An early exit
or timeout aborts setup before the sender or console relay starts. Parent records cross a dedicated
one-way pipe before joining the worker stream in the listener. Only the listener owns its read end. When
it exits, a blocked parent send can finish with a broken pipe, even if a terminated worker still holds
the worker queue lock. Shutdown waits only up to the listener timeout for the parent sender. Worker
records keep the native multiprocessing queue. No log data is spooled to temporary storage.

The former standard-library `logging_helpers` compatibility implementation and
`misc_functions.setup_logging()` forwarding API have been removed. Use the Loguru helpers documented above.
