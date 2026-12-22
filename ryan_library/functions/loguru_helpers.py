# ryan_library/functions/loguru_helpers.py
"""Central Loguru configuration for serial and multiprocessing workflows.

Top-level wrappers and orchestrators own configuration. Reusable functions and
processors should only emit records through :data:`loguru.logger`.
"""

from __future__ import annotations

import atexit
import logging
import os
import pickle
import sys
import threading
import time
import traceback
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from multiprocessing import Event, Pipe, Process, Queue, RawValue
from pathlib import Path
from queue import Empty, SimpleQueue
from types import TracebackType
from typing import TYPE_CHECKING, Any, ClassVar, TypedDict, cast

from loguru import logger

LOG_FORMAT = "{time:YYYY-MM-DD HH:mm:ss.SSS} | {level:<8} | {module}:{function}:{line} - {message}"
CONSOLE_FORMAT = "<green>{time:HH:mm:ss}</green> | <level>{level}</level> | {module}:{function}:{line} - {message}"
FILE_FORMAT = "{time:YYYY-MM-DD HH:mm:ss.SSS} | {level:<8} | {module}:{function}:{line} - {message}"
FORWARDED_CONSOLE_FORMAT = "<green>{time:HH:mm:ss}</green> | <level>{level}</level> | {message}"
COMPACT_FORWARDED_CONSOLE_FORMAT = "<green>{time:HH:mm:ss}</green> | <level>{level}</level> | {extra[console_message]}"
FORWARDED_FILE_FORMAT = "{time:YYYY-MM-DD HH:mm:ss.SSS} | {level:<8} | {message}"
NOTEBOOK_FORMAT = "<level>{level: <8}</level> | <cyan>{name}</cyan>:<cyan>{function}</cyan> - <level>{message}</level>"
CONSOLE_COLORIZE = True
ROTATION = "10 MB"
RETENTION = "10 days"
COMPRESSION = "zip"
DIAGNOSE = False
LISTENER_STARTUP_TIMEOUT_SECONDS = 30.0
LISTENER_SHUTDOWN_TIMEOUT_SECONDS = 5.0
_LISTENER_HEARTBEAT = b"\x00"


if TYPE_CHECKING:
    if sys.platform == "win32":
        from multiprocessing.connection import PipeConnection as Connection
    else:
        from multiprocessing.connection import Connection
    from multiprocessing.pool import Pool as WorkerPool
    from multiprocessing.queues import Queue as MPQueue


class SerializedLogRecord(TypedDict):
    """Minimal trusted-process payload sent from producers to the listener."""

    level: str
    message: str
    module: str
    function: str
    line: int
    exception: str | None


class _ParentSender:
    """Keep the owner off the worker queue's shared write lock.

    Only the listener owns the pipe's read end. Reaping it therefore wakes
    even a blocked send, including when a killed worker held the queue lock.
    """

    def __init__(self, writer: Connection) -> None:
        self.pid = os.getpid()
        self.pending: SimpleQueue[bytes | None] = SimpleQueue()
        self.thread = threading.Thread(target=self._send, args=(writer,), name="ryan-log-sender", daemon=True)
        self.thread.start()

    def _send(self, writer: Connection) -> None:
        with writer:
            while True:
                item = self.pending.get()
                try:
                    writer.send(item)
                except OSError:
                    # The owner reports a failed listener at shutdown.
                    return
                if item is None:
                    return

    def stop(self) -> None:
        self.pending.put(None)
        self.thread.join(timeout=LISTENER_SHUTDOWN_TIMEOUT_SECONDS)
        if self.thread.is_alive():
            sys.stderr.write("Logging sender did not stop after listener shutdown.\n")


class LogQueue:
    """Picklable queue plus the minimum level required by downstream sinks."""

    def __init__(self, *, capture_log_level: str, console_flush_event: Any | None = None) -> None:
        self.capture_log_level: str = normalize_log_level(capture_log_level)
        self._queue: MPQueue[bytes | None] = cast("MPQueue[bytes | None]", Queue())
        self._console_flush_event: Any | None = console_flush_event
        # Listener is the only writer. Lock-free progress avoids introducing
        # another lock that a failed listener could permanently hold.
        self._listener_progress = RawValue("L", 0)
        self.parent_sender: _ParentSender | None = None

    def __getstate__(self) -> dict[str, Any]:
        # Spawned workers must never inherit the parent's local thread.
        return {**vars(self), "parent_sender": None}

    def put(self, item: bytes | None) -> None:
        """Put a serialized record or shutdown sentinel on the queue."""
        sender = self.parent_sender
        if sender is not None and sender.pid == os.getpid():
            sender.pending.put(item)
        else:
            self._queue.put(item)

    def get(self) -> bytes | None:
        """Return the next serialized record or shutdown sentinel."""
        return self._queue.get()

    def listener_progress(self) -> int:
        """Return the listener's consumed-record counter for shutdown monitoring."""
        return int(self._listener_progress.value)

    def note_listener_progress(self) -> None:
        """Record progress from the sole listener process."""
        self._listener_progress.value += 1

    def request_listener_heartbeat(self) -> None:
        """Request a silent acknowledgement even when no real records are queued."""
        self.put(_LISTENER_HEARTBEAT)

    def flush_console(self, *, timeout_seconds: float = LISTENER_SHUTDOWN_TIMEOUT_SECONDS) -> bool:
        """Wait for prior logs to reach the parent's terminal sink, if enabled.

        This barrier is issued only after workers have finished producing their
        records; otherwise cross-process producer ordering is not guaranteed.
        """
        if self._console_flush_event is None:
            return True
        self._console_flush_event.clear()
        self.put(b"")  # Reserved flush marker; real Loguru records are nonempty pickle payloads.
        return bool(self._console_flush_event.wait(timeout=timeout_seconds))

    @contextmanager
    def drain_console_on_exit(self) -> Generator[None]:
        """Drain outstanding console lines before Rich releases its live frame."""
        try:
            yield
        finally:
            self.flush_console()

    def notify_console_flushed(self) -> None:
        if self._console_flush_event is not None:
            self._console_flush_event.set()

    def close(self) -> None:
        """Close the producer side of the queue."""
        if self.parent_sender is not None and self.parent_sender.pid == os.getpid():
            self.parent_sender.stop()
            self.parent_sender = None
        self._queue.close()

    def join_thread(self) -> None:
        """Wait for the queue feeder thread to flush pending records."""
        self._queue.join_thread()

    def cancel_join_thread(self) -> None:
        """Abandon pending records when their receiving process has failed."""
        self._queue.cancel_join_thread()


def normalize_log_level(level: str) -> str:
    """Return a canonical Loguru level name or raise a clear ``ValueError``."""
    normalized_level: str = level.strip().upper()
    if not normalized_level:
        msg = "Log level must not be empty."
        raise ValueError(msg)
    try:
        return logger.level(normalized_level).name
    except ValueError as exc:
        msg = f"Unknown Loguru level: {level!r}"
        raise ValueError(msg) from exc


def minimum_log_level(*levels: str) -> str:
    """Return the least restrictive of the supplied Loguru levels."""
    normalized_levels: list[str] = [normalize_log_level(level) for level in levels]
    if not normalized_levels:
        msg = "At least one log level is required."
        raise ValueError(msg)
    return min(normalized_levels, key=lambda level: logger.level(level).no)


def _write_stdout(message: str) -> None:
    """Follow temporary stdout redirection, including Rich's live display proxy."""
    # A captured stream bypasses Live when logging is configured before it starts.
    stream = sys.stdout
    stream.write(message)
    stream.flush()


class _StandardLoggingForwarder(logging.Handler):
    """Send dependency records through the wrapper's current Loguru sinks."""

    def emit(self, record: logging.LogRecord) -> None:
        try:
            level: str | int = logger.level(record.levelname).name
        except ValueError:
            level = record.levelno
        logger.opt(exception=record.exc_info).log(level, "{}: {}", record.name, record.getMessage())


@contextmanager
def forward_standard_logging(*names: str) -> Generator[None]:
    """Temporarily route named dependency loggers through Loguru.

    Wrappers enter this before starting workers or importing dependencies whose
    default handlers capture stdout. Preserve each logger's effective threshold;
    restore its handlers, explicit level and propagation on every exit. Root and
    unrelated loggers are untouched. Selected loggers use Loguru's console/file
    sinks for the duration instead of their previous handlers.
    """
    previous: list[tuple[logging.Logger, list[logging.Handler], int, bool]] = []
    handler = _StandardLoggingForwarder()
    try:
        for name in dict.fromkeys(names):
            standard_logger = logging.getLogger(name)
            previous.append(
                (standard_logger, standard_logger.handlers[:], standard_logger.level, standard_logger.propagate)
            )
            standard_logger.setLevel(standard_logger.getEffectiveLevel())
            standard_logger.handlers = [handler]
            standard_logger.propagate = False
        yield
    finally:
        for standard_logger, handlers, level, propagate in reversed(previous):
            standard_logger.handlers = handlers
            standard_logger.setLevel(level)
            standard_logger.propagate = propagate
        handler.close()


def log_settings(title: str, values: Mapping[str, object], defaults: Mapping[str, object]) -> None:
    """Log settings at INFO: grey defaults, cyan changes/required values, plain file text.

    The baseline is explicit and independent of editable or CLI-selected values.
    Nonempty mappings are displayed one entry per line in insertion order.
    Values remain format arguments so user text cannot inject Loguru colour tags.
    """
    formats = ["{}:"]
    arguments: list[str] = [title]
    for name, value in values.items():
        style = "<light-black>{}</light-black>" if name in defaults and value == defaults[name] else "<cyan>{}</cyan>"
        if isinstance(value, Mapping) and value:
            mapping = cast(Mapping[object, object], value)
            text = f"  {name}: {{\n" + "\n".join(f"    {key!r}: {item!r}," for key, item in mapping.items()) + "\n  }"
        else:
            text = f"  {name}: {value}"
        formats.append(style)
        arguments.append(text)
    logger.opt(colors=True).info("\n".join(formats), *arguments)


def _add_console_sink(
    *,
    level: str,
    forwarded: bool,
    sink: Any | None = None,
    format_string: str | None = None,
) -> None:
    """Install the standard stdout sink."""
    logger.add(
        sink=_write_stdout if sink is None else sink,
        level=normalize_log_level(level),
        format=format_string or (FORWARDED_CONSOLE_FORMAT if forwarded else CONSOLE_FORMAT),
        # Never inject ANSI styling into redirected, piped or file-backed
        # console sinks; Rich live mode is controlled independently.
        colorize=CONSOLE_COLORIZE and bool(getattr(sys.stdout if sink is None else sink, "isatty", lambda: False)()),
        backtrace=True,
        diagnose=DIAGNOSE,
        enqueue=False,
    )


def _add_file_sink(*, log_file: str, level: str, forwarded: bool) -> None:
    """Install the standard rotating file sink."""
    logger.add(
        sink=log_file,
        level=normalize_log_level(level),
        format=FORWARDED_FILE_FORMAT if forwarded else FILE_FORMAT,
        rotation=ROTATION,
        retention=RETENTION,
        compression=COMPRESSION,
        backtrace=True,
        diagnose=DIAGNOSE,
        enqueue=False,
    )


def worker_initializer(queue: LogQueue, level: str | None = None) -> None:
    """Configure a worker to send records to ``queue``.

    Args:
        queue: Queue returned by :func:`setup_logger`.
        level: Optional producer capture-level override. By default, use the
            lowest level required by the configured listener sinks.
    """
    worker_configurer(queue=queue, level=level)


def reset_logging() -> None:
    """Reset Loguru configuration by removing all sinks."""
    logger.remove()


def is_loguru_configured() -> bool:
    """Return whether Loguru has at least one sink configured."""
    handlers = getattr(getattr(logger, "_core", None), "handlers", {})
    return bool(handlers)


def configure_serial_logging(
    console_log_level: str = "INFO",
    log_file: str | None = None,
    file_log_level: str = "INFO",
    *,
    console_sink: Callable[[str], None] | None = None,
    console_format: str | None = None,
) -> None:
    """Configure Loguru for a serial workflow.

    Args:
        console_log_level: Minimum console level.
        log_file: Optional file-sink path.
        file_log_level: Minimum file level when ``log_file`` is supplied.
        console_sink: Optional console writer. By default, follow current stdout so
            Rich Live can clear and redraw around messages even when started later.
        console_format: Optional console-only format; file formatting is unchanged.
    """
    if LoguruMultiprocessingLogger.has_active_context():
        msg = "Cannot replace serial sinks while a multiprocessing logging context is active."
        raise RuntimeError(msg)
    normalized_console_level: str = normalize_log_level(console_log_level)
    normalized_file_level: str = normalize_log_level(file_log_level)
    reset_logging()
    _add_console_sink(level=normalized_console_level, forwarded=False, sink=console_sink, format_string=console_format)
    if log_file:
        add_file_sink(log_file=log_file, file_log_level=normalized_file_level)


def configure_notebook_logging(
    console_log_level: str = "INFO",
    log_file: str | None = None,
    file_log_level: str = "INFO",
) -> None:
    """Configure a re-runnable, process-local logger for Jupyter/IPython.

    Re-running a notebook cell replaces the existing sinks, so output is never
    duplicated. Use ``console_log_level="SUCCESS"`` for low-volume AI/MCP
    consumption while retaining detailed records in ``log_file``.
    """
    if LoguruMultiprocessingLogger.has_active_context():
        msg = "Cannot replace notebook sinks while a multiprocessing logging context is active."
        raise RuntimeError(msg)
    normalized_console_level: str = normalize_log_level(console_log_level)
    normalized_file_level: str = normalize_log_level(file_log_level)
    reset_logging()
    _add_console_sink(
        level=normalized_console_level,
        forwarded=False,
        sink=sys.stderr,
        format_string=NOTEBOOK_FORMAT,
    )
    if log_file:
        add_file_sink(log_file=log_file, file_log_level=normalized_file_level)


class _ParentConsoleQueueSink:
    """Send listener-formatted console messages back to the parent process."""

    def __init__(self, output_queue: MPQueue[str | bytes | None], *, is_terminal: bool) -> None:
        self.output_queue: MPQueue[str | bytes | None] = output_queue
        self._is_terminal: bool = is_terminal

    def write(self, message: str) -> None:
        self.output_queue.put(message)

    def flush(self) -> None:
        """Satisfy Loguru's file-like sink interface."""

    def isatty(self) -> bool:
        """Preserve the parent's ANSI capability while formatting in the listener."""
        return self._is_terminal


def _relay_parent_console(output_queue: MPQueue[str | bytes | None], queue: LogQueue) -> None:
    """Serialize listener messages through Rich, coalescing short bursts.

    Formatting and order are preserved. Eight queued records share one Rich
    redraw at most, preventing thousands of full-panel redraws for large runs.
    Control markers are handled only after every preceding line is printed.
    """
    while True:
        message = output_queue.get()
        if message is None:
            return
        if isinstance(message, bytes):
            queue.notify_console_flushed()
            continue

        records: list[str] = [message]
        control: object = object()
        for _ in range(7):
            try:
                next_message = output_queue.get_nowait()
            except Empty:
                break
            if isinstance(next_message, str):
                records.append(next_message)
            else:
                control = next_message
                break

        _write_stdout("".join(records))
        if control is None:
            return
        if isinstance(control, bytes):
            queue.notify_console_flushed()


def _receive_parent_records(reader: Connection, queue: LogQueue) -> None:
    """Merge parent messages into the worker stream, including the final sentinel."""
    with reader:
        while True:
            try:
                item = cast("bytes | None", reader.recv())
            except (EOFError, OSError):
                sys.stderr.write("Logging sender disconnected before shutdown.\n")
                queue.put(None)
                return
            queue.put(item)
            if item is None:
                return


def _start_receiver(reader: Connection | None, queue: LogQueue) -> None:
    if reader is not None:
        threading.Thread(target=_receive_parent_records, args=(reader, queue), daemon=True).start()


def listener_process(
    queue: LogQueue,
    log_file: str | None = None,
    console_log_level: str = "INFO",
    file_log_level: str = "INFO",
    *,
    console_include_source: bool = True,
    console_output_queue: MPQueue[str | bytes | None] | None = None,
    console_is_terminal: bool = False,
    parent_reader: Connection | None = None,
) -> None:
    """Receive worker records and render file/console sinks independently."""
    reset_logging()
    if log_file:
        _add_file_sink(log_file=log_file, level=file_log_level, forwarded=True)
    _add_console_sink(
        level=console_log_level,
        forwarded=True,
        format_string=None if console_include_source else COMPACT_FORWARDED_CONSOLE_FORMAT,
        sink=(
            _ParentConsoleQueueSink(console_output_queue, is_terminal=console_is_terminal)
            if console_output_queue is not None
            else None
        ),
    )

    _start_receiver(parent_reader, queue)

    while True:
        try:
            queue_item: bytes | None = queue.get()
            if queue_item is None:
                break
            queue.note_listener_progress()
            if queue_item == _LISTENER_HEARTBEAT:
                continue
            if queue_item == b"":
                # Listener is the only producer of the parent-console queue.
                # Its empty-byte acknowledgement follows all earlier log lines.
                if console_output_queue is not None:
                    console_output_queue.put(b"")
                else:
                    queue.notify_console_flushed()
                continue

            record: SerializedLogRecord = cast(
                "SerializedLogRecord",
                pickle.loads(queue_item),  # noqa: S301 - queue contains records from trusted local workers
            )
            console_message: str = record["message"]
            exception_text: str | None = record["exception"]
            if exception_text:
                console_message = f"{console_message}\n{exception_text.rstrip()}"
            formatted_message: str = f"{record['module']}:{record['function']}:{record['line']} - {console_message}"
            if console_include_source:
                logger.log(record["level"], formatted_message)
            else:
                # File sinks still receive the full source-rich message.
                logger.bind(console_message=console_message).log(record["level"], formatted_message)
        except Exception:
            print("Error in logging listener:", file=sys.stderr)
            traceback.print_exc(file=sys.stderr)


def _format_exception(exception: Any) -> str | None:
    """Render a Loguru record exception into a picklable traceback string."""
    if exception is None:
        return None
    exception_type = getattr(exception, "type", None)
    exception_value = getattr(exception, "value", None)
    exception_traceback = getattr(exception, "traceback", None)
    if exception_type is None:
        return str(exception)
    return "".join(traceback.format_exception(exception_type, exception_value, exception_traceback))


def worker_configurer(queue: LogQueue, level: str | None = None) -> None:
    """Configure the current process to serialize records to ``queue``."""
    capture_level: str = normalize_log_level(level or queue.capture_log_level)

    class QueueSink:
        """Serialize the stable subset of each Loguru record."""

        def __init__(self, log_queue: LogQueue) -> None:
            self.log_queue: LogQueue = log_queue

        def write(self, message: Any) -> None:
            try:
                record: dict[str, Any] = cast("dict[str, Any]", message.record)
                level_object: Any = record["level"]
                payload: SerializedLogRecord = {
                    "level": str(level_object.name),
                    "message": str(record["message"]),
                    "module": str(record["module"]),
                    "function": str(record["function"]),
                    "line": int(record["line"]),
                    "exception": _format_exception(record.get("exception")),
                }
                self.log_queue.put(pickle.dumps(payload))
            except Exception:
                sys.stderr.write("Failed to send log message to listener.\n")

        def flush(self) -> None:
            """Satisfy Loguru's file-like sink protocol."""

    reset_logging()
    logger.add(
        sink=QueueSink(log_queue=queue),
        level=capture_level,
        format="{message}",
        backtrace=True,
        diagnose=DIAGNOSE,
    )


def _run_listener(started: Any, listen: Callable[..., None], *args: Any, **kwargs: Any) -> None:
    # A spawned child has now reconstructed every argument, including pipe
    # handles. Acknowledge ownership independently of application log traffic.
    started.value = 1
    listen(*args, **kwargs)


def _wait_for_listener_start(listener: Process, started: Any) -> None:
    # On Windows, killing a process immediately after start() can strand the
    # duplicate reader in its parent before the child has claimed the handle.
    deadline = time.monotonic() + LISTENER_STARTUP_TIMEOUT_SECONDS
    while not started.value:
        if not listener.is_alive():
            msg = "Logging listener exited during startup."
            raise RuntimeError(msg)
        if time.monotonic() >= deadline:
            msg = "Logging listener timed out during startup."
            raise TimeoutError(msg)
        listener.join(timeout=0.01)


class LoguruMultiprocessingLogger:
    """Own one process-wide listener and producer queue for a workflow."""

    _active_context: ClassVar[LoguruMultiprocessingLogger | None] = None
    _context_lock: ClassVar[Any] = threading.Lock()

    @classmethod
    def has_active_context(cls) -> bool:
        """Return whether this process currently owns a listener context."""
        with cls._context_lock:
            return cls._active_context is not None

    @classmethod
    def listener_for_queue(cls, queue: LogQueue) -> Process | None:
        """Return the managed listener only for its own producer queue."""
        with cls._context_lock:
            active = cls._active_context
            return active.listener if active is not None and active.queue is queue else None

    def __init__(
        self,
        log_file: str | None = None,
        console_log_level: str = "INFO",
        file_log_level: str = "INFO",
        *,
        console_include_source: bool = True,
        console_in_parent: bool = False,
    ) -> None:
        self.log_file: str | None = log_file
        self.console_include_source: bool = console_include_source
        self.console_in_parent: bool = console_in_parent
        self.console_log_level: str = normalize_log_level(console_log_level)
        self.file_log_level: str = normalize_log_level(file_log_level)
        active_levels: list[str] = [self.console_log_level]
        if self.log_file:
            active_levels.append(self.file_log_level)
        self.capture_log_level: str = minimum_log_level(*active_levels)
        self.queue: LogQueue | None = None
        self.listener: Process | None = None
        self._console_output_queue: MPQueue[str | bytes | None] | None = None
        self._console_thread: threading.Thread | None = None
        self._entered: bool = False
        self._shutdown: bool = False
        self._atexit_callback: Any = self.shutdown

    def __enter__(self) -> LogQueue:
        with self._context_lock:
            if self._entered or self._shutdown:
                msg = "This logging context cannot be entered more than once."
                raise RuntimeError(msg)
            if type(self)._active_context is not None:
                msg = "A multiprocessing logging context is already active in this process."
                raise RuntimeError(msg)
            type(self)._active_context = self
            self._entered = True

        try:
            self.queue = LogQueue(
                capture_log_level=self.capture_log_level,
                console_flush_event=Event() if self.console_in_parent else None,
            )
            if self.console_in_parent:
                self._console_output_queue = cast("MPQueue[str | bytes | None]", Queue())
                self._console_thread = threading.Thread(
                    target=_relay_parent_console,
                    args=(self._console_output_queue, self.queue),
                    name="ryan-log-console-relay",
                    daemon=True,
                )
            started = RawValue("b", 0)
            reader, writer = Pipe(duplex=False)
            self.listener = Process(
                target=_run_listener,
                args=(
                    started,
                    listener_process,
                    self.queue,
                    self.log_file,
                    self.console_log_level,
                    self.file_log_level,
                ),
                kwargs={
                    "parent_reader": reader,
                    "console_include_source": self.console_include_source,
                    "console_output_queue": self._console_output_queue,
                    "console_is_terminal": bool(getattr(sys.stdout, "isatty", lambda: False)()),
                },
            )
            try:
                self.listener.start()
                _wait_for_listener_start(self.listener, started)
                self.queue.parent_sender = _ParentSender(writer)
            except BaseException:
                writer.close()
                raise
            finally:
                # Close before any pool starts so no worker inherits a reader.
                reader.close()
            if self._console_thread is not None:
                # Start the relay after spawning the listener: never fork a
                # process while a console writer thread is already running.
                self._console_thread.start()
            worker_configurer(queue=self.queue)
            atexit.register(self._atexit_callback)
            return self.queue
        except BaseException:
            self._terminate_listener()
            try:
                self._close_queue(discard_pending=True)
            finally:
                self._close_console_relay(discard_pending=True)
                self._release_active_context()
            raise

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.shutdown()

    def _release_active_context(self) -> None:
        with self._context_lock:
            if type(self)._active_context is self:
                type(self)._active_context = None

    def _close_queue(self, *, discard_pending: bool) -> None:
        if self.queue is None:
            return
        # A terminated or failed listener cannot read remaining records. Its
        # pipe may be full, or a terminated producer may own its write lock.
        # Waiting for the feeder in either case would hang the process exit.
        if discard_pending:
            self.queue.cancel_join_thread()
        self.queue.close()
        if not discard_pending:
            self.queue.join_thread()
        self.queue = None

    def _close_console_relay(self, *, discard_pending: bool) -> None:
        """Stop the parent-side writer only after the listener has finished."""
        output_queue = self._console_output_queue
        if output_queue is None:
            return
        if self._console_thread is not None:
            if self._console_thread.ident is not None:
                output_queue.put(None)
                self._console_thread.join(timeout=LISTENER_SHUTDOWN_TIMEOUT_SECONDS)
                if self._console_thread.is_alive():
                    sys.stderr.write(
                        "Logging console relay did not stop cleanly; queued console messages may be lost.\n"
                    )
                    discard_pending = True
            else:
                discard_pending = True
            self._console_thread = None
        if discard_pending:
            output_queue.cancel_join_thread()
        output_queue.close()
        if not discard_pending:
            output_queue.join_thread()
        self._console_output_queue = None

    def _stop_listener(self) -> bool:
        """Return whether the listener consumed its shutdown sentinel normally."""
        if self.listener is None or self.queue is None:
            return False
        # Disable the current producer before sending its final queue marker.
        reset_logging()
        if self.listener.is_alive():
            self.queue.put(None)
            self.listener.join(timeout=LISTENER_SHUTDOWN_TIMEOUT_SECONDS)
            if self.listener.exitcode == 0:
                return True
        sys.stderr.write(
            "Logging listener did not stop cleanly; terminating it if still running and some queued records may be lost.\n"
        )
        self._terminate_listener()
        return False

    def _terminate_listener(self) -> None:
        """Reap even a POSIX listener that ignores SIGTERM before interpreter exit."""
        listener = self.listener
        if listener is None or not listener.is_alive():
            return
        listener.terminate()
        listener.join(timeout=LISTENER_SHUTDOWN_TIMEOUT_SECONDS)
        if listener.is_alive():
            listener.kill()
            listener.join(timeout=LISTENER_SHUTDOWN_TIMEOUT_SECONDS)
            if listener.is_alive():
                sys.stderr.write("Logging listener remained alive after forced shutdown.\n")

    def shutdown(self) -> None:
        """Drain and close logging resources; repeated calls are harmless."""
        if self._shutdown:
            return
        self._shutdown = True
        clean_shutdown = False
        try:
            atexit.unregister(self._atexit_callback)
            clean_shutdown = self._stop_listener()
            self.listener = None
            self._close_queue(discard_pending=not clean_shutdown)
        finally:
            try:
                self._close_console_relay(discard_pending=not clean_shutdown)
            finally:
                self._release_active_context()


def finish_worker_pool(pool: WorkerPool, log_queue: LogQueue | None) -> None:
    """Finish a successful pool and preserve logs unless its listener stops responding.

    Do not time-limit task processing or a healthy, progressing shutdown. This
    monitor starts only after task results have been collected.
    """
    pool.close()
    listener = LoguruMultiprocessingLogger.listener_for_queue(log_queue) if log_queue is not None else None
    if listener is None or log_queue is None:
        pool.join()
        return

    join_errors: list[BaseException] = []

    def join_pool() -> None:
        try:
            pool.join()
        except BaseException as error:
            join_errors.append(error)

    waiter = threading.Thread(target=join_pool, name="ryan-worker-pool-drain", daemon=True)
    waiter.start()
    # A heartbeat is consumed even when all workers have already stopped
    # logging. A slow but progressing listener does not trigger termination.
    progress = log_queue.listener_progress()
    while waiter.is_alive() and listener.is_alive():
        log_queue.request_listener_heartbeat()
        waiter.join(timeout=LISTENER_SHUTDOWN_TIMEOUT_SECONDS)
        if not waiter.is_alive():
            break
        current = log_queue.listener_progress()
        if current == progress:
            break
        progress = current

    if waiter.is_alive():
        sys.stderr.write(
            "Logging listener stopped making progress while draining completed workers; "
            "terminating their pool and some queued records may be lost.\n"
        )
        pool.terminate()
        waiter.join(timeout=LISTENER_SHUTDOWN_TIMEOUT_SECONDS)
        if waiter.is_alive():
            msg = "Worker pool did not stop after failed logging listener shutdown."
            raise RuntimeError(msg)

    if join_errors:
        raise join_errors[0]


def setup_logger(
    console_log_level: str = "INFO",
    log_file: str | None = None,
    file_log_level: str = "INFO",
    *,
    console_include_source: bool = True,
    console_in_parent: bool = False,
) -> LoguruMultiprocessingLogger:
    """Configure independently formatted sinks and optional Rich-safe console relay.

    The relay sends each formatted line from the listener process to a parent
    thread that follows the current stdout. Rich's FileProxy then coordinates
    console output with the active Live display. File logs stay in the listener.
    """
    if log_file and not Path(log_file).is_absolute():
        log_file = str(Path.cwd() / log_file)
    return LoguruMultiprocessingLogger(
        log_file=log_file,
        console_log_level=console_log_level,
        file_log_level=file_log_level,
        console_include_source=console_include_source,
        console_in_parent=console_in_parent,
    )


def add_file_sink(log_file: str, file_log_level: str = "INFO") -> None:
    """Add a standard rotating file sink outside a multiprocessing context."""
    if not Path(log_file).is_absolute():
        log_file = str(Path.cwd() / log_file)
    _add_file_sink(log_file=log_file, level=file_log_level, forwarded=False)
