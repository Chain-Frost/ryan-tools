"""Real multiprocessing logging shutdown scenarios, independent of model fixtures."""

from __future__ import annotations

import gc
import multiprocessing as mp
import os
import signal
import sys
import threading
import time
from typing import Any
from unittest.mock import patch

import psutil
from loguru import logger

from ryan_library.functions import loguru_helpers

ITEMS = 4
RECORDS_PER_ITEM = 100


def emit_records(item: int) -> int:
    for index in range(RECORDS_PER_ITEM):
        logger.debug("SHUTDOWN_RECORD {} {} {}", item, index, "x" * 1000)
    return item


def stalled_listener(queue: loguru_helpers.LogQueue, *_args: Any, **_kwargs: Any) -> None:
    """Simulate a listener that does not consume its producer queue."""
    if os.name == "posix":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    queue.note_listener_progress()
    time.sleep(60)


def slow_listener(queue: loguru_helpers.LogQueue, *args: Any, **kwargs: Any) -> None:
    """Keep consuming records slowly to exercise progress-based drain monitoring."""
    get_record = queue.get

    def slow_get() -> bytes | None:
        time.sleep(0.01)
        return get_record()

    queue.get = slow_get
    loguru_helpers.listener_process(queue, *args, **kwargs)


def wait_for_listener(queue: loguru_helpers.LogQueue) -> None:
    """Wait for a real acknowledgement before shortening shutdown timeouts."""
    deadline = time.monotonic() + 10
    while not queue.listener_progress():
        if time.monotonic() >= deadline:
            msg = "Listener did not start"
            raise RuntimeError(msg)
        time.sleep(0.01)


def exercise(mode: str, path: str, relay: str) -> None:
    original_listener = loguru_helpers.listener_process
    original_timeout = loguru_helpers.LISTENER_SHUTDOWN_TIMEOUT_SECONDS
    if mode in {"normal", "slow"}:
        if mode == "slow":
            loguru_helpers.listener_process = slow_listener
        try:
            with loguru_helpers.setup_logger(
                console_log_level="INFO", log_file=path, file_log_level="DEBUG", console_in_parent=relay == "relay"
            ) as queue:
                if mode == "slow":
                    queue.request_listener_heartbeat()
                    wait_for_listener(queue)
                with mp.Pool(2, initializer=loguru_helpers.worker_initializer, initargs=(queue,)) as pool:
                    assert pool.map(emit_records, range(ITEMS)) == list(range(ITEMS))
                    if mode == "slow":
                        # Shutdown must tolerate this lengthy but progressive drain.
                        loguru_helpers.LISTENER_SHUTDOWN_TIMEOUT_SECONDS = 0.5
                    loguru_helpers.finish_worker_pool(pool, queue)
                    loguru_helpers.LISTENER_SHUTDOWN_TIMEOUT_SECONDS = original_timeout
                logger.info("SHUTDOWN_COMPLETE")
        finally:
            loguru_helpers.listener_process = original_listener
            loguru_helpers.LISTENER_SHUTDOWN_TIMEOUT_SECONDS = original_timeout
    else:
        if mode.startswith("stalled"):
            loguru_helpers.listener_process = stalled_listener
        loguru_helpers.LISTENER_SHUTDOWN_TIMEOUT_SECONDS = 0.5
        try:
            context = loguru_helpers.setup_logger(console_log_level="DEBUG", console_in_parent=relay == "relay")
            with context as queue:
                listener = context.listener
                assert listener is not None
                if mode.startswith("stalled"):
                    wait_for_listener(queue)
                if mode.startswith("dead"):
                    assert context.listener is not None
                    context.listener.terminate()
                    context.listener.join(timeout=5)
                    assert not context.listener.is_alive()
                if mode.endswith("-pool"):
                    with mp.Pool(1, initializer=loguru_helpers.worker_initializer, initargs=(queue,)) as pool:
                        assert pool.map(emit_records, [0]) == [0]
                        loguru_helpers.finish_worker_pool(pool, queue)
                else:
                    emit_records(0)
            assert not listener.is_alive()
        finally:
            loguru_helpers.listener_process = original_listener
            loguru_helpers.LISTENER_SHUTDOWN_TIMEOUT_SECONDS = original_timeout
        assert not loguru_helpers.LoguruMultiprocessingLogger.has_active_context()
        with loguru_helpers.setup_logger(console_in_parent=relay == "relay"):
            logger.info("SHUTDOWN_RECOVERED")


def no_acknowledgement(*_args: Any, **_kwargs: Any) -> None:
    time.sleep(60)


def exit_before_acknowledgement(*_args: Any, **_kwargs: Any) -> None:
    return


def exercise_startup_failure(relay: str) -> None:
    for target, expected in ((no_acknowledgement, TimeoutError), (exit_before_acknowledgement, RuntimeError)):
        with (
            patch.object(loguru_helpers, "_run_listener", target),
            patch.object(
                loguru_helpers, "LISTENER_STARTUP_TIMEOUT_SECONDS", 1.0 if target is no_acknowledgement else 10.0
            ),
        ):
            try:
                with loguru_helpers.setup_logger(console_in_parent=relay == "relay"):
                    msg = "Startup was unexpectedly accepted"
                    raise AssertionError(msg)
            except expected as error:
                if "during startup" not in str(error):
                    raise
        assert not mp.active_children()
        assert not loguru_helpers.LoguruMultiprocessingLogger.has_active_context()
        assert not any(t.name.startswith("ryan-log-") for t in threading.enumerate())
        with loguru_helpers.setup_logger(console_in_parent=relay == "relay"):
            logger.info("STARTUP_RECOVERED")


def main() -> None:
    mp.set_start_method("spawn")
    mode, path, relay = sys.argv[1:]
    if mode == "startup":
        exercise_startup_failure(relay)
        return
    if mode != "repeat":
        exercise(mode, path, relay)
        return

    counts: list[int] = []
    process = psutil.Process()
    for failure in ("dead", "stalled", "dead", "stalled"):
        exercise(failure, path, relay)
        deadline = time.monotonic() + 2
        while any(
            t.name in {"QueueFeederThread", "ryan-log-sender", "ryan-log-console-relay"} for t in threading.enumerate()
        ):
            if time.monotonic() >= deadline:
                msg = f"Logging thread survived shutdown: {threading.enumerate()}"
                raise AssertionError(msg)
            time.sleep(0.01)
        assert not mp.active_children()
        # Sample only after feeder and child termination. Windows can retire
        # OS thread handles shortly after Python removes the thread object.
        gc.collect()
        samples: list[int] = []
        for _ in range(4):
            time.sleep(0.05)
            samples.append(process.num_handles() if sys.platform == "win32" else process.num_fds())
        print(f"{failure} resource counts: {samples}", flush=True)
        counts.append(min(samples))
    # Compare like-for-like stalled cycles after spawn has warmed up.
    assert counts[-1] <= counts[1] + 1, counts


if __name__ == "__main__":
    main()
