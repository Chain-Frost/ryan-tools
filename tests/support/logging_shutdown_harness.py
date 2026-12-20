"""Real multiprocessing logging shutdown scenarios, independent of model fixtures."""

from __future__ import annotations

import multiprocessing as mp
import sys
import time
from typing import Any

from loguru import logger

from ryan_library.functions import loguru_helpers

ITEMS = 4
RECORDS_PER_ITEM = 100


def emit_records(item: int) -> int:
    for index in range(RECORDS_PER_ITEM):
        logger.debug("SHUTDOWN_RECORD {} {} {}", item, index, "x" * 1000)
    return item


def stalled_listener(*_args: Any, **_kwargs: Any) -> None:
    """Simulate a listener that does not consume its producer queue."""
    time.sleep(60)


def main() -> None:
    mp.set_start_method("spawn")
    mode, path, relay = sys.argv[1:]
    if mode == "normal":
        with loguru_helpers.setup_logger(
            console_log_level="INFO", log_file=path, file_log_level="DEBUG", console_in_parent=relay == "relay"
        ) as queue:
            with mp.Pool(2, initializer=loguru_helpers.worker_initializer, initargs=(queue,)) as pool:
                assert pool.map(emit_records, range(ITEMS)) == list(range(ITEMS))
                # Normal completion must allow every producer's log feeder to flush.
                pool.close()
                pool.join()
            logger.info("SHUTDOWN_COMPLETE")
    else:
        original_listener = loguru_helpers.listener_process
        original_timeout = loguru_helpers.LISTENER_SHUTDOWN_TIMEOUT_SECONDS
        if mode == "stalled":
            loguru_helpers.listener_process = stalled_listener
        loguru_helpers.LISTENER_SHUTDOWN_TIMEOUT_SECONDS = 0.5
        try:
            context = loguru_helpers.setup_logger(console_log_level="DEBUG", console_in_parent=relay == "relay")
            with context:
                if mode == "dead":
                    assert context.listener is not None
                    context.listener.terminate()
                    context.listener.join(timeout=5)
                    assert not context.listener.is_alive()
                emit_records(0)
        finally:
            loguru_helpers.listener_process = original_listener
            loguru_helpers.LISTENER_SHUTDOWN_TIMEOUT_SECONDS = original_timeout
        assert not loguru_helpers.LoguruMultiprocessingLogger.has_active_context()
        with loguru_helpers.setup_logger(console_in_parent=relay == "relay"):
            logger.info("SHUTDOWN_RECOVERED")


if __name__ == "__main__":
    main()
