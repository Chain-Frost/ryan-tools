"""Run the legacy listener and a Ryan Core worker in a clean spawn context."""

from __future__ import annotations

import argparse
import multiprocessing
from pathlib import Path

from loguru import logger
from ryan_core.functions.loguru_helpers import LogQueue, worker_initializer

from ryan_library.functions.loguru_helpers import setup_logger


def emit_worker_logs(log_queue: LogQueue) -> None:
    """Use the specialist API with the queue supplied by the consumer."""
    worker_initializer(log_queue)
    logger.debug("CORE_WORKER_DEBUG")
    logger.info("CORE_WORKER_INFO")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--log-file", type=Path, required=True)
    args = parser.parse_args()
    with setup_logger(console_log_level="INFO", log_file=str(args.log_file), file_log_level="DEBUG") as queue:
        logger.info("CONSUMER_INFO")
        worker = multiprocessing.get_context("spawn").Process(target=emit_worker_logs, args=(queue,))
        worker.start()
        worker.join(timeout=15)
        if worker.is_alive():
            worker.terminate()
            worker.join(timeout=5)
            msg = "Logging harness worker did not stop."
            raise RuntimeError(msg)
        if worker.exitcode != 0:
            msg = f"Logging harness worker exited with code {worker.exitcode}."
            raise RuntimeError(msg)


if __name__ == "__main__":
    multiprocessing.set_start_method("spawn")
    main()
