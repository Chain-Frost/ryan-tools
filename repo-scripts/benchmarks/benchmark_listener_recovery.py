"""Compare native and SQLite-backed logging queues after repeated receiver failure (#426).

Run from the checkout root with python -m repo-scripts.benchmarks.benchmark_listener_recovery.
Every scenario runs in its own disposable interpreter and uses temporary files.
"""

from __future__ import annotations

import json
import multiprocessing as mp
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Generator
from contextlib import closing, contextmanager
from itertools import count
from pathlib import Path
from queue import Empty
from typing import Any
from unittest.mock import patch

from loguru import logger

from ryan_library.functions import loguru_helpers as log

CYCLES = 4
RECORDS = 100
PAYLOAD = "x" * 1000


def require(condition: bool, reason: str) -> None:
    if not condition:
        raise RuntimeError(reason)


class Spool:
    """Single consumer per file. Use a fresh connection per call across threads and spawn."""

    def __init__(self, path: Path) -> None:
        self.path = path
        with closing(sqlite3.connect(path)) as connection:
            connection.execute("CREATE TABLE records (seq INTEGER PRIMARY KEY, payload)")

    def put(self, message: bytes | str | None) -> None:
        with closing(sqlite3.connect(self.path, timeout=2, isolation_level=None)) as connection:
            connection.execute("INSERT INTO records(payload) VALUES (?)", (message,))

    def get(self) -> object:
        while True:
            try:
                return self.get_nowait()
            except Empty:
                time.sleep(0.005)

    def get_nowait(self) -> object:
        with closing(sqlite3.connect(self.path, timeout=2, isolation_level=None)) as connection:
            row = connection.execute("SELECT seq, payload FROM records ORDER BY seq LIMIT 1").fetchone()
            if row is None:
                raise Empty
            connection.execute("DELETE FROM records WHERE seq = ?", (row[0],))
            return row[1]

    def cancel_join_thread(self) -> None:
        """Synchronous inserts have no feeder."""

    def join_thread(self) -> None:
        """Synchronous inserts have no feeder."""

    def close(self) -> None:
        """Temporary storage is reclaimed after the logging context."""


@contextmanager
def transport(spooled: bool) -> Generator[None, None, None]:
    """Patch the factory only in the benchmark parent."""
    if spooled:
        with tempfile.TemporaryDirectory() as directory:
            ids = count()
            with patch.object(log, "Queue", lambda: Spool(Path(directory) / f"{next(ids)}.db")):
                yield
    else:
        yield


def stall(queue: log.LogQueue, *_args: Any, **_kwargs: Any) -> None:
    """Signal startup, then leave the producer pipe unread."""
    queue.note_listener_progress()
    time.sleep(60)


def fail(relay: bool, stalled: bool) -> float:
    target = stall if stalled else log.listener_process
    with patch.object(log, "listener_process", target), patch.object(log, "LISTENER_SHUTDOWN_TIMEOUT_SECONDS", 0.5):
        context = log.setup_logger(console_log_level="DEBUG", console_in_parent=relay)
        with context as queue:
            listener = context.listener
            if listener is None:
                msg = "Missing listener"
                raise RuntimeError(msg)
            if stalled:
                deadline = time.monotonic() + 10
                while not queue.listener_progress():
                    if time.monotonic() > deadline:
                        msg = "Listener startup"
                        raise TimeoutError(msg)
                    time.sleep(0.01)
            else:
                listener.terminate()
                listener.join(timeout=5)
                require(not listener.is_alive(), "Failed to terminate the test listener")
            start = time.perf_counter()
            emit(0)
            elapsed = time.perf_counter() - start
        require(not listener.is_alive(), "Listener survived shutdown")
        return elapsed


def emit(item: int) -> int:
    for index in range(RECORDS):
        logger.debug("PROBE {} {} {}", item, index, PAYLOAD)
    return item


def healthy(relay: bool, path: Path) -> None:
    with log.setup_logger(
        console_log_level="INFO", log_file=str(path), file_log_level="DEBUG", console_in_parent=relay
    ) as queue:
        with mp.Pool(2, initializer=log.worker_initializer, initargs=(queue,)) as pool:
            require(pool.map(emit, range(4)) == list(range(4)), "Missing worker results")
            log.finish_worker_pool(pool, queue)
        logger.info("HEALTHY")
    pairs = [line.split("PROBE ", 1)[1].split()[:2] for line in path.read_text().splitlines() if "PROBE " in line]
    require(len(pairs) == 4 * RECORDS, "Incorrect DEBUG count")
    require(
        {tuple(pair) for pair in pairs} == {(str(i), str(j)) for i in range(4) for j in range(RECORDS)},
        "Lost or duplicated worker records",
    )


def sample() -> tuple[int, int | None]:
    descriptors = Path("/proc/self/fd")
    feeders = sum(t.name == "QueueFeederThread" for t in threading.enumerate())
    require(not mp.active_children(), "Child process survived closure")
    require(
        not any(t.name == "ryan-log-console-relay" for t in threading.enumerate()),
        "Console relay survived closure",
    )
    return feeders, len(list(descriptors.iterdir())) if descriptors.is_dir() else None


def scenario(spooled: bool, relay: bool, directory: Path) -> None:
    mp.set_start_method("spawn")
    counts: list[tuple[int, int | None]] = []
    enqueue: list[float] = []
    elapsed: list[float] = []
    for index in range(CYCLES):
        with transport(spooled):
            enqueue.append(round(fail(relay, stalled=bool(index % 2)), 5))
        start = time.perf_counter()
        with transport(spooled):
            healthy(relay, directory / f"run-{index}.log")
        elapsed.append(round(time.perf_counter() - start, 4))
        time.sleep(0.1)
        counts.append(sample())
    if spooled:
        require(all(count == 0 for count, _ in counts), "SQLite runs leaked a queue feeder")
    print(
        json.dumps(
            {
                "spooled": spooled,
                "relay": relay,
                "feeders_fds": counts,
                "healthy_seconds": elapsed,
                "failed_enqueue_seconds": enqueue,
            }
        )
    )


def main() -> None:
    if sys.argv[1:]:
        if len(sys.argv) != 3 or sys.argv[1] not in {"native", "spooled"} or sys.argv[2] not in {"direct", "relay"}:
            msg = "Run without arguments to compare transports"
            raise SystemExit(msg)
        with tempfile.TemporaryDirectory() as directory:
            scenario(sys.argv[1] == "spooled", sys.argv[2] == "relay", Path(directory))
        return
    print(sys.version, log.__file__, flush=True)
    for backend in ("native", "spooled"):
        for console in ("direct", "relay"):
            result = subprocess.run(  # noqa: S603 - Run this benchmark in a fresh interpreter with fixed modes.
                [
                    sys.executable,
                    "-m",
                    "repo-scripts.benchmarks.benchmark_listener_recovery",
                    backend,
                    console,
                ],
                text=True,
                capture_output=True,
                timeout=120,
                check=False,
            )
            if result.returncode:
                raise RuntimeError(result.stderr)
            require(result.stdout.count("HEALTHY") == CYCLES, "Missing or duplicate recovery marker")
            require("PROBE " not in result.stdout, "DEBUG output reached INFO console")
            require(
                result.stderr.count("Logging listener did not stop cleanly") == CYCLES,
                "Missing or duplicate failure diagnostic",
            )
            print(result.stdout.splitlines()[-1], flush=True)


if __name__ == "__main__":
    main()
