"""Worker cap and bounded ordered result windows (#229)."""

from pathlib import Path
from typing import cast
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from ryan_library.functions.loguru_helpers import LogQueue
from ryan_library.functions.tuflow.tuflow_common import FileBatchProgress, process_files_in_parallel


def test_pool_cap_and_ordered_result_windows() -> None:
    paths = [Path(f"Run{number}_PO.csv") for number in range(13)]
    processors: list[MagicMock] = []
    for number in range(len(paths)):
        processor = MagicMock()
        processor.processed = True
        processor.df = pd.DataFrame({"number": [number]})
        processor.input_health = "OK"
        processors.append(processor)
    queue = cast("LogQueue", MagicMock())
    progress = FileBatchProgress()
    with (
        patch("ryan_library.functions.tuflow.tuflow_common.calculate_pool_size", return_value=8),
        patch("ryan_library.functions.tuflow.tuflow_common.Pool") as pool_class,
    ):
        pool = pool_class.return_value.__enter__.return_value
        pool.starmap.side_effect = [processors[:4], processors[4:8], processors[8:12], processors[12:]]
        collection = process_files_in_parallel(paths, queue, max_workers=2, batch_progress=progress)
    assert pool_class.call_args.kwargs["processes"] == 2
    assert [len(call.kwargs["iterable"]) for call in pool.starmap.call_args_list] == [4, 4, 4, 1]
    assert collection.processors == processors
    assert progress.scheduled == progress.succeeded == len(paths)
    assert progress.failed == progress.skipped == 0


@pytest.mark.parametrize("invalid_workers", [0, -1, True])
def test_worker_cap_rejects_invalid_values(invalid_workers: int) -> None:
    with pytest.raises(ValueError, match="max_workers must be a positive integer"):
        process_files_in_parallel([Path("Run_PO.csv")], cast("LogQueue", MagicMock()), max_workers=invalid_workers)
