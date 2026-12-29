from collections.abc import Callable
from pathlib import Path

from ryan_library.processors.tuflow.other_processors.POMMProcessor import POMMProcessor


def test_pomm_processor_real_file(project_test_data: Callable[[str], Path]) -> None:
    """Test POMMProcessor with a retained tutorial result."""
    file_path = project_test_data("tuflow/tutorials/Module_01/results/M01_5m_001_POMM.csv")
    processor = POMMProcessor(file_path=file_path)
    processor.process()

    assert processor.processed
    assert not processor.df.empty
    assert "Max" in processor.df.columns
