# ryan-scripts\TUFLOW-python\po_and_timeseries\combine_po_results.py
"""Wrapper Script: Combine TUFLOW PO Results.

This script acts as a mutable wrapper for `ryan_library.orchestrators.tuflow.po_combine`.
It allows users to hard-code default configurations for merging TUFLOW "PO" (Plot Output) CSV files,
while still providing command-line overrides for automation/batch processing.

Key features:
- Merges PO files from found subdirectories.
- Configurable defaults (constants) for manual editing.
- CLI arguments for runtime flexibility.
"""

from pathlib import Path
from typing import Literal, Unpack

WRAPPER_VERSION = "2026-12-22.1"

# None chooses SUCCESS with a dashboard, INFO without; an explicit level overrides it.
CONSOLE_LOG_LEVEL: str | None = None
INCLUDE_DATA_TYPES: list[str] = ["PO"]
LOCATIONS_TO_INCLUDE: list[str] = []
WORKING_DIR: Path = Path(__file__).absolute().parent
# Relative input/output paths are interpreted relative to WORKING_DIR.
PATHS_TO_PROCESS: list[Path] = []
EXPORT_MODE: Literal["excel", "parquet", "both"] = "excel"
USE_LIVE_DASHBOARD = True
LIVE_REFRESH_PER_SECOND = 2.0
LIVE_MAX_ROWS = 10
PAUSE_ON_FINISH = True
LOG_FILE: Path | None = None  # Optional detailed logfile, relative to WORKING_DIR.
FILE_LOG_LEVEL = "INFO"
DRY_RUN = False
JSON_SUMMARY = False


from ryan_library.functions.tuflow.combination_wrapper import (
    CombinationOverrides,
    CombinationSettings,
    CombinationWrapper,
)
from ryan_library.functions.wrapper_utils import change_working_directory
from ryan_library.orchestrators.tuflow.po_combine import ACCEPTED_DATA_TYPES, combine_po_results

# Preserve the previous imported name for existing project code.
main_processing = combine_po_results

_WRAPPER = CombinationWrapper(
    title="Combine TUFLOW PO results",
    source="TUFLOW-python/po_and_timeseries/combine_po_results.py",
    file=Path(__file__),
    version=WRAPPER_VERSION,
    accepted_data_types=ACCEPTED_DATA_TYPES,
)


_parse_cli_arguments = _WRAPPER.parse_arguments


def main(**overrides: Unpack[CombinationOverrides]) -> int:
    """Run with editable defaults and optional keyword overrides."""
    return _WRAPPER.run(
        CombinationSettings(
            console_log_level=CONSOLE_LOG_LEVEL,
            include_data_types=INCLUDE_DATA_TYPES,
            locations_to_include=LOCATIONS_TO_INCLUDE,
            paths_to_process=PATHS_TO_PROCESS or (Path(),),
            working_directory=WORKING_DIR,
            live_max_rows=LIVE_MAX_ROWS,
            live_refresh_per_second=LIVE_REFRESH_PER_SECOND,
            use_live_dashboard=USE_LIVE_DASHBOARD,
            log_file=LOG_FILE,
            file_log_level=FILE_LOG_LEVEL,
            export_mode=EXPORT_MODE,
            dry_run=DRY_RUN,
            json_summary=JSON_SUMMARY,
        ),
        workflow=combine_po_results,
        change_directory=change_working_directory,
        **overrides,
    )


if __name__ == "__main__":
    raise SystemExit(_WRAPPER.cli(main, json_summary=JSON_SUMMARY, pause=PAUSE_ON_FINISH))
