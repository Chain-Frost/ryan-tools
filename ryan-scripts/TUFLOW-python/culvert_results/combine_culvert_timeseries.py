# ryan-scripts\TUFLOW-python\culvert_results\combine_culvert_timeseries.py
"""Wrapper Script: Combine TUFLOW Culvert Timeseries.

This script acts as a mutable wrapper for `tuflow_culverts_timeseries.combine_culvert_timeseries`.
It combines culvert timeseries data (e.g., flow vs time) from multiple CSV files.
Users can edit the hard-coded constants in this file to control data types and export format,
or use command-line arguments to override these settings.
"""

from pathlib import Path
from typing import Literal, Unpack

WRAPPER_VERSION = "2026-12-22.1"

# None chooses SUCCESS with a dashboard, INFO without; an explicit level overrides it.
CONSOLE_LOG_LEVEL: str | None = None
INCLUDE_DATA_TYPES: list[str] = ["Q", "V", "H", "CF", "Chan", "EOF"]
LOCATIONS_TO_INCLUDE: list[str] = []
WORKING_DIR: Path = Path(__file__).absolute().parent
# Relative input/output paths are interpreted relative to WORKING_DIR.
PATHS_TO_PROCESS: list[Path] = []
OUTPUT_DIR: Path | None = None  # None: export into WORKING_DIR.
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
from ryan_library.orchestrators.tuflow.tuflow_culverts_timeseries import ACCEPTED_DATA_TYPES, combine_culvert_timeseries

# Preserve the previous imported name for existing project code.
main_processing = combine_culvert_timeseries

_WRAPPER = CombinationWrapper(
    title="Combine TUFLOW culvert timeseries",
    source="TUFLOW-python/culvert_results/combine_culvert_timeseries.py",
    file=Path(__file__),
    version=WRAPPER_VERSION,
    accepted_data_types=ACCEPTED_DATA_TYPES,
    supports_output_directory=True,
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
            output_directory=OUTPUT_DIR,
            dry_run=DRY_RUN,
            json_summary=JSON_SUMMARY,
        ),
        workflow=combine_culvert_timeseries,
        change_directory=change_working_directory,
        **overrides,
    )


if __name__ == "__main__":
    raise SystemExit(_WRAPPER.cli(main, json_summary=JSON_SUMMARY, pause=PAUSE_ON_FINISH))
