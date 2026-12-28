import math as math
import re as re
from datetime import datetime as datetime
from pathlib import Path as Path
from pathlib import PureWindowsPath as PureWindowsPath
from typing import Any as Any

import pandas as _pd  # noqa: ICN001 - private binding for explicit re-export
from loguru import logger as logger
from ryan_tuflow.classes.tuflow_string_classes import TuflowStringParser as TuflowStringParser
from ryan_tuflow.functions.parse_tlf import CONTROL_FILE_FIELDS as CONTROL_FILE_FIELDS
from ryan_tuflow.functions.parse_tlf import CONTROL_FILE_PATTERN as CONTROL_FILE_PATTERN
from ryan_tuflow.functions.parse_tlf import EXCLUDED_VARIABLES as EXCLUDED_VARIABLES
from ryan_tuflow.functions.parse_tlf import REGEX_PATTERNS as REGEX_PATTERNS
from ryan_tuflow.functions.parse_tlf import SET_VARIABLE_PATTERN as SET_VARIABLE_PATTERN
from ryan_tuflow.functions.parse_tlf import TEF_OPEN_PATTERN as TEF_OPEN_PATTERN
from ryan_tuflow.functions.parse_tlf import TLF_FLOAT_TOKEN as TLF_FLOAT_TOKEN
from ryan_tuflow.functions.parse_tlf import TLF_MAIN_DIAGNOSTIC_LABELS as TLF_MAIN_DIAGNOSTIC_LABELS
from ryan_tuflow.functions.parse_tlf import TLF_MAIN_DIAGNOSTIC_PATTERNS as TLF_MAIN_DIAGNOSTIC_PATTERNS
from ryan_tuflow.functions.parse_tlf import TLF_MESH_LABELS as TLF_MESH_LABELS
from ryan_tuflow.functions.parse_tlf import TLF_MESH_PATTERN as TLF_MESH_PATTERN
from ryan_tuflow.functions.parse_tlf import extract_float as extract_float
from ryan_tuflow.functions.parse_tlf import finalise_data as finalise_data
from ryan_tuflow.functions.parse_tlf import get_log_lines as get_log_lines
from ryan_tuflow.functions.parse_tlf import is_complete_tlf as is_complete_tlf
from ryan_tuflow.functions.parse_tlf import process_top_lines as process_top_lines
from ryan_tuflow.functions.parse_tlf import remove_e_s_from_runcode as remove_e_s_from_runcode
from ryan_tuflow.functions.parse_tlf import search_for_completion as search_for_completion
from ryan_tuflow.functions.parse_tlf import search_from_top as search_from_top

pd = _pd
