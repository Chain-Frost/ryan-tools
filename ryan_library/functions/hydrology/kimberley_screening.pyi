import hashlib as hashlib
import json as json
from collections.abc import Mapping as Mapping
from collections.abc import Sequence as Sequence
from dataclasses import dataclass as dataclass
from dataclasses import replace as replace
from math import isfinite as isfinite
from math import sqrt as sqrt
from pathlib import Path as Path
from types import MappingProxyType as MappingProxyType
from typing import Protocol as Protocol
from typing import cast as cast

from ryan_hydrology.functions.hydrology.kimberley_screening import AREA as AREA
from ryan_hydrology.functions.hydrology.kimberley_screening import ARIS as ARIS
from ryan_hydrology.functions.hydrology.kimberley_screening import BASIS as BASIS
from ryan_hydrology.functions.hydrology.kimberley_screening import CALIBRATION_HOLD as CALIBRATION_HOLD
from ryan_hydrology.functions.hydrology.kimberley_screening import HOLD as HOLD
from ryan_hydrology.functions.hydrology.kimberley_screening import MAXIMUM as MAXIMUM
from ryan_hydrology.functions.hydrology.kimberley_screening import METHODS as METHODS
from ryan_hydrology.functions.hydrology.kimberley_screening import NOMINAL_AEPS as NOMINAL_AEPS
from ryan_hydrology.functions.hydrology.kimberley_screening import RAIN_INPUT_CHECKS as RAIN_INPUT_CHECKS
from ryan_hydrology.functions.hydrology.kimberley_screening import SLOPE as SLOPE
from ryan_hydrology.functions.hydrology.kimberley_screening import SOURCE as SOURCE
from ryan_hydrology.functions.hydrology.kimberley_screening import SOURCE_SHA256 as SOURCE_SHA256
from ryan_hydrology.functions.hydrology.kimberley_screening import TRACE_SCHEMA as TRACE_SCHEMA
from ryan_hydrology.functions.hydrology.kimberley_screening import UNITS as UNITS
from ryan_hydrology.functions.hydrology.kimberley_screening import VERSION as VERSION
from ryan_hydrology.functions.hydrology.kimberley_screening import Finding as Finding
from ryan_hydrology.functions.hydrology.kimberley_screening import HistoricalCurveResult as HistoricalCurveResult
from ryan_hydrology.functions.hydrology.kimberley_screening import Rainfall as Rainfall
from ryan_hydrology.functions.hydrology.kimberley_screening import Record as Record
from ryan_hydrology.functions.hydrology.kimberley_screening import Review as Review
from ryan_hydrology.functions.hydrology.kimberley_screening import (
    rainfall_from_curve_result as rainfall_from_curve_result,
)
from ryan_hydrology.functions.hydrology.kimberley_screening import review_from_geometry_row as review_from_geometry_row
from ryan_hydrology.functions.hydrology.kimberley_screening import screen as screen
from ryan_hydrology.functions.hydrology.kimberley_screening import screen_events as screen_events
from ryan_hydrology.functions.hydrology.regional_schema import CATCHMENT_INPUT_UNITS as CATCHMENT_INPUT_UNITS
from ryan_hydrology.functions.hydrology.regional_schema import geometry_hold_evidence as geometry_hold_evidence
from ryan_hydrology.functions.hydrology.units import Quantity as Quantity
