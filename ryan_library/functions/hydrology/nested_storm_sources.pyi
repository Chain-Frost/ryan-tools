import hashlib as hashlib
import json as json
import re as re
from bisect import bisect_left as bisect_left
from collections.abc import Callable as Callable
from collections.abc import Mapping as Mapping
from collections.abc import Sequence as Sequence
from dataclasses import replace as replace
from importlib import import_module as import_module
from math import isfinite as isfinite
from math import log10 as log10
from pathlib import Path as Path
from typing import Any as Any
from typing import Literal as Literal
from typing import Protocol as Protocol
from typing import cast as cast

from ryan_hydrology.functions.hydrology.event_frequency import aep_from_one_in_x as aep_from_one_in_x
from ryan_hydrology.functions.hydrology.nested_storm_sources import ArrClient as ArrClient
from ryan_hydrology.functions.hydrology.nested_storm_sources import ArrResponse as ArrResponse
from ryan_hydrology.functions.hydrology.nested_storm_sources import apply_arr_loss_factors as apply_arr_loss_factors
from ryan_hydrology.functions.hydrology.nested_storm_sources import arf_for_curve as arf_for_curve
from ryan_hydrology.functions.hydrology.nested_storm_sources import arr_aep_percentage as arr_aep_percentage
from ryan_hydrology.functions.hydrology.nested_storm_sources import arr_event_losses as arr_event_losses
from ryan_hydrology.functions.hydrology.nested_storm_sources import arr_point_request as arr_point_request
from ryan_hydrology.functions.hydrology.nested_storm_sources import arr_preburst_ratio as arr_preburst_ratio
from ryan_hydrology.functions.hydrology.nested_storm_sources import (
    constant_preburst_increments as constant_preburst_increments,
)
from ryan_hydrology.functions.hydrology.nested_storm_sources import curve_from_arr_file as curve_from_arr_file
from ryan_hydrology.functions.hydrology.nested_storm_sources import curve_from_arr_response as curve_from_arr_response
from ryan_hydrology.functions.hydrology.nested_storm_sources import curve_from_bom_file as curve_from_bom_file
from ryan_hydrology.functions.hydrology.nested_storm_sources import fetch_arr_response as fetch_arr_response
from ryan_hydrology.functions.hydrology.nested_storm_sources import read_arr_response as read_arr_response
from ryan_hydrology.functions.hydrology.nested_storm_sources import read_bom_source as read_bom_source
from ryan_hydrology.functions.hydrology.nested_storm_sources import regional_storm_losses as regional_storm_losses
from ryan_hydrology.functions.hydrology.nested_storm_sources import selected_preburst_ratio as selected_preburst_ratio
from ryan_hydrology.functions.hydrology.nested_storm_sources import validate_arr_climate as validate_arr_climate
from ryan_hydrology.functions.hydrology.nested_storms import ArrFileEvidence as ArrFileEvidence
from ryan_hydrology.functions.hydrology.nested_storms import BomDepthSource as BomDepthSource
from ryan_hydrology.functions.hydrology.nested_storms import DepthAnchor as DepthAnchor
from ryan_hydrology.functions.hydrology.nested_storms import EventLosses as EventLosses
from ryan_hydrology.functions.hydrology.nested_storms import RainfallCurve as RainfallCurve
from ryan_hydrology.functions.hydrology.nested_storms import curve_from_bom as curve_from_bom
from ryan_hydrology.functions.hydrology.rainfall_loss_screening import LossSpec as LossSpec
