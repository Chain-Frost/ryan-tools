from collections.abc import Mapping as Mapping
from dataclasses import dataclass as dataclass
from dataclasses import field as field
from math import isfinite as isfinite
from math import sqrt as sqrt
from typing import Self as Self

from ryan_hydrology.functions.hydrology.leinster_screening import ARIS as ARIS
from ryan_hydrology.functions.hydrology.leinster_screening import NO_SLOPE as NO_SLOPE
from ryan_hydrology.functions.hydrology.leinster_screening import SAMPLE as SAMPLE
from ryan_hydrology.functions.hydrology.leinster_screening import SLOPE as SLOPE
from ryan_hydrology.functions.hydrology.leinster_screening import Record as Record
from ryan_hydrology.functions.hydrology.leinster_screening import Review as Review
from ryan_hydrology.functions.hydrology.leinster_screening import screen as screen
from ryan_hydrology.functions.hydrology.regional_schema import CATCHMENT_INPUT_UNITS as CATCHMENT_INPUT_UNITS
from ryan_hydrology.functions.hydrology.regional_schema import InputConversion as InputConversion
from ryan_hydrology.functions.hydrology.regional_schema import geometry_hold_evidence as geometry_hold_evidence
from ryan_hydrology.functions.hydrology.units import Quantity as Quantity
