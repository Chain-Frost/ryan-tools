import math as math
import re as re
from collections.abc import Callable as Callable
from collections.abc import Mapping as Mapping
from collections.abc import Sequence as Sequence
from dataclasses import dataclass as dataclass
from dataclasses import field as field
from typing import Any as Any
from typing import SupportsFloat as SupportsFloat
from typing import SupportsIndex as SupportsIndex
from typing import cast as cast

from loguru import logger as logger
from pandas import DataFrame as DataFrame
from pandas import isna as isna
from run_hy8 import CulvertBarrel as CulvertBarrel
from run_hy8 import CulvertCrossing as CulvertCrossing
from run_hy8 import CulvertMaterial as CulvertMaterial
from run_hy8 import CulvertShape as CulvertShape
from run_hy8 import FlowDefinition as FlowDefinition
from run_hy8 import FlowMethod as FlowMethod
from run_hy8 import Hy8Project as Hy8Project
from run_hy8 import ImprovedInletEdgeType as ImprovedInletEdgeType
from run_hy8 import InletType as InletType
from run_hy8 import RoadwaySurface as RoadwaySurface
from run_hy8 import TailwaterDefinition as TailwaterDefinition
from run_hy8 import UnitSystem as UnitSystem
from run_hy8.inlet_configurations import parse_inlet_configuration as parse_inlet_configuration
from run_hy8.inlet_configurations import resolve_v8_inlet_configuration as resolve_v8_inlet_configuration
from run_hy8.units import cms_to_cfs as cms_to_cfs
from ryan_crossings.functions.culvert.run_hy8_bridge import CulvertMaximumRecord as CulvertMaximumRecord
from ryan_crossings.functions.culvert.run_hy8_bridge import Hy8CulvertOptions as Hy8CulvertOptions
from ryan_crossings.functions.culvert.run_hy8_bridge import build_crossing_from_record as build_crossing_from_record
from ryan_crossings.functions.culvert.run_hy8_bridge import (
    maximums_dataframe_to_crossings as maximums_dataframe_to_crossings,
)
from ryan_crossings.functions.culvert.run_hy8_bridge import (
    maximums_dataframe_to_project as maximums_dataframe_to_project,
)
