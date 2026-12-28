import re as re
from collections.abc import Callable as Callable
from collections.abc import Iterable as Iterable
from collections.abc import Mapping as Mapping
from dataclasses import dataclass as dataclass
from math import isfinite as isfinite
from typing import Any as Any
from typing import TypeAlias as TypeAlias
from typing import cast as cast

from ryan_hydrology.functions.hydrology.arr_user_climate_losses import ArrEventKey as ArrEventKey
from ryan_hydrology.functions.hydrology.arr_user_climate_losses import ArrFactorProvider as ArrFactorProvider
from ryan_hydrology.functions.hydrology.arr_user_climate_losses import ArrLossSchedules as ArrLossSchedules
from ryan_hydrology.functions.hydrology.arr_user_climate_losses import ArrUserLossAdjustment as ArrUserLossAdjustment
from ryan_hydrology.functions.hydrology.arr_user_climate_losses import (
    native_omitted_preburst_adjustments as native_omitted_preburst_adjustments,
)
from ryan_hydrology.functions.hydrology.arr_user_climate_losses import user_loss_adjustments as user_loss_adjustments
from ryan_hydrology.functions.hydrology.rainfall_loss_screening import LossSpec as LossSpec
