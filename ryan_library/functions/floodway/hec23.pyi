from math import atan as atan
from math import cos as cos
from math import isfinite as isfinite
from math import radians as radians
from math import sin as sin
from math import sqrt as sqrt
from math import tan as tan

from ryan_crossings.classes.floodway.protection import Hec23OvertoppingRiprapResult as Hec23OvertoppingRiprapResult
from ryan_crossings.functions.floodway.hec23 import GRAVITY as GRAVITY
from ryan_crossings.functions.floodway.hec23 import HEC23_SI_KU as HEC23_SI_KU
from ryan_crossings.functions.floodway.hec23 import HEC23_SI_MANNING_STRICKLER as HEC23_SI_MANNING_STRICKLER
from ryan_crossings.functions.floodway.hec23 import (
    evaluate_hec23_overtopping_riprap as evaluate_hec23_overtopping_riprap,
)
from ryan_crossings.functions.floodway.hec23 import hec23_allowable_surface_depth as hec23_allowable_surface_depth
from ryan_crossings.functions.floodway.hec23 import hec23_interstitial_velocity as hec23_interstitial_velocity
from ryan_crossings.functions.floodway.hec23 import hec23_manning_roughness as hec23_manning_roughness
from ryan_crossings.functions.floodway.hec23 import hec23_overtopping_riprap_d50 as hec23_overtopping_riprap_d50
from ryan_crossings.functions.floodway.hec23 import hec23_surface_unit_discharge as hec23_surface_unit_discharge
