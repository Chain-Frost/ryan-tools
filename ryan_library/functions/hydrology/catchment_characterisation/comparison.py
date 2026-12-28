"""Preserve the legacy module and its object identities."""

import sys
from importlib import import_module

sys.modules[__name__] = import_module("ryan_hydrology.functions.hydrology.catchment_characterisation.comparison")
