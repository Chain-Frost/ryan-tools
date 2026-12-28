"""Preserve the legacy module and its object identities."""

import sys
from importlib import import_module

sys.modules[__name__] = import_module("ryan_tuflow.functions.tuflow.asc_to_asc_raster_operations")
