"""Preserve shared module state for both imports."""

import sys
from importlib import import_module

sys.modules[__name__] = import_module("ryan_crossings.functions.culvert.tuflow_attributes")
