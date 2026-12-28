from dataclasses import dataclass as dataclass
from dataclasses import field as field
from math import isfinite as isfinite
from pathlib import Path as Path
from typing import Any as Any
from typing import cast as cast

import geopandas as _gpd
import pandas as _pd  # noqa: ICN001 - private binding for explicit re-export
from ryan_crossings.classes.culvert import CulvertMaterialName as CulvertMaterialName
from ryan_crossings.functions.culvert.tuflow_attributes import ENTRY_LOSS_FIELDS as ENTRY_LOSS_FIELDS
from ryan_crossings.functions.culvert.tuflow_attributes import EXIT_LOSS_FIELDS as EXIT_LOSS_FIELDS
from ryan_crossings.functions.culvert.tuflow_attributes import FORM_LOSS_FIELDS as FORM_LOSS_FIELDS
from ryan_crossings.functions.culvert.tuflow_attributes import ID_FIELDS as ID_FIELDS
from ryan_crossings.functions.culvert.tuflow_attributes import INLET_FIELDS as INLET_FIELDS
from ryan_crossings.functions.culvert.tuflow_attributes import MATERIAL_FIELDS as MATERIAL_FIELDS
from ryan_crossings.functions.culvert.tuflow_attributes import WIDTH_CONTRACTION_FIELDS as WIDTH_CONTRACTION_FIELDS
from ryan_crossings.functions.culvert.tuflow_attributes import TuflowCulvertAttributes as TuflowCulvertAttributes
from ryan_crossings.functions.culvert.tuflow_attributes import inlet_from_mapping as inlet_from_mapping
from ryan_crossings.functions.culvert.tuflow_attributes import (
    load_tuflow_culvert_attributes as load_tuflow_culvert_attributes,
)
from ryan_crossings.functions.culvert.tuflow_attributes import losses_from_mapping as losses_from_mapping
from ryan_crossings.functions.culvert.tuflow_attributes import material_from_mapping as material_from_mapping
from ryan_crossings.functions.culvert.tuflow_attributes import parse_barrel_count as parse_barrel_count
from ryan_crossings.functions.culvert.tuflow_attributes import parse_blockage_percent as parse_blockage_percent
from ryan_crossings.functions.culvert.tuflow_attributes import parse_culvert_material as parse_culvert_material
from ryan_crossings.functions.culvert.tuflow_attributes import parse_tuflow_number as parse_tuflow_number
from ryan_crossings.functions.culvert.tuflow_attributes import (
    resolve_circular_configuration as resolve_circular_configuration,
)
from ryan_crossings.functions.culvert.tuflow_attributes import resolve_tuflow_losses as resolve_tuflow_losses
from ryan_crossings.functions.culvert.tuflow_configuration import (
    CircularCulvertConfiguration as CircularCulvertConfiguration,
)
from ryan_crossings.functions.culvert.tuflow_configuration import (
    CircularInletConfiguration as CircularInletConfiguration,
)
from ryan_crossings.functions.culvert.tuflow_configuration import TuflowLossParameters as TuflowLossParameters
from ryan_crossings.functions.culvert.tuflow_configuration import (
    parse_circular_inlet_configuration as parse_circular_inlet_configuration,
)

gpd = _gpd
pd = _pd
