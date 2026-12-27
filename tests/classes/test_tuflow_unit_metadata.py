"""Schema metadata must remain separate from numeric results and source evidence."""

from pathlib import Path
from typing import Any

import pytest

from ryan_library.classes.suffixes_and_dtypes import Config, DataTypeDefinition
from ryan_library.processors.tuflow.base_processor import BaseProcessor


def test_declared_unit_metadata() -> None:
    config = Config.get_instance()
    assert config.data_types["Q"].expected_unit("Q") == "m³/s"
    assert config.data_types["H"].expected_unit("US_H") == "m"
    assert config.data_types["V"].expected_unit("V") == "m/s"
    assert config.data_types["CF"].expected_unit("CF") is None
    po = config.data_types["PO"]
    assert po.expected_unit("Time") == "h"
    assert po.expected_unit("Value", measurement="Q") == "m³/s"
    assert po.expected_unit("Value", measurement="Flow") == "m³/s"
    assert po.expected_unit("AbsValue", measurement="V") == "m/s"
    assert po.expected_unit("Value") is None
    assert po.expected_unit("Value", measurement="unrecognised") is None
    assert po.expected_unit("Location", measurement="Q") is None
    assert config.data_types["POMM"].expected_unit("Max", measurement="H") == "m"
    assert config.data_types["POMM"].expected_unit("Max", measurement="Flow into Region") == "m³/s"
    assert DataTypeDefinition.from_dict(po.to_dict(), "PO") == po


def test_processor_uses_registry_without_changing_dataframe(tmp_path: Path) -> None:
    processor = BaseProcessor.from_file(tmp_path / "Example_1d_Q.csv")
    assert processor.expected_unit("Time") == "h"
    assert processor.expected_unit("Q") == "m³/s"
    assert processor.df.empty
    assert not processor.df.attrs


@pytest.mark.parametrize(
    "metadata",
    [
        {"expected_column_units": {"Q": "unknown"}},
        {"expected_measurement_units": {"Q": "m³/s"}},
        {"measurement_unit_columns": ["Value"]},
        {
            "expected_measurement_units": {"Q": "m³/s"},
            "measurement_unit_columns": ["not present"],
        },
        {
            "expected_column_units": {"Value": "m"},
            "expected_measurement_units": {"Q": "m³/s"},
            "measurement_unit_columns": ["Value"],
        },
    ],
)
def test_invalid_schema_metadata(metadata: dict[str, Any]) -> None:
    definition = {
        "processor": "POProcessor",
        "suffixes": ["_PO.csv"],
        "output_columns": {"Type": "string", "Value": "float"},
        **metadata,
    }
    with pytest.raises(ValueError, match=r"[Uu]nit|measurement"):
        DataTypeDefinition.from_dict(definition, "PO")


def test_legacy_config_has_no_claimed_units() -> None:
    definition = {
        "processor": "QProcessor",
        "suffixes": ["_Q.csv"],
        "output_columns": {"Q": "float"},
    }
    loaded = DataTypeDefinition.from_dict(definition, "Q")
    assert loaded.expected_unit("Q") is None
    assert not any("unit" in key for key in loaded.to_dict())
