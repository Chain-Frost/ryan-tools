"""Check the explicit JSON metadata schema."""

import json
from pathlib import Path

import pytest

from ryan_library.classes import column_definitions as columns


def test_declared_json_units(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    path = tmp_path / "column_definitions.json"
    path.write_text(
        json.dumps(
            {
                "base_definitions": {"Q": {"description": "Flow", "unit": "m³/s"}},
                "sheet_specific_definitions": {"L": {"Q": {"description": "Flow", "unit": "L/s"}}},
                "prefix_definitions": {"Mean_": {"description_template": "Mean of {base_name}"}},
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(columns, "_DEFAULT_DEFINITIONS_PATH", path)
    base, sheets, prefixes = columns._load_default_definitions()  # pyright: ignore[reportPrivateUsage]
    registry = columns.ColumnMetadataRegistry(base, sheets, prefixes)
    assert registry.definition_for("Q").unit == "m³/s"
    assert registry.definition_for("Q", "L").unit == "L/s"
    assert registry.definition_for("Mean_Q").unit is None
    assert registry.definition_for("Mean_Q").description == "Mean of Q"

    path.write_text(
        json.dumps({"prefix_definitions": {"Mean_": {"description_template": "Mean of Q", "unit": "m³/s"}}}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="exact column"):
        columns._load_default_definitions()  # pyright: ignore[reportPrivateUsage]
