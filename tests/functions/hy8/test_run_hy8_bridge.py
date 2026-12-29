"""Check the legacy HY-8 import and shared bindings against installed Ryan Crossings."""

from unittest.mock import patch

from ryan_crossings.functions.culvert import run_hy8_bridge as owner

from ryan_library.functions import hy8
from ryan_library.functions.hy8 import run_hy8_bridge as legacy


def test_bridge_identity() -> None:
    assert legacy is owner
    assert hy8.Hy8CulvertOptions is owner.Hy8CulvertOptions
    assert hy8.CulvertMaximumRecord is owner.CulvertMaximumRecord
    assert hy8.build_crossing_from_record is owner.build_crossing_from_record
    assert hy8.maximums_dataframe_to_crossings is owner.maximums_dataframe_to_crossings
    assert hy8.maximums_dataframe_to_project is owner.maximums_dataframe_to_project


def test_legacy_patch_is_visible_to_owner() -> None:
    with patch("ryan_library.functions.hy8.run_hy8_bridge.build_crossing_from_record") as patched:
        assert owner.build_crossing_from_record is patched
