"""Native grid, packing and optional exact release replay."""

import os
from pathlib import Path

import numpy as np
import pytest
from shapely.geometry import Point, box

from ryan_library.functions.hydrology.datapack_ifd import (
    native_window,
    read_wa_curves,
    resolve_wa_ifd,
    unpack_weighted_depth,
)


def test_window() -> None:
    rows, cols, weights = native_window(Point(118.0125, -22.2625))
    assert (rows.start, cols.start) == (350, 210)
    assert weights.item() == 1
    with pytest.raises(ValueError):
        native_window(Point(0, 0))


def test_depth() -> None:
    values = np.array([[0, 20, 65535]], dtype=np.uint16)
    assert unpack_weighted_depth(values, np.array([[1.0, 3.0, 0.0]]), 65535, 0.1) == 1.5
    with pytest.raises(ValueError):
        unpack_weighted_depth(values, np.ones((1, 3)), 65535, 0.1)


def test_refuse_corruption(tmp_path: Path) -> None:
    path = tmp_path / "wrong.nc"
    path.write_bytes(b"bad")
    with pytest.raises(ValueError, match="checksum"):
        read_wa_curves(path, {"A": Point(118, -22)}, ("01000",), (60,))


def test_published() -> None:
    root = os.getenv("WA_IFD_ROOT")
    if not root:
        pytest.skip("Supply extracted v1.2 directory and public inventory")
    folder = Path(root)
    path = resolve_wa_ifd(folder, folder / "datapack-v1.2.json")
    sites = {"point": Point(118.0125, -22.2625), "polygon": box(118.005, -22.27, 118.02, -22.255)}
    curves = read_wa_curves(path, dict(sites), ("01000",), (60, 1440))
    for site in sites:
        curve = curves[site, "01000"]
        assert [a.point_depth_mm for a in curve.anchors] == pytest.approx([64.1, 286])
        assert all(a.arf == 1 and a.rainfall_factor == 1 for a in curve.anchors)
    with pytest.raises(ValueError, match="Unknown native event"):
        read_wa_curves(path, dict(sites), ("1%",), (60,))
