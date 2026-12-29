"""Native grid, packing and optional exact release replay."""

import hashlib
import os
from pathlib import Path

import numpy as np
import pytest
from shapely.geometry import Point, box

from ryan_library.functions.hydrology import datapack_ifd
from ryan_library.functions.hydrology.datapack_ifd import (
    read_wa_curves,
    resolve_wa_ifd,
)
from ryan_library.functions.hydrology.nested_storms import GridEvidence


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


def test_receipts_from_native_grid(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Read a real HDF5 file with the production catalogue size and a small populated window."""
    h5py = pytest.importorskip("h5py")
    path = tmp_path / "grid.nc"
    with h5py.File(path, "w") as dataset:
        status = dataset.create_dataset("acquisition_status", (352, 212), dtype="uint8")
        status[350, 210:212] = 1
        for divisor, count in ((1, 1), (10, 1), (100, 1), (1000, 519)):
            token = f"{divisor:05d}"
            dataset.create_dataset(f"probability_token_divisor_{divisor}", data=[token.encode()] * count)
            dataset.create_dataset(f"duration_minutes_divisor_{divisor}", data=np.arange(60, 60 + count))
        grid = dataset.create_dataset("rainfall_depth_divisor_1000", (1, 352, 212), dtype="uint16")
        grid.attrs["_FillValue"] = 65535
        grid.attrs["scale_factor"] = 0.001
        grid[0, 350, 210:212] = [0, 2000]
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    monkeypatch.setattr(datapack_ifd, "SHA256", digest)
    sites = {"A": Point(118.0125, -22.2625), "B": box(118, -22.275, 118.05, -22.25)}
    curves = read_wa_curves(path, dict(sites), ("01000",), (60,), include_evidence=True)
    first, second = curves["A", "01000"], curves["B", "01000"]
    assert first.anchors[0].point_depth_mm == 0
    assert second.anchors[0].point_depth_mm == pytest.approx(1)
    a, b = first.evidence, second.evidence
    assert isinstance(a, GridEvidence)
    assert isinstance(b, GridEvidence)
    assert a.contributing_cells == 1
    assert a.contributing_area_m2 is None
    assert b.contributing_cells == 2
    assert b.contributing_area_m2 is not None
    assert b.contributing_area_m2 > 0
    assert b.rows == (350, 351)
    assert b.columns == (210, 212)
    assert b.sha256 == digest
    assert b.bands[0].scale == 0.001
    assert b.bands[0].fill == 65535
    assert b.geometry_wkb_sha256 == hashlib.sha256(sites["B"].wkb).hexdigest()
    assert read_wa_curves(path, dict(sites), ("01000",), (60,))["B", "01000"].evidence is None
