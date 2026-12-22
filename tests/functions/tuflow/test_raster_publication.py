"""Reopen complete raster products and exercise publication failures on disk."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.tuflow.asc_to_asc_raster_operations import (
    compute_diff,
    compute_max,
    compute_stat,
    flatten_nested_source_provenance,
)

GRID = from_origin(300000, 7500000, 1, 1)


def _grid(path: Path, values: tuple[int, int], *, projected: bool = True) -> None:
    with cast("Any", rasterio.open)(
        path,
        "w",
        driver="AAIGrid" if path.suffix == ".asc" else "GTiff",
        width=2,
        height=1,
        count=1,
        dtype="float32",
        nodata=-9999,
        transform=GRID,
        crs="EPSG:28350" if projected else None,
    ) as target:
        target.write(np.array([values], dtype=np.float32), 1)


def _check(path: Path, values: tuple[int, int], *, projected: bool = True) -> None:
    with cast("Any", rasterio.open)(path) as src:
        assert src.transform == GRID
        assert (src.crs.to_epsg() if src.crs else None) == (28350 if projected else None)
        np.testing.assert_array_equal(src.read(1), [values])


def _snapshot(folder: Path) -> dict[str, bytes]:
    return {p.name: p.read_bytes() for p in folder.iterdir() if p.is_file()}


@pytest.mark.parametrize("projected", [True, False])
def test_ascii_value_source_difference_and_flatten(tmp_path: Path, projected: bool) -> None:
    a, b = tmp_path / "a.asc", tmp_path / "b.asc"
    _grid(a, (3, 5), projected=projected)
    _grid(b, (1, -9999), projected=projected)
    maximum = tmp_path / "max.asc"
    mean = tmp_path / "mean.asc"
    difference = tmp_path / "diff.asc"
    for _ in range(2):
        compute_max([str(a), str(b)], str(maximum))
        compute_stat("mean", [str(a)], str(mean), write_source=True)
        compute_diff(str(a), str(b), str(difference))
    source = tmp_path / "mean_src.asc"
    flatten_nested_source_provenance(
        output_file=str(mean),
        nested_source_files=[str(source)],
        original_input_groups=[[str(a)]],
    )
    for path, expected in (
        (maximum, (3, 5)),
        (mean, (3, 5)),
        (source, (1, 1)),
        (difference, (2, -9999)),
        (tmp_path / "diff_wd.asc", (-9999, 99)),
    ):
        _check(path, expected, projected=projected)
        assert path.with_suffix(".prj").exists() == projected
    assert not list(tmp_path.glob(".*.tmp*"))


@pytest.mark.parametrize("projected", [True, False])
def test_unowned_projection_is_never_overwritten(tmp_path: Path, projected: bool) -> None:
    source = tmp_path / "input.asc"
    _grid(source, (3, 5), projected=projected)
    (tmp_path / "result.shp").write_bytes(b"unrelated dataset")
    (tmp_path / "result.prj").write_bytes(b"unrelated projection")
    before = _snapshot(tmp_path)
    with pytest.raises(FileExistsError):
        compute_max([str(source)], str(tmp_path / "result.asc"))
    assert _snapshot(tmp_path) == before


@pytest.mark.parametrize("existing", [True, False])
@pytest.mark.parametrize(
    "blocked",
    ["result_src.asc", "result_src_legend.csv", "result_wd.asc", "result_src.prj", "result_representative.asc"],
)
def test_late_failure_restores_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, blocked: str, existing: bool
) -> None:
    from ryan_library.functions.tuflow import raster_publication as pub

    a, b = tmp_path / "a.asc", tmp_path / "b.asc"
    _grid(a, (3, 5))
    _grid(b, (8, 9))
    result = tmp_path / "result.asc"
    representative = tmp_path / "result_representative.asc"
    if existing:
        _grid(representative, (11, 12))
        if "wd" in blocked:
            compute_diff(str(a), str(b), str(result))
        else:
            compute_stat("max", [str(a)], str(result), write_source=True)
        for suffix in (".msk", ".msk.aux.xml", ".aux.xml", ".ovr"):
            Path(str(result) + suffix).write_bytes(b"old")
        if blocked.endswith(".prj"):
            (tmp_path / blocked).unlink()
    before = _snapshot(tmp_path)
    move = pub.publish_new_path

    def fail(stage: Path, target: Path) -> None:
        if target.name == blocked and stage.suffix != ".old":
            assert result.is_file()
            msg = "locked companion"
            raise OSError(msg)
        move(stage, target)

    monkeypatch.setattr(pub, "publish_new_path", fail)

    def publish() -> None:
        if "wd" in blocked:
            compute_diff(str(b), str(a), str(result))
        else:
            compute_stat(
                "mean",
                [str(a), str(b)],
                str(result),
                write_source=True,
                representative_output_file=str(representative),
                selection=params.Policy(params.STAT.MEAN, params.REP.AT_OR_ABOVE, params.RANK.STATISTIC),
            )

    with pytest.raises(OSError, match="locked companion"):
        publish()
    assert _snapshot(tmp_path) == before


def test_flatten_legend_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from ryan_library.functions.tuflow import raster_publication as pub

    a = tmp_path / "input.asc"
    _grid(a, (3, 5))
    result = tmp_path / "result.asc"
    compute_stat("max", [str(a)], str(result), write_source=True)
    nested = tmp_path / "nested.asc"
    _grid(nested, (2, 1))
    before = _snapshot(tmp_path)
    move = pub.publish_new_path

    def fail(stage: Path, target: Path) -> None:
        if target.suffix == ".csv" and stage.suffix != ".old":
            msg = "locked legend"
            raise OSError(msg)
        move(stage, target)

    monkeypatch.setattr(pub, "publish_new_path", fail)
    with pytest.raises(OSError, match="locked legend"):
        flatten_nested_source_provenance(
            output_file=str(result), nested_source_files=[str(nested)], original_input_groups=[[str(a), str(nested)]]
        )
    assert _snapshot(tmp_path) == before


@pytest.mark.parametrize("restore", [True, False])
def test_recovery_and_cleanup_errors_keep_backups(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore: bool
) -> None:
    from ryan_library.functions.tuflow import raster_publication as pub

    a, b = tmp_path / "a.asc", tmp_path / "b.asc"
    _grid(a, (3, 5))
    _grid(b, (8, 9))
    result = tmp_path / "result.asc"
    compute_stat("max", [str(a)], str(result), write_source=True)
    old = result.read_bytes()
    move = pub.publish_new_path
    unlink = Path.unlink

    def fail(stage: Path, target: Path) -> None:
        if target.name == "result_src.asc" and stage.suffix != ".old":
            msg = "locked companion"
            raise OSError(msg)
        if target == result and stage.suffix == ".old":
            msg = "restore failed"
            raise OSError(msg)
        move(stage, target)

    def locked(path: Path, missing_ok: bool = False) -> None:
        if path.name.startswith(".result.asc.") and path.suffix == ".old":
            msg = "cleanup failed"
            raise OSError(msg)
        unlink(path, missing_ok=missing_ok)

    if restore:
        monkeypatch.setattr(pub, "publish_new_path", fail)
    else:
        monkeypatch.setattr(Path, "unlink", locked)
    with pytest.raises(OSError, match="restore failed" if restore else "cleanup failed"):
        compute_stat("max", [str(a), str(b)], str(result), write_source=True)
    assert [p.read_bytes() for p in tmp_path.glob("*.old")] == [old]
    if not restore:
        _check(result, (8, 9))
        _check(tmp_path / "result_src.asc", (2, 2))
        assert str(b) in (tmp_path / "result_src_legend.csv").read_text(encoding="utf-8")


def test_tiff_preserves_projection_and_rejects_legend_alias(tmp_path: Path) -> None:
    a = tmp_path / "a.tif"
    _grid(a, (3, 5))
    result = tmp_path / "result.tif"
    projection = result.with_suffix(".prj")
    projection.write_bytes(b"separate dataset")
    compute_max([str(a)], str(result))
    assert projection.read_bytes() == b"separate dataset"
    before = _snapshot(tmp_path)
    with pytest.raises(ValueError, match="overlap"):
        compute_stat("max", [str(a)], str(result), write_source=True, source_legend_file=str(result) + ".msk")
    assert _snapshot(tmp_path) == before
