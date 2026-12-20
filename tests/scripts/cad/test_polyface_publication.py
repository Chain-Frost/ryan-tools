"""Disposable publication checks for the repository-only polyface converter."""

import importlib.util
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from types import ModuleType

import pyarrow as pa
import pyarrow.parquet as pq
import pytest


@pytest.fixture
def converter() -> ModuleType:
    path = Path(__file__).absolute().parents[3] / "ryan-scripts/cad-python/polyface_parquet_to_gpkg.py"
    spec = importlib.util.spec_from_file_location("polyface_publication", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def inputs(tmp_path: Path) -> tuple[Path, Path]:
    vertices = tmp_path / "vertices.parquet"
    faces = tmp_path / "faces.parquet"
    pq.write_table(  # pyright: ignore[reportUnknownMemberType] - upstream Parquet signature has untyped optional arguments.
        pa.table(
            {
                "mesh_id": [1, 1, 1],
                "mesh_handle": ["A"] * 3,
                "layer": ["TIN"] * 3,
                "vertex_index": [1, 2, 3],
                "x": [0.0, 1.0, 0.0],
                "y": [0.0, 0.0, 1.0],
                "z": [1.0, 2.0, 3.0],
            }
        ),
        vertices,
    )
    pq.write_table(  # pyright: ignore[reportUnknownMemberType] - upstream Parquet signature has untyped optional arguments.
        pa.table(
            {
                "mesh_id": [1],
                "mesh_handle": ["A"],
                "layer": ["TIN"],
                "face_index": [1],
                "v1": [1],
                "v2": [2],
                "v3": [3],
                "v4": [0],
            }
        ),
        faces,
    )
    return vertices, faces


def test_success_and_collision(converter: ModuleType, inputs: tuple[Path, Path], tmp_path: Path) -> None:
    output = tmp_path / "mesh.gpkg"
    originals = [path.read_bytes() for path in inputs]
    summary = converter.convert(*inputs, output)
    assert summary["vertices_written"] == 3
    assert summary["faces_written"] == 1
    with closing(sqlite3.connect(output)) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert conn.execute("SELECT count(*) FROM faces_z_gt_0").fetchone() == (1,)
    previous = output.read_bytes()
    with pytest.raises(FileExistsError):
        converter.convert(*inputs, output)
    assert output.read_bytes() == previous
    assert [path.read_bytes() for path in inputs] == originals
    assert not list(tmp_path.glob(".polyface-*"))


@pytest.mark.parametrize("suffix", ["-journal", "-wal", "-shm"])
def test_sidecars_are_preserved(converter: ModuleType, inputs: tuple[Path, Path], tmp_path: Path, suffix: str) -> None:
    output = tmp_path / "mesh.gpkg"
    sidecar = output.with_name(output.name + suffix)
    sidecar.write_bytes(b"foreign SQLite sidecar")
    with pytest.raises(FileExistsError):
        converter.convert(*inputs, output)
    assert not output.exists()
    assert sidecar.read_bytes() == b"foreign SQLite sidecar"


def test_input_alias(converter: ModuleType, inputs: tuple[Path, Path]) -> None:
    original = inputs[0].read_bytes()
    with pytest.raises(ValueError, match="aliases an input"):
        converter.convert(*inputs, inputs[0])
    assert inputs[0].read_bytes() == original


def test_linked_destination(converter: ModuleType, inputs: tuple[Path, Path], tmp_path: Path) -> None:
    target = tmp_path / "foreign.gpkg"
    target.write_bytes(b"foreign")
    output = tmp_path / "alias.gpkg"
    try:
        output.symlink_to(target)
    except OSError as exc:
        pytest.skip(f"Symlinks unavailable: {exc}")
    with pytest.raises(ValueError, match="Linked"):
        converter.convert(*inputs, output)
    assert output.is_symlink()
    assert target.read_bytes() == b"foreign"


def test_failed_conversion_cleans_owned_workspace(
    converter: ModuleType, inputs: tuple[Path, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path / "mesh.gpkg"
    foreign = tmp_path / ".polyface-foreign"
    foreign.mkdir()
    sentinel = foreign / "sentinel"
    sentinel.write_bytes(b"keep")

    def fail(*_args: object, **_kwargs: object) -> None:
        message = "injected write failure"
        raise OSError(message)

    monkeypatch.setattr(converter, "write_faces", fail)
    with pytest.raises(OSError, match="injected"):
        converter.convert(*inputs, output)
    assert not output.exists()
    assert sentinel.read_bytes() == b"keep"
    assert list(tmp_path.glob(".polyface-*")) == [foreign]


def test_concurrent_output_is_not_replaced(
    converter: ModuleType, inputs: tuple[Path, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path / "mesh.gpkg"
    validate = converter._validate_staged

    def validate_and_create(path: Path, vertices: int, faces: int) -> None:
        validate(path, vertices, faces)
        output.write_bytes(b"concurrent creator")

    monkeypatch.setattr(converter, "_validate_staged", validate_and_create)
    with pytest.raises(FileExistsError):
        converter.convert(*inputs, output)
    assert output.read_bytes() == b"concurrent creator"
    assert not list(tmp_path.glob(".polyface-*"))


def test_hardlink_alias_is_preserved(converter: ModuleType, inputs: tuple[Path, Path], tmp_path: Path) -> None:
    output = tmp_path / "alias.gpkg"
    try:
        os.link(inputs[0], output)
    except OSError as exc:
        pytest.skip(f"Hard links unavailable: {exc}")
    original = inputs[0].read_bytes()
    with pytest.raises(ValueError, match="aliases an input"):
        converter.convert(*inputs, output)
    assert output.read_bytes() == original
