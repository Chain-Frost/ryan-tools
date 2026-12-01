"""Synthetic coverage for the standalone, non-in-place DXF TIN repair."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path
from types import ModuleType
from typing import cast

import pytest
from ezdxf.entities.line import Line
from ezdxf.entities.polyline import Polyface
from ezdxf.filemanagement import new, readfile  # pyright: ignore[reportUnknownVariableType]

SCRIPT = Path(__file__).absolute().parents[3] / "ryan-scripts" / "cad-python" / "clean_dxf_overlapping_tin.py"

# Opposite winding and different diagonals across a common footprint.
UPPER = [
    [(0, 0, 10), (2, 0, 12), (2, 2, 12)],
    [(0, 0, 10), (2, 2, 12), (0, 2, 10)],
]
LOWER = [
    [(0, 0, 5), (0, 2, 5), (2, 0, 7)],
    [(0, 2, 5), (2, 2, 7), (2, 0, 7)],
]


@pytest.fixture(scope="module")
def cleaner() -> ModuleType:
    spec = importlib.util.spec_from_file_location("clean_dxf_overlapping_tin_for_tests", SCRIPT)
    if spec is None or spec.loader is None:
        pytest.fail(f"Cannot load {SCRIPT}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def drawing(tmp_path: Path) -> tuple[Path, str, str]:
    source = tmp_path / "terrain with spaces.dxf"
    document = new()
    model = document.modelspace()
    mesh = model.add_polyface(dxfattribs={"layer": "terrain"})  # pyright: ignore[reportUnknownMemberType]
    mesh.append_faces(UPPER + LOWER)  # pyright: ignore[reportUnknownMemberType]
    # Test preservation of a deliberately hidden edge on a retained face.
    _, faces = mesh.indexed_faces()
    record = next(faces).face_record
    record.dxf.vtx0 = -abs(record.dxf.vtx0)
    unchanged = model.add_polyface(dxfattribs={"layer": "other"})  # pyright: ignore[reportUnknownMemberType]
    unchanged.append_faces(UPPER)  # pyright: ignore[reportUnknownMemberType]
    model.add_line((0, 0, 0), (2, 2, 3))  # pyright: ignore[reportUnknownMemberType]
    block = document.blocks.new("unrelated")  # pyright: ignore[reportUnknownMemberType]
    block.add_polyface().append_faces(UPPER + LOWER)  # pyright: ignore[reportUnknownMemberType]
    document.saveas(source)  # pyright: ignore[reportUnknownMemberType]
    return source, str(mesh.dxf.handle), str(unchanged.dxf.handle)


def run_cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args, "--no-pause"], capture_output=True, text=True, check=False
    )


@pytest.mark.parametrize("newline", [b"\n", b"\r\n"])
def test_preview_and_rewrite_preserve_original_and_unrelated_geometry(
    cleaner: ModuleType, drawing: tuple[Path, str, str], tmp_path: Path, newline: bytes
) -> None:
    source, target, unchanged = drawing
    raw = source.read_bytes().replace(b"\r\n", b"\n").replace(b"\n", newline)
    source.write_bytes(raw)
    preview = run_cli("--input", str(source))
    assert preview.returncode == 0
    assert "2 faces selected for removal" in preview.stderr
    assert not source.with_name(f"{source.stem}_cleaned").exists()
    assert source.read_bytes() == raw

    original = cleaner.read_snapshot(raw)
    meshes = cleaner.read_meshes(original)
    assert len(meshes) == 2
    mesh = next(m for m in meshes if m.handle == target)
    edit, reason = cleaner.analyse_mesh(mesh, 1e-6, 1e-7, 100)
    assert edit is not None, reason
    assert edit.maximum_gap == pytest.approx(5.0)
    assert edit.footprint_difference == pytest.approx(0.0)
    assert len(edit.removed) == 2

    output = tmp_path / "checked.dxf"
    rewritten = cleaner.rewrite(raw, [edit])
    output.write_bytes(rewritten)
    audit = original.audit()
    cleaner.validate_copy(output, meshes, [edit], [(int(f.code), f.message) for f in audit.fixes])

    after = readfile(output)
    remaining = after.entitydb[target]
    assert isinstance(remaining, Polyface)
    vertices, faces = remaining.indexed_faces()
    assert len(vertices) == 4
    retained = list(faces)
    assert len(retained) == 2
    assert retained[0].face_record.dxf.vtx0 < 0
    assert after.entitydb[unchanged].dxf.layer == "other"
    assert len(after.modelspace().query("LINE")) == 1
    assert len(after.blocks["unrelated"].query("POLYLINE")) == 1
    # Every record that survives without an intentional index/count edit is byte-identical.
    modified = {target, *(face.handle for face in edit.kept)}
    deleted = {face.handle for face in edit.removed}
    used = {abs(i) for face in edit.kept for i in face.indices if i}
    deleted.update(handle for index, handle in enumerate(mesh.vertices, 1) if index not in used)

    def untouched(data: bytes) -> list[bytes]:
        result: list[bytes] = []
        for record in cleaner.records(data):
            handle = next((v.strip().decode("ascii") for c, v in record if int(c.strip()) == 5), "")
            if handle not in modified | deleted:
                result.append(b"".join(c + v for c, v in record))
        return result

    assert untouched(raw) == untouched(rewritten)
    assert source.read_bytes() == raw


@pytest.mark.parametrize(
    ("faces", "reason"),
    [
        (UPPER, "No complete opposite-winding skins"),
        (UPPER + LOWER[:1], "Skin footprints differ"),
        (UPPER + UPPER + LOWER, "A skin overlaps itself"),
        (UPPER + [list(reversed(face)) for face in UPPER], "No distinct upper/lower surface"),
        ([*UPPER, [(0, 0, 5), (0, 2, 5), (2, 0, 20)], LOWER[1]], "Surfaces cross"),
        (UPPER + LOWER + [[(0, 0, 0), (0, 0, 1), (1, 0, 1)]], "Non-triangular, vertical"),
        (UPPER + LOWER + [[(0, 0, 0), (2, 0, 0), (2, 2, 0), (0, 2, 0)]], "Non-triangular, vertical"),
    ],
)
def test_refuse_unsafe_meshes(cleaner: ModuleType, faces: list[list[tuple[int, int, int]]], reason: str) -> None:
    doc = new()
    doc.modelspace().add_polyface().append_faces(faces)  # pyright: ignore[reportUnknownMemberType]
    mesh = cleaner.read_meshes(doc)[0]
    edit, description = cleaner.analyse_mesh(mesh, 1e-6, 1e-7, 100)
    assert edit is None
    assert reason in description


def test_pair_bound_and_handle_selection(cleaner: ModuleType, drawing: tuple[Path, str, str]) -> None:
    source, target, unchanged = drawing
    mesh = cleaner.read_meshes(cleaner.read_snapshot(source.read_bytes()))[0]
    edit, reason = cleaner.analyse_mesh(mesh, 1e-6, 1e-7, 1)
    assert edit is None
    assert "Overlap-pair limit exceeded" in reason
    preview = run_cli("--input", str(source), "--mesh-handle", unchanged.lower())
    assert preview.returncode == 0
    assert "0 faces selected for removal" in preview.stderr
    assert f"Mesh {target} (" not in preview.stderr
    unknown = run_cli("--input", str(source), "--mesh-handle", "FFFF")
    assert unknown.returncode == 1
    assert "Unknown model-space polyface handles" in unknown.stderr


def test_cli_invalid_arguments_and_binary_input(tmp_path: Path) -> None:
    assert run_cli().returncode == 2
    assert run_cli("--input", "missing.dxf", "--z-tolerance", "nan").returncode == 2
    assert run_cli("--input", "missing.dxf", "--max-overlap-pairs", "0").returncode == 2
    assert run_cli("--input", str(tmp_path / "missing.dxf")).returncode == 1
    binary = tmp_path / "binary.dxf"
    binary.write_bytes(b"AutoCAD Binary DXF\r\n")
    result = run_cli("--input", str(binary))
    assert result.returncode == 1
    assert "Binary DXF is unsupported" in result.stderr


def test_explicit_dry_run_overrides_editable_write(
    cleaner: ModuleType, drawing: tuple[Path, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    source, _, unchanged = drawing
    monkeypatch.setattr(cleaner, "WRITE", True)
    monkeypatch.setattr(cleaner, "INPUT_DXF", source)
    monkeypatch.setattr(cleaner, "MESH_HANDLES", [unchanged])
    assert cleaner.parser().parse_args(["--all-meshes"]).mesh_handle == []
    assert cleaner.main(["--dry-run", "--all-meshes", "--no-pause"]) == 0
    assert not source.with_name(f"{source.stem}_cleaned").exists()


@pytest.mark.skipif(os.name != "nt", reason="Atomic no-clobber directory rename is Windows-only")
def test_windows_write_bundle_and_no_overwrite(drawing: tuple[Path, str, str], tmp_path: Path) -> None:
    source, _, _ = drawing
    destination = tmp_path / "new output"
    before = source.read_bytes()
    result = run_cli("--input", str(source), "--output-directory", str(destination), "--write")
    assert result.returncode == 0, result.stderr
    assert {p.name for p in destination.iterdir()} == {f"{source.stem}_cleaned.dxf", "removed_faces.csv", "report.json"}
    report = json.loads((destination / "report.json").read_text(encoding="utf-8"))
    assert report["removed_faces"] == 2
    assert (destination / "removed_faces.csv").read_text(encoding="utf-8").count("\n") == 3
    outputs = {p.name: p.read_bytes() for p in destination.iterdir()}
    repeated = run_cli("--input", str(source), "--output-directory", str(destination), "--write")
    assert repeated.returncode == 1
    assert "already exists" in repeated.stderr
    assert {p.name: p.read_bytes() for p in destination.iterdir()} == outputs
    assert source.read_bytes() == before


@pytest.mark.skipif(os.name == "nt", reason="POSIX write restriction does not apply on Windows")
def test_posix_write_refuses_without_output(drawing: tuple[Path, str, str]) -> None:
    source, _, _ = drawing
    before = source.read_bytes()
    result = run_cli("--input", str(source), "--write")
    assert result.returncode == 1
    assert "Windows only" in result.stderr
    assert not source.with_name(f"{source.stem}_cleaned").exists()
    assert source.read_bytes() == before


def test_rewrite_refuses_retained_reference_to_removed_face(
    cleaner: ModuleType, drawing: tuple[Path, str, str]
) -> None:
    source, target, _ = drawing
    doc = readfile(source)
    mesh = next(m for m in cleaner.read_meshes(doc) if m.handle == target)
    edit, reason = cleaner.analyse_mesh(mesh, 1e-6, 1e-7, 100)
    assert edit is not None, reason
    # Include a legitimate external DXF handle reference to a lower face.
    doc.appids.new("TEST_REF")  # pyright: ignore[reportUnknownMemberType]
    line = cast(Line, doc.modelspace().query("LINE")[0])
    line.set_xdata("TEST_REF", [(1005, edit.removed[0].handle)])  # pyright: ignore[reportUnknownMemberType]
    doc.saveas(source)  # pyright: ignore[reportUnknownMemberType]
    before = source.read_bytes()
    with pytest.raises(ValueError, match="references a removed face or vertex"):
        cleaner.rewrite(before, [edit])
    assert source.read_bytes() == before


def test_no_overlap_counterpart_refuses_deletion_even_with_area_tolerance(cleaner: ModuleType) -> None:
    doc = new()
    disjoint_lower = [(3, 3, 5), (3, 3.1, 5), (3.1, 3, 5)]
    doc.modelspace().add_polyface().append_faces([*UPPER, *LOWER, disjoint_lower])  # pyright: ignore[reportUnknownMemberType]
    mesh = cleaner.read_meshes(doc)[0]
    edit, reason = cleaner.analyse_mesh(mesh, 1e-6, 0.1, 100)
    assert edit is None
    assert "no positive-area counterpart" in reason


def test_upper_negative_winding_is_preserved(cleaner: ModuleType) -> None:
    doc = new()
    doc.modelspace().add_polyface().append_faces(  # pyright: ignore[reportUnknownMemberType]
        [list(reversed(face)) for face in UPPER + LOWER]
    )
    mesh = cleaner.read_meshes(doc)[0]
    edit, reason = cleaner.analyse_mesh(mesh, 1e-6, 1e-7, 100)
    assert edit is not None, reason
    assert all(face.determinant < 0 for face in edit.kept)
    assert all(face.determinant > 0 for face in edit.removed)
    assert edit.maximum_gap == pytest.approx(5.0)
