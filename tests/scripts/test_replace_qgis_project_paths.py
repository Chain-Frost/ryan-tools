"""Batch QGIS repather integration with the installed Spatial repair API."""

from __future__ import annotations

import os
import runpy
from collections.abc import Callable
from pathlib import Path
from types import FunctionType
from typing import cast
from xml.etree import ElementTree as ET
from zipfile import ZipFile

import pytest
from ryan_spatial.functions.qgis_project import project_layer_sources, read_project_xml

SCRIPT = Path(__file__).absolute().parents[2] / "ryan-scripts" / "other" / "replace_qgis_project_paths.py"


def _main() -> FunctionType:
    return cast(FunctionType, runpy.run_path(str(SCRIPT))["main"])


def _write_project(path: Path, source: Path) -> None:
    root = ET.Element("qgis")
    ET.SubElement(root, "title").text = source.as_posix()
    layers = ET.SubElement(root, "projectlayers")
    for provider, uri in [
        ("ogr", f"{source.as_posix()}|layername=roads"),
        ("ogr", "./keep.gpkg"),
        ("postgres", source.as_posix()),
        ("ogr", f"{source.as_uri()}?delimiter=%2C"),
    ]:
        layer = ET.SubElement(layers, "maplayer")
        ET.SubElement(layer, "provider").text = provider
        ET.SubElement(layer, "datasource").text = uri
    xml = ET.tostring(root, encoding="utf-8")
    if path.suffix.lower() == ".qgz":
        with ZipFile(path, "w") as archive:
            archive.writestr("main.qgs", xml)
            archive.writestr("main.qgd", b"opaque embedded QGD")
            archive.writestr("custom/keep.txt", b"attachment")
    else:
        path.write_bytes(xml)


def _synthetic_main(
    monkeypatch: pytest.MonkeyPatch, old: Path, new: Path, *, default_write: bool = False
) -> Callable[[list[str]], int]:
    main = _main()

    def test_roots(old_drive: str, new_drive: str) -> tuple[Path, Path]:
        assert (old_drive, new_drive) == ("Q:", "W:")
        return old, new

    monkeypatch.setitem(main.__globals__, "_drive_roots", test_roots)
    monkeypatch.setitem(main.__globals__, "WRITE", default_write)
    return cast(Callable[[list[str]], int], main)


def test_batch_preview_and_write_preserve_sources_and_companions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    parent = tmp_path / "old"
    parent.mkdir()
    nested = parent / "nested"
    nested.mkdir()
    qgs = parent / "west.qgs"
    qgz = nested / "east.qgz"
    source = parent / "roads.gpkg"
    _write_project(qgs, source)
    _write_project(qgz, source)
    # Automatic discovery ignores generated copies, including case variants.
    ignored = parent / "another_REPATHED.qgs"
    ignored.write_bytes(b"intentionally invalid XML")
    qgs.with_suffix(".qgd").write_bytes(b"opaque external QGD")
    qgs.with_name("west_attachments.zip").write_bytes(b"opaque attachments")
    original_bytes = (qgs.read_bytes(), qgz.read_bytes())
    initial_directory = Path.cwd()
    target = tmp_path / "new"
    main = _synthetic_main(monkeypatch, parent, target)
    options = ["--working-directory", str(parent), "--recursive", "--no-pause"]

    assert main(options) == 0
    assert "Checked 2 projects; 2 with source replacements; 0 failures." in capsys.readouterr().out
    qgs_copy = parent / "west_repathed.qgs"
    qgz_copy = nested / "east_repathed.qgz"
    assert not qgs_copy.exists()
    assert not qgz_copy.exists()
    assert main([*options, "--write"]) == 0

    expected = target / "roads.gpkg"
    for copy in (qgs_copy, qgz_copy):
        assert [layer.uri for layer in project_layer_sources(copy)] == [
            f"{expected.as_posix()}|layername=roads",
            "./keep.gpkg",
            source.as_posix(),
            f"{expected.as_uri()}?delimiter=%2C",
        ]
        xml = ET.fromstring(read_project_xml(copy))  # noqa: S314 -- disposable local fixture
        assert xml.findtext("title") == source.as_posix()
    assert qgs_copy.with_suffix(".qgd").read_bytes() == b"opaque external QGD"
    assert qgs_copy.with_name("west_repathed_attachments.zip").read_bytes() == b"opaque attachments"
    with ZipFile(qgz_copy) as archive:
        assert archive.read("main.qgd") == b"opaque embedded QGD"
        assert archive.read("custom/keep.txt") == b"attachment"
    assert (qgs.read_bytes(), qgz.read_bytes()) == original_bytes
    assert ignored.read_bytes() == b"intentionally invalid XML"
    assert Path.cwd() == initial_directory
    assert not target.exists()


def test_batch_refuses_existing_output_and_continues_other_projects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    first, second = tmp_path / "first.qgs", tmp_path / "second.qgs"
    for project in (first, second):
        _write_project(project, tmp_path / "old" / "roads.gpkg")
    occupied = tmp_path / "first_repathed.qgs"
    occupied.write_bytes(b"pre-existing output")
    main = _synthetic_main(monkeypatch, tmp_path / "old", tmp_path / "new", default_write=True)
    options = [
        "--working-directory",
        str(tmp_path),
        "--project",
        first.name,
        "--project",
        str(second),
        "--no-pause",
    ]
    assert main([*options, "--no-write"]) == 1
    assert not (tmp_path / "second_repathed.qgs").exists()
    assert main(options) == 1
    assert "already exists" in capsys.readouterr().err
    assert occupied.read_bytes() == b"pre-existing output"
    assert (tmp_path / "second_repathed.qgs").is_file()


@pytest.mark.skipif(os.name != "nt", reason="Windows drive paths are parsed by Windows Python")
def test_windows_drive_flags_route_explicit_sources(tmp_path: Path) -> None:
    project = tmp_path / "model.qgs"
    _write_project(project, Path("Q:/Unopened files/roads.gpkg"))
    main = cast(Callable[[list[str]], int], _main())
    assert main(["--project", str(project), "--old-drive", "q:", "--new-drive", "w:", "--write", "--no-pause"]) == 0
    sources = project_layer_sources(project.with_name("model_repathed.qgs"))
    assert sources[0].uri == "W:/Unopened files/roads.gpkg|layername=roads"
    assert sources[1].uri == "./keep.gpkg"
    assert sources[2].uri == "Q:/Unopened files/roads.gpkg"
    assert sources[3].uri == "file:///W:/Unopened%20files/roads.gpkg?delimiter=%2C"
