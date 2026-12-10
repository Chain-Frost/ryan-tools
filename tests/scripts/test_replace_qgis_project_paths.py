"""Whole-project replacement preserves archive members and refuses overwrites."""

import runpy
from collections.abc import Callable
from pathlib import Path
from typing import cast
from zipfile import ZipFile

import pytest

SCRIPT = Path(__file__).absolute().parents[2] / "ryan-scripts/other/replace_qgis_project_paths.py"
XML = b"<qgis><datasource>Q:/data/file.tif</datasource><label>file:///q%3a%2Fdata</label><other>OTHERQ:/keep</other><relative>../keep.tif</relative></qgis>"


def _main(*arguments: str) -> int:
    namespace = runpy.run_path(str(SCRIPT))
    main = cast(Callable[[list[str]], int], namespace["main"])
    return main([*arguments, "--no-pause"])


@pytest.mark.parametrize("suffix", [".qgs", ".qgz"])
def test_preview_and_write_preserve_sources_and_auxiliary(tmp_path: Path, suffix: str) -> None:
    project = tmp_path / f"model{suffix}"
    if suffix == ".qgz":
        with ZipFile(project, "w") as archive:
            archive.comment = b"keep comment"
            archive.writestr("model.qgs", XML)
            archive.writestr("model.qgd", b"binary archive auxiliary Q:/unchanged")
            archive.writestr("extra/member", b"keep")
    else:
        project.write_bytes(XML)
    auxiliary = project.with_suffix(".qgd")
    auxiliary.write_bytes(b"external auxiliary Q:/unchanged")
    original = project.read_bytes()
    args = ("--working-directory", str(tmp_path), "--project", project.name)
    output = project.with_stem("model_repathed")
    assert _main(*args) == 0
    assert not output.exists()
    assert _main(*args, "--write") == 0
    if suffix == ".qgz":
        with ZipFile(output) as archive:
            edited = archive.read("model.qgs")
            assert archive.comment == b"keep comment"
            assert archive.read("model.qgd") == b"binary archive auxiliary Q:/unchanged"
            assert archive.read("extra/member") == b"keep"
    else:
        edited = output.read_bytes()
    assert b"W:/data" in edited
    assert b"file:///W%3a%2Fdata" in edited
    assert b"OTHERQ:/keep" in edited
    assert b"../keep.tif" in edited
    assert project.read_bytes() == original
    assert output.with_suffix(".qgd").read_bytes() == auxiliary.read_bytes()
    saved = output.read_bytes()
    assert _main(*args, "--write") == 1
    assert output.read_bytes() == saved


def test_no_match_and_explicit_false_create_no_outputs(tmp_path: Path) -> None:
    project = tmp_path / "model.qgs"
    project.write_bytes(XML.replace(b"Q:", b"R:").replace(b"q%3a", b"r%3a"))
    assert _main("--working-directory", str(tmp_path), "--write") == 0
    assert list(tmp_path.iterdir()) == [project]
    project.write_bytes(XML)
    assert _main("--working-directory", str(tmp_path), "--write", "--no-write") == 0
    assert list(tmp_path.iterdir()) == [project]


def test_active_auxiliary_journal_is_refused(tmp_path: Path) -> None:
    project = tmp_path / "model.qgs"
    project.write_bytes(XML)
    project.with_suffix(".qgd-wal").touch()
    assert _main("--working-directory", str(tmp_path), "--write") == 1
    assert not project.with_stem("model_repathed").exists()


def test_bom_and_empty_suffix_refusal(tmp_path: Path) -> None:
    project = tmp_path / "model.qgs"
    project.write_bytes(b"\xef\xbb\xbf" + XML)
    assert _main("--working-directory", str(tmp_path), "--output-suffix", "", "--write") == 1
    assert _main("--working-directory", str(tmp_path), "--write") == 0
    assert project.with_stem("model_repathed").read_bytes().startswith(b"\xef\xbb\xbf")
