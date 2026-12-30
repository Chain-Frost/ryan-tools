"""Publication regressions for repository-only OCG cleaners using unprotected PDFs."""

from __future__ import annotations

import importlib
import os
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import BinaryIO

import pytest
from pypdf import PdfReader, PdfWriter
from pypdf.generic import (
    ArrayObject,
    ContentStream,
    DecodedStreamObject,
    DictionaryObject,
    NameObject,
    TextStringObject,
)

SCRIPT_DIR = Path(__file__).absolute().parents[2] / "ryan-scripts/pdf-python"


@pytest.fixture
def alternative(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.setattr(sys, "path", [str(SCRIPT_DIR), *sys.path])
    return importlib.import_module("ocg_clean_file_alternative")


@pytest.fixture
def cleaner(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.setattr(sys, "path", [str(SCRIPT_DIR), *sys.path])
    return importlib.import_module("ocg_clean_file")


def _pdf(path: Path) -> bytes:
    path.parent.mkdir(parents=True, exist_ok=True)
    writer = PdfWriter()
    writer.add_blank_page(width=75, height=100)
    page = writer.add_blank_page(width=200, height=250)
    contents = DecodedStreamObject()
    contents.set_data(b"/OC /Layer1 BDC 1 1 m EMC /OC /Layer2 BDC 2 2 m EMC")
    page.replace_contents(ContentStream(contents, None))
    writer.add_annotation(1, {"/Subtype": NameObject("/Widget"), "/T": TextStringObject("ordinary field")})
    writer.write(path)
    return path.read_bytes()


def test_primary_skips_malformed_optional_resources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cleaner: ModuleType
) -> None:
    source, destination = tmp_path / "source.pdf", tmp_path / "out.pdf"
    _pdf(source)
    writer = PdfWriter(clone_from=source)
    writer.pages[1][NameObject("/Resources")] = DictionaryObject(
        {NameObject("/XObject"): ArrayObject([NameObject("/Malformed")])}
    )
    writer.write(source)
    original = source.read_bytes()
    monkeypatch.setattr(sys, "argv", ["ocg_clean_file.py", str(source), str(destination)])

    assert cleaner.main() == 0
    assert source.read_bytes() == original
    contents = PdfReader(destination).pages[1].get_contents()
    assert contents is not None
    assert b"/Layer1" not in contents.get_data()
    assert b"/Layer2" in contents.get_data()


def test_primary_refuses_publication_after_annotation_cleanup_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], cleaner: ModuleType
) -> None:
    source, destination = tmp_path / "source.pdf", tmp_path / "out.pdf"
    _pdf(source)
    writer = PdfWriter(clone_from=source)
    writer.add_annotation(
        1, {"/Subtype": NameObject("/Link"), "/A": DictionaryObject({NameObject("/S"): NameObject("/JavaScript")})}
    )
    writer.write(source)
    original = source.read_bytes()
    monkeypatch.setattr(sys, "argv", ["ocg_clean_file.py", str(source), str(destination)])

    def fail_remove_action(dictionary: DictionaryObject, key: str) -> None:
        if key == "/A":
            msg = "synthetic action removal failure"
            raise RuntimeError(msg)
        dictionary.pop(key)

    monkeypatch.setattr(DictionaryObject, "__delitem__", fail_remove_action)

    assert cleaner.main() == 1
    output = capsys.readouterr()
    assert "Page 2 [js_annots]: RuntimeError: synthetic action removal failure" in output.err
    assert "Wrote" not in output.out
    assert source.read_bytes() == original
    assert not destination.exists()
    assert list(tmp_path.glob(".ocg-*")) == []


@pytest.mark.parametrize("names", [("same.pdf", "same.pdf"), ("STORM.pdf", "storm.pdf")])
def test_batch_refuses_flattened_collisions(alternative: ModuleType, tmp_path: Path, names: tuple[str, str]) -> None:
    sources = [tmp_path / str(index) / name for index, name in enumerate(names)]
    originals = [_pdf(source) for source in sources]
    output_dir = tmp_path / "output"
    with pytest.raises(ValueError, match="Duplicate output destination"):
        alternative.clean_pdfs(sources, output_dir=output_dir)
    assert not output_dir.exists()
    assert [source.read_bytes() for source in sources] == originals


def test_batch_refuses_destination_aliasing_another_input(alternative: ModuleType, tmp_path: Path) -> None:
    first, second = tmp_path / "one.pdf", tmp_path / "one_cleaned.pdf"
    originals = [_pdf(first), _pdf(second)]
    with pytest.raises(ValueError, match="aliases an input PDF"):
        alternative.clean_pdfs([first, second])
    assert [first.read_bytes(), second.read_bytes()] == originals
    assert not (tmp_path / "one_cleaned_cleaned.pdf").exists()


def test_late_existing_destination_blocks_entire_batch(alternative: ModuleType, tmp_path: Path) -> None:
    first, second = tmp_path / "first.pdf", tmp_path / "second.pdf"
    originals = [_pdf(first), _pdf(second)]
    occupied = tmp_path / "second_cleaned.pdf"
    occupied.write_bytes(b"do not replace")
    with pytest.raises(FileExistsError, match=r"second_cleaned\.pdf"):
        alternative.clean_pdfs([first, second])
    assert [first.read_bytes(), second.read_bytes()] == originals
    assert occupied.read_bytes() == b"do not replace"
    assert not (tmp_path / "first_cleaned.pdf").exists()


@pytest.mark.parametrize("linked_parent", [False, True])
def test_refuses_linked_destination(alternative: ModuleType, tmp_path: Path, linked_parent: bool) -> None:
    source = tmp_path / "source.pdf"
    original = _pdf(source)
    real_dir = tmp_path / "real"
    real_dir.mkdir()
    link = tmp_path / "link"
    try:
        if linked_parent:
            link.symlink_to(real_dir, target_is_directory=True)
        else:
            link.symlink_to(real_dir / "absent.pdf")
    except OSError as exc:
        pytest.skip(f"Creating symlinks is unavailable: {exc}")
    destination = link / "absent.pdf" if linked_parent else link
    with pytest.raises(ValueError, match="linked output path"):
        alternative.clean_pdf_file(source, destination)
    assert source.read_bytes() == original
    assert link.is_symlink()
    assert list(real_dir.iterdir()) == []


@pytest.mark.skipif(os.name != "nt", reason="Windows directory junctions")
def test_refuses_junction_parent(alternative: ModuleType, tmp_path: Path) -> None:
    source = tmp_path / "source.pdf"
    original = _pdf(source)
    real_dir = tmp_path / "real"
    real_dir.mkdir()
    junction = tmp_path / "junction"
    command = Path(os.environ["SystemRoot"]) / "System32" / "cmd.exe"
    result = subprocess.run(
        [str(command), "/d", "/c", "mklink", "/j", str(junction), str(real_dir)],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    if result.returncode:
        pytest.skip(f"Creating junctions is unavailable: {result.stderr.strip()}")
    with pytest.raises(ValueError, match="linked output path"):
        alternative.clean_pdf_file(source, junction / "out.pdf")
    assert source.read_bytes() == original
    assert list(real_dir.iterdir()) == []


def test_refuses_existing_hard_link(alternative: ModuleType, tmp_path: Path) -> None:
    source = tmp_path / "source.pdf"
    original = _pdf(source)
    destination = tmp_path / "target.pdf"
    os.link(source, destination)
    with pytest.raises(FileExistsError, match=r"target\.pdf"):
        alternative.clean_pdf_file(source, destination)
    assert source.read_bytes() == destination.read_bytes() == original


def test_batch_write_failure_keeps_first_pdf_and_cleans_staging(
    alternative: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first, second = tmp_path / "first.pdf", tmp_path / "second.pdf"
    originals = [_pdf(first), _pdf(second)]
    output = tmp_path / "output"
    write = PdfWriter.write
    completed: list[bytes] = []

    def fail_second(self: PdfWriter, stream: BinaryIO) -> object:
        if completed:
            completed.append((output / "first_cleaned.pdf").read_bytes())
            stream.write(b"incomplete PDF")
            msg = "synthetic writer failure"
            raise OSError(msg)
        result = write(self, stream)
        # The staged stream is write-only. Preserve its bytes before publication using a separate reader.
        stream.flush()
        completed.append(Path(stream.name).read_bytes())
        return result

    monkeypatch.setattr(PdfWriter, "write", fail_second)
    with pytest.raises(OSError, match="synthetic writer failure"):
        alternative.clean_pdfs([first, second], output_dir=output, show_progress=False)
    assert [first.read_bytes(), second.read_bytes()] == originals
    assert completed[0] == completed[1] == (output / "first_cleaned.pdf").read_bytes()
    assert not PdfReader(output / "first_cleaned.pdf").is_encrypted
    assert [path.name for path in output.iterdir()] == ["first_cleaned.pdf"]


def test_raced_in_file_is_not_replaced(
    alternative: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, destination = tmp_path / "source.pdf", tmp_path / "out.pdf"
    original = _pdf(source)

    def race(publish: Callable[[], object]) -> object:
        destination.write_bytes(b"another writer won")
        return publish()

    if os.name == "nt":
        rename = Path.rename

        def race_rename(staged: Path, target: Path) -> object:
            return race(lambda: rename(staged, target))

        monkeypatch.setattr(Path, "rename", race_rename)
    else:
        link = os.link

        def race_link(staged: Path, target: Path) -> object:
            return race(lambda: link(staged, target))

        monkeypatch.setattr(os, "link", race_link)
    with pytest.raises(FileExistsError):
        alternative.clean_pdf_file(source, destination, show_progress=False)
    assert source.read_bytes() == original
    assert destination.read_bytes() == b"another writer won"
    assert list(tmp_path.glob(".ocg-*")) == []


@pytest.mark.parametrize("script", ["ocg_clean_file", "ocg_clean_file_alternative"])
def test_cli_publishes_complete_pdf_with_distinct_widget_policy(tmp_path: Path, script: str) -> None:
    source, destination = tmp_path / "source.pdf", tmp_path / "out.pdf"
    original = _pdf(source)
    args = [sys.executable, str(SCRIPT_DIR / f"{script}.py"), str(source)]
    if script.endswith("_alternative"):
        args.extend(["--quiet", "--output"])
    args.append(str(destination))

    completed = subprocess.run(args, cwd=tmp_path, capture_output=True, text=True, check=False, timeout=30)
    assert completed.returncode == 0, completed.stderr
    output = destination.read_bytes()
    assert source.read_bytes() == original
    pages = PdfReader(destination).pages
    assert [float(page.mediabox.width) for page in pages] == [75, 200]
    is_alternative = script.endswith("_alternative")
    assert bool(pages[1].get("/Annots")) == is_alternative
    contents = pages[1].get_contents()
    assert contents is not None
    assert (b"/Layer1" in contents.get_data()) == is_alternative
    assert b"/Layer2" in contents.get_data()

    refused = subprocess.run(args, cwd=tmp_path, capture_output=True, text=True, check=False, timeout=30)
    assert refused.returncode != 0
    assert "Output already exists" in refused.stderr
    assert source.read_bytes() == original
    assert destination.read_bytes() == output
