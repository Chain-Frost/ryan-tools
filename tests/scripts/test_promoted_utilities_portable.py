"""Focused tests for the promoted Excel and archive standalone utilities."""

from __future__ import annotations

import importlib.util
import zipfile
from pathlib import Path
from types import ModuleType

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATHS = {
    "remove_excel_protection": REPO_ROOT / "ryan-scripts" / "misc-python" / "remove_excel_protection.py",
    "archive_extract": REPO_ROOT / "ryan-scripts" / "file-management-python" / "archive_extract.py",
}


def _load_script(name: str) -> ModuleType:
    script_path = SCRIPT_PATHS[name]
    spec = importlib.util.spec_from_file_location(f"test_{name}", script_path)
    if spec is None or spec.loader is None:
        msg = f"Could not load {script_path}"
        raise RuntimeError(msg)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _excel_processing_fails(file_path: Path, output_dir: Path) -> bool:
    del file_path, output_dir
    return False


def test_remove_excel_protection_main_reports_processing_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    script = _load_script("remove_excel_protection")
    (tmp_path / "input.xlsx").touch()
    monkeypatch.setattr(script, "DEFAULT_OUTPUT_DIR", tmp_path / "output")
    monkeypatch.setattr(script, "LOG_FILE", tmp_path / "batch.log")
    monkeypatch.setattr(script, "process_excel_file", _excel_processing_fails)

    assert script.main(input_directories=tmp_path) == 1


def test_remove_excel_protection_writes_valid_output(tmp_path: Path) -> None:
    script = _load_script("remove_excel_protection")
    source = tmp_path / "protected.xlsx"
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    with zipfile.ZipFile(source, "w") as workbook:
        workbook.writestr("xl/workbook.xml", '<workbook><workbookProtection lockStructure="1"/></workbook>')
        workbook.writestr(
            "xl/worksheets/sheet1.xml",
            '<worksheet><sheetProtection sheet="1"/><sheetData/></worksheet>',
        )

    assert script.process_excel_file(source, output_dir) is True

    output = output_dir / "protected_unprotected.xlsx"
    with zipfile.ZipFile(output) as workbook:
        assert "workbookProtection" not in workbook.read("xl/workbook.xml").decode("utf-8")
        assert "sheetProtection" not in workbook.read("xl/worksheets/sheet1.xml").decode("utf-8")


def test_archive_extract_is_idempotent(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    script = _load_script("archive_extract")
    monkeypatch.setattr(script, "SEVEN_ZIP_EXE", None)
    archive_path = tmp_path / "example.zip"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr("payload.txt", "original")

    assert script._extract_archive(archive_path) == (archive_path, True, "")
    extracted_file = tmp_path / "example" / "payload.txt"
    extracted_file.write_text("keep this", encoding="utf-8")

    archive, success, message = script._extract_archive(archive_path)

    assert archive == archive_path
    assert success is True
    assert "already exists" in message
    assert extracted_file.read_text(encoding="utf-8") == "keep this"
