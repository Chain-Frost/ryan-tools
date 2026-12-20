"""Synthetic raster presence/freshness and report publication checks (#367)."""

import ctypes
import importlib.util
import os
import sys
from pathlib import Path
from types import ModuleType
from unittest.mock import Mock

import pytest


@pytest.fixture
def audit() -> ModuleType:
    path = Path(__file__).absolute().parents[3] / "ryan-scripts/gdal-python/check_flt_tif.py"
    spec = importlib.util.spec_from_file_location("flt_tif_audit", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def touch_at(path: Path, seconds: int) -> None:
    path.write_bytes(b"synthetic")
    os.utime(path, (seconds, seconds))


def dataset(root: Path) -> None:
    touch_at(root / "terrain.FLT", 1_700_000_000)
    touch_at(root / "terrain.HDR", 1_700_000_000)
    touch_at(root / "TERRAIN.TIF", 1_700_000_100)


def findings(audit: ModuleType, root: Path) -> list[str]:
    return audit.check_files_in_directory((root, ".flt", ".tif"))


@pytest.mark.parametrize("dependency", ["terrain.HDR", "terrain.flt.aux.xml", "terrain.FLT"])
def test_newer_dependencies_are_reported(audit: ModuleType, tmp_path: Path, dependency: str) -> None:
    dataset(tmp_path)
    touch_at(tmp_path / dependency, 1_700_000_200)
    results = findings(audit, tmp_path)
    assert len(results) == 1
    assert results[0].startswith("STALE_SECONDARY")
    assert dependency in results[0]


def test_projection_sidecar_is_not_a_dependency(audit: ModuleType, tmp_path: Path) -> None:
    dataset(tmp_path)
    touch_at(tmp_path / "terrain.prj", 1_700_000_200)
    assert findings(audit, tmp_path) == []


def test_missing_header_and_counterpart(audit: ModuleType, tmp_path: Path) -> None:
    dataset(tmp_path)
    (tmp_path / "terrain.HDR").unlink()
    (tmp_path / "TERRAIN.TIF").unlink()
    assert {line.split("\t")[0] for line in findings(audit, tmp_path)} == {"MISSING_HEADER", "MISSING_SECONDARY"}


@pytest.mark.parametrize(
    ("name", "status"), [("terrain.hdr", "AMBIGUOUS_HEADER"), ("terrain.tif", "AMBIGUOUS_SECONDARY")]
)
def test_case_collisions(audit: ModuleType, tmp_path: Path, name: str, status: str) -> None:
    dataset(tmp_path)
    duplicate = tmp_path / name
    if duplicate.exists():
        pytest.skip("Case-insensitive filesystem cannot create both spellings")
    touch_at(duplicate, 1_700_000_200)
    assert any(line.startswith(status) for line in findings(audit, tmp_path))


def test_success_preview_and_explicit_overwrite(audit: ModuleType, tmp_path: Path) -> None:
    dataset(tmp_path)
    touch_at(tmp_path / "terrain.HDR", 1_700_000_200)
    report = tmp_path / "report.txt"
    assert audit.main(input_directories=tmp_path, output_file=report, write=False) == 0
    assert not report.exists()
    assert audit.main(input_directories=tmp_path, output_file=report) == 0
    original = report.read_bytes()
    assert b"STALE_SECONDARY" in original
    assert b"not numerical equivalence" in original
    assert audit.main(input_directories=tmp_path, output_file=report) == 1
    assert report.read_bytes() == original
    touch_at(tmp_path / "terrain.HDR", 1_700_000_000)
    assert audit.main(input_directories=tmp_path, output_file=report, overwrite=True) == 0
    assert b"STALE_SECONDARY" not in report.read_bytes()
    assert not list(tmp_path.glob(".flt-audit-*"))


@pytest.mark.parametrize("name", ["terrain.FLT", "TERRAIN.TIF", "terrain.HDR", "terrain.prj", "terrain.flt.aux.xml"])
def test_rejects_raster_output_alias(audit: ModuleType, tmp_path: Path, name: str) -> None:
    dataset(tmp_path)
    target = tmp_path / name
    target.write_bytes(b"keep")
    assert audit.main(input_directories=tmp_path, output_file=target, overwrite=True) == 1
    assert target.read_bytes() == b"keep"


def test_hardlink_alias_is_preserved(audit: ModuleType, tmp_path: Path) -> None:
    dataset(tmp_path)
    source = tmp_path / "terrain.FLT"
    report = tmp_path / "report.txt"
    try:
        os.link(source, report)
    except OSError as exc:
        pytest.skip(f"Hard links unavailable: {exc}")
    assert audit.main(input_directories=tmp_path, output_file=report, overwrite=True) == 1
    assert source.read_bytes() == b"synthetic"
    assert report.samefile(source)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows network drive detection")
def test_overwrite_refuses_existing_report_when_link_counts_are_unreliable(
    audit: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset(tmp_path)
    report = tmp_path / "report.txt"
    monkeypatch.setattr(ctypes.windll.kernel32, "GetDriveTypeW", Mock(return_value=4))
    assert audit.main(input_directories=tmp_path, output_file=report) == 0
    original = report.read_bytes()
    assert audit.main(input_directories=tmp_path, output_file=report, overwrite=True) == 1
    assert report.read_bytes() == original
    assert not list(tmp_path.glob(".flt-audit-*"))


def test_linked_output_is_preserved(audit: ModuleType, tmp_path: Path) -> None:
    dataset(tmp_path)
    source = tmp_path / "terrain.HDR"
    report = tmp_path / "report.txt"
    try:
        report.symlink_to(source)
    except OSError as exc:
        pytest.skip(f"Symlinks unavailable: {exc}")
    assert audit.main(input_directories=tmp_path, output_file=report, overwrite=True) == 1
    assert report.is_symlink()
    assert source.read_bytes() == b"synthetic"


def test_failed_replacement_preserves_report_and_foreign_files(
    audit: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dataset(tmp_path)
    report = tmp_path / "report.txt"
    report.write_bytes(b"previous report")
    foreign = tmp_path / ".flt-audit-foreign"
    foreign.mkdir()
    sentinel = foreign / "sentinel"
    sentinel.write_bytes(b"foreign")

    def fail(_path: Path, _target: Path) -> Path:
        message = "injected replacement failure"
        raise OSError(message)

    monkeypatch.setattr(Path, "replace", fail)
    assert audit.main(input_directories=tmp_path, output_file=report, overwrite=True) == 1
    assert report.read_bytes() == b"previous report"
    assert sentinel.read_bytes() == b"foreign"
    assert list(tmp_path.glob(".flt-audit-*")) == [foreign]


def test_racing_new_report_is_preserved(audit: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dataset(tmp_path)
    report = tmp_path / "report.txt"
    publish = audit._publish_report

    def concurrent_create(output: Path, entries: list[str], **kwargs: object) -> None:
        output.write_bytes(b"concurrent creator")
        publish(output, entries, **kwargs)

    monkeypatch.setattr(audit, "_publish_report", concurrent_create)
    assert audit.main(input_directories=tmp_path, output_file=report, overwrite=True) == 1
    assert report.read_bytes() == b"concurrent creator"
    assert not list(tmp_path.glob(".flt-audit-*"))
