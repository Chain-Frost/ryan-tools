"""Report publication must preserve earlier data and propagate incomplete exports."""

import os
import stat
import subprocess
from datetime import datetime
from pathlib import Path
from typing import Literal
from unittest.mock import patch

import pandas as pd
import pytest

from ryan_library.functions import excel_export as exports


@pytest.mark.parametrize("mode", ["excel", "parquet", "both"])
def test_existing_destination_preserved(tmp_path: Path, mode: Literal["excel", "parquet", "both"]) -> None:
    exporter = exports.ExcelExporter()
    frame = pd.DataFrame({"value": [1]})
    exporter.save_to_excel(frame, file_name="report", output_directory=tmp_path, export_mode=mode)
    before = {path.name: path.read_bytes() for path in tmp_path.iterdir()}
    with pytest.raises(FileExistsError):
        exporter.save_to_excel(frame * 2, file_name="report", output_directory=tmp_path, export_mode=mode)
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == before


@pytest.mark.parametrize("fallback", [False, True])
@pytest.mark.parametrize("sheets", [("A/B", "A B"), ("a", "A")])
def test_sheet_destination_collision_precedes_any_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fallback: bool, sheets: tuple[str, str]
) -> None:
    if fallback:
        monkeypatch.setattr(exports.ExcelExporter, "MAX_EXCEL_ROWS", 1)
    with pytest.raises(ValueError, match=r"collide|Duplicate sheet"):
        exports.ExcelExporter().export_dataframes(
            {"report": {"dataframes": [pd.DataFrame({"v": [1]}), pd.DataFrame({"v": [2]})], "sheets": list(sheets)}},
            output_directory=tmp_path / "new",
            export_mode="excel" if fallback else "parquet",
        )
    assert not (tmp_path / "new").exists()


@pytest.mark.parametrize("failure", [ImportError, ValueError, PermissionError])
@pytest.mark.parametrize("mode", ["parquet", "both", "fallback"])
def test_parquet_failure_leaves_no_reports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: type[Exception], mode: str
) -> None:
    def fail(*_args: object, **_kwargs: object) -> None:
        msg = "synthetic parquet write failure"
        raise failure(msg)

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fail)
    if mode == "fallback":
        monkeypatch.setattr(exports.ExcelExporter, "MAX_EXCEL_ROWS", 1)
    with pytest.raises(failure, match="synthetic parquet"):
        exports.ExcelExporter().save_to_excel(
            pd.DataFrame({"value": [1]}),
            file_name="report",
            output_directory=tmp_path,
            export_mode="parquet" if mode == "parquet" else "excel" if mode == "fallback" else "both",
        )
    assert list(tmp_path.iterdir()) == []


def test_excel_writer_failure_removes_partial_stage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*_args: object, **_kwargs: object) -> None:
        msg = "synthetic Excel failure"
        raise OSError(msg)

    monkeypatch.setattr(pd.DataFrame, "to_excel", fail)
    with pytest.raises(OSError, match="synthetic Excel failure"):
        exports.ExcelExporter().save_to_excel(pd.DataFrame({"v": [1]}), output_directory=tmp_path)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("failed_link", [1, 2])
def test_concurrent_destination_is_retained_and_partial_publication_identified(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failed_link: int
) -> None:
    original = exports._publish_staged_report  # pyright: ignore[reportPrivateUsage]
    count = 0

    def race(source: Path, destination: Path) -> None:
        nonlocal count
        count += 1
        if count == failed_link:
            destination.write_bytes(b"concurrent owner")
        original(source, destination)

    monkeypatch.setattr(exports, "_publish_staged_report", race)
    with pytest.raises(FileExistsError) as caught:
        exports.ExcelExporter().save_to_excel(
            pd.DataFrame({"value": [1]}),
            file_name="report",
            output_directory=tmp_path,
            export_mode="both",
        )
    outputs = list(tmp_path.iterdir())
    assert len(outputs) == failed_link
    assert any(path.read_bytes() == b"concurrent owner" for path in outputs)
    if failed_link == 2:
        assert "report.xlsx" in " ".join(caught.value.__notes__)
        assert "already published" in " ".join(caught.value.__notes__)
    assert not any(path.is_dir() for path in outputs)


def test_batch_validation_precedes_first_workbook(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="number of dataframes"):
        exports.ExcelExporter().export_dataframes(
            {
                "first": {"dataframes": [pd.DataFrame({"v": [1]})], "sheets": ["Data"]},
                "second": {"dataframes": [], "sheets": ["Missing"]},
            },
            output_directory=tmp_path,
        )
    assert list(tmp_path.iterdir()) == []


def test_raw_and_report_destinations_share_collision_preflight(tmp_path: Path) -> None:
    frame = pd.DataFrame({"value": [1]})
    output_directory = tmp_path / "new"
    with pytest.raises(ValueError, match="destinations collide"):
        exports.ExcelExporter().export_dataframes(
            {"report": {"dataframes": [frame], "sheets": ["Summary"]}},
            file_name="report",
            output_directory=output_directory,
            export_mode="parquet",
            raw_exports=[exports.RawTableExport("report_Summary.parquet.gzip", frame, "parquet")],
        )
    assert not output_directory.exists()


def test_case_variant_existing_output_is_preserved(tmp_path: Path) -> None:
    output = tmp_path / "REPORT.XLSX"
    output.write_bytes(b"existing")
    with pytest.raises(FileExistsError):
        exports.ExcelExporter().save_to_excel(pd.DataFrame({"v": [1]}), file_name="report", output_directory=tmp_path)
    assert output.read_bytes() == b"existing"


def test_generated_names_refuse_same_minute_collision(tmp_path: Path) -> None:
    exporter = exports.ExcelExporter()
    frame = pd.DataFrame({"v": [1]})
    with patch.object(exports, "datetime") as clock:
        clock.now.return_value = datetime(2026, 11, 4, 12, 0)
        exporter.save_to_excel(frame, output_directory=tmp_path)
        with pytest.raises(FileExistsError):
            exporter.save_to_excel(frame, output_directory=tmp_path)
    assert len(list(tmp_path.iterdir())) == 1


@pytest.mark.parametrize("interrupted", [False, True])
def test_csv_failure_discards_staged_parquet(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, interrupted: bool
) -> None:
    def fail(*_args: object, **_kwargs: object) -> None:
        message = "synthetic CSV failure"
        if interrupted:
            raise KeyboardInterrupt(message)
        raise PermissionError(message)

    monkeypatch.setattr(exports.ExcelExporter, "MAX_EXCEL_ROWS", 1)
    monkeypatch.setattr(pd.DataFrame, "to_csv", fail)
    with pytest.raises(KeyboardInterrupt if interrupted else PermissionError):
        exports.ExcelExporter().save_to_excel(pd.DataFrame({"v": [1]}), output_directory=tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_unsupported_batch_publication_fails_without_reports(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*_args: object, **_kwargs: object) -> None:
        message = "hard links unsupported"
        raise OSError(message)

    monkeypatch.setattr(exports, "_publish_staged_report", fail)
    with pytest.raises(OSError, match="hard links unsupported"):
        exports.ExcelExporter().save_to_excel(pd.DataFrame({"v": [1]}), output_directory=tmp_path, export_mode="both")
    assert list(tmp_path.iterdir()) == []


@pytest.mark.skipif(os.name != "nt", reason="Windows supports no-replace rename without hard links")
def test_single_excel_export_does_not_create_subdirectory_or_use_hardlinks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from zipfile import is_zipfile

    def fail(*_args: object, **_kwargs: object) -> None:
        message = "hard links unsupported"
        raise OSError(message)

    monkeypatch.setattr(exports.os, "link", fail)
    exports.ExcelExporter().save_to_excel(pd.DataFrame({"v": [1]}), file_name="report", output_directory=tmp_path)
    assert [path.name for path in tmp_path.iterdir()] == ["report.xlsx"]
    assert is_zipfile(tmp_path / "report.xlsx")


def test_explicit_extension_spelling_preserved(tmp_path: Path) -> None:
    exports.ExcelExporter().save_to_excel(pd.DataFrame({"v": [1]}), file_name="REPORT.XLSX", output_directory=tmp_path)
    assert [path.name for path in tmp_path.iterdir()] == ["REPORT.XLSX"]


def test_linked_parent_aliases_are_detected_before_writing(tmp_path: Path) -> None:
    shared = tmp_path / "shared"
    shared.mkdir()
    aliases = [tmp_path / "20261104-1200_left", tmp_path / "20261104-1200_right"]
    try:
        for alias in aliases:
            if os.name == "nt":
                subprocess.run(
                    [os.environ["COMSPEC"], "/c", "mklink", "/J", str(alias), str(shared)],
                    check=True,
                    capture_output=True,
                )
            else:
                alias.symlink_to(shared, target_is_directory=True)
        with patch.object(exports, "datetime") as clock:
            clock.now.return_value = datetime(2026, 11, 4, 12, 0)
            with pytest.raises(ValueError, match="destinations collide"):
                exports.ExcelExporter().export_dataframes(
                    {
                        key: {"dataframes": [pd.DataFrame({"v": [1]})], "sheets": ["Data"]}
                        for key in ("left/report", "right/report")
                    },
                    output_directory=tmp_path,
                )
        assert list(shared.iterdir()) == []
    finally:
        # Remove only the disposable links, never their shared target recursively.
        for alias in aliases:
            if alias.exists():
                if os.name == "nt":
                    alias.rmdir()
                else:
                    alias.unlink()


def test_single_excel_is_not_visible_during_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    output = tmp_path / "report.xlsx"
    write = pd.DataFrame.to_excel  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]

    def observe(frame: pd.DataFrame, *args: object, **kwargs: object) -> None:
        assert not output.exists()
        assert all(path.is_file() for path in tmp_path.iterdir())
        write(frame, *args, **kwargs)  # pyright: ignore[reportArgumentType]

    monkeypatch.setattr(pd.DataFrame, "to_excel", observe)
    exports.ExcelExporter().save_to_excel(pd.DataFrame({"v": [1]}), file_name="report", output_directory=tmp_path)
    assert list(tmp_path.iterdir()) == [output]


def test_single_excel_late_collision_preserves_foreign_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    output = tmp_path / "report.xlsx"
    native_publish = exports._publish_staged_report  # pyright: ignore[reportPrivateUsage]

    def collide(staged: Path, destination: Path) -> None:
        output.write_bytes(b"foreign")
        native_publish(staged, destination)

    monkeypatch.setattr(exports, "_publish_staged_report", collide)
    with pytest.raises(FileExistsError):
        exports.ExcelExporter().save_to_excel(pd.DataFrame({"v": [1]}), file_name="report", output_directory=tmp_path)
    assert output.read_bytes() == b"foreign"
    assert list(tmp_path.iterdir()) == [output]


def test_interrupted_publication_records_completed_output(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    native_publish = exports._publish_staged_report  # pyright: ignore[reportPrivateUsage]

    def interrupt(staged: Path, destination: Path) -> None:
        native_publish(staged, destination)
        raise KeyboardInterrupt

    monkeypatch.setattr(exports, "_publish_staged_report", interrupt)
    with pytest.raises(KeyboardInterrupt) as caught:
        exports.ExcelExporter().save_to_excel(pd.DataFrame({"v": [1]}), file_name="report", output_directory=tmp_path)
    assert (tmp_path / "report.xlsx").is_file()
    assert "already published" in " ".join(caught.value.__notes__)
    assert list(tmp_path.iterdir()) == [tmp_path / "report.xlsx"]


@pytest.mark.skipif(os.name == "nt", reason="POSIX umask controls file permission bits")
def test_published_reports_preserve_normal_file_permissions(tmp_path: Path) -> None:
    frame = pd.DataFrame({"v": [1]})
    previous_umask = os.umask(0o027)
    try:
        exports.ExcelExporter().export_dataframes(
            {"report": {"dataframes": [frame], "sheets": ["Data"]}},
            output_directory=tmp_path,
            file_name="report",
            export_mode="both",
            raw_exports=[exports.RawTableExport("raw.csv", frame, "csv")],
        )
    finally:
        os.umask(previous_umask)
    assert len(list(tmp_path.iterdir())) == 3
    assert {stat.S_IMODE(path.stat().st_mode) for path in tmp_path.iterdir()} == {0o640}
