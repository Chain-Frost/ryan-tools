"""Tests for the active TUFLOW result-styling orchestrator."""

import runpy
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import patch

import pytest

from ryan_library.orchestrators.tuflow import tuflow_results_styling


@pytest.fixture
def styler() -> tuflow_results_styling.TUFLOWResultsStyler:
    return tuflow_results_styling.TUFLOWResultsStyler()


def test_get_file_mappings(styler: tuflow_results_styling.TUFLOWResultsStyler) -> None:
    mappings = styler.get_file_mappings()
    assert "d_Max" in mappings
    assert "d_HR_Max" in mappings
    assert mappings["d_Max"]["qml"].name == "depth_for_legend_max2m.qml"


def test_get_qml_content_default(styler: tuflow_results_styling.TUFLOWResultsStyler, tmp_path: Path) -> None:
    # Mock default styles path
    styler.default_styles_path = tmp_path
    (tmp_path / "test.qml").write_text("content", encoding="utf-8")

    content = styler.get_qml_content(Path("test.qml"))
    assert content == "content"


def test_get_qml_content_user(styler: tuflow_results_styling.TUFLOWResultsStyler, tmp_path: Path) -> None:
    user_qml = tmp_path / "user.qml"
    user_qml.write_text("user content", encoding="utf-8")

    content = styler.get_qml_content(user_qml)
    assert content == "user content"


def test_process_data(styler: tuflow_results_styling.TUFLOWResultsStyler, tmp_path: Path) -> None:
    # Setup
    current_path = tmp_path / "data"
    current_path.mkdir()
    (current_path / "result_d_Max.tif").touch()

    qml_path = Path("test.qml")

    with patch.object(styler, "get_qml_content", return_value="qml content"):
        styler.process_data("result_d_Max.tif", "qml", current_path, qml_path)

        # Check if .qml file was created
        expected_qml = current_path / "result_d_Max.qml"
        assert expected_qml.exists()
        assert expected_qml.read_text(encoding="utf-8") == "qml content"


def test_tree_process(styler: tuflow_results_styling.TUFLOWResultsStyler, tmp_path: Path) -> None:
    # Setup directory structure
    (tmp_path / "file_d_Max.tif").touch()
    (tmp_path / "subdir").mkdir()
    (tmp_path / "subdir" / "file_h_Max.flt").touch()

    # Mock process_data to verify calls
    with patch.object(styler, "process_data") as mock_process:
        styler.tree_process(tmp_path)

        # Should be called for d_Max.tif and h_Max.flt
        assert mock_process.call_count == 2

        # Check call args
        calls = mock_process.call_args_list
        filenames = [c[0][0] for c in calls]
        assert "file_d_Max.tif" in filenames
        assert "file_h_Max.flt" in filenames


def test_process_gpkg(styler: tuflow_results_styling.TUFLOWResultsStyler, tmp_path: Path) -> None:
    gpkg_path = tmp_path / "test.gpkg"
    original = b"synthetic GeoPackage contents"
    gpkg_path.write_bytes(original)

    failure = styler.process_gpkg("test.gpkg", "layer", tmp_path, Path("style.qml"))

    assert failure.path == gpkg_path
    assert "GeoPackage styling is unsupported" in failure.reason
    assert "layer" in failure.reason
    assert gpkg_path.read_bytes() == original


def test_apply_styles_reports_individual_failures_and_keeps_successes(
    styler: tuflow_results_styling.TUFLOWResultsStyler,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    styles = tmp_path / "styles"
    styles.mkdir()
    valid_style = styles / "test.qml"
    valid_style.write_text("<qgis/>", encoding="utf-8")
    malformed_style = styles / "malformed.qml"
    malformed_style.write_bytes(b"\xff")
    missing_override = styles / "missing-dir" / "test.qml"
    styler.default_styles_path = styles
    styler.mappings = {
        "successful": {"exts": ["tif"], "qml": valid_style},
        "missing": {"exts": ["flt"], "qml": missing_override},
        "invalid": {"exts": ["tif"], "qml": malformed_style},
        "blocked": {"exts": ["tif"], "qml": valid_style},
        "layer": {"exts": ["gpkg"], "qml": valid_style, "layer_name": "test_layer"},
    }
    nested = tmp_path / "nested"
    nested.mkdir()
    successful = tmp_path / "result_successful.tif"
    missing = nested / "result_missing.flt"
    invalid = tmp_path / "result_invalid.tif"
    blocked = nested / "result_blocked.tif"
    gpkg = tmp_path / "result_layer.gpkg"
    untouched = tmp_path / "run_1d_ccA.gpkg"
    for path in (successful, missing, invalid, blocked, gpkg, untouched):
        path.touch()
    blocked.with_suffix(".qml").mkdir()
    monkeypatch.chdir(tmp_path)

    result = styler.apply_styles()

    assert result.styled_count == 1
    failures = {failure.path: failure.reason for failure in result.failures}
    assert set(failures) == {missing, invalid, blocked, gpkg}
    assert "missing or empty" in failures[missing]
    assert "utf-8" in failures[invalid]
    assert str(blocked.with_suffix(".qml")) in failures[blocked]
    assert "test_layer" in failures[gpkg]
    assert successful.with_suffix(".qml").read_text(encoding="utf-8") == "<qgis/>"
    assert not missing.with_suffix(".qml").exists()
    assert not invalid.with_suffix(".qml").exists()
    assert not gpkg.with_suffix(".qml").exists()


def test_apply_styles_keeps_successful_writes_after_unexpected_worker_error(
    styler: tuflow_results_styling.TUFLOWResultsStyler,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    valid_style = tmp_path / "depth.qml"
    valid_style.write_text("<qgis/>", encoding="utf-8")
    broken_style = tmp_path / "height.qml"
    styler.mappings = {
        "d_Max": {"exts": ["tif"], "qml": valid_style},
        "h_Max": {"exts": ["flt"], "qml": broken_style},
    }
    failed = tmp_path / "run_h_Max.flt"
    failed.touch()
    successful = tmp_path / "run_d_Max.tif"
    successful.touch()

    read_qml = styler.get_qml_content
    failure_reason = "Unexpected style reader failure"

    def read_synthetic_style(path: Path) -> str:
        if path == broken_style:
            raise RuntimeError(failure_reason)
        return read_qml(path)

    monkeypatch.setattr(styler, "get_qml_content", read_synthetic_style)
    monkeypatch.chdir(tmp_path)

    result = styler.apply_styles()

    assert result.styled_count == 1
    assert result.failures == (tuflow_results_styling.StylingFailure(failed, failure_reason),)
    assert successful.with_suffix(".qml").read_text(encoding="utf-8") == "<qgis/>"


@pytest.mark.parametrize("error_type", [PermissionError, RuntimeError])
def test_tree_process_keeps_successful_writes_after_directory_scan_error(
    styler: tuflow_results_styling.TUFLOWResultsStyler,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    error_type: type[Exception],
) -> None:
    valid_style = tmp_path / "depth.qml"
    valid_style.write_text("<qgis/>", encoding="utf-8")
    styler.mappings = {"d_Max": {"exts": ["tif"], "qml": valid_style}}
    blocked = tmp_path / "inaccessible"
    blocked.mkdir()
    successful = tmp_path / "run_d_Max.tif"
    successful.touch()

    read_directory = Path.iterdir
    failure_reason = "Directory access denied"

    def list_synthetic_directory(path: Path) -> Iterator[Path]:
        if path == blocked:
            raise error_type(failure_reason)
        return read_directory(path)

    monkeypatch.setattr(Path, "iterdir", list_synthetic_directory)

    result = styler.tree_process(tmp_path)

    assert result.styled_count == 1
    assert result.failures == (tuflow_results_styling.StylingFailure(blocked, failure_reason),)
    assert successful.with_suffix(".qml").read_text(encoding="utf-8") == "<qgis/>"


@pytest.mark.parametrize("style_exists", [True, False])
def test_styling_cli_exit_code(
    styler: tuflow_results_styling.TUFLOWResultsStyler,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    style_exists: bool,
) -> None:
    style = tmp_path / "depth.qml"
    if style_exists:
        style.write_text("<qgis/>", encoding="utf-8")
    styler.mappings = {"d_Max": {"exts": ["tif"], "qml": style}}
    source = tmp_path / "run_d_Max.tif"
    source.touch()

    wrapper = (
        Path(__file__).absolute().parents[3]
        / "ryan-scripts/TUFLOW-python/gis_processing/apply_qgis_styles_to_results.py"
    )
    monkeypatch.setattr("sys.argv", [str(wrapper), "--working-directory", str(tmp_path), "--no-pause"])
    monkeypatch.chdir(tmp_path)
    with patch.object(tuflow_results_styling, "TUFLOWResultsStyler", return_value=styler):
        with pytest.raises(SystemExit) as exit_info:
            runpy.run_path(str(wrapper), run_name="__main__")

    assert exit_info.value.code == (0 if style_exists else 1)
    assert source.with_suffix(".qml").exists() is style_exists


def test_windows_error_preserves_copyable_path(
    styler: tuflow_results_styling.TUFLOWResultsStyler,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    target = r"C:\TUFLOW results\run.qml"

    def deny_read(path: Path) -> str:
        assert path.name == "run.qml"
        raise PermissionError(13, "Access denied", target)

    monkeypatch.setattr(styler, "get_qml_content", deny_read)
    failure = styler.process_data("run.tif", "qml", tmp_path, Path("run.qml"))
    assert failure is not None
    assert failure.reason == f"Access denied: {target}"
