"""WP10 #225: PO series identity, units, selections, cache provenance and safe exports."""

from __future__ import annotations

import importlib.util
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any, ClassVar, cast
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest
from matplotlib.axes import Axes
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from PIL import Image

SCRIPT = (
    Path(__file__).absolute().parents[2] / "ryan-scripts/TUFLOW-python/po_and_timeseries/plot_po_scenario_timeseries.py"
)


@pytest.fixture
def plotter(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    spec = importlib.util.spec_from_file_location("wp10_po_plot", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "SHOW_PLOTS", False)
    monkeypatch.setattr(module, "EXPORT_PNG", False)
    monkeypatch.setattr(module, "PLOT_LOCATIONS", ["L1"])
    monkeypatch.setattr(module, "MEASUREMENT_TYPES", None)
    monkeypatch.setattr(module, "INTERNAL_NAME_FILTER", "R_")
    monkeypatch.setattr(module, "LOCATION_FILTER", None)
    return module


def sample_frame() -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for run, offsets in (("R_A", (0, 100)), ("R_B", (20, 110))):
        for measurement, y in (("Flow", offsets[0]), ("Water Level", offsets[1])):
            for hour, increment in (("0", 0), ("1", 1)):
                rows.append(
                    {
                        "internalName": run,
                        "Location": "L1",
                        "Type": measurement,
                        "Time": hour,
                        "Value": y + 10 * increment if measurement == "Flow" else y + increment,
                        "aep_text": "1%",
                        "aep_numeric": 1.0,
                        "tp_text": "TP01",
                        "duration_text": "60m",
                    }
                )
    return pd.DataFrame(rows)


def test_headless_series_preserve_measurement_and_full_run_id(
    plotter: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    drawn: list[tuple[Figure, Axes]] = []
    original = cast("Callable[[], tuple[Figure, Axes]]", plotter._new_plot_figure)

    def capture() -> tuple[Figure, Axes]:
        fig, ax = original()
        drawn.append((fig, ax))
        return fig, ax

    monkeypatch.setattr(plotter, "_new_plot_figure", capture)
    plotter.plot_timeseries(sample_frame())
    assert len(drawn) == 2
    assert all(isinstance(fig.canvas, FigureCanvasAgg) for fig, _ in drawn)

    results = {ax.get_ylabel(): ax for _, ax in drawn}
    assert set(results) == {"Flow (m³/s)", "Water level (m)"}
    flow = results["Flow (m³/s)"]
    level = results["Water level (m)"]
    assert flow.get_xlabel() == "Simulation time (h)"
    assert len(flow.lines) == len(level.lines) == 2

    def series_values(ax: Axes) -> dict[str, list[float]]:
        values: dict[str, list[float]] = {}
        for line in ax.lines:
            label = str(line.get_label())
            run_code = label.split("Run=", 1)[1].split(" | ", 1)[0]
            values[run_code] = [float(value) for value in np.asarray(line.get_ydata(), dtype=float)]
        return values

    assert series_values(flow) == {"R_A": [0, 10], "R_B": [20, 30]}
    assert series_values(level) == {"R_A": [100, 101], "R_B": [110, 111]}
    for _, ax in drawn:
        for line in ax.lines:
            assert [float(value) for value in np.asarray(line.get_xdata(), dtype=float)] == [0.0, 1.0]
            assert "AEP=1%" in str(line.get_label())
            assert "Type=" in str(line.get_label())


def test_filter_is_literal_and_does_not_restore_nonmatching_rows(
    plotter: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    frame = sample_frame().assign(internalName=lambda df: df["internalName"].replace({"R_A": "A.1", "R_B": "A_1"}))
    monkeypatch.setattr(plotter, "INTERNAL_NAME_FILTER", "A.1")
    assert set(plotter.filter_internal_name(frame)["internalName"]) == {"A.1"}
    monkeypatch.setattr(plotter, "INTERNAL_NAME_FILTER", "missing")
    with pytest.raises(ValueError, match=r"INTERNAL_NAME_FILTER.*matched no"):
        plotter.filter_internal_name(frame)


def test_missing_filter_column_is_an_error(plotter: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(KeyError, match="internalName"):
        plotter.filter_internal_name(sample_frame().drop(columns=["internalName"]))
    monkeypatch.setattr(plotter, "LOCATION_FILTER", {"L1"})
    with pytest.raises(KeyError, match="Location"):
        plotter.filter_locations(sample_frame().drop(columns=["Location"]))


def test_unmatched_locations_and_measurements_fail(plotter: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(plotter, "LOCATION_FILTER", {"not-here"})
    with pytest.raises(ValueError, match="LOCATION_FILTER"):
        plotter.select_po_dataframe(sample_frame())
    monkeypatch.setattr(plotter, "LOCATION_FILTER", None)
    monkeypatch.setattr(plotter, "MEASUREMENT_TYPES", ["Velocity"])
    with pytest.raises(ValueError, match="MEASUREMENT_TYPES"):
        plotter.plot_timeseries(sample_frame())
    monkeypatch.setattr(plotter, "MEASUREMENT_TYPES", None)
    monkeypatch.setattr(plotter, "PLOT_LOCATIONS", ["not-here"])
    with pytest.raises(ValueError, match="PLOT_LOCATIONS"):
        plotter.plot_timeseries(sample_frame())


def test_time_numeric_strings_are_hours_not_dates(plotter: ModuleType) -> None:
    frame = sample_frame()
    frame.loc[frame["Time"] == "0", "Time"] = "-0.5"
    prepared = plotter.prepare_plot_df(frame)
    assert set(prepared["Time"]) == {-0.5, 1.0}
    assert pd.api.types.is_numeric_dtype(prepared["Time"])
    assert plotter._measurement_ylabel("HU") == "Water level (m)"
    assert "units unspecified" in plotter._measurement_ylabel("Sediment")


@pytest.mark.parametrize("invalid", ["bad", "NaN", "inf", None])
def test_bad_time_fails_with_actionable_error(plotter: ModuleType, invalid: object) -> None:
    frame = sample_frame()
    frame.loc[0, "Time"] = cast("Any", invalid)
    with pytest.raises(ValueError, match="Time must contain finite numeric"):
        plotter.prepare_plot_df(frame)


def test_missing_scenario_dimension_rejected(plotter: ModuleType) -> None:
    with pytest.raises(KeyError, match="scenario"):
        plotter.prepare_plot_df(sample_frame().drop(columns=["duration_text"]))


def cache_environment(plotter: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, df: pd.DataFrame) -> Path:
    source = tmp_path / "R_A_PO.csv"
    source.write_text("source\n", encoding="utf-8")
    monkeypatch.setattr(plotter, "TUFLOW_RESULTS_ROOT", tmp_path)
    monkeypatch.setattr(plotter, "FILE_PATTERN", "*_PO.csv")
    monkeypatch.setattr(plotter, "PARQUET_PATH", tmp_path / "cache.parquet")
    monkeypatch.setattr(plotter, "LOCATION_FILTER", {"L1"})
    monkeypatch.setattr(plotter, "LOAD_FROM_PARQUET", False)
    monkeypatch.setattr(plotter, "REPLACE_PARQUET_CACHE", False)

    class Collection:
        processors: ClassVar[list[object]] = [object()]

        def po_combine(self) -> pd.DataFrame:
            return df.copy()

    def fake_processing(_files: list[Path]) -> Collection:
        return Collection()

    monkeypatch.setattr(plotter, "process_files_sequentially", fake_processing)
    return source


def test_csv_and_verified_cache_select_the_same_rows(
    plotter: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("pyarrow")
    df = pd.concat([sample_frame(), sample_frame().assign(Location="L2")], ignore_index=True)
    cache_environment(plotter, tmp_path, monkeypatch, df)
    uncached = plotter.load_po_dataframe()
    assert len(uncached) == len(sample_frame())
    monkeypatch.setattr(plotter, "LOAD_FROM_PARQUET", True)
    cached = plotter.load_po_dataframe()
    pd.testing.assert_frame_equal(uncached.reset_index(drop=True), cached.reset_index(drop=True), check_dtype=False)


def test_cache_rejects_old_schema_and_missing_provenance(
    plotter: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("pyarrow")
    cache_environment(plotter, tmp_path, monkeypatch, sample_frame())
    sample_frame().to_parquet(plotter.PARQUET_PATH, index=False)
    monkeypatch.setattr(plotter, "LOAD_FROM_PARQUET", True)
    with pytest.raises(ValueError, match="provenance"):
        plotter.load_po_dataframe()


def test_cache_rejects_changed_source_and_ingest_config(
    plotter: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("pyarrow")
    source = cache_environment(plotter, tmp_path, monkeypatch, sample_frame())
    plotter.load_po_dataframe()
    original_cache = plotter.PARQUET_PATH.read_bytes()
    monkeypatch.setattr(plotter, "LOAD_FROM_PARQUET", True)
    source.write_text("source changed\n", encoding="utf-8")
    with pytest.raises(ValueError, match="stale"):
        plotter.load_po_dataframe()
    source.write_text("source\n", encoding="utf-8")
    monkeypatch.setattr(plotter, "LOCATION_FILTER", {"L2"})
    with pytest.raises(ValueError, match="stale"):
        plotter.load_po_dataframe()
    assert plotter.PARQUET_PATH.read_bytes() == original_cache


def test_cache_requires_explicit_overwrite_and_preserves_on_write_failure(
    plotter: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("pyarrow")
    cache_environment(plotter, tmp_path, monkeypatch, sample_frame())
    plotter.load_po_dataframe()
    original_cache = plotter.PARQUET_PATH.read_bytes()
    with pytest.raises(FileExistsError, match="REPLACE_PARQUET_CACHE"):
        plotter.load_po_dataframe()
    assert plotter.PARQUET_PATH.read_bytes() == original_cache
    monkeypatch.setattr(plotter, "REPLACE_PARQUET_CACHE", True)

    def failed_write(_df: pd.DataFrame, path: Path, **_kwargs: Any) -> None:
        path.write_bytes(b"incomplete parquet")
        msg = "simulated interrupted parquet write"
        raise OSError(msg)

    monkeypatch.setattr(pd.DataFrame, "to_parquet", failed_write)
    with pytest.raises(OSError, match="interrupted"):
        plotter.load_po_dataframe()
    assert plotter.PARQUET_PATH.read_bytes() == original_cache


def test_headless_png_is_bounded_and_no_clobber(
    plotter: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(plotter, "MEASUREMENT_TYPES", ["Flow"])
    monkeypatch.setattr(plotter, "PNG_OUTPUT_DIR", tmp_path)
    monkeypatch.setattr(plotter, "EXPORT_PNG", True)
    plotter.plot_timeseries(sample_frame())
    files = list(tmp_path.glob("*.png"))
    assert len(files) == 1
    original = files[0].read_bytes()
    assert original.startswith(b"\x89PNG")
    with pytest.raises(FileExistsError, match="OVERWRITE_PNG"):
        plotter.plot_timeseries(sample_frame())
    assert files[0].read_bytes() == original


def test_source_inventory_addition_during_processing_cancels_cache(
    plotter: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache_environment(plotter, tmp_path, monkeypatch, sample_frame())
    process = cast("Callable[[list[Path]], Any]", plotter.process_files_sequentially)

    def add_source_during_processing(files: list[Path]) -> Any:
        (tmp_path / "R_B_PO.csv").write_text("new source\n", encoding="utf-8")
        return process(files)

    monkeypatch.setattr(plotter, "process_files_sequentially", add_source_during_processing)
    with pytest.raises(RuntimeError, match="metadata changed"):
        plotter.load_po_dataframe()
    assert not (tmp_path / "cache.parquet").exists()


def test_headless_png_preserves_full_legend_bounds(
    plotter: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(plotter, "EXPORT_PNG", True)
    monkeypatch.setattr(plotter, "MEASUREMENT_TYPES", ["Flow"])
    monkeypatch.setattr(plotter, "PNG_OUTPUT_DIR", tmp_path)
    source = sample_frame()
    source["internalName"] = source["internalName"].replace(
        {"R_A": "R_A_" + "longrun" * 40, "R_B": "R_B_" + "longrun" * 40}
    )

    original = cast("Callable[..., None]", Figure.savefig)  # pyright: ignore[reportUnknownMemberType]
    saved_bounds: list[object] = []

    def capture_savefig(self: Figure, *args: Any, **kwargs: Any) -> None:
        saved_bounds.append(kwargs.get("bbox_inches"))
        (legend,) = self.legends
        assert all(
            run in text.get_text()
            for run, text in zip(sorted(source["internalName"].unique()), legend.get_texts(), strict=True)
        )
        assert [line.get_linestyle() for line in legend.get_lines()] == ["-", "--"]
        original(self, *args, **kwargs)

    monkeypatch.setattr(Figure, "savefig", capture_savefig)
    plotter.plot_timeseries(source)
    assert saved_bounds == ["tight"]
    images = list(tmp_path.glob("*.png"))
    assert len(images) == 1
    with Image.open(images[0]) as image:
        # These long legend rows extend past the 12-inch canvas, forcing a wider tight export.
        assert image.width > 12 * 160


def test_csv_error_prevents_partial_plot_cache_and_lists_failed_filename(
    plotter: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    first = tmp_path / "first_PO.csv"
    second = tmp_path / "second_PO.csv"
    for path in (first, second):
        path.write_text("test source", encoding="utf-8")
    monkeypatch.setattr(plotter, "TUFLOW_RESULTS_ROOT", tmp_path)
    monkeypatch.setattr(plotter, "FILE_PATTERN", "*_PO.csv")
    monkeypatch.setattr(plotter, "PARQUET_PATH", tmp_path / "cache.parquet")
    monkeypatch.setattr(plotter, "LOAD_FROM_PARQUET", False)
    monkeypatch.setattr(plotter, "REPLACE_PARQUET_CACHE", False)

    valid = MagicMock()
    valid.processed = True
    valid.input_health = "OK"
    valid.log_path = str(first)
    with (
        patch.object(plotter.BaseProcessor, "from_file", side_effect=[valid, OSError("unreadable")]),
        patch.object(plotter, "ProcessorCollection") as collection,
        patch.object(plotter, "_write_parquet_cache") as write_cache,
    ):
        collection.return_value.processors = [valid]
        with pytest.raises(RuntimeError, match=r"second_PO\.csv"):
            plotter.load_po_dataframe()
        write_cache.assert_not_called()


def test_invalid_processed_plot_input_is_not_treated_as_success(plotter: ModuleType, tmp_path: Path) -> None:
    path = tmp_path / "invalid_PO.csv"
    invalid = MagicMock()
    invalid.processed = True
    invalid.filtered_empty = False
    invalid.input_health = "INVALID"
    with (
        patch.object(plotter.BaseProcessor, "from_file", return_value=invalid),
        patch.object(plotter, "ProcessorCollection") as collection,
        pytest.raises(RuntimeError, match=r"invalid_PO\.csv"),
    ):
        plotter.process_files_sequentially([path])
    collection.return_value.add_processor.assert_not_called()


def test_plot_entrypoint_sets_configured_info_console_level(
    plotter: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(plotter, "CONSOLE_LOG_LEVEL", "INFO")
    with (
        patch.object(plotter, "configure_serial_logging") as configure,
        patch.object(plotter, "print_wrapper_banner"),
        patch.object(plotter, "load_po_dataframe", return_value=sample_frame()),
        patch.object(plotter, "plot_timeseries"),
    ):
        plotter.main()
    configure.assert_called_once_with(console_log_level="INFO")


def test_same_aep_and_dry_gaps_from_csv_and_cache(
    plotter: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    pytest.importorskip("pyarrow")
    for run in ("R_A", "R_B"):
        (tmp_path / f"{run}_01.0p_060m_TP01_PO.csv").write_text(
            "Index,Time,Flow,Water Level\nIndex,Time,L1,L1\n0,0,-1,100\n1,0.5,-99999,-99999\n2,1,0,102\n",
            encoding="utf-8",
        )
    monkeypatch.setattr(plotter, "TUFLOW_RESULTS_ROOT", tmp_path)
    monkeypatch.setattr(plotter, "FILE_PATTERN", "*_PO.csv")
    monkeypatch.setattr(plotter, "PARQUET_PATH", tmp_path / "cache.parquet")
    original = cast("Callable[[], tuple[Figure, Axes]]", plotter._new_plot_figure)
    axes: list[Axes] = []

    def capture() -> tuple[Figure, Axes]:
        fig, ax = original()
        axes.append(ax)
        return fig, ax

    monkeypatch.setattr(plotter, "_new_plot_figure", capture)
    for use_cache in (False, True):
        axes.clear()
        monkeypatch.setattr(plotter, "LOAD_FROM_PARQUET", use_cache)
        frame = plotter.load_po_dataframe()
        plotter.plot_timeseries(frame)
        assert frame["Value"].eq(-99999).sum() == 4
        assert len(axes) == 2
        for ax in axes:
            first, second = ax.lines
            assert first.get_color() == second.get_color()
            assert first.get_linestyle() != second.get_linestyle()
            for line in ax.lines:
                np.testing.assert_equal(line.get_xdata(), [0, 0.5, 1])
                if ax.get_ylabel() == "Water level (m)":
                    np.testing.assert_equal(line.get_ydata(), [100, np.nan, 102])
                    assert "dry=1/3" in str(line.get_label())
                    assert line.get_marker() == ("o" if line is first else "s")
                else:
                    np.testing.assert_equal(line.get_ydata(), [-1, -99999, 0])


def test_missing_categorical_aep_is_labelled(plotter: ModuleType) -> None:
    source = sample_frame().drop(columns="aep_numeric")
    source["aep_text"] = pd.Categorical(["1%"] * 4 + [None] * 4)
    assert plotter.build_scenario_labels(source).iloc[-1].startswith("AEP=Unknown")
    plotter.plot_timeseries(source)


@pytest.mark.parametrize("missing", ["site", "run", "measurement"])
def test_partial_comparisons_refused_before_plotting(
    plotter: ModuleType, monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    source = sample_frame()
    monkeypatch.setattr(plotter, "PLOT_LOCATIONS", ["L1", "L2"])
    second = source.assign(Location="L2")
    if missing == "site":
        second = second.loc[second["internalName"] == "R_A"]
    elif missing == "run":
        monkeypatch.setattr(plotter, "EXPECTED_RUNS", {"R_A", "R_B", "R_C"})
    else:
        second = second.loc[(second["internalName"] == "R_A") | (second["Type"] == "Flow")]
    combined = pd.concat([source, second], ignore_index=True)
    with patch.object(plotter, "_new_plot_figure") as create, pytest.raises(ValueError, match=r"R_[BC]"):
        plotter.plot_timeseries(combined)
    create.assert_not_called()
    if missing == "site":
        monkeypatch.setattr(plotter, "LOCATION_FILTER", {"L1", "L2"})
        with pytest.raises(ValueError, match=r"LOCATION_FILTER.*R_B"):
            plotter.select_po_dataframe(combined)


def test_location_filter_cannot_hide_an_entire_selected_run(
    plotter: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for run, location in (("R_A", "L1"), ("R_B", "L2")):
        (tmp_path / f"{run}_01.0p_060m_TP01_PO.csv").write_text(
            f"Index,Time,Flow\nIndex,Time,{location}\n0,0,1\n1,1,2\n", encoding="utf-8"
        )
    monkeypatch.setattr(plotter, "TUFLOW_RESULTS_ROOT", tmp_path)
    monkeypatch.setattr(plotter, "FILE_PATTERN", "*_PO.csv")
    monkeypatch.setattr(plotter, "PARQUET_PATH", tmp_path / "cache.parquet")
    monkeypatch.setattr(plotter, "LOAD_FROM_PARQUET", False)
    monkeypatch.setattr(plotter, "LOCATION_FILTER", {"L1"})
    with pytest.raises(RuntimeError, match="R_B"):
        plotter.load_po_dataframe()
    assert not plotter.PARQUET_PATH.exists()
    monkeypatch.setattr(plotter, "INTERNAL_NAME_FILTER", "R_A")
    assert len(plotter.load_po_dataframe()) == 2
