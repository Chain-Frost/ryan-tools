"""Regression checks for interval rainfall conversion to RORB STM."""

from decimal import Decimal
from pathlib import Path

import pytest
from pyrorb import rorb_codec
from pyrorb.tuflow_rainfall import export_tuflow_rainfall

from ryan_library.functions.RORB.storm_files import (
    ConversionError,
    RainfallSeries,
    build_stm,
    infer_model_name,
    infer_output_details,
    output_filename,
    read_rainfall_series,
    write_stm,
)


def rainfall_csv(path: Path, times: list[float], values: list[float]) -> Path:
    body = "Event ID,RF\nTime (hour),TP07_2030_SSP3-7.0\n"
    body += "".join(f"{t},{v}\n" for t, v in zip(times, values, strict=True))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


@pytest.fixture
def pyrorb_trial_out(tmp_path: Path) -> Path:
    source = tmp_path / "trial.out"
    source.write_text(
        "RORBWin Output File\n"
        "Program version 6.52\n"
        "Vector file : trial.catg\n"
        "Time increment (hours)= 0.25\n"
        "Rainfall times: 0 4\n"
        "Rainfall, mm, in time inc. following time shown\n"
        " Time Sub-\n Catch Area\n Incs ment X\n\n"
        "0 0 1\n1 5 2\n2 0 0\n3 3 1\n\n"
        "Tot. 8 4\nPluvi. ref. no. 1\n\n"
        "Rainfall-excess, mm, in time inc. following time shown\n"
        " Time Sub-\n Catch Area\n Incs ment X\n\n"
        "0 0 0\n1 2 2\n2 0 0\n3 0 0\n\n"
        "Tot. 2 2\n\nRouting results:\n",
        encoding="utf-8",
    )
    return source


def test_pyrorb_raw_gross_export_preserves_clock_depth_and_interval_order(pyrorb_trial_out: Path) -> None:
    csv_path = pyrorb_trial_out.with_suffix(".csv")
    receipt = export_tuflow_rainfall(pyrorb_trial_out, csv_path, kind="gross", columns=("Subarea_X_mm", "Catchment_mm"))
    assert receipt.trailing_zero_added
    assert receipt.totals_mm == receipt.reported_totals_mm == (4, 8)
    header, *rows = csv_path.read_text(encoding="utf-8").splitlines()
    assert header == "Time_hours,Subarea_X_mm,Catchment_mm"
    assert [[Decimal(cell) for cell in row.split(",")] for row in rows] == [
        [0, 0, 0],
        [Decimal("0.25"), 1, 0],
        [Decimal("0.50"), 2, 5],
        [Decimal("0.75"), 0, 0],
        [1, 1, 3],
        [Decimal("1.25"), 0, 0],
    ]

    with pytest.raises(ConversionError, match="requires confirmation of gross rainfall"):
        read_rainfall_series(csv_path, "Catchment_mm", terminal_zero="drop")
    with pytest.raises(ConversionError, match="use --terminal-zero keep or drop"):
        read_rainfall_series(csv_path, "Catchment_mm", gross_rainfall=True)

    series = read_rainfall_series(csv_path, "Catchment_mm", terminal_zero="drop", gross_rainfall=True)
    assert series == RainfallSeries("Catchment_mm", 0.25, (0, 5, 0, 3))
    assert series.depth_mm == 8
    model = rorb_codec.parse_direct_design_stm(build_stm("QA", series).encode("utf-8")).model
    assert model.timestep_hours == Decimal("0.25")
    assert model.interval_depths_mm == (0, 5, 0, 3)
    assert model.finish_increment == 4


@pytest.mark.parametrize("dry_last", [False, True])
def test_pyrorb_named_duration_distinguishes_tail_from_dry_last_interval(
    pyrorb_trial_out: Path, dry_last: bool
) -> None:
    if dry_last:
        content = pyrorb_trial_out.read_text(encoding="utf-8")
        pyrorb_trial_out.write_text(content.replace("3 3 1", "3 0 0").replace("Tot. 8 4", "Tot. 5 3"), encoding="utf-8")
    csv_path = pyrorb_trial_out.with_name("QA_RF_01.00p00060m.csv")
    receipt = export_tuflow_rainfall(pyrorb_trial_out, csv_path, kind="gross", columns=("Catchment_mm",))
    assert receipt.trailing_zero_added == (not dry_last)
    expected = (0, 5, 0, 0 if dry_last else 3)
    series = read_rainfall_series(csv_path, "Catchment_mm", gross_rainfall=True)
    assert series.values == expected
    assert series.depth_mm == sum(expected)
    if dry_last:
        unnamed = csv_path.rename(csv_path.with_name("trial.csv"))
        series = read_rainfall_series(unnamed, "Catchment_mm", terminal_zero="keep", gross_rainfall=True)
        assert series.values == expected


def test_pyrorb_excess_export_cannot_supply_gross_confirmation(pyrorb_trial_out: Path) -> None:
    csv_path = pyrorb_trial_out.with_name("excess.csv")
    receipt = export_tuflow_rainfall(pyrorb_trial_out, csv_path, kind="excess", columns=("Catchment_mm",))
    assert not receipt.trailing_zero_added
    assert receipt.totals_mm == (2,)
    assert csv_path.read_text(encoding="utf-8").splitlines()[0] == "Time_hours,Catchment_mm"
    with pytest.raises(ConversionError, match="Verify the PyRORB export kind"):
        read_rainfall_series(csv_path, "Catchment_mm", terminal_zero="keep")


@pytest.mark.parametrize(
    ("header", "column", "message"),
    [
        ("Time_minutes,Catchment_mm", "Catchment_mm", "No rainfall header"),
        ("Time_hours,Time (minutes),Catchment_mm", "Catchment_mm", "Ambiguous rainfall time headers"),
        ("Time_hours,Time [minutes],Catchment_mm", "Catchment_mm", "Ambiguous rainfall time headers"),
        ("Time_hours,Catchment_mm\nTime (hours),Catchment_mm", "Catchment_mm", "multiple header rows"),
        ("Time_hours,Catchment_mm,catchment_MM", "Catchment_mm", "Ambiguous or invalid rainfall column"),
        ("Time_hours,Catchment_in", "Catchment_in", "requires a PyRORB depth column"),
        ("Time_hours,Subarea_X_mm", "Catchment_mm", "Rainfall column .* not found"),
    ],
)
def test_rejects_ambiguous_headers_and_unsupported_units(
    tmp_path: Path, header: str, column: str, message: str
) -> None:
    path = tmp_path / "trial.csv"
    path.write_text(f"{header}\n0,0\n0.25,5\n", encoding="utf-8")
    with pytest.raises(ConversionError, match=message):
        read_rainfall_series(path, column, gross_rainfall=True)


def test_pyrorb_does_not_drop_small_positive_final_depth(tmp_path: Path) -> None:
    path = tmp_path / "trial.csv"
    path.write_text("Time_hours,Catchment_mm\n0,0\n0.25,5\n0.5,0.0000000000001\n", encoding="utf-8")
    with pytest.raises(ConversionError, match="non-zero terminal"):
        read_rainfall_series(path, "Catchment_mm", gross_rainfall=True, terminal_zero="drop")


def test_legacy_unnamed_rainfall_preserves_a_dry_final_interval(tmp_path: Path) -> None:
    path = tmp_path / "ordinary.csv"
    path.write_text("Event ID,RF\nTime (hours),TP07\n0,0\n0.25,5\n0.50,0\n", encoding="utf-8")
    assert read_rainfall_series(path, "TP07").values == (5, 0)


def test_manual_first_ordinate_is_first_rainfall_interval(tmp_path: Path) -> None:
    path = rainfall_csv(tmp_path / "GD08_RF_01.00p00120m.CSV", [0, 1, 2], [0, 5, 10])
    series = read_rainfall_series(path, "TP07_2030_SSP3-7.0")
    assert series.values == (5, 10)
    assert series.depth_mm == 15
    storm = build_stm("MLGD", series, 200)
    assert "\n0,2\nPluviograph 1\n5\n10\n-99\n" in storm
    assert "\n0,3\nPluviograph" not in storm


def test_auto_removes_only_extra_zero_after_named_duration(tmp_path: Path) -> None:
    path = rainfall_csv(tmp_path / "GD08_RF_01.00p00120m.CSV", [0, 1, 2, 3], [0, 5, 10, 0])
    assert read_rainfall_series(path, "TP07_2030_SSP3-7.0").values == (5, 10)
    assert read_rainfall_series(path, "TP07_2030_SSP3-7.0", terminal_zero="keep").values == (5, 10, 0)


def test_keeps_terminal_zero_within_named_duration(tmp_path: Path) -> None:
    path = rainfall_csv(tmp_path / "GD08_RF_01.00p00120m.CSV", [0, 1, 2], [0, 5, 0])
    assert read_rainfall_series(path, "TP07_2030_SSP3-7.0").values == (5, 0)


def test_interior_zeros_are_not_trimmed(tmp_path: Path) -> None:
    path = rainfall_csv(tmp_path / "GD08_RF_01.00p00240m.CSV", [0, 1, 2, 3, 4, 5], [0, 5, 0, 0, 10, 0])
    series = read_rainfall_series(path, "TP07_2030_SSP3-7.0")
    assert series.values == (5, 0, 0, 10)
    assert len(series.values) == 4
    assert series.depth_mm == 15


@pytest.mark.parametrize("zero_depth", [0.01, -0.01])
def test_nonzero_time_zero_rejected(tmp_path: Path, zero_depth: float) -> None:
    path = rainfall_csv(tmp_path / "input.csv", [0, 1], [zero_depth, 5])
    with pytest.raises(ConversionError, match=r"time-zero|negative"):
        read_rainfall_series(path, "TP07_2030_SSP3-7.0")


def test_negative_interval_rejected(tmp_path: Path) -> None:
    path = rainfall_csv(tmp_path / "input.csv", [0, 1], [0, -5])
    with pytest.raises(ConversionError, match="negative rainfall"):
        read_rainfall_series(path, "TP07_2030_SSP3-7.0")


def test_irregular_timing_rejected(tmp_path: Path) -> None:
    path = rainfall_csv(tmp_path / "input.csv", [0, 1, 2.5], [0, 5, 5])
    with pytest.raises(ConversionError, match="Irregular"):
        read_rainfall_series(path, "TP07_2030_SSP3-7.0")


def test_extra_nonzero_after_named_duration_rejected(tmp_path: Path) -> None:
    path = rainfall_csv(tmp_path / "GD08_RF_01.00p00120m.CSV", [0, 1, 2, 3], [0, 5, 10, 1])
    with pytest.raises(ConversionError, match="non-zero"):
        read_rainfall_series(path, "TP07_2030_SSP3-7.0")


def test_named_duration_mismatch_can_be_explicitly_overridden(tmp_path: Path) -> None:
    path = rainfall_csv(tmp_path / "GD08_RF_01.00p00120m.CSV", [0, 1, 2, 3, 4], [0, 5, 10, 0, 0])
    with pytest.raises(ConversionError, match="duration"):
        read_rainfall_series(path, "TP07_2030_SSP3-7.0")
    assert read_rainfall_series(path, "TP07_2030_SSP3-7.0", terminal_zero="keep").values == (5, 10, 0, 0)


def test_drop_requires_terminal_zero(tmp_path: Path) -> None:
    path = rainfall_csv(tmp_path / "input.csv", [0, 1], [0, 5])
    with pytest.raises(ConversionError, match="non-zero terminal"):
        read_rainfall_series(path, "TP07_2030_SSP3-7.0", terminal_zero="drop")


def test_no_rainfall_intervals_after_drop_rejected(tmp_path: Path) -> None:
    path = rainfall_csv(tmp_path / "input.csv", [0, 1], [0, 0])
    with pytest.raises(ConversionError, match="No rainfall intervals"):
        read_rainfall_series(path, "TP07_2030_SSP3-7.0", terminal_zero="drop")


def test_filename_normalisation_and_existing_tp_parser(tmp_path: Path) -> None:
    path = tmp_path / "GD08_RF_01.00p01440m.CSV"
    assert infer_output_details(path, "TP07_2030_SSP3-7.0") == ("GD08", "01p", "1440", "tp07")
    assert output_filename(path, "TP07_2030_SSP3-7.0") == "Storm_GD08_01p_1440m_tp07.stm"
    with pytest.raises(ConversionError):
        output_filename(path, "TP07_2030_SSP3-7.0", override="C:\\escape.stm")


def test_model_name_ancestor(tmp_path: Path) -> None:
    path = tmp_path / "TUFLOW_MLGD" / "bc_dbase" / "GD08" / "rf_inflow" / "storm.CSV"
    assert infer_model_name(path) == "MLGD"


def test_run_increment_bounds() -> None:
    series = RainfallSeries("TP01", 0.5, (5.0, 10.0))
    for requested in (1, 2001):
        with pytest.raises(ConversionError):
            build_stm("MLGD", series, requested)
    assert "\n0.5,2000,1,1,0,-99\n" in build_stm("MLGD", series, 2000)


def test_stm_writer_wont_overwrite(tmp_path: Path) -> None:
    output = tmp_path / "storm.stm"
    write_stm(output, "first\n")
    with pytest.raises(ConversionError, match="exists"):
        write_stm(output, "second\n")
    assert output.read_text(encoding="utf-8") == "first\n"
    write_stm(output, "second\n", overwrite=True)
    assert output.read_text(encoding="utf-8") == "second\n"


def test_long_storm_needs_sufficient_run_increments(tmp_path: Path) -> None:
    # 72 hours at 15-minute timesteps: 288 actual intervals, excluding t=0.
    count = 288
    path = rainfall_csv(
        tmp_path / "GD08_RF_01.00p04320m.CSV",
        [index * 0.25 for index in range(count + 1)],
        [0.0, *([1.0] * count)],
    )
    series = read_rainfall_series(path, "TP07_2030_SSP3-7.0")
    assert len(series.values) == count
    assert series.depth_mm == 288.0
    with pytest.raises(ConversionError, match="shorter than rainfall"):
        build_stm("MLGD", series)
    output = build_stm("MLGD", series, run_increments=400)
    assert "\n0.25,400,1,1,0,-99\n" in output
    assert "\n0,288\nPluviograph 1\n" in output
    assert output.split("Pluviograph 1\n", 1)[1].splitlines() == ["1"] * count + ["-99"]


def test_writer_rechecks_target_after_directory_creation(tmp_path: Path) -> None:
    """Passing the output root prevents a linked leaf from being overwritten."""
    output_root = tmp_path / "output"
    output_root.mkdir()
    destination = output_root / "result.stm"
    original = output_root / "existing.stm"
    original.write_text("protected", encoding="utf-8")
    try:
        destination.symlink_to(original)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"Creating symbolic links is unavailable: {exc}")
    with pytest.raises(ConversionError, match="symbolic link"):
        write_stm(destination, "new contents\n", overwrite=True, output_root=output_root)
    assert original.read_text(encoding="utf-8") == "protected"


def test_direct_codec_preserves_legacy_ordinary_bytes() -> None:
    series = RainfallSeries("TP01", 1.0, (5.0, 0.0, 10.0))
    assert build_stm("MLGD", series, 200) == (
        "MLGD\nDESIGN\n"
        "C time increment (hours), run increments, bursts, pluviographs, uniform flag\n"
        "1.0,200,1,1,0,-99\n"
        "C start and finish increment of the single rainfall burst\n"
        "0,3\nPluviograph 1\n5\n0\n10\n-99\n"
    )


def test_direct_codec_preserves_rounded_interval_values_and_clock() -> None:
    series = RainfallSeries("TP01", 1 / 12, (0.0, 1e-6, 1.234567890123, 1e10, -0.0))
    model = rorb_codec.parse_direct_design_stm(build_stm("MLGD", series, 200).encode("utf-8")).model
    expected = (Decimal(0), Decimal("0.000001"), Decimal("1.234567890"), Decimal("1e10"), Decimal(0))
    assert model.interval_depths_mm == expected
    assert sum(model.interval_depths_mm) == Decimal("10000000001.234568890")
    assert model.timestep_hours == Decimal("0.08333333333")
    assert model.start_increment == 0
    assert model.finish_increment == 5
    assert model.calculation_increments == 200


def test_direct_codec_missing_api_reports_upgrade(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delattr(rorb_codec, "serialize_direct_design_stm")
    with pytest.raises(ConversionError, match="Upgrade PyRORB"):
        build_stm("MLGD", RainfallSeries("TP01", 1.0, (5.0,)))


def test_direct_codec_title_validation_uses_conversion_error() -> None:
    with pytest.raises(ConversionError, match="title"):
        build_stm("invalid\ttitle", RainfallSeries("TP01", 1.0, (5.0,)))
