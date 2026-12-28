"""Verify explicitly labelled boundary inputs against canonical regional values."""

import csv
import json
from dataclasses import asdict, replace
from pathlib import Path

import pytest

from ryan_library.functions.hydrology import leinster_screening as gf
from ryan_library.functions.hydrology.regional_flow import methods as pilbara
from ryan_library.functions.hydrology.regional_schema import InputConversion
from ryan_library.functions.hydrology.units import Quantity
from ryan_library.orchestrators.hydrology.regional_batch import pilbara_sites
from ryan_library.orchestrators.hydrology.regional_flow_workflow import (
    CatchmentColumn,
    read_catchments,
    rffe_request,
    run_workflow,
)

from .test_batch import SOURCE
from .test_inputs import NO_SLOPE, SITE

COLUMNS = {
    "area_km2": CatchmentColumn("area_ha", "ha", "Survey data dictionary"),
    "mainstream_length_km": CatchmentColumn("mainstream_length_m", "m", "Survey data dictionary"),
    "eas_m_per_km": CatchmentColumn("channel_slope_pct", "%", "Equal-area slope survey"),
    "mar_mm": CatchmentColumn("mean_rainfall_cm", "cm/year", "Climatology table"),
    "rain_12h_50ari_mm": CatchmentColumn("rain_12h_cm", "cm", "Historical design rainfall table"),
}


def _write_row(path: Path, row: dict[str, str]) -> Path:
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(row))
        writer.writeheader()
        writer.writerow(row)
    return path


def test_pilbara_conversion_preserves_calculation_and_provenance(tmp_path: Path) -> None:
    baseline = read_catchments(SOURCE)[0]
    supplied = dict(baseline.values)
    for field, value in zip(COLUMNS, ("100000", "50000", "0.2", "30", "19"), strict=True):
        supplied[COLUMNS[field].header] = value
        del supplied[field]
    alternative = _write_row(tmp_path / "alternate.csv", supplied)
    catchment = pilbara_sites(alternative, columns=COLUMNS)[0].inputs.pilbara_site
    assert catchment is not None
    for field in COLUMNS:
        assert catchment.number(field) == baseline.number(field)
    for method in pilbara.METHODS:
        assert pilbara.calculate(catchment, method) == pilbara.calculate(baseline, method)
    assert rffe_request(catchment) == rffe_request(baseline)
    assert catchment.input_conversions["area_km2"] == InputConversion(
        "100000", "ha", 1000, "km²", "Survey data dictionary", "area_ha"
    )

    output = tmp_path / "result"
    run_workflow(alternative, output, columns=COLUMNS)
    traced = json.loads((output / "calculation_records.json").read_text(encoding="utf-8"))
    assert traced[0]["input_conversions"] == {
        key: asdict(conversion) for key, conversion in catchment.input_conversions.items()
    }
    assert traced[0]["input"] == catchment.values
    published = read_catchments(output / "catchments.csv")[0]
    assert published.values == catchment.values
    assert published.input_conversions == {}
    with pytest.raises(ValueError, match="expected exactly these headers"):
        read_catchments(alternative)


@pytest.mark.parametrize("value", ["NaN", "120 ha", "120,000", "1_000", "1e-999", "1e309"])
def test_invalid_alternate_value(tmp_path: Path, value: str) -> None:
    row = dict(read_catchments(SOURCE)[0].values)
    del row["area_km2"]
    row["area_ha"] = value
    source = _write_row(tmp_path / "alternate.csv", row)
    catchment = read_catchments(source, columns={"area_km2": COLUMNS["area_km2"]})[0]
    with pytest.raises(pilbara.InputError, match="area_km2: invalid area_ha") as exc:
        catchment.number("area_km2")
    assert exc.value.code == "INVALID_INPUT"
    assert pilbara.calculate(catchment, pilbara.METHODS[0]).status == "INVALID_INPUT"
    conversion = catchment.input_conversions["area_km2"]
    assert conversion.supplied_value == value
    assert conversion.effective_value is None
    assert conversion.error


def test_alternate_column_conflicts_and_missing_values(tmp_path: Path) -> None:
    row = dict(read_catchments(SOURCE)[0].values)
    row["area_ha"] = ""
    source = _write_row(tmp_path / "alternate.csv", row)
    with pytest.raises(ValueError, match="expected exactly these headers"):
        read_catchments(source, columns={"area_km2": COLUMNS["area_km2"]})
    del row["area_km2"]
    _write_row(source, row)
    columns = {"area_km2": COLUMNS["area_km2"]}
    result = read_catchments(source, columns=columns)[0]
    assert result.values["area_km2"] == ""
    assert result.input_conversions == {}
    row["area_ha"] = "0"
    _write_row(source, row)
    result = read_catchments(source, columns=columns)[0]
    assert result.number("area_km2") == 0
    assert result.input_conversions["area_km2"].supplied_value == "0"

    with pytest.raises(ValueError, match="source reference"):
        read_catchments(source, columns={"area_km2": CatchmentColumn("area_ha", "ha", "")})
    with pytest.raises(ValueError, match="Incompatible units"):
        read_catchments(source, columns={"mar_mm": CatchmentColumn("annual_rain", "mm", "label")})


def test_invalid_alternate_length_holds_only_the_dependent_method(tmp_path: Path) -> None:
    row = dict(read_catchments(SOURCE)[0].values)
    del row["mainstream_length_km"]
    row["mainstream_length_m"] = "50-60"
    source = _write_row(tmp_path / "alternate.csv", row)
    output = tmp_path / "result"
    run_workflow(source, output, columns={"mainstream_length_km": COLUMNS["mainstream_length_km"]})
    traced = json.loads((output / "calculation_records.json").read_text(encoding="utf-8"))
    first, second = traced
    assert first["status"] == "INVALID_INPUT"
    assert first["flows_m3s_by_ari"] == {}
    assert second["flows_m3s_by_ari"]["20"] > 0
    assert any("SUPPLEMENTARY_INPUT_INVALID" in warning for warning in second["warnings"])
    for record in traced:
        evidence = record["input_conversions"]["mainstream_length_km"]
        assert evidence["supplied_value"] == "50-60"
        assert evidence["effective_value"] is None


def _leinster(area: Quantity, eas: Quantity | None = None) -> gf.Review:
    return gf.Review.from_quantities(
        SITE.catchment_id,
        area=area,
        mainstream_length=Quantity(2500, "m"),
        geometry_reference=SITE.geometry_reference,
        region=SITE.region,
        physical_class=SITE.physical_class,
        physical_reference=SITE.physical_reference,
        eas=eas,
        slope_method=SITE.slope_method if eas else "",
        slope_reference=SITE.slope_reference if eas else "",
        missing_slope_reason="" if eas else NO_SLOPE.missing_slope_reason,
    )


def test_leinster_converted_values_match_canonical_review() -> None:
    review = _leinster(Quantity(200, "ha"), Quantity(0.8, "%"))
    assert replace(review, input_conversions={}) == SITE
    assert review.input_conversions["eas_m_per_km"] == InputConversion(0.8, "%", 8, "m/km", SITE.slope_reference)
    converted = gf.screen(review, gf.SLOPE, 20)
    canonical = gf.screen(SITE, gf.SLOPE, 20)
    assert replace(converted, review=SITE) == canonical

    no_slope = _leinster(Quantity(200, "ha"))
    assert replace(no_slope, input_conversions={}) == NO_SLOPE
    assert "eas_m_per_km" not in no_slope.input_conversions
    assert gf.screen(no_slope, gf.NO_SLOPE, 20).findings == ("METHOD_NOT_QUALIFIED",)


@pytest.mark.parametrize("invalid", [Quantity(2, "km"), Quantity(True, "ha"), Quantity(float("inf"), "ha")])
def test_leinster_rejects_invalid_quantities(invalid: Quantity) -> None:
    with pytest.raises(ValueError, match="area_km2"):
        _leinster(invalid)
