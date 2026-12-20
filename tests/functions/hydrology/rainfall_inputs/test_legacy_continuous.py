"""Fractional legacy durations: independent numerical oracles and receipt checks."""

import json
from dataclasses import replace
from datetime import date
from hashlib import sha256
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.rainfall_inputs import Event, Location, Receipt
from ryan_library.functions.hydrology.rainfall_inputs.legacy_arr87 import (
    ARR87ContinuousEvent,
    ARR87ContinuousResult,
    ARR87Curve,
    qualify_arr87_continuous_curves,
)

AS_OF = date(2026, 12, 9)
NODE = Location(-30, 120, "EPSG:4283", "point")
CURVE = ARR87Curve(100, (3.948788, -0.66752, -0.041531, 0.0086465, 0.001164, -0.00024334, -0.000033721))
EVENT = ARR87ContinuousEvent(0.125, 100, "Published coefficients; independently chosen fractional duration")


@pytest.fixture
def source(tmp_path: Path) -> tuple[Path, Receipt]:
    path = tmp_path / "coefficients.txt"
    path.write_text("Public Bathurst coefficients; synthetic receipt and node", encoding="utf-8")
    return path, Receipt(
        "ARR1987_polynomial",
        "BoM ARR87 coefficients",
        "ARR1987",
        "synthetic-v1",
        "https://www.bom.gov.au/water/designRainfalls/ifd-arr87/howtoIFDTool.shtml",
        "Reference numerical facts only",
        NODE,
        AS_OF,
        AS_OF,
        sha256(path.read_bytes()).hexdigest(),
        "synthetic test",
        ("Synthetic node and receipt, no project data",),
        "ln(mm/h) coefficients A-G; ln(hours)",
        True,
    )


def run(
    source: tuple[Path, Receipt],
    events: tuple[ARR87ContinuousEvent, ...] = (EVENT,),
    *,
    requested: Location = NODE,
    reference_only: bool = False,
) -> ARR87ContinuousResult:
    path, receipt = source
    return qualify_arr87_continuous_curves(
        [CURVE],
        receipt,
        path,
        requested=requested,
        events=events,
        required_provider_version="synthetic-v1",
        as_of=AS_OF,
        max_age_days=0,
        reference_only=reference_only,
    )


def test_fractional_polynomial_and_manifest(source: tuple[Path, Receipt], tmp_path: Path) -> None:
    # Independent 50-digit Decimal direct powers of ln(T), not the Horner evaluator.
    event = ARR87ContinuousEvent(1.234567, 100, "Synthetic continuous tc in hours")
    result = run(source, (event, EVENT))
    first, second = result.rows
    assert first.event.duration_hours == 1.234567
    assert first.event.duration_min == pytest.approx(74.07402)
    assert first.intensity_mm_per_hour == pytest.approx(44.98670378010108, rel=1e-12)
    assert first.depth_mm == pytest.approx(55.53909992568805, rel=1e-12)
    assert second.event.duration_min == 7.5
    assert second.intensity_mm_per_hour == pytest.approx(165.34365487386698, rel=1e-12)
    assert second.depth_mm == pytest.approx(20.667956859233373, rel=1e-12)
    path = tmp_path / "manifest.json"
    digest = result.write_manifest(path)
    assert digest == sha256(path.read_bytes()).hexdigest()
    assert digest == result.write_manifest(tmp_path / "copy.json")
    content = json.loads(path.read_bytes())
    assert content["frequency_kind"] == "ARI_year"
    assert content["climate_adjusted"] is False
    assert content["arf_adjusted"] is False
    assert content["records"][0]["event"]["duration_hours"] == 1.234567
    assert content["status"] == "input_checks_passed_not_engineering_approved"
    with pytest.raises(FileExistsError):
        result.write_manifest(path)


def test_integer_legacy_path_unchanged_and_modern_event_still_integer() -> None:
    expected = 181.908588514
    assert CURVE.intensity(Event(6, 100, "ARI_year")) == pytest.approx(expected, abs=5e-10, rel=0)
    assert CURVE.intensity_at_hours(0.1) == pytest.approx(expected, abs=5e-10, rel=0)
    with pytest.raises(ValueError, match="positive integer"):
        Event(7.5, 1, "AEP_percent")  # pyright: ignore[reportArgumentType]


@pytest.mark.parametrize("hours", [0.0, 0.08, 72.01, float("nan"), float("inf")])
def test_duration_gates(hours: float) -> None:
    with pytest.raises(ValueError, match="Duration"):
        ARR87ContinuousEvent(hours, 100, "Synthetic")
    with pytest.raises(ValueError, match="Duration"):
        CURVE.intensity_at_hours(hours)


def test_bounds_and_exact_ari() -> None:
    assert ARR87ContinuousEvent(5 / 60, 2, "Minimum").duration_min == 5
    assert ARR87ContinuousEvent(72, 50, "Maximum").duration_min == 4320
    assert CURVE.intensity_at_hours(72) == pytest.approx(2.329592568254129, rel=1e-12)
    for ari in (0, 3, 200):
        with pytest.raises(ValueError, match="standard ARIs"):
            ARR87ContinuousEvent(1, ari, "Synthetic")
    with pytest.raises(ValueError, match="provenance"):
        ARR87ContinuousEvent(1, 10, " ")


def test_missing_duplicate_and_wrong_node(source: tuple[Path, Receipt]) -> None:
    for events in ((), (EVENT, replace(EVENT, duration_source="Different derivation")), (replace(EVENT, ari_year=50),)):
        with pytest.raises(ValueError):
            run(source, events)
    with pytest.raises(ValueError, match="nearest"):
        run(source, requested=Location(-30.0125, 120, "EPSG:4283", "centroid"))


def test_receipt_and_reference_only(source: tuple[Path, Receipt]) -> None:
    path, receipt = source
    for altered in (
        replace(receipt, data_version="2016"),
        replace(receipt, units="mm"),
        replace(receipt, provider_version="other"),
        replace(receipt, retrieved_on=None),
        replace(receipt, location_verified=False),
    ):
        with pytest.raises(ValueError):
            run((path, altered))
    assert run((path, replace(receipt, retrieved_on=None)), reference_only=True).status == "reference_only"
    path.write_text("tampered", encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256"):
        run(source)
