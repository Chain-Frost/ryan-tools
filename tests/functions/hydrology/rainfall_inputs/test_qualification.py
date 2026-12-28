from dataclasses import replace
from datetime import date
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import pytest

from ryan_library.functions.hydrology.rainfall_inputs import (
    Event,
    IFDContext,
    IFDRow,
    Location,
    Receipt,
    check_adjustments,
    normalize_ifd,
    read_arr_bom_point,
    verify_receipts,
)

FIXTURE = Path(__file__).parents[3] / "fixtures" / "rainfall-inputs" / "synthetic-arr.json"
AS_OF = date(2026, 12, 3)
LOCATION = Location(-30, 120, "EPSG:4283", "point")
CONTEXT = IFDContext(
    "BoM2016", "AllIFDDatasets/BoM IFD Depths", "2016", "2026v1", "mm", "1961-1990", False, "point", LOCATION
)
EVENT = Event(30, 1, "AEP_percent")
ROW = IFDRow(EVENT, 24, "mm")


def receipt(path: Path = FIXTURE) -> Receipt:
    return Receipt(
        "IFD",
        CONTEXT.source_key,
        "2016",
        "2026v1",
        "https://example.invalid",
        "synthetic",
        LOCATION,
        date(2026, 12, 1),
        date(2026, 12, 1),
        sha256(path.read_bytes()).hexdigest(),
        "synthetic-reader v1",
        ("Synthetic testing only",),
        "mm",
        True,
    )


def normalize(
    rows: list[IFDRow],
    *,
    source: Receipt | None = None,
    path: Path = FIXTURE,
    actual: IFDContext = CONTEXT,
    required: IFDContext = CONTEXT,
    events: tuple[Event, ...] = (EVENT,),
    reference_only: bool = False,
):
    return normalize_ifd(
        rows,
        source or receipt(path),
        path,
        actual=actual,
        required=required,
        events=events,
        as_of=AS_OF,
        max_age_days=30,
        reference_only=reference_only,
    )


def test_normalization_preserves_raw_and_exact_units(tmp_path: Path) -> None:
    result = normalize([IFDRow(Event(60, 1, "AEP_percent"), 40, "mm"), ROW])
    assert result.rows == (ROW,)
    assert result.rows[0].depth_mm == 24
    assert result.rows[0].intensity_mm_per_hour == 48
    output = tmp_path / "manifest.json"
    digest = result.write_manifest(output)
    assert digest == sha256(output.read_bytes()).hexdigest()
    assert "input_checks_passed_not_engineering_approved" in output.read_text()
    assert receipt().raw_sha256 in output.read_text()
    other = tmp_path / "repeat.json"
    assert result.write_manifest(other) == digest
    with pytest.raises(FileExistsError):
        result.write_manifest(output)
    assert sha256(output.read_bytes()).hexdigest() == digest


def test_legacy_bom_worked_example() -> None:
    # Independent expected: published 182 mm/h x 6/60 h = 18.2 mm.
    path = FIXTURE.with_name("bathurst-worked-example.json")
    point = Location(-33.4, 149.65, "EPSG:4283", "point")
    context = IFDContext(
        "ARR1987",
        "BoM/ARR87/worked-example",
        "1987",
        "published-example",
        "mm/h",
        "historical ARR1987",
        False,
        "point",
        point,
    )
    source = replace(
        receipt(path),
        source_key=context.source_key,
        data_version="1987",
        provider_version="published-example",
        location=point,
        retrieved_on=None,
        source_url="https://www.bom.gov.au/water/designRainfalls/ifd-arr87/howtoIFDTool.shtml",
        assumptions=("Transcribed published result; CRS assumed, no retrieval timestamp",),
        units="mm/h",
        location_verified=False,
    )
    event = Event(6, 100, "ARI_year")
    result = normalize(
        [IFDRow(event, 182, "mm/h")],
        source=source,
        path=path,
        actual=context,
        required=context,
        events=(event,),
        reference_only=True,
    )
    assert result.rows[0].depth_mm == pytest.approx(18.2, abs=1e-12)
    assert result.manifest()["status"] == "reference_only"
    with pytest.raises(ValueError, match="Missing exact"):
        normalize(
            [IFDRow(event, 182, "mm/h")],
            source=source,
            path=path,
            actual=context,
            required=context,
            events=(Event(6, 1, "AEP_percent"),),
            reference_only=True,
        )


@pytest.mark.parametrize(
    "events",
    [
        (),
        (EVENT, EVENT),
        (Event(60, 1, "AEP_percent"),),
        (Event(30, 10, "AEP_percent"),),
        (Event(30, 100, "ARI_year"),),
    ],
)
def test_event_request_rejects_missing_or_duplicate(events: tuple[Event, ...]) -> None:
    with pytest.raises(ValueError):
        normalize([ROW], events=events)


def test_duplicate_and_empty_input() -> None:
    with pytest.raises(ValueError, match="Duplicate source"):
        normalize([ROW, ROW])
    with pytest.raises(ValueError, match="Empty IFD"):
        normalize([])


@pytest.mark.parametrize("value", [0, -1, float("inf"), float("nan")])
def test_bad_rainfall(value: float) -> None:
    with pytest.raises(ValueError):
        IFDRow(EVENT, value, "mm")


def test_wrong_unit_even_if_valid_unit() -> None:
    with pytest.raises(ValueError, match="Source unit"):
        normalize([IFDRow(EVENT, 24, "mm/h")])


@pytest.mark.parametrize(("duration", "frequency"), [(0, 1), (-1, 1), (30, 0), (30, 101), (30, float("nan"))])
def test_event_bounds(duration: int, frequency: float) -> None:
    with pytest.raises(ValueError):
        Event(duration, frequency, "AEP_percent")


def test_stale_unknown_future_and_hash(tmp_path: Path) -> None:
    source = receipt()
    with pytest.raises(ValueError, match="Stale"):
        normalize([ROW], source=replace(source, retrieved_on=date(2025, 1, 1)))
    with pytest.raises(ValueError, match="Unknown retrieval"):
        normalize([ROW], source=replace(source, retrieved_on=None))
    assert normalize([ROW], source=replace(source, retrieved_on=None), reference_only=True).reference_only
    with pytest.raises(ValueError, match="future"):
        normalize([ROW], source=replace(source, received_on=date(2026, 12, 4)))
    changed = tmp_path / "changed"
    changed.write_text("different")
    with pytest.raises(ValueError, match="SHA-256"):
        normalize([ROW], source=source, path=changed)
    with pytest.raises(FileNotFoundError):
        normalize([ROW], source=source, path=tmp_path / "missing")


def test_context_mismatch_and_adjustment_guard() -> None:
    with pytest.raises(ValueError, match="differs"):
        normalize([ROW], required=replace(CONTEXT, data_version="2013"))
    with pytest.raises(ValueError, match="receipt"):
        normalize([ROW], source=replace(receipt(), provider_version="unknown"))
    check_adjustments(CONTEXT, apply_climate=True, apply_arf=True)
    adjusted = replace(CONTEXT, product="ARR_current", climate_basis="2030 SSP2", climate_adjusted=True)
    with pytest.raises(ValueError, match="Duplicate climate"):
        check_adjustments(adjusted, apply_climate=True, apply_arf=False)
    area = replace(LOCATION, role="catchment", geometry_sha256="a" * 64)
    areal = replace(adjusted, location=area, spatial_basis="arf_adjusted")
    with pytest.raises(ValueError, match="Duplicate ARF"):
        check_adjustments(areal, apply_climate=False, apply_arf=True)
    check_adjustments(replace(areal, spatial_basis="catchment_mean_point_depth"), apply_climate=False, apply_arf=True)
    with pytest.raises(ValueError, match="Native"):
        replace(CONTEXT, climate_basis="2030")


def test_missing_ancillary_versions_and_duplicates() -> None:
    source = replace(receipt(), dataset="StormLosses")
    required = {"StormLosses": (source.source_key, "2016", "2026v1", "mm")}
    assert verify_receipts([(source, FIXTURE)], required, location=LOCATION, as_of=AS_OF, max_age_days=30) == (source,)
    with pytest.raises(ValueError, match="Missing required"):
        verify_receipts([], required, location=LOCATION, as_of=AS_OF, max_age_days=30)
    with pytest.raises(ValueError, match="Duplicate"):
        verify_receipts(
            [(source, FIXTURE), (source, FIXTURE)], required, location=LOCATION, as_of=AS_OF, max_age_days=30
        )
    with pytest.raises(ValueError, match="version"):
        verify_receipts(
            [(source, FIXTURE)],
            {"StormLosses": (source.source_key, "2016", "old", "mm")},
            location=LOCATION,
            as_of=AS_OF,
            max_age_days=30,
        )


def test_arr_adapter_calls_existing_reader(monkeypatch: pytest.MonkeyPatch) -> None:
    # Test boundary only; numerical provider test is separate, against actual Ryan Tools.
    from ryan_library.functions.hydrology.rainfall_inputs import qualification

    class Table:
        durations_min = (30,)
        aeps_percent = (1.0,)

        def depth(self, duration_min: int, aep_percent: float) -> float:
            assert (duration_min, aep_percent) == (30, 1)
            return 24

    def parse(raw: bytes, point: object, source: object) -> Table:
        assert raw == FIXTURE.read_bytes()
        assert point is not None
        assert source is not None
        return Table()

    def record_args(*args: object) -> tuple[object, ...]:
        return args

    def fake_import(name: str) -> SimpleNamespace:
        assert name == "ryan_hydrology.functions.hydrology.spatial_ifd"
        return SimpleNamespace(Point=record_args, IFDSource=record_args, parse_ifd=parse)

    monkeypatch.setattr(qualification, "import_module", fake_import)
    result = read_arr_bom_point(FIXTURE, receipt(), CONTEXT, (EVENT,), as_of=AS_OF, max_age_days=30)
    assert result.rows[0].depth_mm == 24


def test_invalid_provider_response_before_import(tmp_path: Path) -> None:
    for raw in ('{"datahub_version":"older"}', "not json", "[]"):
        path = tmp_path / "response.json"
        path.write_text(raw)
        with pytest.raises(ValueError):
            read_arr_bom_point(path, receipt(path), CONTEXT, (EVENT,), as_of=AS_OF, max_age_days=30)


def test_reference_only_location_and_units() -> None:
    source = replace(receipt(), location_verified=False)
    with pytest.raises(ValueError, match="Unqualified sampling"):
        normalize([ROW], source=source)
    assert normalize([ROW], source=source, reference_only=True).reference_only
    with pytest.raises(ValueError, match="receipt unit"):
        normalize([ROW], source=replace(receipt(), units="mm/h"))
    with pytest.raises(ValueError, match="climate-adjusted"):
        replace(CONTEXT, product="ARR_current", climate_basis="2030 SSP2")


def test_receipt_unit_alias_preserves_original_depth_declaration() -> None:
    source = replace(receipt(), units="millimetre")
    result = normalize([ROW], source=source)
    assert result.receipt.units == "millimetre"
    assert result.rows == (ROW,)
    assert result.rows[0].depth_mm == 24
    assert result.rows[0].intensity_mm_per_hour == 48
    for invalid in ("cm", "mm/h", "unknown"):
        with pytest.raises(ValueError, match="receipt unit"):
            normalize([ROW], source=replace(source, units=invalid))


def test_ancillary_receipts_same_scale_aliases_do_not_change_identity() -> None:
    source = replace(receipt(), dataset="StormLosses", units="millimeter")
    required = {"StormLosses": (source.source_key, "2016", "2026v1", "mm")}
    result = verify_receipts([(source, FIXTURE)], required, location=LOCATION, as_of=AS_OF, max_age_days=30)
    assert result == (source,)
    with pytest.raises(ValueError, match="unit mismatch"):
        verify_receipts(
            [(replace(source, units="cm"), FIXTURE)],
            required,
            location=LOCATION,
            as_of=AS_OF,
            max_age_days=30,
        )
