from dataclasses import replace

import pytest

from ryan_library.functions.hydrology.arr1987.catalogue import METHODS
from ryan_library.functions.hydrology.arr1987.equations import index_flood
from ryan_library.functions.hydrology.arr1987.screening import Quantity, Review, candidate_methods, screen

PILBARA = "ARR1987_PILBARA_IFM"
GOLDFIELDS = "ARR1987_EASTERN_GOLDFIELDS_PRM"


def pilbara() -> Review:
    return Review(
        "SYNTHETIC",
        ("pilbara",),
        "confirmed",
        "invented map review",
        "loam",
        "confirmed",
        "invented physical review",
        "synthetic full catchment",
        "equal_area_mainstream",
        "synthetic profile",
        {
            "area_km2": Quantity(100, "km²"),
            "mainstream_length_km": Quantity(20, "km"),
            "eas_m_per_km": Quantity(2, "m/km"),
            "mar_mm": Quantity(300, "mm/year"),
        },
        "ARR1987_chart",
        "invented historical MAR reference",
        "",
        "",
        "",
    )


def statuses(review: Review, method: str = PILBARA, ari: int = 20, kind: str = "ARI_year") -> set[str]:
    record = screen(review, method, ari, kind)
    assert record.flow_m3s is None
    assert record.comparison_row()["flow_m3s"] is None
    assert "METHOD_BLOCKED" in {f.status for f in record.reasons}
    return {f.status for f in record.reasons}


def with_quantity(review: Review, field: str, value: object, unit: str) -> Review:
    return replace(review, quantities={**review.quantities, field: Quantity(value, unit)})


def test_inside_sample_still_blocked() -> None:
    result = screen(pilbara(), PILBARA, 20)
    assert result.status == "METHOD_BLOCKED"
    assert result.effective_values["length_times_eas_m"] == 40
    row = result.comparison_row()
    assert row["source_ari_years"] == 20
    assert row["nominal_aep_percent"] == 5
    assert row["aep_percent"] is None
    assert result == screen(pilbara(), PILBARA, 20)


def test_aliases_preserve_pilbara_index_flood() -> None:
    review = pilbara()
    alternate = with_quantity(with_quantity(review, "area_km2", 100, "km^2"), "mar_mm", 300, "mm/yr")
    record = screen(alternate, PILBARA, 20)
    assert record.effective_values == screen(review, PILBARA, 20).effective_values
    assert record.review.quantities["area_km2"].unit == "km^2"
    assert index_flood(alternate, PILBARA, 20) == index_flood(review, PILBARA, 20)
    invalid = screen(with_quantity(alternate, "area_km2", float("nan"), "km^2"), PILBARA, 20)
    assert "area_km2: finite number required" in {finding.reason for finding in invalid.reasons}


@pytest.mark.parametrize("ari", [2, 5, 10, 20, 50])
def test_source_events(ari: int) -> None:
    assert statuses(pilbara(), ari=ari) == {"METHOD_BLOCKED"}


@pytest.mark.parametrize("ari", [1, 3, 100, -20])
def test_unsupported_events(ari: int) -> None:
    assert "UNSUPPORTED_EVENT" in statuses(pilbara(), ari=ari)


def test_wrong_probability() -> None:
    r = screen(pilbara(), PILBARA, 20, "AEP_percent")
    assert r.source_ari_years is None
    assert r.nominal_aep_percent is None
    assert r.status == "UNSUPPORTED_EVENT"


@pytest.mark.parametrize(
    ("region_status", "regions"),
    [
        ("cross_boundary", ("pilbara", "gascoyne")),
        ("uncertain", ("pilbara",)),
        ("outside_wa", ()),
        ("confirmed", ("pilbara", "gascoyne")),
        ("confirmed", ("south_west",)),
    ],
)
def test_region_failures(region_status: str, regions: tuple[str, ...]) -> None:
    assert "UNSUITABLE_REGION" in statuses(replace(pilbara(), regions=regions, region_status=region_status))


def test_no_location_only_selection() -> None:
    assert PILBARA in candidate_methods(("pilbara",))
    assert len(candidate_methods(("pilbara", "gascoyne"))) == 4
    assert candidate_methods(("unknown",)) == ()
    assert "UNSUITABLE_PHYSICAL_CLASS" in statuses(replace(pilbara(), physical_status="uncertain"))
    assert "UNSUITABLE_PHYSICAL_CLASS" in statuses(replace(pilbara(), physical_class="sand"))


@pytest.mark.parametrize(("area", "expected"), [(40.5, False), (10000, False), (40.499, True), (10000.001, True)])
def test_pilbara_ifm_domain_intersects_table(area: float, expected: bool) -> None:
    r = with_quantity(pilbara(), "area_km2", area, "km²")
    assert ("OUTSIDE_SAMPLE" in statuses(r)) == expected


@pytest.mark.parametrize(
    ("value", "unit"),
    [
        (100, "m²"),
        (100, "ha"),
        (0, "km²"),
        (-1, "km²"),
        (float("nan"), "km²"),
        (float("inf"), "km²"),
        (True, "km²"),
        ("100", "km²"),
        (10**1000, "km²"),
    ],
)
def test_invalid_area(value: object, unit: str) -> None:
    assert "INVALID_INPUT" in statuses(with_quantity(pilbara(), "area_km2", value, unit))


def test_slope_units_and_source() -> None:
    assert "INVALID_INPUT" in statuses(with_quantity(pilbara(), "eas_m_per_km", 0.002, "m/m"))
    assert "UNSUITABLE_SLOPE" in statuses(replace(pilbara(), slope_method="endpoint"))
    assert "MISSING_INPUT" in statuses(replace(pilbara(), slope_source=""))


def test_missing_inputs_and_provenance() -> None:
    assert "MISSING_INPUT" in statuses(replace(pilbara(), quantities={}))
    assert "HISTORICAL_RAINFALL_UNVERIFIED" in statuses(replace(pilbara(), mar_basis="AGCD_1991_2020"))


@pytest.mark.parametrize(
    ("basis", "qualification"),
    [
        ("BoM2016", "input_checks_passed_not_engineering_approved"),
        ("ARR_current", "input_checks_passed_not_engineering_approved"),
        ("ARR1987", "reference_only"),
        ("ARR1987", ""),
    ],
)
def test_prm_rainfall_rejects_modern_or_unqualified(basis: str, qualification: str) -> None:
    r = replace(pilbara(), ifd_basis=basis, ifd_source="synthetic receipt", ifd_qualification=qualification)
    assert "HISTORICAL_RAINFALL_UNVERIFIED" in statuses(r, "ARR1987_PILBARA_PRM")


def test_prm_historical_handoff_not_acceptance() -> None:
    r = replace(
        pilbara(),
        ifd_basis="ARR1987",
        ifd_source="synthetic receipt",
        ifd_qualification="input_checks_passed_not_engineering_approved",
    )
    assert statuses(r, "ARR1987_PILBARA_PRM") == {"METHOD_BLOCKED"}


def test_goldfields_one_site_not_domain() -> None:
    r = replace(
        pilbara(),
        regions=("arid_interior",),
        physical_class="eastern_goldfields",
        ifd_basis="manual_historical_reviewed",
        ifd_source="invented source",
        ifd_qualification="manual_historical_reviewed",
    )
    assert "APPLICABILITY_UNVERIFIED" in statuses(r, GOLDFIELDS)
    assert not METHODS[GOLDFIELDS].sample
    assert "UNSUPPORTED_METHOD" in statuses(r, "ARR1987_EASTERN_GOLDFIELDS_IFM")


def test_unsupported_method() -> None:
    assert "UNSUPPORTED_METHOD" in statuses(pilbara(), "FLAVELL_PILBARA_2000")
    assert "UNSUPPORTED_METHOD" in statuses(pilbara(), "ARR1987_GASCOYNE_IFM")


def test_karri_boundary() -> None:
    r = replace(pilbara(), regions=("south_west",), physical_class="karri_loam")
    r = with_quantity(r, "mar_mm", 1100, "mm/year")
    r = with_quantity(r, "eas_m_per_km", 3, "m/km")
    r = with_quantity(r, "clearing_percent", 15, "%")
    assert statuses(r, "ARR1987_SW_KARRI_LOAM_IFM") == {"METHOD_BLOCKED"}
    assert "UNSUITABLE_PHYSICAL_CLASS" in statuses(r, "ARR1987_SW_KARRI_CLEARED_IFM")
    r = with_quantity(r, "clearing_percent", 15.001, "%")
    assert "OUTSIDE_SAMPLE" in statuses(r, "ARR1987_SW_KARRI_LOAM_IFM")
    assert statuses(r, "ARR1987_SW_KARRI_CLEARED_IFM") == {"METHOD_BLOCKED"}


def test_published_examples_are_outside_sample() -> None:
    # Book IV p.20 example 2 EAS 5.37 > 3.77 m/km for both Pilbara branches.
    r = replace(
        pilbara(),
        quantities={
            "area_km2": Quantity(502.9, "km²"),
            "mainstream_length_km": Quantity(46.3, "km"),
            "eas_m_per_km": Quantity(5.37, "m/km"),
            "mar_mm": Quantity(300, "mm/year"),
        },
    )
    assert "OUTSIDE_SAMPLE" in statuses(r)
    # Example 1 uses clearing 70% > lateritic sample maximum 65%.
    r = replace(
        r,
        regions=("south_west",),
        physical_class="jarrah_laterite",
        quantities={
            "area_km2": Quantity(9.5, "km²"),
            "mainstream_length_km": Quantity(6, "km"),
            "eas_m_per_km": Quantity(38.8, "m/km"),
            "mar_mm": Quantity(1200, "mm/year"),
            "clearing_percent": Quantity(70, "%"),
        },
    )
    assert "OUTSIDE_SAMPLE" in statuses(r, "ARR1987_SW_JARRAH_LATERITE_IFM")


def test_all_catalogue_entries_held() -> None:
    for method in METHODS.values():
        assert "METHOD_BLOCKED" in statuses(pilbara(), method.identifier)
        assert method.source_locator
        assert method.hold


@pytest.mark.parametrize(
    ("frequency", "kind", "source_ari", "nominal"),
    [
        (2, "ARI_year", 2, 50),
        (5, "ARI_year", 5, 20),
        (10, "ARI_year", 10, 10),
        (20, "ARI_year", 20, 5),
        (50, "ARI_year", 50, 2),
        (100, "ARI_year", None, None),
        (1, "AEP_percent", None, None),
    ],
)
def test_integration_sidecar_all_methods(
    frequency: int, kind: str, source_ari: int | None, nominal: int | None
) -> None:
    """Common shape, not permission to insert these rows into the old reporter."""
    fields = [
        "catchment_id",
        "method",
        "source_ari_years",
        "nominal_aep_percent",
        "aep_percent",
        "aep_convention",
        "flow_m3s",
        "lower_m3s",
        "upper_m3s",
        "status",
        "reason",
        "warnings",
        "source",
        "request_id",
    ]
    for method in METHODS.values():
        record = screen(pilbara(), method.identifier, frequency, kind)
        row = record.comparison_row()
        assert list(row) == fields
        assert row["catchment_id"] == record.catchment_id
        assert row["method"] == method.identifier
        assert row["source_ari_years"] == source_ari
        assert row["nominal_aep_percent"] == nominal
        assert record.requested_frequency == frequency
        assert record.requested_frequency_kind == kind
        assert all(row[field] is None for field in ("aep_percent", "flow_m3s", "lower_m3s", "upper_m3s"))
        assert row["status"] == record.status
        assert row["reason"]
        assert row["source"]
        assert row["warnings"]
        assert row["request_id"] == ""
        assert "METHOD_BLOCKED" in {finding.status for finding in record.reasons}
        if source_ari is None:
            assert record.status == "UNSUPPORTED_EVENT"
