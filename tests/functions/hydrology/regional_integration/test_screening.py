"""Held screening contract regression tests; no numerical methods evaluated."""

from copy import deepcopy

import pytest

from ryan_library.functions.hydrology.regional_integration.screening import normalize_trace
from ryan_library.orchestrators.hydrology.regional_hydrology_workflow import object_value

CATCHMENT = {"catchment_id": "C1", "geometry_source": "reviewed geometry", "slope_source": "reviewed EAS"}


def trace(family: str) -> dict[str, object]:
    method = "FLAVELL_KIMBERLEY_AREA" if family == "kimberley" else "FLAVELL_WHEATBELT_2012"
    version_key = "version" if family == "kimberley" else "producer_version"
    return {
        "schema": f"{family}-screening-trace-v1",
        version_key: "0.3.0-qualification",
        "requested_frequency": 20,
        "requested_frequency_kind": "ARI_year",
        "declared_inputs": {
            "catchment_id": "C1",
            "geometry_reference": CATCHMENT["geometry_source"],
            "slope_reference": CATCHMENT["slope_source"],
            "geometry_held": False,
        },
        "result": {
            "catchment_id": "C1",
            "method": method,
            "source_ari_years": 20,
            "nominal_aep_percent": 5,
            "aep_percent": None,
            "aep_convention": "partial-series GEV; source ARI; nominal AEP label only",
            "flow_m3s": None,
            "lower_m3s": None,
            "upper_m3s": None,
            "status": "METHOD_NOT_QUALIFIED",
            "reason": "Source and engineering acceptance pending",
            "warnings": "Screening only",
            "source": "Flavell (2012)",
            "request_id": "",
        },
    }


@pytest.mark.parametrize("family", ["kimberley", "wheatbelt"])
def test_held_ari_is_not_annual_aep(family: str) -> None:
    original = trace(family)
    snapshot = deepcopy(original)
    result = normalize_trace(original, CATCHMENT, None, (family,))
    assert result["source_event_value"] == 20
    assert result["nominal_aep_percent"] == 5
    assert result["annual_aep_percent"] is None
    assert result["peak_flow_m3s"] is None
    assert original == snapshot


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("flow_m3s", 0),
        ("flow_m3s", 12),
        ("aep_percent", 5),
        ("lower_m3s", 1),
        ("status", "CALCULATED_REVIEW"),
        ("source_ari_years", True),
        ("nominal_aep_percent", 10),
        ("method", "ARR_RFFE"),
        ("catchment_id", "OTHER"),
    ],
)
def test_reject_invalid_screening_row(field: str, value: object) -> None:
    original = trace("kimberley")
    object_value(original["result"])[field] = value
    with pytest.raises(ValueError):
        normalize_trace(original, CATCHMENT, None, ("kimberley",))


def test_held_disposition_and_stale_geometry() -> None:
    original = trace("wheatbelt")
    with pytest.raises(ValueError, match="geometry disposition"):
        normalize_trace(original, CATCHMENT, "geometry held", ("wheatbelt",))
    declared = object_value(original["declared_inputs"])
    declared["geometry_held"] = True
    result = normalize_trace(original, CATCHMENT, "geometry held", ("wheatbelt",))
    assert result["geometry_hold"] == "geometry held"
    declared["rainfall"] = [{"depth": 100}]
    with pytest.raises(ValueError, match="enriches"):
        normalize_trace(original, CATCHMENT, "geometry held", ("wheatbelt",))
    declared["geometry_reference"] = "old geometry"
    with pytest.raises(ValueError, match="geometry disposition"):
        normalize_trace(original, CATCHMENT, "geometry held", ("wheatbelt",))
