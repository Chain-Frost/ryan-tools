"""Synthetic checks of the shared regional flow and reporting handoff disposition."""

import pytest

from ryan_library.functions.hydrology.rffe_review import review

KEY = "2ae1719ee498853e6ab4b23d0738cabc98e355d6d9a8820a70d96f68dcbb7c67"


def mixed_handoff(
    ready_reason: str = "", held_id: str = "", held_reason: str = "MISSING_INPUT: geometry"
) -> dict[str, bytes]:
    return {
        "input_catchments.csv": (
            b"Catchment,AreaKm2,OutletX,OutletY,CentroidX,CentroidY\nSYNTHETIC_A,120,118.6,-23.4,118.5,-23.5\n"
        ),
        "catchments.csv": (
            b"catchment_id,area_km2,outlet_lon_deg,outlet_lat_deg,centroid_lon_deg,centroid_lat_deg,coordinate_crs,geometry_source\n"
            b"SYNTHETIC_A,120,118.6,-23.4,118.5,-23.5,EPSG:4326,Synthetic only\n"
            b"SYNTHETIC_HELD,,,,,,,\n"
        ),
        "rffe_request_manifest.csv": (
            "catchment_id,request_id,status,reason\n"
            f"SYNTHETIC_A,{KEY},READY_FOR_REVIEW,{ready_reason}\n"
            f"SYNTHETIC_HELD,{held_id},UNAVAILABLE,{held_reason}\n"
        ).encode(),
    }


def test_mixed_ready_and_held() -> None:
    requests, manifest = review.load_handoff(mixed_handoff())
    assert set(requests) == {"SYNTHETIC_A"}
    assert requests["SYNTHETIC_A"].request_id == KEY
    assert manifest["SYNTHETIC_HELD"]["reason"] == "MISSING_INPUT: geometry"
    assert manifest["SYNTHETIC_HELD"]["request_id"] == ""


def test_all_held_remain_explicit() -> None:
    files = mixed_handoff()
    files["input_catchments.csv"] = files["input_catchments.csv"].splitlines()[0] + b"\n"
    files["catchments.csv"] = b"\n".join(files["catchments.csv"].splitlines()[::2]) + b"\n"
    files["rffe_request_manifest.csv"] = b"\n".join(files["rffe_request_manifest.csv"].splitlines()[::2]) + b"\n"
    requests, manifest = review.load_handoff(files)
    assert requests == {}
    assert set(manifest) == {"SYNTHETIC_HELD"}
    assert manifest["SYNTHETIC_HELD"]["status"] == "UNAVAILABLE"


@pytest.mark.parametrize("reason", ["MISSING_INPUT: geometry", "Unapproved outlet"])
def test_ready_with_hold_reason_rejected(reason: str) -> None:
    with pytest.raises(ValueError, match="ready request has unexpected reason"):
        review.load_handoff(mixed_handoff(ready_reason=reason))


@pytest.mark.parametrize(("held_id", "held_reason"), [(KEY, "MISSING_INPUT: geometry"), ("", ""), ("", "   ")])
def test_unavailable_requires_no_request_id_and_nonblank_reason(held_id: str, held_reason: str) -> None:
    with pytest.raises(ValueError, match="unavailable request requires blank ID and nonblank reason"):
        review.load_handoff(mixed_handoff(held_id=held_id, held_reason=held_reason))
