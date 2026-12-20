"""ARR1987 Book IV §1.4.7 point rainfall requests. No design flows or method activation."""

from ..rainfall_inputs.legacy_arr87 import ARR87ContinuousEvent
from .catalogue import ARIS, METHODS, REGIONS
from .screening import Record, Review, screen


def comparison_inputs(review: Review, method_id: str, ari: int, *, fringe_reference: str = "") -> Record:
    """Retain method holds. The arid comparison has no multi-site envelope."""
    record = screen(review, method_id, ari)
    allowed = {"METHOD_BLOCKED"}
    if method_id == "ARR1987_EASTERN_GOLDFIELDS_PRM":
        allowed.add("APPLICABILITY_UNVERIFIED")
    # Only an identified neighbouring region may differ. Unknown and
    # unreviewed locations still fail. Keep physical/sample checks intact.
    if (
        fringe_reference.strip()
        and (
            (review.region_status == "confirmed" and len(review.regions) == 1)
            or (review.region_status == "crossing" and len(set(review.regions)) > 1)
        )
        and review.region_evidence.strip()
        and all(r in REGIONS for r in review.regions)
    ):
        allowed.add("UNSUITABLE_REGION")
    errors = [f.reason for f in record.reasons if f.status not in allowed]
    if errors:
        raise ValueError(" | ".join(errors))
    return record


def rainfall_requests(
    review: Review, method_id: str, *, fringe_reference: str = ""
) -> tuple[ARR87ContinuousEvent, ...]:
    """Build the exact historical centroid requests before acquiring intensity.

    Parameters
    ----------
    review : arr1987.screening.Review
        Reviewed region, soil, vegetation, area A (km²), mainstream length L (km),
        equal-area slope S (m/km), historical chart MAR P (mm/year) and clearing
        D (%) where applicable. Use L S in metres.
    method_id : str
        Book IV branch ID. method_info gives its equation and physical criteria.
    fringe_reference : str, optional
        Boundary evidence for an adjacent comparison. All other checks remain.

    Returns
    -------
    tuple of ARR87ContinuousEvent
        One request per supported source ARI for PRM. Empty for IFM.

    Raises
    ------
    ValueError
        Unsupported event, inconsistent evidence or failed screening.

    Notes
    -----
    Book IV pp.16-19. Duration (h) is 2.31 A^0.54 in the south west,
    0.76 A^0.38 in the Wheatbelt and arid interior, and 0.56 A^0.38 in
    Pilbara and Kimberley. Do not round to a standard duration. Preflight
    cannot verify archived curve bytes.

    Examples
    --------
    rainfall_requests(review, "ARR1987_PILBARA_PRM")[0].duration_hours
    For A=100 km² this gives about 3.22 hours.
    """
    method = METHODS.get(method_id)
    if method is None or not method.source_available:
        msg = "No source recommendation for this method"
        raise ValueError(msg)
    record = comparison_inputs(review, method_id, ARIS[0], fringe_reference=fringe_reference)
    if method.family == "IFM":
        return ()
    area = record.effective_values["area_km2"]
    # Book IV pp.16-19. Distinct soil branches share duration equations.
    if method.region == "south_west":
        hours = 2.31 * area**0.54
    elif method.region in ("wheatbelt", "arid_interior"):
        hours = 0.76 * area**0.38
    elif method.region in ("pilbara", "kimberley"):
        hours = 0.56 * area**0.38
    else:
        msg = "No verified regional duration domain"
        raise ValueError(msg)
    source = f"{method_id} {method.source_locator}, A={area!r} km², {review.catchment_id}"
    return tuple(ARR87ContinuousEvent(hours, ari, source) for ari in ARIS)
