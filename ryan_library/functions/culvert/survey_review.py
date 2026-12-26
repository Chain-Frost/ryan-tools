"""Exact survey and model reconciliation for one circular barrel group per asset.

These are evidence records, independent of solver definitions. Adverse inverts
must remain visible for review even where a solver cannot represent them.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from math import isfinite


@dataclass(frozen=True, slots=True, kw_only=True)
class CircularGeometry:
    """One surveyed or modelled group. Supply the actual units and datum of the source."""

    asset_id: str
    inlet_invert: float
    outlet_invert: float
    length: float
    diameter: float
    barrel_count: int
    elevation_and_length_unit: str
    diameter_unit: str
    vertical_datum: str | None
    source: str | None

    @property
    def grade_percent(self) -> float | None:
        """Return signed fall / length times 100, or None for unusable measurements."""
        if (
            self.elevation_and_length_unit != "m"
            or not all(_finite(value) for value in (self.inlet_invert, self.outlet_invert, self.length))
            or self.length <= 0
        ):
            return None
        grade = (self.inlet_invert - self.outlet_invert) / self.length * 100
        return grade if isfinite(grade) else None


@dataclass(frozen=True, slots=True)
class GeometryReview:
    """Both original records and the reasons preventing an exact match."""

    survey: CircularGeometry | None
    model: CircularGeometry | None
    adverse_approval: str | None
    holds: tuple[str, ...]


def _finite(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and isfinite(value)


def _index(records: Sequence[CircularGeometry], side: str) -> dict[str, CircularGeometry]:
    result: dict[str, CircularGeometry] = {}
    for record in records:
        key = record.asset_id
        if not key or key != key.strip() or key in result:
            msg = f"Invalid or duplicate {side} asset ID {key!r}"
            raise ValueError(msg)
        result[key] = record
    return result


def _invalid(record: CircularGeometry) -> list[str]:
    reasons: list[str] = []
    if not (record.source or "").strip():
        reasons.append("missing source")
    if not (record.vertical_datum or "").strip():
        reasons.append("missing vertical datum")
    if (record.elevation_and_length_unit, record.diameter_unit) != ("m", "mm"):
        reasons.append("expected inverts and length in m and diameter in mm")
    elif record.grade_percent is None or not _finite(record.diameter) or record.diameter <= 0:
        reasons.append("invalid inverts, length, grade or diameter")
    if type(record.barrel_count) is not int or record.barrel_count < 1:
        reasons.append("invalid barrel count")
    return reasons


def _holds(survey: CircularGeometry | None, model: CircularGeometry | None, approval: str | None) -> tuple[str, ...]:
    if survey is None:
        return ("missing survey asset",)
    if model is None:
        return ("missing model asset",)
    reasons = [f"{side}: {reason}" for side, row in (("survey", survey), ("model", model)) for reason in _invalid(row)]
    if reasons:
        return tuple(reasons)
    if survey.vertical_datum != model.vertical_datum:
        return ("conflicting vertical datums",)
    inverts = (survey.inlet_invert, survey.outlet_invert)
    observed = (model.inlet_invert, model.outlet_invert)
    if inverts != observed:
        reasons.append("swapped inverts" if observed == inverts[::-1] else "different inverts")
    if survey.barrel_count != model.barrel_count:
        reasons.append("different barrel counts")
    if (survey.length, survey.diameter) != (model.length, model.diameter):
        reasons.append("different length or diameter")
    if survey.outlet_invert > survey.inlet_invert and not (approval or "").strip():
        reasons.append("unapproved adverse grade")
    return tuple(reasons)


def review_circular_geometry(
    survey: Sequence[CircularGeometry],
    model: Sequence[CircularGeometry],
    *,
    adverse_approvals: Mapping[str, str] | None = None,
) -> dict[str, GeometryReview]:
    """Compare both asset populations by exact, case-sensitive ID.

    Parameters
    ----------
    survey, model : sequence of CircularGeometry
        One group of identical circular barrels per asset. Use physical flow
        direction, a common named datum, metres and internal diameter in mm.
    adverse_approvals : mapping, optional
        Dated decision references keyed by survey asset ID. The caller verifies
        the approval. It cannot override a mismatch or authorise a solver run.

    Returns
    -------
    dict
        Sorted union of IDs. Empty holds indicate a geometry match at supplied
        precision. No tolerance, unit conversion or automatic reversal applies.

    Raises
    ------
    ValueError
        Both inputs empty or an ID ambiguous.

    Examples
    --------
    >>> pipe = CircularGeometry(asset_id="P", inlet_invert=4, outlet_invert=3, length=20,
    ...     diameter=750, barrel_count=1, elevation_and_length_unit="m", diameter_unit="mm",
    ...     vertical_datum="Local", source="Survey 1")
    >>> pipe.grade_percent
    5.0
    >>> review_circular_geometry([pipe], [])["P"].holds
    ('missing model asset',)
    """
    surveyed = _index(survey, "survey")
    modelled = _index(model, "model")
    assets = surveyed.keys() | modelled.keys()
    if not assets:
        msg = "Supply at least one asset for survey review"
        raise ValueError(msg)
    approvals = adverse_approvals or {}
    reviews: dict[str, GeometryReview] = {}
    for asset in sorted(assets):
        left, right = surveyed.get(asset), modelled.get(asset)
        reference = approvals.get(asset)
        reviews[asset] = GeometryReview(left, right, reference, _holds(left, right, reference))
    return reviews
