"""MRWA legacy scour-protection selection for floodway batter slopes."""

from dataclasses import dataclass
from math import isfinite

from ...classes.floodway.models import FloodwayApplicabilityStatus
from ...classes.floodway.protection import MrwaRockSlopeProtectionResult, MrwaRockVelocityBand

MRWA_CURRENT_FLOODWAY_GUIDANCE_SOURCE_ID = "MRWA-FLOODWAYS-V3-2023-06-12"
MRWA_CURRENT_FLOODWAY_GUIDANCE: tuple[tuple[str, str], ...] = (
    (
        "pavement_protection_extent",
        "Extend cement-stabilised pavement to the 1% AEP water level or the vertical-crest VPI, whichever is lower.",
    ),
    (
        "embankment_protection_extent",
        "Extend embankment scour protection beyond the floodway design length; 2% AEP is the desirable water-level extent.",
    ),
    (
        "trafficability",
        "The floodway is to remain trafficable for flows up to the nominated design AEP.",
    ),
    (
        "approach_containment",
        "Flows up to 2% AEP are to remain contained within the floodway approach without spilling elsewhere along the road.",
    ),
    (
        "relief_culvert",
        "Provide a relief culvert at the natural low point where needed to drain perennial or frequent flows and avoid ponding.",
    ),
)


def select_mrwa_rock_slope_protection(velocity_ms: float) -> MrwaRockSlopeProtectionResult:
    """Return the MRWA 2006 Table 5.1 dumped-rock class for batter velocity.

    The table is reproduced as discrete source bands. At shared band boundaries,
    the higher protection class is selected conservatively. Velocities above
    6.4 m/s are returned as a source-defined special-design condition rather than
    extrapolating the table.
    """
    return review_mrwa_rock_slope_protection(velocity_ms).result


@dataclass(frozen=True, slots=True)
class MrwaRockSelection:
    """Table 5.1 result and controlling interval in metres per second."""

    result: MrwaRockSlopeProtectionResult
    lower_ms: float
    upper_ms: float | None
    lower_inclusive: bool
    upper_inclusive: bool


# Lower velocity, class, section thickness (m), nominal class (tonnes).
_BANDS: tuple[tuple[float, str, float | None, float | None], ...] = (
    (0.0, "None", None, None),
    (2.0, "Facing", 0.50, None),
    (2.6, "Light", 0.75, None),
    (2.9, "1/4 tonne", 1.00, 0.25),
    (3.9, "1/2 tonne", 1.25, 0.50),
    (4.5, "1 tonne", 1.60, 1.0),
    (5.1, "2 tonne", 2.00, 2.0),
    (5.7, "4 tonne", 2.50, 4.0),
)
_MAX_VELOCITY = 6.4


def review_mrwa_rock_slope_protection(velocity_ms: float) -> MrwaRockSelection:
    """Expose the legacy MRWA 2006 Table 5.1 interval without extrapolation.

    Parameters
    ----------
    velocity_ms : float
        Finite, non-negative batter velocity in m/s.

    Returns
    -------
    MrwaRockSelection
        The higher class controls a shared edge. Exactly 6.4 m/s is tabulated.
        Above it the result requires specialist review and has no thickness.

    Raises
    ------
    ValueError
        Negative or nonfinite speed.

    Examples
    --------
    >>> review_mrwa_rock_slope_protection(2.6).result.rock_class
    'Light'
    """
    velocity = float(velocity_ms)
    if not isfinite(velocity) or velocity < 0.0:
        msg = "velocity_ms must be finite and non-negative."
        raise ValueError(msg)
    if velocity > _MAX_VELOCITY:
        special = MrwaRockSlopeProtectionResult(
            velocity_ms=velocity,
            rock_class="Special",
            section_thickness_m=None,
            requires_special_design=True,
            applicability=FloodwayApplicabilityStatus.SPECIALIST_REVIEW_REQUIRED,
            velocity_band=MrwaRockVelocityBand(_MAX_VELOCITY, None, False, False),
        )
        return MrwaRockSelection(special, _MAX_VELOCITY, None, False, False)
    index = max(i for i, band in enumerate(_BANDS) if velocity >= band[0])
    lower, label, thickness, tonnes = _BANDS[index]
    last = index == len(_BANDS) - 1
    upper = _MAX_VELOCITY if last else _BANDS[index + 1][0]
    result = MrwaRockSlopeProtectionResult(
        velocity_ms=velocity,
        rock_class=label,
        section_thickness_m=thickness,
        nominal_class_tonnes=tonnes,
        no_rock_required=thickness is None,
        velocity_band=MrwaRockVelocityBand(lower, upper, True, last),
    )
    return MrwaRockSelection(result, lower, upper, True, last)
