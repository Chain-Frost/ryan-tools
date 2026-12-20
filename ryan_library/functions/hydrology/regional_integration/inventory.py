"""Explicit method inventory; catalogue entries are not admissible numerical results."""

from .. import kimberley_screening, wheatbelt_screening
from ..arr1987.catalogue import METHODS as ARR1987_METHODS


def method_inventory(families: tuple[str, ...]) -> list[dict[str, str]]:
    """Identify each requested method, including unavailable source recommendations."""
    result: list[dict[str, str]] = []

    def add(family: str, method: str, status: str, basis: str, reason: str) -> None:
        if family in families:
            result.append(
                {"method_family": family, "method": method, "status": status, "rainfall_basis": basis, "reason": reason}
            )

    for method in ("FLAVELL_PILBARA_2000", "FLAVELL_PILBARA_2006"):
        add(
            "pilbara",
            method,
            "REVIEW_CALCULATION",
            "Source-specific reviewed rainfall",
            "Review only; not design acceptance.",
        )
    add("rffe", "ARR_RFFE", "REVIEW_IMPORT", "RFFE provider methodology", "Reviewed external results only.")
    for method in ("GF-L12-S", "GF-L12-N"):
        add(
            "goldfields",
            method,
            "HELD",
            "Source-specific calibration",
            "Leinster applicability and independent engineering qualification pending; no evaluator.",
        )
    for method in kimberley_screening.METHODS:
        add("kimberley", method, "HELD", "Historical rainfall basis", kimberley_screening.HOLD)
    add(
        "wheatbelt",
        wheatbelt_screening.METHOD,
        "HELD",
        "Historical rainfall basis",
        "Screening only; independent qualification pending.",
    )
    for method in ARR1987_METHODS.values():
        basis = (
            "Historical ARR1987 point IFD and MAR; no BoM2016 substitution"
            if method.family == "PRM"
            else "Historical ARR1987 MAR and source index/frequency calibration"
        )
        add("arr1987", method.identifier, "HELD" if method.source_available else "UNSUPPORTED", basis, method.hold)
    return result
