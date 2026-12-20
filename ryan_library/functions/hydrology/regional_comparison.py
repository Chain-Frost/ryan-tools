"""Comparison arithmetic only. Never write an adopted design value into a held record."""

from dataclasses import dataclass, field
from itertools import pairwise
from math import exp, isfinite, log
from typing import Literal

Interpolation = Literal["linear", "semi-log", "log-log"]


def fringe_warning(reference: str) -> tuple[str, ...]:
    return ("Fringe comparison outside nominated region: " + reference,) if reference.strip() else ()


@dataclass(frozen=True)
class Factor:
    value: float
    lower: float
    upper: float
    lower_factor: float
    upper_factor: float
    weight: float
    interpolation: str


def interpolate(nodes: tuple[tuple[float, float], ...], x: float, mode: Interpolation) -> Factor:
    """No extrapolation. Semi-log uses log area and linear factor."""
    if not nodes or type(x) not in (float, int) or not isfinite(x):
        msg = "Missing nodes or invalid interpolation position"
        raise ValueError(msg)
    if any(not isfinite(a) or not isfinite(b) or b <= 0 or (mode != "linear" and a <= 0) for a, b in nodes) or any(
        first[0] >= second[0] for first, second in pairwise(nodes)
    ):
        msg = "Require ordered nodes and positive factors"
        raise ValueError(msg)
    if mode not in ("linear", "semi-log", "log-log"):
        msg = "Unknown interpolation"
        raise ValueError(msg)
    for pos, y in nodes:
        if x == pos:
            return Factor(y, pos, pos, y, y, 0.0, "node")
    for (lo, a), (hi, b) in pairwise(nodes):
        if lo < x < hi:
            t = (x - lo) / (hi - lo) if mode == "linear" else log(x / lo) / log(hi / lo)
            value = exp(log(a) + t * log(b / a)) if mode == "log-log" else a + t * (b - a)
            return Factor(value, lo, hi, a, b, t, mode)
    msg = "Outside verified factor knots"
    raise ValueError(msg)


@dataclass(frozen=True)
class Comparison:
    catchment_id: str
    method: str
    source_ari_years: int
    source_locator: str
    flow_m3s: float
    inputs: tuple[tuple[str, float], ...]
    references: tuple[str, ...]
    factor: Factor | None = None
    warnings: tuple[str, ...] = ()
    status: Literal["COMPARISON_ONLY"] = field(default="COMPARISON_ONLY", init=False)

    def __post_init__(self) -> None:
        if not isfinite(self.flow_m3s) or self.flow_m3s <= 0 or any(not isfinite(v) for _, v in self.inputs):
            msg = "Invalid numerical result"
            raise ValueError(msg)
