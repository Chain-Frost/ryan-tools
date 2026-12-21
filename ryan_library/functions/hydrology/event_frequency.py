"""Annual probability conversions for hydrological comparisons.

See the BoM Design Rainfalls probability table at
https://www.bom.gov.au/water/designRainfalls/. Percentages are unrounded.
Use explicit 1 in X functions for annual labels. The ARI functions retain
the regional comparison API, which requires a declared sampling basis.
"""

from __future__ import annotations

from math import expm1, isfinite, log1p
from typing import Literal

Basis = Literal["partial", "annual"]


def _positive(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (float, int)) or not isfinite(value) or value <= 0:
        msg = "Expected a finite positive frequency or interval"
        raise ValueError(msg)
    return value


def aep_from_one_in_x(x: float) -> float:
    """Convert an annual 1 in X denominator to AEP percent.

    Parameters
    ----------
    x : float
        Finite denominator of at least one, including fractional values.

    Returns
    -------
    float
        100 / X, without a series assumption or rounding.

    Raises
    ------
    ValueError
        Invalid denominator.

    Examples
    --------
    >>> aep_from_one_in_x(2)
    50.0
    """
    if _positive(x) < 1:
        msg = "Annual AEP denominator must be at least one"
        raise ValueError(msg)
    return 100 / x


def one_in_x_from_aep(aep_percent: float) -> float:
    """Convert AEP percent to the denominator of annual 1 in X.

    Parameters
    ----------
    aep_percent : float
        Annual probability in percent, greater than zero and at most 100.

    Returns
    -------
    float
        Reciprocal annual probability.

    Raises
    ------
    ValueError
        Invalid probability or nonfinite denominator.

    Examples
    --------
    >>> one_in_x_from_aep(0.5)
    200.0
    """
    if _positive(aep_percent) > 100:
        msg = "Annual probability cannot exceed 100%"
        raise ValueError(msg)
    return _positive(100 / aep_percent)


def aep_from_ey(ey: float) -> float:
    """Convert independent Poisson exceedances per year to annual probability (%).

    Parameters
    ----------
    ey : float
        Positive expected count per year. Fractional counts are valid.

    Returns
    -------
    float
        100 (1 - exp(-EY)). Very frequent events can round to 100%.

    Raises
    ------
    ValueError
        Invalid exceedance rate.

    Examples
    --------
    >>> round(aep_from_ey(0.5), 4)
    39.3469
    """
    return -100 * expm1(-_positive(ey))


def ey_from_aep(aep_percent: float) -> float:
    """Recover Poisson exceedances per year from 0 < AEP (%) < 100.

    Parameters
    ----------
    aep_percent : float
        Annual probability in percent, e.g. 20 for 20%.

    Returns
    -------
    float
        -ln(1 - AEP/100). A certain event has no finite Poisson rate.

    Raises
    ------
    ValueError
        Probability outside the open interval (0, 100).

    Examples
    --------
    >>> round(ey_from_aep(20), 4)
    0.2231
    """
    if _positive(aep_percent) >= 100:
        msg = "Poisson AEP must be below 100%"
        raise ValueError(msg)
    return _positive(-log1p(-aep_percent / 100))


def aep_from_ari(ari_years: float, *, basis: Basis) -> float:
    """Map a source interval to the common annual probability axis.

    Parameters
    ----------
    ari_years : float
        Positive mean interval in years. Annual return periods must be at least one.
    basis : {'partial', 'annual'}
        Partial series assume independent Poisson exceedances at EY = 1/T.
        Annual maxima use the reciprocal probability definition.

    Returns
    -------
    float
        AEP in percent. Preserve the original interval alongside this value.

    Raises
    ------
    ValueError
        Invalid interval or unknown basis. Never infer the basis from T alone.

    Examples
    --------
    >>> round(aep_from_ari(2, basis="partial"), 4)
    39.3469
    >>> aep_from_ari(2, basis="annual")
    50.0
    """
    if basis == "partial":
        return aep_from_ey(1 / _positive(ari_years))
    if basis == "annual":
        return aep_from_one_in_x(ari_years)
    msg = "Specify partial or annual with a valid interval"
    raise ValueError(msg)


def ari_from_aep(aep_percent: float, *, basis: Basis) -> float:
    """Return the interval in years for the specified sampling convention.

    Parameters
    ----------
    aep_percent : float
        Positive annual probability in percent, up to 100 for annual maxima.
    basis : {'partial', 'annual'}
        Select reciprocal Poisson rate or reciprocal annual probability.

    Returns
    -------
    float
        Mean interval in years. Only the annual result is AEP '1 in X'.

    Raises
    ------
    ValueError
        Unknown convention, nonfinite interval or invalid probability.

    Examples
    --------
    >>> round(ari_from_aep(50, basis="partial"), 4)
    1.4427
    """
    if basis == "partial":
        return _positive(1 / ey_from_aep(aep_percent))
    if basis == "annual":
        return one_in_x_from_aep(aep_percent)
    msg = "Specify partial or annual with a valid AEP"
    raise ValueError(msg)


def aep_1_in_x_from_ari(ari_years: float, *, basis: Basis) -> float:
    """Return X in annual '1 in X' notation, using the source ARI convention.

    Parameters
    ----------
    ari_years : float
        Source interval in years.
    basis : {'partial', 'annual'}
        Sampling convention as for aep_from_ari.

    Returns
    -------
    float
        Reciprocal annual probability, without rounding.

    Examples
    --------
    >>> round(aep_1_in_x_from_ari(2, basis="partial"), 4)
    2.5415
    """
    return one_in_x_from_aep(aep_from_ari(ari_years, basis=basis))
