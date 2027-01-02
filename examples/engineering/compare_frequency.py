"""Verify the bundled fixed-H GEV fit and compare its 1% AEP flow with an artificial regional estimate.

Install the FFA CLI alongside ryan-hydrology[analysis]. This example uses synthetic
annual maxima and is for numerical verification and comparison only. The 1% AEP
flow extrapolates beyond the ten observed maxima. Neither flow is a design estimate.
"""

from csv import DictReader
from math import comb, expm1, fsum, gamma, isclose, log
from pathlib import Path
from shutil import which
from subprocess import run
from tempfile import TemporaryDirectory

from ryan_hydrology.functions.hydrology.ffa_exchange import FFAComparisonPoint, read_ffa_comparison
from scipy.optimize import bisect
from scipy.stats import genextreme

AEP_FRACTIONS = (0.50, 0.20, 0.10, 0.01)
QUANTILE_REL_TOL = 1e-8


def _reference_flows(ams_path: Path) -> tuple[float, ...]:
    """Fit the exported AMS with unbiased ranked PWMs and analytical GEV L-moments."""
    with ams_path.open(encoding="utf-8", newline="") as stream:
        peaks = sorted(float(row["AMS"]) for row in DictReader(stream))
    n = len(peaks)
    b0, b1, b2 = (
        fsum(comb(i, rank) * peak for i, peak in enumerate(peaks)) / (n * comb(n - 1, rank)) for rank in range(3)
    )
    # Hosking (1990), doi:10.1111/j.2517-6161.1990.tb01775.x, gives the PWM-to-L-moment transform.
    l2 = 2 * b1 - b0
    tau3 = (6 * b2 - 6 * b1 + b0) / l2

    # For ordinary L-moments (H=0), GEV L-skewness is
    # 2(1 - 3**(-k)) / (1 - 2**(-k)) - 3. SciPy uses the same shape sign as ARR k.
    def gap(k: float, count: int) -> float:
        return -expm1(-k * log(count)) / k if k else log(count)

    # This bracket covers the bundled fixture's root.
    shape = float(bisect(lambda k: 2 * gap(k, 3) / gap(k, 2) - 3 - tau3, -0.8, 0.8, xtol=1e-14))
    scale = l2 / (gamma(1 + shape) * gap(shape, 2))
    # Both SciPy calls use the scalar overloads.
    location = b0 - scale * float(genextreme.mean(shape))  # pyright: ignore[reportUnknownMemberType]
    return tuple(
        float(genextreme.isf(aep, shape, loc=location, scale=scale))  # pyright: ignore[reportUnknownMemberType]
        for aep in AEP_FRACTIONS
    )


def _verified_points() -> tuple[tuple[FFAComparisonPoint, float], ...]:
    located_executable = which("ffa")
    if not located_executable:
        msg = "Install FFA Toolkit and activate its environment first."
        raise FileNotFoundError(msg)
    executable = str(Path(located_executable).absolute())
    with TemporaryDirectory() as directory:
        # Export bundled fixtures with the selected FFA executable.
        run([executable, "examples", "--output", "inputs"], cwd=directory, check=True)  # noqa: S603
        reference = _reference_flows(Path(directory) / "inputs/fixed-gev-ams.csv")
        run(  # noqa: S603 - Fit the bundled inputs with fixed FFA arguments in the temporary directory.
            [
                executable,
                "fit",
                "--ams",
                "inputs/fixed-gev-ams.csv",
                "--settings",
                "inputs/fixed-gev-settings.json",
                "--output",
                "report",
            ],
            cwd=directory,
            check=True,
        )
        report = read_ffa_comparison(Path(directory) / "report/results.json", estimand="deterministic_fitted_quantile")
    if report.method_id != "lh-moments-gev" or len(report.points) != len(AEP_FRACTIONS):
        msg = "Expected a GEV L-moment report with four deterministic fitted quantiles."
        raise ValueError(msg)

    verified: list[tuple[FFAComparisonPoint, float]] = []
    for aep, expected in zip(AEP_FRACTIONS, reference, strict=True):
        (point,) = (p for p in report.points if isclose(p.aep_percent, 100 * aep, rel_tol=0, abs_tol=1e-14))
        if point.source_unit != "m3/s" or not isclose(point.source_value, expected, rel_tol=QUANTILE_REL_TOL):
            msg = f"{aep:.0%} AEP FFA result was {point.source_value} {point.source_unit}. Expected {expected} m³/s."
            raise ValueError(msg)
        if not isclose(point.flow_m3s, expected, rel_tol=QUANTILE_REL_TOL):
            msg = f"{aep:.0%} AEP Ryan Hydrology result was {point.flow_m3s} m³/s. Expected {expected} m³/s."
            raise ValueError(msg)
        verified.append((point, expected))
    return tuple(verified)


def compare() -> float:
    """Verify the bundled AMS fit and return its deterministic 1% AEP estimate in m³/s."""
    return _verified_points()[-1][0].flow_m3s


if __name__ == "__main__":
    points = _verified_points()
    for point, expected in points:
        print(
            f"{point.aep_percent:g}% AEP, m³/s | FFA {point.source_value:.6f} | "
            f"Ryan Hydrology {point.flow_m3s:.6f} | independent {expected:.6f}"
        )
    fitted = points[-1][0].flow_m3s
    if not isclose(fitted, 21.67520747535, rel_tol=QUANTILE_REL_TOL):
        msg = f"Review the synthetic fit or example inputs. Received {fitted} m³/s."
        raise ValueError(msg)
    regional = 22.0
    print(f"1% AEP, m³/s | fitted {fitted:.3f} | regional {regional:.3f} | difference {fitted - regional:+.3f}")
