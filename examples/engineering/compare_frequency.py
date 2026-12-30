"""Compare the FFA Toolkit fixed-shape GEV example with one artificial regional estimate.

Install the FFA CLI alongside ryan-hydrology[analysis]. No site data or RFFE service
is used. Do not adopt the synthetic estimate or transfer this fit to another catchment.
"""

from math import isclose
from pathlib import Path
from shutil import which
from subprocess import run
from tempfile import TemporaryDirectory

from ryan_hydrology.functions.hydrology.ffa_exchange import read_ffa_comparison


def compare() -> float:
    """Fit the bundled AMS and return its deterministic 1% AEP estimate in m³/s."""
    located_executable = which("ffa")
    if not located_executable:
        msg = "Install FFA Toolkit and activate its environment first."
        raise FileNotFoundError(msg)
    executable = str(Path(located_executable).absolute())
    with TemporaryDirectory() as directory:
        # Export bundled fixtures with the selected FFA executable.
        run([executable, "examples", "--output", "inputs"], cwd=directory, check=True)  # noqa: S603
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
        (point,) = (p for p in report.points if isclose(p.aep_percent, 1.0, rel_tol=0, abs_tol=1e-14))
        return point.flow_m3s


if __name__ == "__main__":
    fitted = compare()
    if not isclose(fitted, 21.67520747535, rel_tol=1e-8):
        msg = f"Review the synthetic fit or example inputs. Received {fitted} m³/s."
        raise ValueError(msg)
    regional = 22.0
    print(f"1% AEP, m³/s | fitted {fitted:.3f} | regional {regional:.3f} | difference {fitted - regional:+.3f}")
