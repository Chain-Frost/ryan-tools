"""Run an independent single-gauge flood-frequency calculation (not native Flike).

Python 3.11-3.14; the launcher itself uses only the standard library.
LP3 requires a trusted external run_flood_frequency_analysis.py research CLI.
GEV requires an installed ffa_methods package supporting explicit fixed-H fits.
Use Year,AMS (m3/s) CSV named AMS_123456_ExampleGauge.csv, with optional
Exclude for LP3 only. Relative paths use the process working directory.

    python run_flike_model.py --ams "D:\\FFA\\AMS_123456_ExampleGauge.csv"
    python run_flike_model.py --ams AMS_123456_ExampleGauge.csv --lp3-script "D:\\FFA\\run_flood_frequency_analysis.py" --run
    python run_flike_model.py --ams AMS_123456_ExampleGauge.csv --method gev_lmoments --assert-gev-complete-positive --year-definition "calendar year" --run

Preview is the default. Explicit --run launches a calculation in temporary
storage and publishes a NEW gauge/method directory; existing outputs are
never overwritten. Native Flike equivalence and operational suitability
remain unverified. Review the backend's own evidence and warnings.
"""

from __future__ import annotations

from pathlib import Path

SCRIPT_VERSION = "2026-12-01.1"

# EDIT THESE SETTINGS ----------------------------------------------------------
INPUT_CSV: Path | None = None  # e.g. Path(r"D:\FFA\AMS_123456_ExampleGauge.csv")
METHOD = "bayesian_lp3"  # bayesian_lp3, gev_lmoments, gev_lh_fixed
OUTPUT_DIRECTORY = Path("outputs")
LP3_SCRIPT: Path | None = None  # Trusted research CLI, installed separately.
PARAMETER_SAMPLES = 200_000
RANDOM_SEED = 706207
AEP_1_IN_YEARS = [2.0, 5.0, 10.0, 20.0, 50.0, 100.0]
ALLOW_RESEARCH_ZERO_MIXTURE = False  # Explicitly opt in; not verified Flike behaviour.
GEV_H = 1  # H=1..4 for gev_lh_fixed; gev_lmoments always uses H=0.
GEV_ASSERT_COMPLETE_EXACT_POSITIVE_AMS = False
YEAR_DEFINITION: str | None = None  # Required for GEV; e.g. "calendar year".
RUN = False  # True launches the selected external CLI and creates a NEW bundle.
# -----------------------------------------------------------------------------

import argparse
import csv
import hashlib
import io
import json
import math
import re
import subprocess
import sys
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import cast

METHODS = ("bayesian_lp3", "gev_lmoments", "gev_lh_fixed")
LP3_PERIODS = (
    1.01,
    1.1,
    1.25,
    1.5,
    1.75,
    2,
    3,
    5,
    10,
    20,
    50,
    100,
    200,
    500,
    1000,
    2000,
    5000,
    10000,
    20000,
    50000,
    100000,
)
SUMMARY_FIELDS = (
    "aep_1_in_years",
    "aep_percent",
    "point_estimate_m3s",
    "lower_90_m3s",
    "upper_90_m3s",
    "estimate_definition",
    "interval_definition",
)


@dataclass(frozen=True)
class Configuration:
    ams: Path
    method: str
    destination: Path
    lp3_script: Path | None
    samples: int
    seed: int
    periods: tuple[float, ...]
    allow_zeros: bool
    gev_h: int
    assert_gev: bool
    year_definition: str | None
    run: bool


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_table(data: bytes) -> tuple[list[str], list[dict[str, str]]]:
    """Preserve source tokens; reject malformed or ambiguous CSV structures."""
    reader = csv.reader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
    headers = next(reader, list[str]())
    if not headers or len(set(headers)) != len(headers) or any(not name for name in headers):
        msg = "CSV must have a nonempty, unique header."
        raise ValueError(msg)
    rows: list[dict[str, str]] = []
    for row in reader:
        if len(row) != len(headers):
            msg = f"CSV line {reader.line_num} has {len(row)} fields; expected {len(headers)}."
            raise ValueError(msg)
        rows.append(dict(zip(headers, row, strict=True)))
    if not rows:
        msg = "CSV contains no data records."
        raise ValueError(msg)
    return headers, rows


def gauge_folder(path: Path) -> str:
    stem = re.sub(r"^AMS[_ -]+", "", path.stem, flags=re.IGNORECASE)
    matched = re.fullmatch(r"(\d{6})[_ -]+([A-Za-z0-9][A-Za-z0-9 _-]*)", stem)
    if path.suffix.lower() != ".csv" or matched is None:
        msg = "Use an input filename such as AMS_123456_ExampleGauge.csv (six-digit station and name)."
        raise ValueError(msg)
    return matched[1] + "_" + re.sub(r"[ _-]+", "_", matched[2]).strip("_")


def row_values(row: dict[str, str]) -> tuple[int, float, bool]:
    year = int(row["Year"])
    exact_flow = Decimal(row["AMS"])
    flow = float(exact_flow)
    flag = row.get("Exclude", "0").strip().lower()
    if flag not in ("0", "false", "no", "", "1", "true", "yes"):
        msg = f"Invalid Exclude value for year {year}."
        raise ValueError(msg)
    if (
        not 1 <= year <= 9999
        or not exact_flow.is_finite()
        or exact_flow < 0
        or not math.isfinite(flow)
        or (exact_flow > 0 and flow == 0)
    ):
        msg = f"Invalid or unrepresentable year/flow: {row!r}. Missing/negative values cannot become zeros."
        raise ValueError(msg)
    return year, flow, flag in ("1", "true", "yes")


def validate_input(data: bytes, config: Configuration) -> dict[str, object]:
    """Validate the exact bytes that will be passed to the backend."""
    headers, rows = read_table(data)
    allowed = {"Year", "AMS", "Exclude"} if config.method == "bayesian_lp3" else {"Year", "AMS"}
    if not {"Year", "AMS"} <= set(headers) <= allowed:
        msg = "Input requires Year,AMS in m3/s; Exclude is supported for LP3 only."
        raise ValueError(msg)
    values = [row_values(row) for row in rows]
    years = [year for year, _, _ in values]
    if len(set(years)) != len(years):
        msg = "Duplicate annual years; resolve them before fitting."
        raise ValueError(msg)
    zeros = sum(flow == 0 and not excluded for _, flow, excluded in values)
    positives = sum(flow > 0 and not excluded for _, flow, excluded in values)
    missing = sorted(set(range(min(years), max(years) + 1)) - set(years))
    minimum = 5 if config.method == "bayesian_lp3" else max(5, config.gev_h + 3)
    if positives < minimum:
        msg = f"At least {minimum} unexcluded positive annual peaks are required."
        raise ValueError(msg)
    if config.method == "bayesian_lp3":
        if zeros and not config.allow_zeros:
            msg = "Zeros require --allow-research-zero-mixture; they are never silently dropped."
            raise ValueError(msg)
    elif not config.assert_gev or zeros or missing:
        msg = "GEV requires --assert-gev-complete-positive and a complete, exact, strictly positive annual series."
        raise ValueError(msg)
    return {
        "observations": len(rows),
        "zero_count": zeros,
        "positive_count": positives,
        "excluded_count": sum(excluded for _, _, excluded in values),
        "missing_years": missing,
    }


def invoke(command: list[str], cwd: Path) -> None:
    """Run a selected trusted backend only following explicit run consent."""
    subprocess.run(command, check=True, cwd=cwd)


def calculate(config: Configuration, ams: Path, stage: Path) -> Path:
    """Dispatch existing backends; do not reimplement statistical methods."""
    if config.method == "bayesian_lp3":
        if config.lp3_script is None or not config.lp3_script.is_file():
            msg = "LP3 requires --lp3-script pointing to the trusted research CLI."
            raise ValueError(msg)
        result = stage / "lp3"
        result.mkdir()
        invoke(
            [
                sys.executable,
                str(config.lp3_script),
                "--ams",
                str(ams),
                "--output-dir",
                str(result),
                "--samples",
                str(config.samples),
                "--seed",
                str(config.seed),
                "--skip-coverage",
            ],
            stage,
        )
        directories = [path for path in result.iterdir() if path.is_dir() and not path.is_symlink()]
        if len(directories) != 1:
            msg = "Bayesian CLI did not produce exactly one gauge result directory."
            raise RuntimeError(msg)
        check_bundle(directories[0], result)
        return directories[0]
    settings = stage / "settings.json"
    settings.write_text(
        json.dumps(
            {
                "schema_version": "ffa-gev-fixed-h/1",
                "estimator": "gev_lh_fixed_h",
                "lh_shift": config.gev_h,
                "discharge_unit": "m3/s",
                "year_definition": config.year_definition,
                "source_classification": "caller_asserted_complete_exact_positive_annual_maxima",
                "non_exceedance_probabilities": [1 - 1 / period for period in config.periods],
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    folder = stage / "gev_result"
    invoke(
        [
            sys.executable,
            "-m",
            "ffa_methods",
            "fit",
            "--ams",
            str(ams),
            "--settings",
            str(settings),
            "--output",
            str(folder),
        ],
        stage,
    )
    check_bundle(folder, stage)
    with (folder / settings.name).open("xb") as stream:
        stream.write(settings.read_bytes())
    return folder


def finite_value(token: str) -> float:
    value = float(token)
    if not math.isfinite(value):
        msg = f"Nonfinite backend result: {token!r}"
        raise ValueError(msg)
    return value


def bayesian_rows(folder: Path, periods: Sequence[float]) -> list[list[str | float]]:
    _, table = read_table((folder / "quantiles.csv").read_bytes())
    indexed: dict[float, dict[str, str]] = {}
    for row in table:
        period = finite_value(row["return_period_years"])
        if period in indexed:
            msg = f"Duplicate Bayesian return period: {period}"
            raise ValueError(msg)
        indexed[period] = row
    rows: list[list[str | float]] = []
    for period in periods:
        row = indexed[period]
        point, lower, upper = (row[key] for key in ("expected_parameter_m3s", "lower_m3s", "upper_m3s"))
        if finite_value(point) < 0 or not 0 <= finite_value(lower) <= finite_value(upper):
            msg = f"Invalid Bayesian discharge or interval for {period} years."
            raise ValueError(msg)
        rows.append(
            [
                period,
                100 / period,
                point,
                lower,
                upper,
                "quantile_at_posterior_expected_parameters",
                "90% posterior quantile limits",
            ]
        )
    return rows


def gev_rows(folder: Path, periods: Sequence[float]) -> list[list[str | float]]:
    _, table = read_table((folder / "results.csv").read_bytes())
    remaining = list(table)
    rows: list[list[str | float]] = []
    for period in periods:
        probability = 1 - 1 / period
        matched = [
            row
            for row in remaining
            if math.isclose(
                finite_value(row["input_non_exceedance_probability"]), probability, rel_tol=0, abs_tol=1e-12
            )
        ]
        if len(matched) != 1:
            msg = f"Expected one GEV result at non-exceedance probability {probability}."
            raise ValueError(msg)
        row = matched[0]
        if row["meaning"] != "deterministic_fitted_quantile" or row["unit"] != "m3/s":
            msg = "Unexpected GEV result meaning or discharge unit."
            raise ValueError(msg)
        finite_value(row["value"])
        remaining.remove(row)
        rows.append(
            [
                period,
                100 / period,
                row["value"],
                "",
                "",
                "deterministic_fitted_quantile",
                "not calculated by this GEV CLI",
            ]
        )
    if remaining:
        msg = "Unexpected extra GEV result rows."
        raise ValueError(msg)
    return rows


def make_summary(folder: Path, config: Configuration) -> None:
    rows = (
        bayesian_rows(folder, config.periods) if config.method == "bayesian_lp3" else gev_rows(folder, config.periods)
    )
    with (folder / "aep_summary.csv").open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(SUMMARY_FIELDS)
        writer.writerows(rows)


def check_destination(destination: Path) -> None:
    if destination.exists() or destination.is_symlink():
        msg = f"Output already exists: {destination}. Choose another --output-dir; overwrite is not supported."
        raise FileExistsError(msg)
    gauge = destination.parent
    # Follow links only here to ensure the generated gauge directory stays under the chosen root.
    if gauge.is_symlink() or gauge.resolve() != gauge.parent.resolve() / gauge.name:
        msg = f"Generated gauge directory must not redirect through a link or junction: {gauge}"
        raise ValueError(msg)
    if gauge.exists() and not gauge.is_dir():
        msg = f"Gauge output path is not a directory: {gauge}"
        raise ValueError(msg)


def check_bundle(folder: Path, parent: Path) -> None:
    """Refuse redirected or non-flat backend output before reading or writing it."""
    if folder.is_symlink() or not folder.is_dir() or folder.resolve() != parent.resolve() / folder.name:
        msg = f"Missing or redirected backend result directory: {folder}"
        raise ValueError(msg)
    if any(not path.is_file() or path.is_symlink() for path in folder.iterdir()):
        msg = "Backend bundle must contain regular files only; nested outputs and links are unsupported."
        raise ValueError(msg)


def publish(folder: Path, destination: Path) -> None:
    """Claim a new directory exclusively; copy only regular staged files.

    The manifest is written last as the completion marker. A failed copy leaves
    an incomplete new directory rather than deleting any user files.
    """
    files = list(folder.iterdir())
    if not files or any(not path.is_file() or path.is_symlink() for path in files):
        msg = "Backend bundle must contain regular files only; nested outputs and links are unsupported."
        raise ValueError(msg)
    check_destination(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    check_destination(destination)
    destination.mkdir(exist_ok=False)
    for path in sorted(files, key=lambda item: (item.name == "run_configuration.json", item.name)):
        data = path.read_bytes()
        target = destination / path.name
        with target.open("xb") as stream:
            stream.write(data)
        if digest(target.read_bytes()) != digest(data):
            msg = f"Saved output hash mismatch: {target}"
            raise OSError(msg)


def configuration(args: argparse.Namespace) -> Configuration:
    ams = cast(Path | None, args.ams)
    method = cast(str, args.method)
    periods = tuple(cast(list[float], args.aep))
    samples, seed, shift = cast(int, args.samples), cast(int, args.seed), cast(int, args.gev_h)
    year_definition = cast(str | None, args.year_definition)
    if ams is None or method not in METHODS:
        msg = "Select --ams and a supported --method."
        raise ValueError(msg)
    if not periods or len(periods) > 200 or any(not math.isfinite(p) or p <= 1 for p in periods):
        msg = "Supply 1-200 finite AEP return periods greater than one."
        raise ValueError(msg)
    probabilities = tuple(1 - 1 / p for p in periods)
    if tuple(sorted(set(probabilities))) != probabilities or not all(0 < p < 1 for p in probabilities):
        msg = "AEP return periods must be increasing, distinct and yield distinct probabilities strictly within (0,1)."
        raise ValueError(msg)
    if method == "bayesian_lp3" and (samples < 5000 or seed < 0 or not set(periods) <= set(LP3_PERIODS)):
        msg = "LP3 requires samples >=5000, nonnegative seed and periods from the research CLI grid."
        raise ValueError(msg)
    if shift not in range(1, 5):
        msg = "GEV_H must be 1, 2, 3 or 4."
        raise ValueError(msg)
    if method != "bayesian_lp3" and (
        not year_definition or not year_definition.strip() or any(ord(c) < 32 or ord(c) == 127 for c in year_definition)
    ):
        msg = "GEV requires an explicit --year-definition, e.g. 'calendar year'."
        raise ValueError(msg)
    lp3 = cast(Path | None, args.lp3_script)
    method_folder = method + (f"_H{shift}" if method == "gev_lh_fixed" else "")
    return Configuration(
        ams.absolute(),
        method,
        cast(Path, args.output_dir).absolute() / gauge_folder(ams) / method_folder,
        lp3.absolute() if lp3 is not None else None,
        samples,
        seed,
        periods,
        cast(bool, args.allow_research_zero_mixture),
        shift if method == "gev_lh_fixed" else 0,
        cast(bool, args.assert_gev_complete_positive),
        year_definition,
        cast(bool, args.run),
    )


def execute(config: Configuration) -> None:
    data = config.ams.read_bytes()
    validation = validate_input(data, config)
    check_destination(config.destination)
    print(
        f"Method: {config.method}\nInput: {config.ams}\nOutput: {config.destination}\nValidation: {validation}",
        flush=True,
    )
    print("Independent calculation; native Flike equivalence is unverified.", flush=True)
    if not config.run:
        print("Preview only: no backend launched and no outputs written. Use --run to calculate.")
        return
    backend_hash = None
    if config.method == "bayesian_lp3":
        if config.lp3_script is None or not config.lp3_script.is_file():
            msg = "LP3 requires --lp3-script pointing to the trusted research CLI."
            raise ValueError(msg)
        backend_hash = digest(config.lp3_script.read_bytes())
    with tempfile.TemporaryDirectory(prefix="ffa_model_") as temporary:
        stage = Path(temporary)
        inputs = stage / "input"
        inputs.mkdir()
        snapshot = inputs / config.ams.name
        snapshot.write_bytes(data)
        folder = calculate(config, snapshot, stage)
        if snapshot.read_bytes() != data or config.ams.read_bytes() != data:
            msg = "Input changed during analysis; no output published."
            raise RuntimeError(msg)
        if (
            backend_hash is not None
            and config.lp3_script is not None
            and digest(config.lp3_script.read_bytes()) != backend_hash
        ):
            msg = "LP3 backend script changed during analysis; no output published."
            raise RuntimeError(msg)
        make_summary(folder, config)
        with (folder / "ams_input.csv").open("xb") as stream:
            stream.write(data)
        record = {
            "script_version": SCRIPT_VERSION,
            "wrapper_sha256": digest(Path(__file__).read_bytes()),
            "method": config.method,
            "input_csv": str(config.ams),
            "input_sha256": digest(data),
            "observations": validation,
            "aep_1_in_years": config.periods,
            "samples": config.samples if config.method == "bayesian_lp3" else None,
            "seed": config.seed if config.method == "bayesian_lp3" else None,
            "allow_research_zero_mixture": config.allow_zeros if config.method == "bayesian_lp3" else None,
            "lp3_script": str(config.lp3_script) if config.method == "bayesian_lp3" else None,
            "lp3_script_sha256": backend_hash,
            "gev_h": config.gev_h if config.method != "bayesian_lp3" else None,
            "native_equivalence": "unverified",
            "output_directory": str(config.destination),
            "year_definition": config.year_definition,
        }
        with (folder / "run_configuration.json").open("x", encoding="utf-8") as stream:
            json.dump(record, stream, indent=2)
        publish(folder, config.destination)
    print(f"Saved outputs: {config.destination}\nCombined multi-gauge summaries are not rebuilt.")


def show_identity() -> None:
    try:
        from ryan_library.functions.wrapper_utils import print_wrapper_banner

        print_wrapper_banner(
            wrapper_file=Path(__file__),
            wrapper_version=SCRIPT_VERSION,
            wrapper_source="hydrology-python/run_flike_model.py",
        )
    except (ImportError, TypeError):
        print(f"Script: {Path(__file__).absolute()} (version {SCRIPT_VERSION})")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, allow_abbrev=False, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--version", action="version", version=SCRIPT_VERSION)
    parser.add_argument("--ams", type=Path, default=INPUT_CSV)
    parser.add_argument("--method", choices=METHODS, default=METHOD)
    parser.add_argument("--output-dir", type=Path, default=OUTPUT_DIRECTORY)
    parser.add_argument("--lp3-script", type=Path, default=LP3_SCRIPT)
    parser.add_argument("--samples", type=int, default=PARAMETER_SAMPLES)
    parser.add_argument("--seed", type=int, default=RANDOM_SEED)
    parser.add_argument("--aep", nargs="+", type=float, default=AEP_1_IN_YEARS, metavar="YEARS")
    parser.add_argument(
        "--allow-research-zero-mixture", action=argparse.BooleanOptionalAction, default=ALLOW_RESEARCH_ZERO_MIXTURE
    )
    parser.add_argument("--gev-h", type=int, choices=range(1, 5), default=GEV_H)
    parser.add_argument(
        "--assert-gev-complete-positive",
        action=argparse.BooleanOptionalAction,
        default=GEV_ASSERT_COMPLETE_EXACT_POSITIVE_AMS,
    )
    parser.add_argument("--year-definition", default=YEAR_DEFINITION)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--run", action="store_true", dest="run", default=RUN, help="Launch backend and publish new results."
    )
    mode.add_argument(
        "--dry-run", action="store_false", dest="run", help="Validate inputs without execution or writes."
    )
    args = parser.parse_args(argv)
    show_identity()
    try:
        execute(configuration(args))
    except (
        OSError,
        ValueError,
        InvalidOperation,
        RuntimeError,
        KeyError,
        csv.Error,
        subprocess.CalledProcessError,
    ) as error:
        print(f"run_flike_model: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
