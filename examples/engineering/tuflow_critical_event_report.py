"""Process synthetic TUFLOW POMM files and verify the critical-event workbook.

There are two 1% AEP durations and four temporal patterns per duration. At
the single flow reporting location, the 60-minute mean magnitude is 30 m³/s
and TP03 is its nearest observed event at 20 m³/s. The 120-minute mean and
representative magnitude are both 23 m³/s. Ranking durations by statistic
makes 60 minutes critical. One simulated peak is a reverse discharge, so the
test also checks the difference between its signed value and magnitude.
The workbook flags the critical event at the shortest tested duration.

The inputs are temporary CSV files and no TUFLOW executable is required.
Use --output-directory with an existing directory to keep the checked workbook.
"""

import argparse
import csv
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
from ryan_core.functions.ensemble_settings import RANK, REP, STAT, Policy

from ryan_library.functions.tuflow.pomm_utils import save_peak_report_mean
from ryan_library.processors.tuflow.base_processor import BaseProcessor
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection

OUTPUT_DIRECTORY: Path | None = None
TEMPORAL_PATTERNS = ("TP01", "TP02", "TP03", "TP04")
SIGNED_PEAKS_M3S = {60: (0, 10, -20, 90), 120: (21, 22, 23, 26)}


def _write_pomm(path: Path, run_code: str, discharge_m3s: int) -> None:
    """Store the synthetic maximum and minimum in POMM's columnwise format."""
    with path.open("x", encoding="utf-8", newline="") as stream:
        csv.writer(stream).writerows(
            [
                (run_code, "Location", "Flow"),
                ("", "Time", "Crossing"),
                ("", "Maximum (Extracted from Time Series)", max(0, discharge_m3s)),
                ("", "Time of Maximum", 1),
                ("", "Minimum (Extracted From Time Series)", min(0, discharge_m3s)),
                ("", "Time of Minimum", 2),
            ]
        )


def _export_report(inputs: Path, output_directory: Path) -> Path:
    collection = ProcessorCollection()
    for duration, discharges in SIGNED_PEAKS_M3S.items():
        for tp, discharge in zip(TEMPORAL_PATTERNS, discharges, strict=True):
            run = f"Synthetic_01p_{duration:04d}m_{tp}"
            path = inputs / f"{run}_POMM.csv"
            _write_pomm(path, run, discharge)
            processor = BaseProcessor.from_file(file_path=path)
            processor.process()
            if not processor.processed:
                msg = f"Failed to process {path.name}"
                raise AssertionError(msg)
            collection.add_processor(processor)

    policy = Policy(STAT.MEAN, REP.NEAREST_LOWER, RANK.STATISTIC)
    save_peak_report_mean(
        collection.combine_raw(),
        output_directory,
        "synthetic",
        selection=policy,
        standard_durations=tuple(SIGNED_PEAKS_M3S),
        expected_tps=TEMPORAL_PATTERNS,
    )
    return output_directory / "synthetic_selection_peaks.xlsx"


def _verify_report(path: Path) -> None:
    """Read the published workbook and verify the selection and source values."""
    # The pandas-stubs overload includes optional Excel engines outside the example's requirements.
    sheets = pd.read_excel(path, sheet_name=["aep-selection-max", "aep-dur-selection", "POMM"])  # pyright: ignore[reportUnknownMemberType]
    critical = sheets["aep-selection-max"]
    durations = sheets["aep-dur-selection"]
    source = sheets["POMM"]

    fields = [
        "aep_text",
        "duration_text",
        "statistic_value",
        "representative_value",
        "representative_TP",
        "count_TP",
        "file",
    ]
    selected_file = "Synthetic_01p_0060m_TP03_POMM.csv"
    expected_critical = ("01p", "0060m", 30.0, 20.0, "TP03", 4, selected_file)
    observed_critical = list(critical[fields].itertuples(index=False, name=None))
    if observed_critical != [expected_critical]:
        msg = f"Unexpected critical-event selection: {observed_critical}"
        raise AssertionError(msg)
    observed_durations = set(durations[fields].itertuples(index=False, name=None))
    if observed_durations != {
        expected_critical,
        ("01p", "0120m", 23.0, 23.0, "TP03", 4, "Synthetic_01p_0120m_TP03_POMM.csv"),
    }:
        msg = f"Unexpected duration summaries: {observed_durations}"
        raise AssertionError(msg)

    signed_and_magnitude = source.loc[source["file"] == selected_file, ["SignedAbsMax", "AbsMax"]]
    if len(source) != 8 or list(signed_and_magnitude.itertuples(index=False, name=None)) != [(-20.0, 20.0)]:
        msg = f"Unexpected signed discharge or magnitude in {selected_file}"
        raise AssertionError(msg)


def main() -> None:
    """Generate the synthetic report and fail if its contents diverge from the benchmark."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output-directory", type=Path, default=OUTPUT_DIRECTORY, help="Existing directory to keep the workbook"
    )
    output_directory: Path | None = parser.parse_args().output_directory
    if output_directory is not None and not output_directory.is_dir():
        parser.error(f"Expected an existing output directory: {output_directory}")

    with TemporaryDirectory(prefix="synthetic-pomm-") as directory:
        inputs = Path(directory)
        try:
            report = _export_report(inputs, output_directory or inputs)
        except FileExistsError as exc:
            parser.exit(1, f"{exc}\n")
        _verify_report(report)
        print("Critical 1% AEP duration 60 min, mean 30 m³/s, representative TP03 at 20 m³/s magnitude")
        if output_directory is not None:
            print(f"Verified {report}")


if __name__ == "__main__":
    main()
