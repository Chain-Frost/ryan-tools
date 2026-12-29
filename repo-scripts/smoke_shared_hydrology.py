"""Check the installed rainfall and peak-selection boundaries without a model executable."""

import argparse
from decimal import Decimal
from importlib import import_module
from importlib.metadata import requires, version
from importlib.util import find_spec
from pathlib import Path
from statistics import fmean
from sysconfig import get_path
from tempfile import TemporaryDirectory

from pyrorb import arr_result_summary, bom_ifd, rorb_codec, tuflow_rainfall
from smoke_test_installed_rorb import require_installed_below

from ryan_library.functions import engineering_units, ensemble_statistics, file_verification
from ryan_library.functions.hydrology import nested_storm_sources, nested_storms
from ryan_library.functions.RORB import storm_files


def _rainfall(folder: Path, *, candidate: bool) -> None:
    source = folder / "source.csv"
    source.write_bytes(
        b"IFD Design Rainfall Intensity (mm/h)\r\nDuration,Duration in min,1% AEP,1 in 200\r\n"
        b"30 min,30,24,28\r\n1 hour,60,18,20\r\n"
    )
    table = nested_storm_sources.read_bom_source(source)
    # Hydrology can be upgraded before PyRORB. During that transition the
    # two readers return distinct Python classes for the same CSV.
    owner = import_module("ryan_hydrology.bom_ifd") if find_spec("ryan_hydrology.bom_ifd") else bom_ifd
    if not isinstance(table, owner.BoMIFD) or getattr(table, "sha256", None) != file_verification.sha256_file(source):
        msg = "Nested storms did not retain the canonical BoM IFD type and fingerprint"
        raise RuntimeError(msg)
    curve = nested_storm_sources.curve_from_bom_file(source, "1% AEP", arf_override=1)
    storm = nested_storms.generate_storm(curve, 60, timestep_min=30, loading="FL")
    boundary = tuflow_rainfall.build_prepared_tuflow_rainfall(
        kind="gross",
        columns=("Catchment_mm",),
        time_edges_seconds=(0, 1800, 3600),
        depths_mm=(tuple(Decimal(str(value)) for value in storm.gross_mm),),
    )
    if candidate:
        adapter = import_module("pyrorb.ryan_hydrology")
        if adapter.build_gross_boundary({"Catchment_mm": storm}) != boundary:
            msg = "Nested storm export differs from the PyRORB gross rainfall boundary"
            raise RuntimeError(msg)
    path = folder / "site_RF_1p60m.csv"
    boundary.write_csv(path)
    try:
        storm_files.read_rainfall_series(path, "Catchment_mm")
    except storm_files.ConversionError as exc:
        if "gross_rainfall" not in str(exc):
            raise
    else:
        msg = "Imported a boundary without explicit gross rainfall confirmation"
        raise RuntimeError(msg)
    series = storm_files.read_rainfall_series(path, "Catchment_mm", gross_rainfall=True)
    stm = storm_files.build_stm("Synthetic", series).encode("utf-8")
    model = rorb_codec.parse_direct_design_stm(stm).model
    if (
        model.interval_depths_mm != (Decimal(12), Decimal(6))
        or model.timestep_hours != Decimal("0.5")
        or series.timestep_hours != engineering_units.convert_value(storm.timestep_min, "min", "h")
        or source.read_bytes() != getattr(table, "raw_bytes", None)
    ):
        msg = "BoM intensity to STEPPED to STM changed the source, interval depths or clock"
        raise RuntimeError(msg)


def _ensemble(*, candidate: bool) -> None:
    # Two complete ten-member populations share a clock. The rounded midpoint
    # and arithmetic residual produce different nearest-upper mean selections.
    site = {"site_id": "outlet", "aep_label": "1% AEP"}
    peaks = [0.1] * 5 + [0.2] * 5
    cells: list[dict[str, object]] = []
    for duration, values in ((30, peaks), (60, [0.12] * 10)):
        members = [
            {
                **site,
                "event_id": f"{duration}-{tp}",
                "ensemble_order": tp,
                "site_label": "Outlet",
                "metric_status": "complete",
                "declared_sample_count": 3,
                "declared_timestep_hours": 0.5,
                "peak_m3_s": value,
            }
            for tp, value in enumerate(values, 1)
        ]
        cells.append(
            {
                **site,
                "duration_min": duration,
                "expected_member_count": 10,
                "completed_member_count": 10,
                "complete_comparable_population": True,
                "members": members,
                "diagnostic_peak_ranking": list(reversed(members)),
                "observed_peak_mean_m3_s": fmean(values),
            }
        )
    summary = arr_result_summary.DeterministicSummary(
        {"cell_sites": cells, "critical_durations": [{**site, "comparable_across_durations": True}]}
    )
    (result,) = arr_result_summary.select_engineering_design(summary, statistic="mean", representative="nearest_upper")
    population = result["duration_populations"][0]
    selected = population["representative_peak_m3_s"]
    standard = ensemble_statistics.summarise_ordered_peaks(peaks, "mean", "nearest_upper")
    if (
        selected != 0.1
        or standard.selected_value != 0.2
        or {row["event_id"] for row in population["representative_candidates"]} != {f"30-{tp}" for tp in range(1, 6)}
        or result["status"] != "tied_representative_candidates"
        or result["adopted_event_id"] is not None
        or result["critical_durations_min"] != [30]
    ):
        msg = "The engineering tie policy, event identity or governing duration changed"
        raise RuntimeError(msg)
    if candidate:
        core = import_module("ryan_core.functions.ensemble_statistics")
        adapter = import_module("pyrorb.ryan_hydrology")
        if core is not ensemble_statistics:
            msg = "The ensemble compatibility path did not resolve to the installed Core module"
            raise RuntimeError(msg)
        rounded = core.summarise_ordered_peaks(peaks, "mean", "nearest_upper", selection="rounded_midpoint")
        review = adapter.review_pyrorb_summary(summary, **site, durations_min=(30, 60))
        if rounded.selected_value != selected or review.critical_durations_min != (30,) or len(review.omissions) != 20:
            msg = "Candidate scalar selection or storm review differs from the installed reference"
            raise RuntimeError(msg)


def main() -> None:
    """Reject checkout imports and exercise both consumer paths in a wheel installation."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--candidate",
        action="store_true",
        help="Require the shared Hydrology reader, Core selection and PyRORB adapters.",
    )
    args = parser.parse_args()
    candidate = args.candidate or find_spec("pyrorb.ryan_hydrology") is not None
    root = Path(get_path("purelib")).resolve()
    for module in (
        arr_result_summary,
        bom_ifd,
        rorb_codec,
        tuflow_rainfall,
        engineering_units,
        ensemble_statistics,
        file_verification,
        nested_storm_sources,
        nested_storms,
        storm_files,
    ):
        require_installed_below(module.__file__, root, module.__name__)
    if candidate:
        owner = import_module("ryan_hydrology.bom_ifd")
        adapter = import_module("pyrorb.ryan_hydrology")
        for module in (owner, adapter):
            require_installed_below(module.__file__, root, module.__name__)
        for name in ("read_bom_ifd_csv", "parse_bom_ifd_csv", "BoMIFD", "BoMProbability"):
            if getattr(bom_ifd, name) is not getattr(owner, name):
                msg = f"PyRORB compatibility export differs from Ryan Hydrology: {name}"
                raise RuntimeError(msg)
        if any(line.lower().startswith("pyrorb") for line in requires("ryan-hydrology") or ()):
            msg = "Ryan Hydrology must not require PyRORB, even through an extra"
            raise RuntimeError(msg)
    for package in ("ryan-tools", "ryan-core", "ryan-hydrology", "pyrorb"):
        print(package, version(package))
    with TemporaryDirectory() as directory:
        _rainfall(Path(directory), candidate=candidate)
    _ensemble(candidate=candidate)
    print(f"Installed rainfall and engineering ensemble checks passed (candidate={candidate}).")


if __name__ == "__main__":
    main()
