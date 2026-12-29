"""Compare installed prepared TP screening with the retained original component CSVs.

Run offline in the joint checked-wheel environment. The caller supplies
explicit verified-resource references, original member hashes, and the same
BoM IFD input to both paths. No resource conversion or download occurs.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import time
from importlib.metadata import version
from pathlib import Path
from typing import Any

from pytuflow.arr.temporal_patterns import TemporalPatternSet

from ryan_library.functions.hydrology.nested_storm_sources import read_bom_source
from ryan_library.functions.hydrology.rainfall_loss_screening import (
    LossSpec,
    ScreeningStatus,
    screen_bom_ifd_csv,
)
from ryan_library.orchestrators.hydrology.rainfall_loss_workflow import (
    load_prepared_bom_patterns,
    preflight_temporal_pattern_durations,
)

AEPS = ("50%", "20%", "10%", "5%", "2%", "1%")
AREAS = (2.0, 100.0, 350.0)


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def compare_case(
    args: argparse.Namespace, *, area: float, paired: bool, durations: tuple[int, ...], aeps: tuple[str, ...]
) -> dict[str, object]:
    start = time.perf_counter()
    # PyTUFLOW's public constructor/selector is intentionally the reference.
    original: Any = TemporalPatternSet.from_files(
        str(args.point_csv), str(args.areal_csv) if paired else None, catchment_area=area
    )
    original_load_seconds = time.perf_counter() - start
    start = time.perf_counter()
    prepared, audit = load_prepared_bom_patterns(
        args.point_reference, args.areal_reference if paired else None, area_km2=area
    )
    prepared_load_seconds = time.perf_counter() - start
    require(len(audit) == (2 if paired else 1), "Prepared resource provenance is incomplete")
    for fallback in (False, True):
        expected = preflight_temporal_pattern_durations(
            original, durations=durations, aeps=aeps, area_km2=area, allow_point_fallback=fallback
        )
        actual = preflight_temporal_pattern_durations(
            prepared, durations=durations, aeps=aeps, area_km2=area, allow_point_fallback=fallback
        )
        require(actual == expected, f"Preflight mismatch: area={area}, paired={paired}, fallback={fallback}")
    require(bool(actual.included_durations), "No comparable admitted duration")
    start = time.perf_counter()
    for duration in actual.included_durations:
        for aep in aeps:
            require(
                prepared.patterns(duration, aep, "aep") == original.patterns(duration, aep, "aep"),
                f"Pattern selection mismatch: {area}, {duration}, {aep}",
            )
    selection_seconds = time.perf_counter() - start
    # Explicit, authored comparison factors/losses, not site recommendations.
    loss = LossSpec(1.0, continuing_loss_mm_per_hour=0.1)
    start = time.perf_counter()
    before = screen_bom_ifd_csv(
        args.ifd,
        temporal_patterns=original,
        default_losses=loss,
        losses_by_aep={},
        aeps=aeps,
        durations_min=actual.included_durations,
    )
    original_screen_seconds = time.perf_counter() - start
    start = time.perf_counter()
    after = screen_bom_ifd_csv(
        args.ifd,
        temporal_patterns=prepared,
        default_losses=loss,
        losses_by_aep={},
        aeps=aeps,
        durations_min=actual.included_durations,
    )
    prepared_screen_seconds = time.perf_counter() - start
    require(before == after, f"Screening result mismatch: area={area}, paired={paired}")
    positives = sum(item.status == ScreeningStatus.POSITIVE for item in after)
    require(positives > 0, "Comparison must exercise positive rainfall excess")
    return {
        "area_km2": area,
        "paired": paired,
        "durations": actual.included_durations,
        "omitted_durations": actual.omitted_durations,
        "point_fallback_durations": actual.point_fallback_durations,
        "aep_labels": aeps,
        "selection_comparisons": len(actual.included_durations) * len(aeps),
        "screening_rows": len(after),
        "positive_rows": positives,
        "unresolved_rows": sum(item.status == ScreeningStatus.UNRESOLVED for item in after),
        "original_load_seconds": original_load_seconds,
        "prepared_load_seconds": prepared_load_seconds,
        "paired_selection_seconds": selection_seconds,
        "original_screen_seconds": original_screen_seconds,
        "prepared_screen_seconds": prepared_screen_seconds,
        "prepared_resource_audit": audit,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("point-reference", "areal-reference", "point-csv", "areal-csv", "ifd", "receipt"):
        parser.add_argument(f"--{option}", required=True, type=Path)
    parser.add_argument("--point-csv-sha256", required=True)
    parser.add_argument("--areal-csv-sha256", required=True)
    args = parser.parse_args()
    require(sha256(args.point_csv) == args.point_csv_sha256, "Original point member hash mismatch")
    require(sha256(args.areal_csv) == args.areal_csv_sha256, "Original areal member hash mismatch")
    ifd = read_bom_source(args.ifd)
    available = {probability.label for probability in ifd.probabilities}
    aeps = tuple(aep for aep in AEPS if aep in available)
    require(bool(aeps), "BoM IFD must contain a comparable percentage AEP")
    results = [
        compare_case(args, area=area, paired=paired, durations=tuple(ifd.durations_min), aeps=aeps)
        for area in AREAS
        for paired in (False, True)
    ]
    receipt = {
        "status": "passed",
        "python": platform.python_version(),
        "platform": platform.platform(),
        "pyrorb": version("pyrorb"),
        "ryan-hydrology": version("ryan-hydrology"),
        "pytuflow": version("pytuflow"),
        "ryan-tools": version("ryan-tools"),
        "pyarrow": version("pyarrow"),
        "point_csv_sha256": args.point_csv_sha256,
        "areal_csv_sha256": args.areal_csv_sha256,
        "point_reference_sha256": sha256(args.point_reference),
        "areal_reference_sha256": sha256(args.areal_reference),
        "ifd_sha256": sha256(args.ifd),
        "cases": results,
    }
    with args.receipt.open("x", encoding="utf-8") as stream:
        json.dump(receipt, stream, indent=2, allow_nan=False)
        stream.write("\n")


if __name__ == "__main__":
    main()
