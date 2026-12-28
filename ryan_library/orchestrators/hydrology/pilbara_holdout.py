"""Compare sealed Pilbara results against a predeclared local table of source ARI flows."""

import argparse
import json
from math import isfinite
from pathlib import Path
from typing import cast

from ...functions.hydrology.regional_flow.methods import ARIS
from .regional_hydrology_workflow import RESULT_VERSION, digest, object_value, read_json, required_text, rows

METHODS = {"FLAVELL_PILBARA_2000", "FLAVELL_PILBARA_2006"}


def compare(run: Path, reference: Path, *, reference_sha256: str, relative_tolerance: float) -> dict[str, object]:  # noqa: C901 - retain the benchmarked workflow order
    """Require one independent positive reference per calculated Pilbara event, in m³/s."""
    if isinstance(relative_tolerance, bool) or not 0 <= relative_tolerance < 1:
        msg = "Specify the agreed fractional tolerance in [0,1)"
        raise ValueError(msg)
    if digest(reference) != reference_sha256:
        msg = "Reference digest mismatch"
        raise ValueError(msg)
    manifest = run / "integration_manifest.json"
    run_hash = digest(manifest)
    source = run / "common_results.json"
    source_hash = digest(source)
    receipt = read_json(manifest)
    if object_value(receipt["outputs"]).get(source.name) != source_hash:
        msg = "Unsealed results"
        raise ValueError(msg)
    payload = read_json(source)
    records = payload.get("records")
    if (
        payload.get("schema") != RESULT_VERSION
        or not isinstance(records, list)
        or payload.get("project_id") != receipt["project_id"]
    ):
        msg = "Wrong result schema or project"
        raise ValueError(msg)
    expected: dict[tuple[str, str, int], float] = {}
    for row in rows(reference, {"catchment_id", "method", *(f"q{a}_m3s" for a in ARIS)}):
        name = required_text(row["catchment_id"], "catchment")
        method = row["method"]
        for ari in ARIS:
            key = (name, method, ari)
            q = float(row[f"q{ari}_m3s"])
            if key in expected or method not in METHODS or not isfinite(q) or q <= 0:
                msg = f"Invalid or duplicate reference: {key}"
                raise ValueError(msg)
            expected[key] = q
    if not expected:
        msg = "No reference events"
        raise ValueError(msg)
    results: list[dict[str, object]] = []
    failures = 0
    for raw in cast(list[object], records):
        item = object_value(raw)
        method = required_text(item["method_id"], "method")
        if method not in METHODS:
            continue
        q = item["peak_flow_m3s"]
        if q is None and item["status"] != "CALCULATED_REVIEW":
            continue
        ari = item["source_event_value"]
        if (
            item["source_event_kind"] != "partial_series_ari_years"
            or isinstance(ari, bool)
            or not isinstance(ari, (int, float))
            or ari not in ARIS
            or item["source_ari_years"] != ari
            or item["status"] != "CALCULATED_REVIEW"
            or item["geometry_hold"] is not None
            or isinstance(q, bool)
            or not isinstance(q, (int, float))
            or not isfinite(q)
            or q <= 0
        ):
            msg = "Ineligible numerical record"
            raise ValueError(msg)
        key = (required_text(item["catchment_id"], "catchment"), method, int(ari))
        if key not in expected:
            msg = f"Unmatched or duplicate result: {key}"
            raise ValueError(msg)
        target = expected.pop(key)
        error = (q - target) / target
        if not isfinite(error):
            msg = "Nonfinite comparison"
            raise ValueError(msg)
        passed = abs(error) <= relative_tolerance
        failures += int(not passed)
        results.append(
            {
                "key": key,
                "reference_m3s": target,
                "computed_m3s": q,
                "relative_error": error,
                "within_tolerance": passed,
            }
        )
    if expected:
        msg = f"Missing expected flows: {sorted(expected)}"
        raise ValueError(msg)
    if digest(reference) != reference_sha256 or digest(source) != source_hash or digest(manifest) != run_hash:
        msg = "Inputs changed during comparison"
        raise ValueError(msg)
    return {
        "scope": "Pilbara numerical comparison only",
        "manifest_sha256": run_hash,
        "reference_sha256": reference_sha256,
        "relative_tolerance": relative_tolerance,
        "failures": failures,
        "events": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True, type=Path)
    parser.add_argument("--reference", required=True, type=Path)
    parser.add_argument("--reference-sha256", required=True)
    parser.add_argument("--relative-tolerance", required=True, type=float)
    args = parser.parse_args()
    try:
        report = compare(
            args.run, args.reference, reference_sha256=args.reference_sha256, relative_tolerance=args.relative_tolerance
        )
    except (OSError, ValueError, KeyError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, allow_nan=False, indent=2))
    return int(report["failures"] != 0)


if __name__ == "__main__":
    raise SystemExit(main())
