"""Portable QA and reviewed regional-flow handoff; no GIS runtime dependency."""

import csv
import hashlib
import json
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path
from typing import Literal, cast

from ..units import Quantity, convert_value

# Exact interface reviewed against PR #5 cf0d2c33 (not an import from its branch).
HANDOFF_FIELDS = (
    "catchment_id",
    "region",
    "region_evidence",
    "area_km2",
    "centroid_lat_deg",
    "centroid_lon_deg",
    "outlet_lat_deg",
    "outlet_lon_deg",
    "coordinate_crs",
    "mainstream_length_km",
    "eas_m_per_km",
    "slope_method",
    "geometry_source",
    "slope_source",
    "mar_mm",
    "rain_12h_50ari_mm",
    "rain_24h_50ari_mm",
    "rainfall_source",
)
RECORD_FIELDS = (
    "catchment_id",
    "area_m2",
    "centroid_lat_deg",
    "centroid_lon_deg",
    "outlet_lat_deg",
    "outlet_lon_deg",
    "length_m",
    "eas_m_per_m",
    "qa_status",
    "warnings",
    "profile_file",
)
REVIEW_FIELDS = (
    "catchment_id",
    "manifest_sha256",
    "reviewer",
    "review_evidence",
    "region",
    "region_evidence",
)
PROFILE_FIELDS = ("distance_m", "elevation_m")


@dataclass(frozen=True)
class ProfileMetrics:
    """Signed outlet-referenced area and slope; no correction for negative values."""

    length_m: float
    integral_m2: float
    eas_m_per_m: float
    minimum_below_outlet_m: float
    uphill_downstream_segments: int

    @property
    def eas_m_per_km(self) -> float:
        return self.eas_m_per_m * 1000.0


def profile_metrics(
    pairs: Sequence[tuple[float, float]],
    *,
    orientation: Literal["outlet_first", "headwater_first"],
    distance_unit: str = "m",
    elevation_unit: str = "m",
) -> ProfileMetrics:
    """Independent trapezoid oracle for Ryan's EAS, with the output in canonical metres.

    Chainage must start at zero and increase in the declared distance unit.
    Elevations must use one consistent vertical datum. Units describe numerical
    scale only; they do not establish CRS or vertical datum.
    """
    if orientation not in ("outlet_first", "headwater_first"):
        msg = "Explicit profile orientation required"
        raise ValueError(msg)
    if len(pairs) < 2 or any(not math.isfinite(v) for p in pairs for v in p):
        msg = "At least two finite profile samples required"
        raise ValueError(msg)
    if not Quantity(0, distance_unit).matches_unit("m") or not Quantity(0, elevation_unit).matches_unit("m"):
        pairs = [
            (convert_value(float(distance), distance_unit, "m"), convert_value(float(elevation), elevation_unit, "m"))
            for distance, elevation in pairs
        ]
    if pairs[0][0] != 0 or any(b[0] <= a[0] for a, b in pairwise(pairs)):
        msg = "Chainage must start at zero and strictly increase"
        raise ValueError(msg)
    length = pairs[-1][0]
    samples = list(pairs) if orientation == "outlet_first" else [(length - x, z) for x, z in reversed(pairs)]
    outlet_height = samples[0][1]
    area = math.fsum(
        (b[0] - a[0]) * ((a[1] - outlet_height) + (b[1] - outlet_height)) / 2 for a, b in pairwise(samples)
    )
    slope = 2 * area / length**2
    if not math.isfinite(slope):
        msg = "Invalid profile slope"
        raise ValueError(msg)
    return ProfileMetrics(
        length, area, slope, min(z - outlet_height for _, z in samples), sum(b[1] < a[1] for a, b in pairwise(samples))
    )


def safe_id(value: str) -> str:
    """Match the PR #5 safe ID contract, including Windows filename restrictions."""
    if (
        not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", value)
        or value.endswith(".")
        or re.fullmatch(r"(?i:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])", value.split(".", maxsplit=1)[0])
    ):
        msg = f"Invalid catchment ID: {value!r}"
        raise ValueError(msg)
    return value


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def read_table(path: Path, fields: tuple[str, ...]) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        headers = reader.fieldnames or []
        if len(headers) != len(fields) or set(headers) != set(fields):
            msg = f"{path.name}: expected {fields}"
            raise ValueError(msg)
        rows: list[dict[str, str]] = []
        for row in reader:
            if None in row or any(v is None for v in row.values()):
                msg = f"{path.name}: malformed row {reader.line_num}"
                raise ValueError(msg)
            rows.append({k: v.strip() for k, v in row.items()})
    return rows


def index_rows(rows: Sequence[dict[str, str]]) -> dict[str, dict[str, str]]:
    result: dict[str, dict[str, str]] = {}
    seen: set[str] = set()
    for row in rows:
        key = safe_id(row["catchment_id"])
        if key.casefold() in seen:
            msg = f"Duplicate catchment ID: {key}"
            raise ValueError(msg)
        seen.add(key.casefold())
        result[key] = row
    return result


def write_table(path: Path, fields: tuple[str, ...], rows: Sequence[dict[str, str]]) -> None:
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def number(value: str, name: str) -> float:
    x = float(value)
    if not math.isfinite(x):
        msg = f"{name}: nonfinite"
        raise ValueError(msg)
    return x


def verified_files(run: Path) -> tuple[str, set[str], bool]:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Verify a sealed native run and every listed derived artefact before use."""
    manifest_path = run / "manifest.json"
    manifest_hash = sha256(manifest_path)
    # Decode as object then validate keys/types at the boundary.
    raw: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        msg = "Invalid manifest"
        raise ValueError(msg)
    manifest = cast("dict[object, object]", raw)
    if manifest.get("schema") != "issue7-catchment-run-v1":
        msg = "Unsupported run manifest schema"
        raise ValueError(msg)
    routing = manifest.get("routing")
    if routing not in ("synthetic_precomputed", "GRASS r.watershed -s"):
        msg = "Unsupported routing provenance"
        raise ValueError(msg)
    synthetic_data = manifest.get("synthetic_data", False)
    if not isinstance(synthetic_data, bool):
        msg = "Invalid synthetic_data marker"
        raise ValueError(msg)
    files = manifest.get("files")
    if not isinstance(files, dict):
        msg = "Manifest requires output hashes"
        raise ValueError(msg)
    validated: set[str] = set()
    for name, expected in cast("dict[object, object]", files).items():
        if not isinstance(name, str) or not isinstance(expected, str):
            msg = "Invalid manifest entry"
            raise ValueError(msg)
        path = run / name
        if not path.resolve().is_relative_to(run.resolve()) or not path.is_file() or sha256(path) != expected:
            msg = f"Missing, external or changed run artefact: {name}"
            raise ValueError(msg)
        validated.add(name)
    if (
        not {
            "characteristics.csv",
            "catchments.gpkg",
            "directions.tif",
            "accumulation.tif",
            "conditioned.tif",
            "terrain/analysis_dem.tif",
            "terrain/terrain_source_index.tif",
        }
        <= validated
    ):
        msg = "Missing required run artefacts"
        raise ValueError(msg)
    optional_qa = manifest.get("optional_qa", {})
    if not isinstance(optional_qa, dict):
        msg = "Invalid optional QA declaration"
        raise ValueError(msg)
    qa = cast("dict[object, object]", optional_qa)
    if any(k not in ("reference", "snap") or not isinstance(v, dict) for k, v in qa.items()):
        msg = "Invalid optional QA declaration"
        raise ValueError(msg)
    required_qa: set[str] = {"qa_diagnostics.json"} if qa else set()
    if "reference" in qa:
        required_qa.add("reference_comparison.csv")
    if "snap" in qa:
        required_qa.add("snap_sensitivity.csv")
    if not required_qa <= validated:
        msg = "Missing sealed optional QA artefacts"
        raise ValueError(msg)
    return manifest_hash, validated, synthetic_data or routing == "synthetic_precomputed"


def export_reviewed(  # noqa: C901 - retain the benchmarked validation and calculation order
    run: Path, review: Path, output: Path, *, allow_synthetic: bool = False, include_held: bool = False
) -> int:
    """Export reviewed inputs, optionally retaining held IDs as non-calculable reporting rows."""
    manifest, files, synthetic = verified_files(run)
    if synthetic and not allow_synthetic:
        msg = "Synthetic runs require explicit allow_synthetic for offline tests only"
        raise ValueError(msg)
    tag = "SYNTHETIC OFFLINE TEST; " if synthetic else ""
    records = index_rows(read_table(run / "characteristics.csv", RECORD_FIELDS))
    reviews = index_rows(read_table(review, REVIEW_FIELDS))
    if not records or not reviews.keys() <= records.keys() or (not reviews and not include_held):
        msg = "Review must identify existing catchments (empty only in held-reporting mode)"
        raise ValueError(msg)
    rows: list[dict[str, str]] = []
    for key, approved in reviews.items():
        record = records[key]
        if record["qa_status"] != "REVIEW_REQUIRED":
            msg = f"{key}: blocked or unrecognised QA status"
            raise ValueError(msg)
        if approved["manifest_sha256"] != manifest or not approved["reviewer"] or not approved["review_evidence"]:
            msg = f"{key}: missing or stale engineering approval"
            raise ValueError(msg)
        region = approved["region"]
        if synthetic and region == "pilbara_typical":
            msg = "Synthetic test cannot establish regional applicability"
            raise ValueError(msg)
        if region not in ("", "other", "pilbara_typical") or (
            region == "pilbara_typical" and not approved["region_evidence"]
        ):
            msg = f"{key}: invalid regional applicability evidence"
            raise ValueError(msg)
        profile = record["profile_file"]
        if profile != f"profile-{key}.csv" or profile not in files:
            msg = f"{key}: missing or mismatched sealed profile"
            raise ValueError(msg)
        metrics = profile_metrics(
            [
                (number(r["distance_m"], "distance"), number(r["elevation_m"], "elevation"))
                for r in read_table(run / profile, PROFILE_FIELDS)
            ],
            orientation="outlet_first",
        )
        area = number(record["area_m2"], "area")
        length = number(record["length_m"], "length")
        slope = number(record["eas_m_per_m"], "EAS")
        if (
            area <= 0
            or slope <= 0
            or not math.isclose(length, metrics.length_m, rel_tol=1e-9, abs_tol=1e-7)
            or not math.isclose(slope, metrics.eas_m_per_m, rel_tol=1e-9, abs_tol=1e-12)
        ):
            msg = f"{key}: invalid area, length or signed EAS; review profile"
            raise ValueError(msg)
        row: dict[str, str] = dict.fromkeys(HANDOFF_FIELDS, "")
        for p in ("outlet", "centroid"):
            lat = number(record[f"{p}_lat_deg"], "latitude")
            lon = number(record[f"{p}_lon_deg"], "longitude")
            if not (-90 < lat < 0 and 0 < lon <= 180):
                msg = f"{key}: expected signed southern latitude and eastern longitude"
                raise ValueError(msg)
            row[f"{p}_lat_deg"], row[f"{p}_lon_deg"] = str(lat), str(lon)
        qa = f"automated QA {record['qa_status']}; original warnings: {record['warnings'] or '(none recorded)'}"
        row.update(
            catchment_id=key,
            region=region,
            region_evidence=approved["region_evidence"],
            area_km2=str(area / 1e6),
            mainstream_length_km=str(length / 1000),
            eas_m_per_km=str(slope * 1000),
            coordinate_crs="EPSG:4326",
            slope_method="equal_area_mainstream",
            geometry_source=f"{tag}manifest SHA256 {manifest}; catchments.gpkg; {key}; reviewer {approved['reviewer']}; review {approved['review_evidence']}; {qa}",
            slope_source=f"{tag}manifest SHA256 {manifest}; {profile}; outlet-referenced EAS; reviewer {approved['reviewer']}; review {approved['review_evidence']}; {qa}",
        )
        # The consumer may be opened in Excel; no formula-like reviewer inputs.
        if row["region_evidence"].lstrip().startswith(("=", "+", "@", "-")):
            msg = "Unsafe region evidence for CSV"
            raise ValueError(msg)
        rows.append(row)
    if include_held:
        for key, record in records.items():
            if key in reviews:
                continue
            # No candidate numbers, regional applicability, or coordinates reach either consumer.
            held: dict[str, str] = dict.fromkeys(HANDOFF_FIELDS, "")
            evidence = (
                f"{tag}ENGINEERING HOLD; manifest SHA256 {manifest}; {key}; "
                f"automated QA {record['qa_status']}; no manifest-bound approval supplied; "
                f"original warnings: {record['warnings'] or '(none recorded)'}"
            )
            held.update(catchment_id=key, geometry_source=evidence, slope_source=evidence)
            rows.append(held)
        # Preserve the original outlet order, not the order of reviewer selections.
        by_id = index_rows(rows)
        rows = [by_id[key] for key in records]
    write_table(output, HANDOFF_FIELDS, rows)
    return len(rows)
