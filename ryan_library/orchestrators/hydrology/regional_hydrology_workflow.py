"""Versioned offline review orchestration using the component APIs."""

import csv
import hashlib
import io
import json
import re
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from importlib import import_module
from importlib.util import find_spec
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Literal, cast

from ...functions.hydrology import regional_schema
from ...functions.hydrology.regional_flow_comparison.comparison import run_comparison
from ...functions.hydrology.regional_integration.evidence import check_geometry, check_historical_ifd
from ...functions.hydrology.regional_integration.inventory import method_inventory
from ...functions.hydrology.regional_integration.screening import normalize_trace
from .regional_flow_workflow import run_workflow

if TYPE_CHECKING:
    from .regional_batch import BatchSite

CONFIG_VERSION = "regional-project-v1"
RESULT_VERSION = "regional-common-results-v1"
FAMILIES = {"pilbara", "rffe", "goldfields", "arr1987", "kimberley", "wheatbelt"}
NATIVE_METHODS = {"FLAVELL_PILBARA_2000", "FLAVELL_PILBARA_2006", "ARR_RFFE"}
INPUT_FIELDS: set[str] = set(regional_schema.CATCHMENT_FIELDS)
FLOW_FIELDS: set[str] = set(regional_schema.FLOW_FIELDS)
RUN_FILES = {
    "catchments.csv",
    "flow_comparison.csv",
    "calculation_records.json",
    "input_catchments.csv",
    "rffe_request_manifest.csv",
    "rffe_review_template.csv",
}
RESULT_STATUSES = {"CALCULATED_REVIEW", "EXTERNAL_RESULT_REVIEW"}


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def object_value(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        msg = "Expected JSON object"
        raise ValueError(msg)
    return cast(dict[str, object], value)


def unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            msg = f"Duplicate JSON key: {key}"
            raise ValueError(msg)
        result[key] = value
    return result


def reject_constant(value: str) -> object:
    msg = f"Non-finite JSON token: {value}"
    raise ValueError(msg)


def read_json(path: Path) -> dict[str, object]:
    return object_value(json.loads(path.read_bytes(), object_pairs_hook=unique, parse_constant=reject_constant))


def required_text(value: object, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        msg = f"{label}: nonblank string required"
        raise ValueError(msg)
    return value


def exact_keys(value: dict[str, object], keys: set[str]) -> None:
    if set(value) != keys:
        msg = f"Unsupported keys: expected {sorted(keys)}"
        raise ValueError(msg)


@dataclass(frozen=True)
class ReviewedInput:
    path: Path
    sha256: str
    review_evidence: str

    def verify(self) -> None:
        if not self.path.is_file() or digest(self.path) != self.sha256:
            msg = f"Missing or changed reviewed input: {self.path.name}"
            raise ValueError(msg)


@dataclass(frozen=True)
class HistoricalIFD:
    catchment_id: str
    manifest: ReviewedInput
    raw_source: ReviewedInput


@dataclass(frozen=True)
class Config:
    project_id: str
    output: Path
    catchments: ReviewedInput
    rffe: ReviewedInput | None
    comparison: bool
    families: tuple[str, ...]
    screening_traces: tuple[ReviewedInput, ...]
    data_dictionary: bool = False
    geometry_manifest: ReviewedInput | None = None
    geometry_review: ReviewedInput | None = None
    historical_ifd: tuple[HistoricalIFD, ...] = ()
    arr1987_requests: ReviewedInput | None = None
    regional_selection: ReviewedInput | None = None
    regional_boundary_catalogue: ReviewedInput | None = None


def reviewed_input(value: object, base: Path) -> ReviewedInput:
    item = object_value(value)
    exact_keys(item, {"path", "sha256", "review_evidence"})
    sha = required_text(item["sha256"], "sha256")
    if re.fullmatch(r"[0-9a-f]{64}", sha) is None:
        msg = "Invalid SHA-256"
        raise ValueError(msg)
    result = ReviewedInput(
        (base / required_text(item["path"], "path")).resolve(),
        sha,
        required_text(item["review_evidence"], "review_evidence"),
    )
    result.verify()
    return result


def load_config(path: Path) -> Config:  # noqa: C901 - retain the benchmarked workflow order
    """Validate a pinned local input configuration; no network or GIS execution."""
    raw = read_json(path)
    raw.setdefault("screening_traces", [])
    raw.setdefault("data_dictionary", False)
    raw.setdefault("geometry_manifest", None)
    raw.setdefault("geometry_review", None)
    raw.setdefault("historical_ifd", [])
    raw.setdefault("arr1987_requests", None)
    raw.setdefault("regional_selection", None)
    raw.setdefault("regional_boundary_catalogue", None)
    exact_keys(
        raw,
        {
            "schema",
            "project_id",
            "output_dir",
            "reviewed_catchments",
            "reviewed_rffe",
            "rffp_comparison",
            "requested_method_families",
            "screening_traces",
            "data_dictionary",
            "geometry_manifest",
            "geometry_review",
            "historical_ifd",
            "arr1987_requests",
            "regional_selection",
            "regional_boundary_catalogue",
        },
    )
    if raw["schema"] != CONFIG_VERSION:
        msg = "Unsupported project schema"
        raise ValueError(msg)
    project = required_text(raw["project_id"], "project_id")
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", project) is None:
        msg = "Unsafe project identifier"
        raise ValueError(msg)
    base = path.resolve().parent
    output = base / required_text(raw["output_dir"], "output_dir")
    if output.exists() or output.is_symlink() or not output.parent.is_dir():
        msg = "Output must be new, with an existing parent"
        raise ValueError(msg)
    output = output.resolve()
    catchments = reviewed_input(raw["reviewed_catchments"], base)
    rffe = reviewed_input(raw["reviewed_rffe"], base) if raw["reviewed_rffe"] is not None else None
    if path.resolve().is_relative_to(output) or any(
        item.path.is_relative_to(output) for item in (catchments, rffe) if item is not None
    ):
        msg = "Output cannot contain original inputs"
        raise ValueError(msg)
    comparison = raw["rffp_comparison"]
    if not isinstance(comparison, bool):
        msg = "rffp_comparison must be boolean"
        raise ValueError(msg)
    families = raw["requested_method_families"]
    if not isinstance(families, list):
        msg = "requested_method_families must be an array"
        raise ValueError(msg)
    names = tuple(required_text(v, "family") for v in cast(list[object], families))
    if len(set(names)) != len(names) or not {"pilbara", "rffe"} <= set(names) <= FAMILIES:
        msg = "Offline v1 requires pilbara and rffe, with optional known held families"
        raise ValueError(msg)
    traces = raw["screening_traces"]
    if not isinstance(traces, list):
        msg = "screening_traces must be an array"
        raise ValueError(msg)
    reviewed_traces = tuple(reviewed_input(item, base) for item in cast(list[object], traces))
    if len({item.path for item in reviewed_traces}) != len(reviewed_traces):
        msg = "Duplicate screening trace path"
        raise ValueError(msg)
    if any(item.path.is_relative_to(output) for item in reviewed_traces):
        msg = "Output cannot contain original screening inputs"
        raise ValueError(msg)
    dictionary = raw["data_dictionary"]
    if not isinstance(dictionary, bool):
        msg = "data_dictionary must be boolean"
        raise ValueError(msg)
    geometry_manifest = reviewed_input(raw["geometry_manifest"], base) if raw["geometry_manifest"] is not None else None
    geometry_review = reviewed_input(raw["geometry_review"], base) if raw["geometry_review"] is not None else None
    if (geometry_manifest is None) != (geometry_review is None):
        msg = "Geometry manifest and approval are both required"
        raise ValueError(msg)
    historic = raw["historical_ifd"]
    if not isinstance(historic, list):
        msg = "historical_ifd must be an array"
        raise ValueError(msg)
    historical_ifd: list[HistoricalIFD] = []
    for entry in cast(list[object], historic):
        item = object_value(entry)
        exact_keys(item, {"catchment_id", "manifest", "raw_source"})
        historical_ifd.append(
            HistoricalIFD(
                required_text(item["catchment_id"], "catchment_id"),
                reviewed_input(item["manifest"], base),
                reviewed_input(item["raw_source"], base),
            )
        )
    if len({item.catchment_id for item in historical_ifd}) != len(historical_ifd):
        msg = "Duplicate historical IFD catchment"
        raise ValueError(msg)
    arr1987_requests = reviewed_input(raw["arr1987_requests"], base) if raw["arr1987_requests"] is not None else None
    if arr1987_requests is not None and "arr1987" not in names:
        msg = "ARR1987 screening requests require the arr1987 family"
        raise ValueError(msg)
    selection = reviewed_input(raw["regional_selection"], base) if raw["regional_selection"] is not None else None
    boundary_catalogue = (
        reviewed_input(raw["regional_boundary_catalogue"], base)
        if raw["regional_boundary_catalogue"] is not None
        else None
    )
    if boundary_catalogue is not None and (geometry_manifest is None or geometry_review is None):
        msg = "Regional boundary review requires a sealed catchment geometry handoff"
        raise ValueError(msg)
    inputs = [
        item
        for item in (geometry_manifest, geometry_review, arr1987_requests, selection, boundary_catalogue)
        if item is not None
    ]
    inputs.extend(source for item in historical_ifd for source in (item.manifest, item.raw_source))
    if any(item.path.is_relative_to(output) for item in inputs):
        msg = "Output cannot contain original evidence"
        raise ValueError(msg)
    if geometry_manifest is not None and output.is_relative_to(geometry_manifest.path.parent):
        msg = "Output cannot be inside sealed geometry run"
        raise ValueError(msg)
    return Config(
        project,
        output,
        catchments,
        rffe,
        comparison,
        names,
        reviewed_traces,
        dictionary,
        geometry_manifest,
        geometry_review,
        tuple(historical_ifd),
        arr1987_requests,
        selection,
        boundary_catalogue,
    )


def rows(path: Path, fields: set[str]) -> list[dict[str, str]]:
    reader = csv.DictReader(io.StringIO(path.read_text(encoding="utf-8-sig"), newline=""), strict=True)
    if reader.fieldnames is None or len(reader.fieldnames) != len(fields) or set(reader.fieldnames) != fields:
        msg = f"Unexpected CSV headers: {path.name}"
        raise ValueError(msg)
    result: list[dict[str, str]] = []
    for row in reader:
        if None in row or any(v is None for v in row.values()):
            msg = f"Ragged row: {path.name}"
            raise ValueError(msg)
        result.append(row)
    return result


def geometry_holds(path: Path) -> dict[str, str]:
    """Preserve #33 held IDs and refuse accidental enrichment before any calculator runs."""
    result: dict[str, str] = {}
    seen: set[str] = set()
    for row in rows(path, INPUT_FIELDS):
        cid = row["catchment_id"]
        if not cid or cid.casefold() in seen:
            msg = "Missing or duplicate catchment ID"
            raise ValueError(msg)
        seen.add(cid.casefold())
        evidence = regional_schema.geometry_hold_evidence(row["geometry_source"], row["slope_source"])
        if evidence is not None:
            if any(row[key].strip() for key in INPUT_FIELDS - {"catchment_id", "geometry_source", "slope_source"}):
                msg = f"Held geometry enriched: {cid}"
                raise ValueError(msg)
            result[cid] = evidence
    if not seen:
        msg = "No catchment rows"
        raise ValueError(msg)
    return result


def bound_manifest(directory: Path, name: str, expected: set[str]) -> dict[str, object]:
    manifest = read_json(directory / name)
    hashes = object_value(manifest.get("outputs"))
    exact_keys(hashes, expected)
    for file in expected:
        path = directory / file
        if path.is_symlink() or digest(path) != hashes[file]:
            msg = f"Artifact hash mismatch: {file}"
            raise ValueError(msg)
    return manifest


def optional_number(value: str) -> float | None:
    if not value:
        return None
    result = float(value)
    if not isfinite(result) or result <= 0:
        msg = "Expected finite positive result or blank"
        raise ValueError(msg)
    return result


def common_rows(run: Path, holds: dict[str, str]) -> list[dict[str, object]]:
    """Map only sealed native rows, retaining event basis and original status."""
    manifest = bound_manifest(run, "run_manifest.json", RUN_FILES)
    if manifest.get("workflow_version") != "0.1.0-review" or manifest.get("allow_extrapolation") is not False:
        msg = "Unsupported or extrapolated native workflow"
        raise ValueError(msg)
    manifest_hash = digest(run / "run_manifest.json")
    flow_hash = digest(run / "flow_comparison.csv")
    records: list[dict[str, object]] = []
    seen: set[tuple[str, str, str]] = set()
    for index, row in enumerate(rows(run / "flow_comparison.csv", FLOW_FIELDS), 1):
        cid, method = row["catchment_id"], row["method"]
        ari = optional_number(row["source_ari_years"])
        aep = optional_number(row["aep_percent"])
        nominal = optional_number(row["nominal_aep_percent"])
        flow = optional_number(row["flow_m3s"])
        low, high = optional_number(row["lower_m3s"]), optional_number(row["upper_m3s"])
        is_rffe = method == "ARR_RFFE"
        if method not in NATIVE_METHODS or (ari is None) != is_rffe:
            msg = "Unsupported method or source event basis"
            raise ValueError(msg)
        if aep is None or aep > 100 or nominal is None or nominal > 100:
            msg = "Invalid probability"
            raise ValueError(msg)
        if (flow is not None) != (row["status"] in RESULT_STATUSES):
            msg = "Inconsistent native result and status"
            raise ValueError(msg)
        if cid in holds and flow is not None:
            msg = "Native calculation returned flow for held geometry"
            raise ValueError(msg)
        if (low is None) != (high is None) or (
            low is not None and high is not None and (flow is None or not low <= flow <= high)
        ):
            msg = "Invalid confidence interval"
            raise ValueError(msg)
        key = (cid, method, row["aep_percent"] if is_rffe else row["source_ari_years"])
        if key in seen:
            msg = "Duplicate native event"
            raise ValueError(msg)
        seen.add(key)
        records.append(
            {
                "catchment_id": cid,
                "method_id": method,
                "methodology_reference": row["source"],
                "producer_version": manifest["workflow_version"],
                "source_event_kind": "annual_aep_percent" if is_rffe else "partial_series_ari_years",
                "source_event_value": aep if is_rffe else ari,
                "source_ari_years": ari,
                "nominal_aep_percent": nominal,
                "annual_aep_percent": aep,
                "probability_basis": row["aep_convention"],
                "peak_flow_m3s": flow,
                "lower_m3s": low,
                "upper_m3s": high,
                "status": row["status"],
                "reason": row["reason"],
                "warnings": row["warnings"],
                "geometry_hold": holds.get(cid),
                "request_id": row["request_id"] or None,
                "trace_key": None if is_rffe else [cid, method],
                "source_record": index,
                "source_manifest_sha256": manifest_hash,
                "source_flow_csv_sha256": flow_hash,
            }
        )
    if manifest.get("rows") != len(records):
        msg = "Native row count mismatch"
        raise ValueError(msg)
    return records


def load_screening(config: Config, holds: dict[str, str]) -> tuple[list[dict[str, object]], list[bytes]]:
    """Validate explicit trace snapshots against the same catchment handoff."""
    catchments = {row["catchment_id"]: row for row in rows(config.catchments.path, INPUT_FIELDS)}
    records: list[dict[str, object]] = []
    snapshots: list[bytes] = []
    seen: set[tuple[object, object, object]] = set()
    for item in config.screening_traces:
        raw = item.path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != item.sha256:
            msg = "Screening trace hash mismatch"
            raise ValueError(msg)
        payload = object_value(json.loads(raw, object_pairs_hook=unique, parse_constant=reject_constant))
        result = object_value(payload.get("result"))
        cid = required_text(result.get("catchment_id"), "screening catchment_id")
        if cid not in catchments:
            msg = "Screening trace names an unknown catchment"
            raise ValueError(msg)
        number = len(snapshots) + 1
        record = normalize_trace(payload, catchments[cid], holds.get(cid), config.families)
        key = (record["catchment_id"], record["method_id"], record["source_event_value"])
        if key in seen:
            msg = "Duplicate held screening event"
            raise ValueError(msg)
        seen.add(key)
        record.update(
            source_trace_sha256=item.sha256,
            source_trace_path=f"screening_traces/{number:04d}.json",
            source_review_evidence=item.review_evidence,
        )
        records.append(record)
        snapshots.append(raw)
    return records, snapshots


def write_json(path: Path, payload: object) -> None:
    with path.open("x", encoding="utf-8") as stream:
        json.dump(payload, stream, indent=2, allow_nan=False)
        stream.write("\n")


def module_hashes(module: str) -> dict[str, str]:
    spec = find_spec(module)
    if spec is None or spec.origin is None:
        msg = f"Required component not installed: {module}"
        raise ValueError(msg)
    # Compatibility modules can replace themselves with the owner's module on
    # import. Fingerprint the implementation consistently before and after reporting.
    spec = import_module(module).__spec__
    if spec is None or spec.origin is None:
        msg = f"Required component has no source: {module}"
        raise ValueError(msg)
    if spec.submodule_search_locations is None:
        source = Path(spec.origin)
        return {source.name: digest(source)}
    directory = Path(spec.origin).parent
    return {p.relative_to(directory).as_posix(): digest(p) for p in sorted(directory.rglob("*.py"))}


def run_arr1987_screening(config: Config, output: Path, holds: dict[str, str]) -> list[dict[str, object]]:  # noqa: C901 - retain the benchmarked workflow order
    """Run the existing ARR87 screening batch; retain its original bytes and every refusal."""
    from ...functions.hydrology.arr1987.batch import screen_file
    from ...functions.hydrology.arr1987.catalogue import METHODS, VERSION

    request = config.arr1987_requests
    if request is None:
        return []
    request.verify()
    path = output / "arr1987_screening.json"
    screen_file(request.path, path)
    request.verify()
    batch = read_json(path)
    if (
        batch.get("version") != VERSION
        or batch.get("engineering_status") != "NO NUMERICAL METHOD APPROVED"
        or batch.get("input_sha256") != request.sha256
    ):
        msg = "ARR1987 batch source binding mismatch"
        raise ValueError(msg)
    records, comparison = batch.get("records"), batch.get("comparison_rows")
    if not isinstance(records, list) or not isinstance(comparison, list):
        msg = "Invalid ARR1987 batch records"
        raise ValueError(msg)
    by_id = {row["catchment_id"]: row for row in rows(config.catchments.path, INPUT_FIELDS)}
    digest_batch = digest(path)
    result: list[dict[str, object]] = []
    pairs = zip(cast(list[object], records), cast(list[object], comparison), strict=True)
    for index, (raw, raw_row) in enumerate(pairs, 1):
        trace, row = object_value(raw), object_value(raw_row)
        cid = required_text(row.get("catchment_id"), "catchment")
        method = required_text(row.get("method"), "method")
        if (
            cid not in by_id
            or method not in METHODS
            or any(row.get(key) is not None for key in ("aep_percent", "flow_m3s", "lower_m3s", "upper_m3s"))
        ):
            msg = "ARR1987 batch contains unknown identity or numerical result"
            raise ValueError(msg)
        catchment = by_id[cid]
        review = object_value(trace.get("review"))
        if any(review.get(k) != catchment[k] for k in ("geometry_source", "slope_source", "slope_method")):
            msg = "ARR1987 screening geometry reference mismatch"
            raise ValueError(msg)
        quantities = object_value(review.get("quantities"))
        if cid in holds and (
            quantities
            or review.get("regions")
            or review.get("physical_class")
            or review.get("ifd_source")
            or review.get("mar_source")
        ):
            msg = "ARR1987 screening enriches held geometry"
            raise ValueError(msg)
        for key in ("area_km2", "mainstream_length_km", "eas_m_per_km", "mar_mm"):
            if key in quantities:
                value = object_value(quantities[key]).get("value")
                if (
                    type(value) not in (float, int)
                    or not catchment[key]
                    or float(cast(float, value)) != float(catchment[key])
                ):
                    msg = "ARR1987 screening quantity differs from reviewed handoff"
                    raise ValueError(msg)
        result.append(
            {
                "catchment_id": cid,
                "method_id": method,
                "method_family": "arr1987",
                "methodology_reference": row["source"],
                "producer_version": VERSION,
                "source_event_kind": trace["requested_frequency_kind"],
                "source_event_value": trace["requested_frequency"],
                "source_ari_years": row["source_ari_years"],
                "nominal_aep_percent": row["nominal_aep_percent"],
                "annual_aep_percent": None,
                "probability_basis": row["aep_convention"],
                "peak_flow_m3s": None,
                "lower_m3s": None,
                "upper_m3s": None,
                "status": row["status"],
                "reason": row["reason"],
                "warnings": row["warnings"],
                "geometry_hold": holds.get(cid),
                "request_id": None,
                "source_trace_sha256": digest_batch,
                "source_trace_path": path.name,
                "source_trace_record": index,
                "source_review_evidence": request.review_evidence,
            }
        )
    return result


def validate_input_evidence(config: Config, stage: Path, holds: dict[str, str]) -> dict[str, object]:
    """Reuse sealed geometry handoff and historical rainfall checks when supplied."""
    evidence: dict[str, object] = {"geometry": "reviewed_csv_only", "historical_ifd": []}
    if config.geometry_manifest is not None and config.geometry_review is not None:
        config.geometry_manifest.verify()
        config.geometry_review.verify()
        check_geometry(config.geometry_manifest.path, config.geometry_review.path, config.catchments.path, stage)
        evidence["geometry"] = {
            "status": "geometry_handoff_replayed_not_engineering_approved",
            "manifest_sha256": config.geometry_manifest.sha256,
            "review_sha256": config.geometry_review.sha256,
        }
    by_id = {row["catchment_id"]: row for row in rows(config.catchments.path, INPUT_FIELDS)}
    histories: list[dict[str, object]] = []
    for entry in config.historical_ifd:
        if entry.catchment_id not in by_id or entry.catchment_id in holds:
            msg = "Historical IFD requires an existing non-held catchment"
            raise ValueError(msg)
        entry.manifest.verify()
        entry.raw_source.verify()
        check_historical_ifd(entry.manifest.path, entry.raw_source.path, by_id[entry.catchment_id])
        histories.append(
            {
                "catchment_id": entry.catchment_id,
                "status": "historical_ifd_input_checked_not_engineering_approved",
                "manifest_sha256": entry.manifest.sha256,
                "raw_sha256": entry.raw_source.sha256,
            }
        )
    evidence["historical_ifd"] = histories
    return evidence


def _run_staged(config_path: Path, config: Config, output: Path, *, legacy_report: bool = True) -> None:  # noqa: C901 - retain the benchmarked workflow order
    """Calculate and verify all outputs in an isolated workspace."""
    config_hash = digest(config_path)
    holds = geometry_holds(config.catchments.path)
    held_records, screening_snapshots = load_screening(config, holds)
    producer = "ryan_library.functions.hydrology.regional_flow"
    comparison = "ryan_library.functions.hydrology.regional_flow_comparison"
    reporting = "ryan_library.functions.hydrology.regional_flow_reporting"
    modules = [
        producer,
        run_workflow.__module__,
        __name__,
        *([comparison] if config.comparison else []),
        reporting,
        "ryan_library.functions.hydrology.regional_schema",
        "ryan_library.functions.hydrology.regional_integration",
        "ryan_library.functions.hydrology.arr1987",
        "ryan_library.functions.hydrology.kimberley_screening",
        "ryan_library.functions.hydrology.wheatbelt_screening",
        "ryan_library.functions.hydrology.catchment_characterisation",
        "ryan_library.functions.hydrology.rainfall_inputs",
        "ryan_hydrology.functions.hydrology.arr1987",
        "ryan_hydrology.functions.hydrology.rainfall_inputs",
        "ryan_hydrology.functions.hydrology.regional_flow.methods",
        "ryan_hydrology.functions.hydrology.units",
    ]
    if not legacy_report:
        modules.extend(
            f"ryan_library.orchestrators.hydrology.{module}"
            for module in (
                "regional_consolidated",
                "regional_equation_notes",
                "regional_batch",
                "regional_workbook",
                "regional_selection",
                "regional_boundary_review",
            )
        )
        modules.extend(
            f"ryan_library.functions.hydrology.{module}"
            for module in (
                "regional_methods",
                "regional_comparison",
                "method_reference",
                "flavell",
                "event_frequency",
                "leinster_screening",
            )
        )
    versions = {module: module_hashes(module) for module in modules}
    input_evidence = validate_input_evidence(config, output, holds)
    if config.regional_selection is not None:
        config.regional_selection.verify()
        (output / "regional_selection.json").write_bytes(config.regional_selection.path.read_bytes())
        if digest(output / "regional_selection.json") != config.regional_selection.sha256:
            msg = "Regional selection changed during staging"
            raise ValueError(msg)
    if config.regional_boundary_catalogue is not None:
        from .regional_boundary_review import review_boundaries

        geometry = config.geometry_manifest
        if geometry is None:
            msg = "Missing sealed catchment geometry manifest"
            raise ValueError(msg)
        geometry.verify()
        polygons = ReviewedInput(
            geometry.path.parent / "catchments.gpkg",
            required_text(
                object_value(read_json(geometry.path)["files"])["catchments.gpkg"], "catchment polygons SHA-256"
            ),
            geometry.review_evidence,
        )
        catalogue = config.regional_boundary_catalogue
        identifiers = {r["catchment_id"] for r in rows(config.catchments.path, INPUT_FIELDS)}
        audit = review_boundaries(catalogue, polygons, identifiers, set(holds))
        write_json(output / "regional_boundary_audit.json", audit)
        (output / "regional_boundary_catalogue.json").write_bytes(catalogue.path.read_bytes())
        if digest(output / "regional_boundary_catalogue.json") != catalogue.sha256:
            msg = "Regional boundary catalogue changed during staging"
            raise ValueError(msg)
    if config.arr1987_requests is not None:
        held_records.extend(run_arr1987_screening(config, output, holds))
    run, diagnostic, report = (output / name for name in ("native_run", "diagnostic", "excel"))
    run_workflow(config.catchments.path, run, rffe_results=config.rffe.path if config.rffe else None)
    manifest = bound_manifest(run, "run_manifest.json", RUN_FILES)
    if manifest.get("input_sha256") != config.catchments.sha256 or manifest.get("rffe_import_sha256") != (
        config.rffe.sha256 if config.rffe else None
    ):
        msg = "Native input binding mismatch"
        raise ValueError(msg)
    if config.comparison:
        run_comparison(run, diagnostic)
        diagnostic_manifest = bound_manifest(diagnostic, "comparison_manifest.json", {"pilbara_rffp_comparison.csv"})
        if diagnostic_manifest.get("source_manifest_sha256") != digest(run / "run_manifest.json"):
            msg = "Comparison source binding mismatch"
            raise ValueError(msg)
    records = common_rows(run, holds)
    if screening_snapshots:
        trace_dir = output / "screening_traces"
        trace_dir.mkdir(exist_ok=False)
        for index, raw in enumerate(screening_snapshots, 1):
            with (trace_dir / f"{index:04d}.json").open("xb") as stream:
                stream.write(raw)
    write_json(
        output / "common_results.json",
        {
            "schema": RESULT_VERSION,
            "engineering_status": "REVIEW_ONLY_NO_DESIGN_ACCEPTANCE",
            "project_id": config.project_id,
            "native_run_manifest_sha256": digest(run / "run_manifest.json"),
            "method_inventory": method_inventory(config.families),
            "input_evidence": input_evidence,
            "records": records,
            "held_screening_records": held_records,
            "held_families": [
                {"family": family, "status": "HELD", "reason": "Method-specific integration and acceptance pending"}
                for family in config.families
                if family not in {"pilbara", "rffe"}
            ],
            "diagnostic": "diagnostic/pilbara_rffp_comparison.csv" if config.comparison else None,
        },
    )
    if legacy_report:
        from ...functions.hydrology.regional_flow_reporting.excel import export

        common_path = output / "common_results.json"
        export(
            run,
            report,
            diagnostic if config.comparison else None,
            data_dictionary=config.data_dictionary,
            integration_results=common_path,
        )
        report_manifest = bound_manifest(report, "report_manifest.json", {"regional_flow_report.xlsx"})
        if report_manifest.get("source_manifest_sha256") != digest(run / "run_manifest.json"):
            msg = "Report source binding mismatch"
            raise ValueError(msg)
        if report_manifest.get("comparison_manifest_sha256") != (
            digest(diagnostic / "comparison_manifest.json") if config.comparison else None
        ):
            msg = "Report comparison binding mismatch"
            raise ValueError(msg)
        if report_manifest.get("integration_results_sha256") != digest(common_path):
            msg = "Report integration results binding mismatch"
            raise ValueError(msg)
        if config.data_dictionary and not report_manifest.get("data_dictionary_builder"):
            msg = "Report data dictionary binding missing"
            raise ValueError(msg)
    config.catchments.verify()
    if config.rffe is not None:
        config.rffe.verify()
    for item in config.screening_traces:
        item.verify()
    if config.arr1987_requests is not None:
        config.arr1987_requests.verify()
    if validate_input_evidence(config, output, holds) != input_evidence:
        msg = "Geometry or rainfall evidence changed during execution"
        raise ValueError(msg)
    if digest(config_path) != config_hash or versions != {module: module_hashes(module) for module in modules}:
        msg = "Configuration or component changed during execution"
        raise ValueError(msg)
    write_json(
        output / "integration_manifest.json",
        {
            "schema": CONFIG_VERSION,
            "engineering_status": "REVIEW_ONLY_NO_DESIGN_ACCEPTANCE",
            "project_id": config.project_id,
            "python_version": sys.version,
            "component_source_hashes": versions,
            "config_sha256": config_hash,
            "catchment_input_sha256": config.catchments.sha256,
            "catchment_review_evidence": config.catchments.review_evidence,
            "rffe_input_sha256": config.rffe.sha256 if config.rffe else None,
            "rffe_review_evidence": config.rffe.review_evidence if config.rffe else None,
            "screening_trace_inputs": [item.sha256 for item in config.screening_traces],
            "arr1987_requests_sha256": config.arr1987_requests.sha256 if config.arr1987_requests else None,
            "regional_selection_sha256": config.regional_selection.sha256 if config.regional_selection else None,
            "regional_selection_review_evidence": config.regional_selection.review_evidence
            if config.regional_selection
            else None,
            **(
                {"regional_boundary_catalogue_sha256": config.regional_boundary_catalogue.sha256}
                if config.regional_boundary_catalogue
                else {}
            ),
            "input_evidence": input_evidence,
            "outputs": {p.relative_to(output).as_posix(): digest(p) for p in sorted(output.rglob("*")) if p.is_file()},
        },
    )


def _consolidate_staged(staged: Path, sites: Sequence["BatchSite"] | None, *, nearby_km: float = 0) -> None:
    """Seal calculation evidence before generating the one project workbook.

    Preserve the exact evidence manifest that the workbook cites; the final
    project manifest then binds both that manifest and the report. No cyclic
    manifest hash, and no intermediate legacy workbook is published.
    """
    from .regional_consolidated import NAME, export_consolidated

    marker = staged / "integration_manifest.json"
    evidence_hash = digest(marker)
    evidence = read_json(marker)
    with TemporaryDirectory(prefix=".regional-report-", dir=staged.parent) as temp:
        report = Path(temp) / "excel"
        workbook = export_consolidated(staged, report, sites=sites, nearby_km=nearby_km)
        final = bound_manifest(report, "report_manifest.json", {NAME})
        if workbook != report / NAME or final.get("integration_manifest_sha256") != evidence_hash:
            msg = "Consolidated report evidence mismatch"
            raise ValueError(msg)
        if final.get("integration_results_sha256") != digest(staged / "common_results.json"):
            msg = "Consolidated report results mismatch"
            raise ValueError(msg)
        if digest(marker) != evidence_hash:
            msg = "Calculation evidence changed during reporting"
            raise ValueError(msg)
        original = object_value(evidence["outputs"])
        actual = {p.relative_to(staged).as_posix(): digest(p) for p in staged.rglob("*") if p.is_file() and p != marker}
        if actual != original:
            msg = "Calculation evidence changed during reporting"
            raise ValueError(msg)
        versions = object_value(evidence["component_source_hashes"])
        if versions != {module: module_hashes(module) for module in versions}:
            msg = "Component changed during reporting"
            raise ValueError(msg)
        report.rename(staged / "excel")
    marker.rename(staged / "integration_evidence_manifest.json")
    evidence.update(
        report_format="consolidated",
        evidence_manifest_sha256=evidence_hash,
        outputs={p.relative_to(staged).as_posix(): digest(p) for p in sorted(staged.rglob("*")) if p.is_file()},
    )
    write_json(marker, evidence)


def run_project(  # noqa: C901 - preserve atomic validation and publication order
    config_path: Path,
    *,
    report_format: Literal["consolidated", "legacy"] = "consolidated",
    comparison_sites: Sequence["BatchSite"] | None = None,
) -> Path:
    """Publish a sealed project with one consolidated workbook by default.

    The explicit legacy format retains the historical standalone report and
    optional dictionary setting. Consolidated reporting always includes its
    data dictionary. Both modes retain the same native calculation evidence.
    """
    if report_format not in ("consolidated", "legacy"):
        msg = "Unknown project report format"
        raise ValueError(msg)
    if report_format == "legacy" and comparison_sites is not None:
        msg = "Comparison sites require consolidated reporting"
        raise ValueError(msg)
    config_hash = digest(config_path)
    config = load_config(config_path)
    if digest(config_path) != config_hash:
        msg = "Configuration changed while reading"
        raise ValueError(msg)
    if config.regional_boundary_catalogue is not None and report_format == "legacy":
        msg = "Regional boundary review requires consolidated reporting"
        raise ValueError(msg)
    if config.regional_selection is not None and (report_format == "legacy" or comparison_sites is not None):
        msg_0 = "Regional selection requires consolidated reporting and cannot be combined with explicit sites"
        raise ValueError(msg_0)
    with TemporaryDirectory(prefix=".regional-stage-", dir=config.output.parent) as temporary:
        staged = Path(temporary)
        if report_format == "legacy":
            _run_staged(config_path, config, staged)
        else:
            _run_staged(config_path, config, staged, legacy_report=False)
            if config.regional_selection is not None:
                from .regional_selection import load_selection

                selection = load_selection(config, staged / "native_run" / "catchments.csv")
                _consolidate_staged(staged, selection.sites, nearby_km=selection.nearby_km)
                config.regional_selection.verify()
                for item in config.historical_ifd:
                    item.manifest.verify()
                    item.raw_source.verify()
            else:
                _consolidate_staged(staged, comparison_sites)
        if config.regional_boundary_catalogue is not None:
            from .regional_boundary_review import load_features

            load_features(config.regional_boundary_catalogue)
        if digest(config_path) != config_hash:
            msg = "Configuration changed while staging"
            raise ValueError(msg)
        marker = staged / "integration_manifest.json"
        manifest = read_json(marker)
        output_hashes = object_value(manifest.get("outputs"))
        actual = {p.relative_to(staged).as_posix(): digest(p) for p in staged.rglob("*") if p.is_file() and p != marker}
        if actual != output_hashes:
            msg = "Staged output integrity mismatch"
            raise ValueError(msg)
        # Exclusive directory reservation prevents overwriting an existing result.
        # During publication readers must check the completion marker; a crash can leave
        # an incomplete directory, which is never reused or removed automatically.
        config.output.mkdir(exist_ok=False)
        for item in sorted(staged.iterdir()):
            if item != marker:
                item.rename(config.output / item.name)
        marker.rename(config.output / marker.name)
    return config.output
