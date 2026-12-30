"""Associate explicitly selected generation manifests with resolved rainfall inputs."""

from __future__ import annotations

import csv
import json
import re
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass
from hashlib import sha256
from math import isfinite
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Literal, cast

from ryan_core.functions.file_verification import sha256_file

from .rainfall_regions import RegionLayer, RegionReview, review_regions

if TYPE_CHECKING:
    from .rainfall_input_audit import RainfallBoundary, RunAudit

JsonObject = dict[str, object]
_DIGEST = re.compile(r"[0-9a-f]{64}")
_UNITS = {"time": "h", "rainfall": "mm/interval", "anchor_depth": "mm"}


@dataclass(frozen=True, slots=True)
class GenerationLink:
    """A run/boundary reference to optional upstream generation evidence."""

    run_index: int
    boundary: str
    status: Literal["verified", "unknown", "rejected"]
    detail: str | None = None
    file: str | None = None
    event: str | None = None
    event_token: str | None = None


@dataclass(frozen=True, slots=True)
class RainfallGeneration:
    """Shared upstream evidence plus the audit's association results."""

    files: dict[str, JsonObject]
    events: dict[str, JsonObject]
    curves: dict[str, JsonObject]
    links: tuple[GenerationLink, ...]
    manifest_diagnostics: tuple[str, ...]
    region_reviews: tuple[RegionReview, ...] = ()
    catchment_inventory: str | None = None

    def to_dict(self) -> JsonObject:
        """Return JSON-ready evidence with one copy of each file, event and curve."""
        shared = {
            "source",
            "provider",
            "source_version",
            "source_sha256",
            "retrieved_utc",
            "location",
            "region_labels",
            "area_km2",
            "depth_basis",
            "original_unit",
        }
        datasets: dict[str, JsonObject] = {}
        curves: dict[str, JsonObject] = {}
        for key, curve in self.curves.items():
            dataset = {name: value for name, value in curve.items() if name in shared}
            dataset_id = _stable_id(dataset)
            datasets.setdefault(dataset_id, dataset)
            curves[key] = {name: value for name, value in curve.items() if name not in shared}
            curves[key]["dataset"] = dataset_id
        return {
            "schema_version": 1,
            "units": dict(_UNITS),
            "files": self.files,
            "events": self.events,
            "datasets": datasets,
            "curves": curves,
            "links": [asdict(link) for link in self.links],
            "manifest_diagnostics": list(self.manifest_diagnostics),
            "catchment_inventory": self.catchment_inventory,
            "region_reviews": [
                {**asdict(item), "source": {**asdict(item.source), "path": str(item.source.path)}}
                for item in self.region_reviews
            ],
        }


@dataclass(frozen=True, slots=True)
class _ManifestFile:
    manifest: Path
    relative_path: str
    digest: str
    native_qualified: bool | None
    columns: JsonObject
    events: JsonObject
    curves: JsonObject


def _object(value: object, label: str) -> JsonObject:
    if not isinstance(value, dict):
        msg = f"{label} must be a JSON object"
        raise ValueError(msg)
    return cast(JsonObject, value)


def _string(value: object, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        msg = f"{label} must be a nonempty string"
        raise ValueError(msg)
    return value


def _unique_object(pairs: Iterable[tuple[str, object]]) -> JsonObject:
    result: JsonObject = {}
    for key, value in pairs:
        if key in result:
            msg = f"Duplicate JSON key {key!r}"
            raise ValueError(msg)
        result[key] = value
    return result


def _finite_number(token: str) -> float:
    value = float(token)
    if not isfinite(value):
        msg = f"Nonfinite manifest number {token!r}"
        raise ValueError(msg)
    return value


def _read_manifest(manifest: Path) -> dict[Path, _ManifestFile]:
    data: object = json.loads(
        manifest.read_text(encoding="utf-8-sig"),
        object_pairs_hook=_unique_object,
        parse_float=_finite_number,
        parse_constant=_finite_number,
    )
    document = _object(data, "Manifest")
    block = _object(document.get("rainfall_provenance"), "rainfall_provenance")
    version = block.get("schema_version")
    if type(version) is not int or version != 1:
        msg = "Unsupported rainfall provenance schema version"
        raise ValueError(msg)
    if block.get("units") != _UNITS:
        msg = "Unsupported rainfall provenance units"
        raise ValueError(msg)
    native_qualified = document.get("native_qualified")
    if native_qualified is not None and not isinstance(native_qualified, bool):
        msg = "Native qualification must be boolean or absent"
        raise ValueError(msg)
    events = _object(block.get("events"), "events")
    curves = _object(block.get("curves"), "curves")
    files: dict[Path, _ManifestFile] = {}
    for relative, raw_file in _object(block.get("files"), "files").items():
        path = PurePosixPath(relative)
        if (
            ".." in path.parts
            or path.is_absolute()
            or path.as_posix() != relative
            or "\\" in relative
            or ":" in relative
        ):
            msg = f"Expected a relative POSIX file path, received {relative!r}"
            raise ValueError(msg)
        if path.suffix.casefold() != ".csv":
            msg = f"Expected a rainfall CSV path, received {relative!r}"
            raise ValueError(msg)
        # Match physical sources through symlinks and Windows junctions.
        resolved = (manifest.parent / Path(*path.parts)).resolve()
        if resolved in files:
            msg = f"Duplicate source identity for {relative!r}"
            raise ValueError(msg)
        record = _object(raw_file, relative)
        digest = _string(record.get("sha256"), "sha256")
        if _DIGEST.fullmatch(digest) is None:
            msg = f"Invalid SHA-256 for {relative!r}"
            raise ValueError(msg)
        files[resolved] = _ManifestFile(
            manifest, relative, digest, native_qualified, _object(record.get("columns"), "columns"), events, curves
        )
    return files


def _stable_id(record: JsonObject) -> str:
    encoded = json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return sha256(encoded).hexdigest()


def _number(value: object, label: str) -> int | float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        msg = f"{label} must be a numeric value"
        raise ValueError(msg)
    return value


def _anchor_factors(
    curve: JsonObject, duration: int, arf_override: int | float | None
) -> tuple[tuple[int | float, int | float], ...]:
    raw_anchors = curve.get("anchors")
    if not isinstance(raw_anchors, list) or not raw_anchors:
        msg = "Rainfall curve must have depth anchors"
        raise ValueError(msg)
    factors: list[tuple[int | float, int | float]] = []
    previous = 0
    target_present = False
    for raw in cast("list[object]", raw_anchors):
        anchor = _object(raw, "depth anchor")
        minutes = anchor.get("duration_min")
        if type(minutes) is not int or minutes <= previous:
            msg = "Curve anchor durations must be positive, increasing integer minutes"
            raise ValueError(msg)
        previous = minutes
        target_present |= minutes == duration
        depth = _number(anchor.get("point_depth_mm"), "Point depth")
        arf = _number(anchor.get("arf"), "ARF")
        factor = _number(anchor.get("rainfall_factor"), "Rainfall factor")
        if depth < 0 or not 0 <= arf <= 1 or factor <= 0:
            msg = "Curve anchor point depth or adjustment factor is outside its valid range"
            raise ValueError(msg)
        if minutes <= duration:
            factors.append((arf if arf_override is None else arf_override, factor))
    if not target_present:
        msg = "Rainfall curve has no anchor at the selected event duration"
        raise ValueError(msg)
    return tuple(factors)


def _validate_adjustments(event: JsonObject, curve: JsonObject, duration: int) -> None:
    raw_override = event.get("arf_override")
    override = None if raw_override is None else _number(raw_override, "Event ARF override")
    if override is not None and not 0 <= override <= 1:
        msg = "Event ARF override is outside [0, 1]"
        raise ValueError(msg)
    factors = _anchor_factors(curve, duration, override)
    target_arf, target_climate = factors[-1]
    arf = _object(event.get("arf"), "ARF adjustment")
    climate = _object(event.get("climate"), "climate adjustment")
    upstream = curve.get("climate_input_adjusted")
    if upstream is not None and not isinstance(upstream, bool):
        msg = "Upstream climate adjustment state must be boolean or null"
        raise ValueError(msg)
    if (
        _number(arf.get("target_factor"), "Target ARF") != target_arf
        or arf.get("applied") is not any(value != 1 for value, _ in factors)
        or _number(climate.get("target_factor"), "Target climate factor") != target_climate
        or "input_adjusted" not in climate
        or climate["input_adjusted"] is not upstream
        or climate.get("applied_during_generation") is not any(value != 1 for _, value in factors)
        or event.get("losses_applied") is not (event.get("rainfall_kind") == "excess")
    ):
        msg = "Rainfall adjustment states disagree with the selected event and curve"
        raise ValueError(msg)


def _validate_region_labels(curve: JsonObject) -> None:
    raw = curve.get("region_labels", [])
    if not isinstance(raw, list):
        msg = "Expected a list of provider region labels"
        raise ValueError(msg)
    seen: set[str] = set()
    for pair in cast("list[object]", raw):
        if not isinstance(pair, list) or len(cast("list[object]", pair)) != 2:
            msg = "Invalid provider region entry"
            raise ValueError(msg)
        key, value = cast("list[object]", pair)
        purpose = _string(key, "region purpose")
        _string(value, "provider region")
        if purpose in seen:
            msg = f"Duplicate provider region purpose {purpose}"
            raise ValueError(msg)
        seen.add(purpose)


def _validate_location(curve: JsonObject) -> None:
    if (raw := curve.get("location")) is None:
        return
    location = _object(raw, "location")
    if (
        not -90 <= _number(location.get("latitude"), "Latitude") <= 90
        or not -180 <= _number(location.get("longitude"), "Longitude") <= 180
        or location.get("crs") not in ("EPSG:4283", "EPSG:4326", "EPSG:7844")
        or location.get("role") not in ("point", "centroid", "outlet", "representative", "catchment")
    ):
        msg = "Invalid location coordinates, CRS or sampling role"
        raise ValueError(msg)


def _event_and_curve(record: _ManifestFile, column: str) -> tuple[str, str, JsonObject, str, JsonObject]:
    reference = _object(record.columns[column], "column evidence")
    token = _string(reference.get("event"), "event token")
    token_count = sum(
        _string(_object(other, "column evidence").get("event"), "event token").casefold() == token.casefold()
        for other in record.columns.values()
    )
    if token_count != 1:
        msg = f"Duplicate generation event identity {token!r} in {record.relative_path}"
        raise ValueError(msg)
    key = _string(reference.get("evidence"), "event evidence ID")
    event = _object(record.events.get(key), f"event evidence {key!r}")
    curve_key = _string(event.get("curve"), "curve evidence ID")
    curve = _object(record.curves.get(curve_key), f"curve evidence {curve_key!r}")
    if _stable_id(event) != key or _stable_id(curve) != curve_key:
        msg = "Generation event or curve record does not match its content ID"
        raise ValueError(msg)
    if (event.get("aep"), event.get("scenario")) != (curve.get("aep"), curve.get("scenario")):
        msg = "Event AEP/scenario disagrees with its curve"
        raise ValueError(msg)
    _string(event.get("aep"), "AEP")
    _string(curve.get("source"), "curve source")
    if "scenario" not in event or (event["scenario"] is not None and not isinstance(event["scenario"], str)):
        msg = "Expected an explicit scenario string or null"
        raise ValueError(msg)
    duration, timestep = event.get("duration_min"), event.get("timestep_min")
    if type(duration) is not int or type(timestep) is not int or not 0 < timestep <= duration or duration % timestep:
        msg = "Invalid event duration or timestep"
        raise ValueError(msg)
    if event.get("rainfall_kind") not in ("gross", "excess"):
        msg = "Expected a gross or excess rainfall identity"
        raise ValueError(msg)
    pattern = _object(event.get("temporal_pattern"), "temporal pattern")
    if (
        pattern.get("method") != "nested_frequency"
        or pattern.get("loading") not in ("FL", "ML", "BL")
        or event.get("loading") != pattern.get("loading")
    ):
        msg = "Invalid nested temporal pattern"
        raise ValueError(msg)
    _validate_adjustments(event, curve, duration)
    _validate_region_labels(curve)
    _validate_location(curve)
    return token, key, event, curve_key, curve


class _GenerationIndex:
    def __init__(self, manifests: Sequence[Path]) -> None:
        self.by_source: dict[Path, list[_ManifestFile]] = {}
        self.diagnostics: list[str] = []
        self.checked_sources: dict[Path, tuple[str, tuple[str, ...]]] = {}
        self.prepared: dict[tuple[Path, str], tuple[str, str, str, str, JsonObject, JsonObject, JsonObject]] = {}
        self.files: dict[str, JsonObject] = {}
        self.events: dict[str, JsonObject] = {}
        self.curves: dict[str, JsonObject] = {}
        for selected in manifests:
            manifest = selected.absolute()
            try:
                files = _read_manifest(manifest)
            except (OSError, RuntimeError, ValueError) as exc:
                self.diagnostics.append(f"{manifest}: {exc}")
                continue
            for source, file in files.items():
                self.by_source.setdefault(source, []).append(file)

    def _inspect_source(self, source: Path) -> tuple[str, tuple[str, ...]]:
        if source not in self.checked_sources:
            digest = sha256_file(source)
            with source.open(encoding="utf-8-sig", newline="") as stream:
                header = tuple(next(csv.reader(stream, strict=True), ()))
            self.checked_sources[source] = digest, header
        return self.checked_sources[source]

    def link(self, run: RunAudit, boundary: RainfallBoundary) -> GenerationLink:
        if boundary.status != "bc-adjusted-only" or len(boundary.resolved_sources) != 1:
            return GenerationLink(
                run.run_index, boundary.name, "unknown", "No unique resolved rainfall series and file"
            )
        source = Path(boundary.resolved_sources[0])
        if not source.is_absolute():
            return GenerationLink(run.run_index, boundary.name, "unknown", "Resolved rainfall source is not absolute")
        try:
            association = self._verify(source.resolve(), boundary.column, run.flags)
        except (OSError, RuntimeError, ValueError, csv.Error) as exc:
            return GenerationLink(run.run_index, boundary.name, "rejected", str(exc))
        if association is None:
            return GenerationLink(run.run_index, boundary.name, "unknown", "No selected manifest claims this file")
        token, file_id, event_id = association
        return GenerationLink(run.run_index, boundary.name, "verified", file=file_id, event=event_id, event_token=token)

    def _verify(self, source: Path, column: str, flags: tuple[tuple[str, str], ...]) -> tuple[str, str, str] | None:
        if source not in self.by_source:
            return None
        key = source, column
        if key not in self.prepared:
            self.prepared[key] = self._prepare(source, column)
        token, file_id, event_id, curve_id, file, event, curve = self.prepared[key]
        if sum(token == value for flag, value in flags if re.fullmatch(r"e[1-9][0-9]*", flag, re.IGNORECASE)) != 1:
            msg = f"Generation event {token!r} is not uniquely selected in the run flags"
            raise ValueError(msg)
        self.curves.setdefault(curve_id, curve)
        self.events.setdefault(event_id, event)
        self.files.setdefault(file_id, file)
        return token, file_id, event_id

    def _prepare(self, source: Path, column: str) -> tuple[str, str, str, str, JsonObject, JsonObject, JsonObject]:
        files = self.by_source[source]
        claims = [record for record in files if column in record.columns]
        if len(claims) != 1:
            msg = f"Expected one selected manifest claim for {source} column {column!r}; found {len(claims)}"
            raise ValueError(msg)
        record = claims[0]
        digest, header = self._inspect_source(source)
        if digest != record.digest:
            msg = f"SHA-256 mismatch for {source}"
            raise ValueError(msg)
        if header.count(column) != 1 or sum(value.casefold() == column.casefold() for value in header) != 1:
            msg = f"Expected one unambiguous source CSV heading {column!r}"
            raise ValueError(msg)
        token, event_id, event, curve_id, curve = _event_and_curve(record, column)
        file_record: JsonObject = {
            "source": str(source),
            "manifest": str(record.manifest),
            "manifest_source": record.relative_path,
            "sha256": digest,
            "producer_native_qualified": record.native_qualified,
        }
        file_id = _stable_id(file_record)
        return token, file_id, event_id, curve_id, file_record, event, curve


def associate_generation(
    runs: Sequence[RunAudit],
    manifests: Sequence[Path],
    region_layers: Sequence[RegionLayer] = (),
    catchment_inventory: Path | None = None,
) -> RainfallGeneration:
    """Verify explicitly supplied receipts without changing any model inputs or series."""
    index = _GenerationIndex(manifests)
    links = tuple(index.link(run, boundary) for run in runs for boundary in run.rainfall)
    return RainfallGeneration(
        index.files,
        index.events,
        index.curves,
        links,
        tuple(index.diagnostics),
        review_regions(index.curves, region_layers, catchment_inventory) if index.curves else (),
        str(catchment_inventory) if catchment_inventory is not None else None,
    )
