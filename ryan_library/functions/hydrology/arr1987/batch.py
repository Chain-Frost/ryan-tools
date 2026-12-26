"""Run offline ARR1987 screening on explicitly reviewed synthetic or local inputs."""

import hashlib
import json
from dataclasses import asdict
from pathlib import Path
from typing import cast

from ..units import Quantity
from .catalogue import VERSION
from .screening import Review, screen


def object_fields(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        msg = f"{label} must be a JSON object"
        raise ValueError(msg)
    return cast(dict[str, object], value)


def text_field(row: dict[str, object], field: str) -> str:
    value = row.get(field, "")
    if not isinstance(value, str):
        msg = f"{field} must be text"
        raise ValueError(msg)
    return value


def parse_review(value: object) -> Review:
    """Decode the screening-only sidecar; absent evidence remains absent."""
    row = object_fields(value, "review")
    fields = (
        "catchment_id",
        "region_status",
        "region_evidence",
        "physical_class",
        "physical_status",
        "physical_evidence",
        "geometry_source",
        "slope_method",
        "slope_source",
        "mar_basis",
        "mar_source",
        "ifd_basis",
        "ifd_source",
        "ifd_qualification",
    )
    if set(row) - set(fields) - {"regions", "quantities"}:
        msg = "Unknown review field"
        raise ValueError(msg)
    regions = row.get("regions", [])
    if not isinstance(regions, list) or any(not isinstance(r, str) for r in cast(list[object], regions)):
        msg = "regions must be a list of region IDs"
        raise ValueError(msg)
    quantities: dict[str, Quantity] = {}
    for name, raw in object_fields(row.get("quantities", {}), "quantities").items():
        q = object_fields(raw, name)
        if set(q) != {"value", "unit"}:
            msg = f"{name}: require value and explicit unit"
            raise ValueError(msg)
        quantities[name] = Quantity(q["value"], text_field(q, "unit"))
    return Review(
        catchment_id=text_field(row, "catchment_id"),
        regions=tuple(cast(list[str], regions)),
        region_status=text_field(row, "region_status"),
        region_evidence=text_field(row, "region_evidence"),
        physical_class=text_field(row, "physical_class"),
        physical_status=text_field(row, "physical_status"),
        physical_evidence=text_field(row, "physical_evidence"),
        geometry_source=text_field(row, "geometry_source"),
        slope_method=text_field(row, "slope_method"),
        slope_source=text_field(row, "slope_source"),
        quantities=quantities,
        mar_basis=text_field(row, "mar_basis"),
        mar_source=text_field(row, "mar_source"),
        ifd_basis=text_field(row, "ifd_basis"),
        ifd_source=text_field(row, "ifd_source"),
        ifd_qualification=text_field(row, "ifd_qualification"),
    )


def unique_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for name, value in pairs:
        if name in result:
            msg = f"Duplicate JSON field: {name}"
            raise ValueError(msg)
        result[name] = value
    return result


def reject_constant(token: str) -> object:
    msg = f"Invalid non-finite JSON constant: {token}"
    raise ValueError(msg)


def _record_fields(fields: list[tuple[str, object]]) -> dict[str, object]:
    """Keep the original sidecar shape for unconverted quantities."""
    return {name: value for name, value in fields if name != "supplied" or value is not None}


def screen_file(source: Path, output: Path) -> None:
    """Read once; validate before exclusive publication. No source overwrite."""
    raw = source.read_bytes()
    payload: object = json.loads(raw, object_pairs_hook=unique_pairs, parse_constant=reject_constant)
    if not isinstance(payload, list) or not payload:
        msg = "Require nonempty array of screening requests"
        raise ValueError(msg)
    records: list[object] = []
    comparison: list[object] = []
    keys: set[tuple[str, str, int, str]] = set()
    for request in cast(list[object], payload):
        row = object_fields(request, "request")
        if set(row) != {"review", "method", "frequency", "frequency_kind"}:
            msg = "Require review, method, frequency, frequency_kind"
            raise ValueError(msg)
        frequency = row["frequency"]
        if not isinstance(frequency, int) or isinstance(frequency, bool):
            msg = "frequency must be an integer"
            raise ValueError(msg)
        review = parse_review(row["review"])
        method = text_field(row, "method")
        kind = text_field(row, "frequency_kind")
        key = (review.catchment_id.casefold(), method, frequency, kind)
        if key in keys:
            msg = f"Duplicate screening event: {key}"
            raise ValueError(msg)
        keys.add(key)
        record = screen(review, method, frequency, kind)
        records.append(asdict(record, dict_factory=_record_fields))
        comparison.append(record.comparison_row())
    data = (
        json.dumps(
            {
                "version": VERSION,
                "engineering_status": "NO NUMERICAL METHOD APPROVED",
                "input_sha256": hashlib.sha256(raw).hexdigest(),
                "records": records,
                "comparison_rows": comparison,
            },
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        )
        + "\n"
    )
    with output.open("x", encoding="utf-8", newline="\n") as stream:
        stream.write(data)
