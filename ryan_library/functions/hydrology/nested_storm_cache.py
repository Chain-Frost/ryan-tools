"""Immutable point-response receipts for the PyTUFLOW nested-storm adapter.

Not a spatial IFD cache: request layer sets and response validation differ.
PyTUFLOW exposes the complete parsed response, not the original HTTP bytes.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import Any, Protocol, cast

from ..file_publication import staged_new_output
from .nested_storm_catchments import Catchment
from .nested_storm_sources import ArrClient, ArrResponse, arr_point_request


class RawResponse(Protocol):
    raw: dict[str, Any]


def _validate_coordinates(raw: dict[str, Any], request: PointRequest) -> None:
    inputs = raw.get("input_data", {})
    params = request.metadata["parameters"]
    if float(inputs.get("Latitude", float("nan"))) != float(params["lat_coord"]) or float(
        inputs.get("Longitude", float("nan"))
    ) != float(params["lon_coord"]):
        msg = "ARR response coordinates do not match the exact requested point"
        raise ValueError(msg)


def _encoded(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


@dataclass(frozen=True, slots=True)
class PointRequest:
    key: str
    metadata: dict[str, Any]
    client: ArrClient
    config: object


def point_request(
    catchment: Catchment, aep: str, duration: int, climate: tuple[int, str] | None, snapshot: str
) -> PointRequest:
    """Key the actual public request parameters, not individual storm events."""
    client, config = arr_point_request(
        catchment.latitude, catchment.longitude, aep=aep, duration_min=duration, climate=climate, max_retries=0
    )
    metadata = {
        "schema": 1,
        "snapshot": snapshot,
        "endpoint": client.base_url,
        "request_crs": catchment.request_crs,
        "parameters": client.build_params(config),
    }
    return PointRequest(hashlib.sha256(_encoded(metadata)).hexdigest(), metadata, client, config)


@dataclass(frozen=True, slots=True)
class CachedResponse:
    response: ArrResponse
    sha256: str
    path: Path
    retrieved_utc: str
    source_version: object


def _decode_response(raw: dict[str, Any]) -> ArrResponse:
    return cast("ArrResponse", import_module("pytuflow.arr.api_client").ArrApiResponse(raw))


class ArrPointCache:
    """One immutable JSON receipt per exact request, with offline hash verification."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def path(self, request: PointRequest) -> Path:
        return self.directory / f"{request.key}.json"

    def read(self, request: PointRequest) -> CachedResponse | None:
        path = self.path(request)
        if not path.exists():
            return None
        receipt: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
        raw = receipt["response"]
        digest = hashlib.sha256(_encoded(raw)).hexdigest()
        if receipt["request"] != request.metadata or receipt["response_sha256"] != digest:
            msg = f"ARR cache request/hash mismatch: {path}"
            raise ValueError(msg)
        _validate_coordinates(raw, request)
        return CachedResponse(
            _decode_response(raw), digest, path, receipt["retrieved_utc"], receipt.get("source_version")
        )

    def acquire(self, request: PointRequest, *, allow_network: bool) -> CachedResponse:
        cached = self.read(request)
        if cached is not None:
            return cached
        if not allow_network:
            msg = f"Offline ARR cache miss: {self.path(request)}"
            raise ValueError(msg)
        # The pinned public client is configured with zero retries; any HTTP error stops the batch.
        response = request.client.fetch(request.config)
        raw = cast("RawResponse", response).raw
        _validate_coordinates(raw, request)
        # Reject incomplete responses before caching; climate-enabled response may have distinct layers.
        response.layer("RecIFD", required=True)
        if "ClimateChange" in request.metadata["parameters"]:
            response.ifd_table(1990)
            response.layer("ClimateChange", required=True)
        digest = hashlib.sha256(_encoded(raw)).hexdigest()
        retrieved = datetime.now(UTC).isoformat()
        receipt = {
            "request": request.metadata,
            "retrieved_utc": retrieved,
            "response_sha256": digest,
            "source_version": raw.get("version", raw.get("data_version")),
            "response": raw,
        }
        path = self.path(request)
        self.directory.mkdir(parents=True, exist_ok=True)
        with staged_new_output(path) as staged, staged.open("x", encoding="utf-8") as stream:
            stream.write(_encoded(receipt).decode("utf-8") + "\n")
        return CachedResponse(response, digest, path, retrieved, receipt["source_version"])
