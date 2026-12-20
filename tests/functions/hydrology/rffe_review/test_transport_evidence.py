"""Invented transport archive controls; no network or project data."""

import hashlib
import json
from pathlib import Path
from typing import cast
from urllib.parse import urlencode

import pytest

from ryan_library.functions.hydrology.rffe_review.transport_evidence import audit_transport

INPUT = b"Catchment,AreaKm2,OutletX,OutletY,CentroidX,CentroidY\nSYNTHETIC_A,120,118.6,-23.4,118.5,-23.5\n"
PAYLOAD = {
    "catchment_name": "SYNTHETIC_A",
    "area": "120.0",
    "lono": "118.6",
    "lato": "-23.4",
    "lonc": "118.5",
    "latc": "-23.5",
}
FORM_HASH = "779e8dd6a02517ce41394a9d331934bf157498adc35030c0e1c434e22671b272"
URL = "https://rffe.arr-software.org/"


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def save(path: Path, value: dict[str, object]) -> None:
    path.write_text(json.dumps(value), encoding="utf-8")


def load(path: Path) -> dict[str, object]:
    return cast(dict[str, object], json.loads(path.read_text(encoding="utf-8")))


def rehash(path: Path) -> None:
    final = path / "capture_manifest.json"
    record = load(final)
    record["files_sha256"] = {p.name: digest(p.read_bytes()) for p in path.iterdir() if p != final}
    save(final, record)


@pytest.fixture
def archive(tmp_path: Path) -> Path:
    body = "<script>results = []; /* café */</script>".encode("latin-1")
    raw = body.decode("latin-1").encode("utf-8")
    form = urlencode(PAYLOAD).encode("ascii")
    (tmp_path / "input_catchments.csv").write_bytes(INPUT)
    (tmp_path / "SYNTHETIC_A_request.form").write_bytes(form)
    (tmp_path / "SYNTHETIC_A_response.bin").write_bytes(body)
    (tmp_path / "SYNTHETIC_A_rffe.txt").write_bytes(raw)
    (tmp_path / "rffe_results.csv").write_text("synthetic placeholder; numeric validation separate\n", encoding="utf-8")
    started: dict[str, object] = {
        "schema": "rffe_transport_review_v1",
        "service_url": URL,
        "planned_catchments": ["SYNTHETIC_A"],
        "input_sha256": digest(INPUT),
    }
    save(tmp_path / "capture_started.json", started)
    save(
        tmp_path / "SYNTHETIC_A_transport.json",
        {
            "catchment_id": "SYNTHETIC_A",
            "method": "POST",
            "requested_url": URL,
            "prepared_payload": PAYLOAD,
            "prepared_payload_sha256": FORM_HASH,
            "request_body_file": "SYNTHETIC_A_request.form",
            "request_body_sha256": digest(form),
            "tls_certificate_verification_required": True,
            "automatic_redirects": False,
            "automatic_retries": 0,
            "http_status": 200,
            "response_url": URL,
            "body_complete": True,
            "body_file": "SYNTHETIC_A_response.bin",
            "body_sha256": digest(body),
            "body_size_bytes": len(body),
            "text_encoding": "latin-1",
            "raw_file": "SYNTHETIC_A_rffe.txt",
            "raw_sha256": digest(raw),
            "outcome": "captured_for_review",
        },
    )
    save(
        tmp_path / "capture_manifest.json",
        {
            **started,
            "status": "captured_for_review",
            "attempted_count": 1,
            "captured_count": 1,
            "failed_or_not_attempted_count": 0,
        },
    )
    rehash(tmp_path)
    return tmp_path


def audit(path: Path) -> dict[str, str]:
    return audit_transport(path, INPUT, {"SYNTHETIC_A": PAYLOAD})


def test_complete_archive(archive: Path) -> None:
    assert audit(archive) == {"SYNTHETIC_A": "captured_for_review"}


@pytest.mark.parametrize("filename", ["capture_manifest.json", "SYNTHETIC_A_request.form", "SYNTHETIC_A_response.bin"])
def test_missing_file(archive: Path, filename: str) -> None:
    (archive / filename).unlink()
    with pytest.raises(ValueError):
        audit(archive)


def test_extra_stale_file_even_rehashed(archive: Path) -> None:
    (archive / "old.txt").write_bytes(b"old")
    rehash(archive)
    with pytest.raises(ValueError, match="inventory"):
        audit(archive)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("http_status", 302),
        ("body_complete", False),
        ("automatic_redirects", True),
        ("tls_certificate_verification_required", False),
        ("automatic_retries", 1),
        ("request_body_file", "../other"),
        ("prepared_payload_sha256", "wrong"),
        ("body_size_bytes", 0),
        ("response_url", "http://example.invalid/"),
        ("text_encoding", "no-such-codec"),
    ],
)
def test_rehashed_inconsistent_metadata(archive: Path, field: str, value: object) -> None:
    p = archive / "SYNTHETIC_A_transport.json"
    save(p, {**load(p), field: value})
    rehash(archive)
    with pytest.raises(ValueError):
        audit(archive)


def test_duplicate_post_field_even_rehashed(archive: Path) -> None:
    form = archive / "SYNTHETIC_A_request.form"
    form.write_bytes(form.read_bytes() + b"&area=120.0")
    p = archive / "SYNTHETIC_A_transport.json"
    save(p, {**load(p), "request_body_sha256": digest(form.read_bytes())})
    rehash(archive)
    with pytest.raises(ValueError, match="Prepared request"):
        audit(archive)


def test_changed_replay_even_rehashed(archive: Path) -> None:
    raw = archive / "SYNTHETIC_A_rffe.txt"
    raw.write_bytes(b"changed")
    p = archive / "SYNTHETIC_A_transport.json"
    save(p, {**load(p), "raw_sha256": digest(raw.read_bytes())})
    rehash(archive)
    with pytest.raises(ValueError, match="Replay text"):
        audit(archive)


def test_wrong_input(archive: Path) -> None:
    with pytest.raises(ValueError, match="handoff"):
        audit_transport(archive, INPUT + b"\n", {"SYNTHETIC_A": PAYLOAD})


def test_failure_and_unattempted(archive: Path) -> None:
    (archive / "SYNTHETIC_A_rffe.txt").unlink()
    (archive / "rffe_results.csv").unlink()
    (archive / "failed_catchments.csv").write_text("synthetic failure evidence\n", encoding="utf-8")
    meta = archive / "SYNTHETIC_A_transport.json"
    save(
        meta,
        {
            **load(meta),
            "outcome": "http_error",
            "http_status": 429,
            "body_complete": False,
            "raw_file": None,
            "raw_sha256": None,
        },
    )
    input_bytes = INPUT + b"SYNTHETIC_B,120,118.6,-23.4,118.5,-23.5\n"
    (archive / "input_catchments.csv").write_bytes(input_bytes)
    started = archive / "capture_started.json"
    updated = {
        **load(started),
        "planned_catchments": ["SYNTHETIC_A", "SYNTHETIC_B"],
        "input_sha256": digest(input_bytes),
    }
    save(started, updated)
    final = archive / "capture_manifest.json"
    save(
        final,
        {
            **updated,
            "status": "finished_with_failures",
            "attempted_count": 1,
            "captured_count": 0,
            "failed_or_not_attempted_count": 2,
        },
    )
    rehash(archive)
    payloads = {"SYNTHETIC_A": PAYLOAD, "SYNTHETIC_B": {**PAYLOAD, "catchment_name": "SYNTHETIC_B"}}
    assert audit_transport(archive, input_bytes, payloads) == {
        "SYNTHETIC_A": "http_error",
        "SYNTHETIC_B": "not_attempted",
    }
    (archive / "SYNTHETIC_B_request.form").write_bytes(b"unexpected request")
    rehash(archive)
    with pytest.raises(ValueError, match="inventory"):
        audit_transport(archive, input_bytes, payloads)


@pytest.mark.parametrize(
    ("filename", "duplicate"),
    [
        ("capture_manifest.json", '"status": "finished_with_failures", '),
        ("capture_started.json", '"service_url": "http://example.invalid/", '),
        ("SYNTHETIC_A_transport.json", '"tls_certificate_verification_required": false, '),
    ],
)
def test_ambiguous_json_even_rehashed(archive: Path, filename: str, duplicate: str) -> None:
    path = archive / filename
    path.write_text("{" + duplicate + path.read_text(encoding="utf-8")[1:], encoding="utf-8")
    if filename != "capture_manifest.json":
        rehash(archive)
    with pytest.raises(ValueError, match="Duplicate JSON key"):
        audit(archive)


@pytest.mark.parametrize(
    ("field", "value"),
    [("attempted_count", True), ("captured_count", 1.0), ("failed_or_not_attempted_count", False)],
)
def test_noninteger_manifest_counts(archive: Path, field: str, value: object) -> None:
    final = archive / "capture_manifest.json"
    save(final, {**load(final), field: value})
    with pytest.raises(ValueError, match="terminal counts"):
        audit(archive)


@pytest.mark.parametrize("field", ["body_size_bytes", "http_status"])
def test_noninteger_response_metadata(archive: Path, field: str) -> None:
    path = archive / "SYNTHETIC_A_transport.json"
    meta = load(path)
    value = meta[field]
    assert isinstance(value, int)
    save(path, {**meta, field: float(value)})
    rehash(archive)
    with pytest.raises(ValueError):
        audit(archive)
