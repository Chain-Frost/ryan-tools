from datetime import date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import pytest

from ryan_library.functions.hydrology.rainfall_inputs import (
    Event,
    IFDContext,
    Location,
    Receipt,
    bom_point,
)
from ryan_library.functions.hydrology.rainfall_inputs.bom_point import read_bom_point_csv

AS_OF = date(2026, 12, 3)
ISSUED = date(2026, 11, 24)
REQUEST = Location(-31.9505, 115.8627, "EPSG:4326", "point")
NODE = Location(-31.9625, 115.8625, "EPSG:4326", "point")
CONTEXT = IFDContext(
    "BoM2016",
    "BoM2016/CSV/all_design",
    "2016",
    "BoM Design Rainfall System (2016 methodology)",
    "mm",
    "1961-1990",
    False,
    "point",
    NODE,
)
EVENTS = (Event(30, 0.5, "EY"), Event(60, 0.5, "AEP_percent"), Event(30, 50, "AEP_percent"))


@pytest.fixture
def raw_source(tmp_path: Path) -> tuple[Path, Receipt]:
    """Use invalid bytes to isolate metadata tests and exercise parser refusal."""
    path = tmp_path / "synthetic.csv"
    raw = b"synthetic reader interface test"
    path.write_bytes(raw)
    receipt = Receipt(
        "IFD",
        CONTEXT.source_key,
        CONTEXT.data_version,
        CONTEXT.provider_version,
        "https://www.bom.gov.au/water/designRainfalls/",
        "synthetic",
        NODE,
        ISSUED,
        AS_OF,
        sha256(raw).hexdigest(),
        "synthetic BoM boundary",
        ("Assumed synthetic datum; unadjusted annual values",),
        "mm",
        True,
    )
    return path, receipt


@pytest.fixture
def source(raw_source: tuple[Path, Receipt], monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Receipt, SimpleNamespace]:
    path, receipt = raw_source
    raw = path.read_bytes()
    table = SimpleNamespace(
        source_system=CONTEXT.provider_version,
        sha256=receipt.raw_sha256,
        issued="24 November 2026",
        latitude=Decimal("-31.9505"),
        longitude=Decimal("115.8627"),
        nearest_latitude=Decimal("-31.9625"),
        nearest_longitude=Decimal("115.8625"),
        rainfall_unit="mm",
        table_kind="all_design",
        raw_preamble=(("Issued:", "24 November 2026"), ("Requested coordinate:",), ("Nearest grid cell:",)),
        probabilities=(
            SimpleNamespace(label="0.5EY", kind="EY", value=Decimal("0.5")),
            SimpleNamespace(label="1 in 200", kind="AEP_ONE_IN", value=Decimal(200)),
            SimpleNamespace(label="50%", kind="AEP_PERCENT", value=Decimal(50)),
        ),
        durations_min=(30, 60),
        values=((Decimal(10), Decimal(30), Decimal(12)), (Decimal(20), Decimal(45), Decimal(24))),
    )

    def parse(raw_bytes: bytes, *, source_unit: str) -> SimpleNamespace:
        assert raw_bytes == raw
        assert source_unit == table.rainfall_unit
        return table

    def reader_module(_: str) -> SimpleNamespace:
        return SimpleNamespace(parse_bom_ifd_csv=parse)

    if hasattr(bom_point, "_parse_bom_ifd_csv"):
        monkeypatch.setattr(bom_point, "_parse_bom_ifd_csv", parse)
    else:
        monkeypatch.setattr(bom_point, "import_module", reader_module)
    return path, receipt, table


def test_reject_unreadable_input(raw_source: tuple[Path, Receipt], monkeypatch: pytest.MonkeyPatch) -> None:
    path, receipt = raw_source
    if hasattr(bom_point, "_parse_bom_ifd_csv"):
        # The parser now ships in the Hydrology base package.
        with pytest.raises(ValueError):
            read_bom_point_csv(
                path, receipt, CONTEXT, EVENTS, requested=REQUEST, issued_on=ISSUED, as_of=AS_OF, max_age_days=30
            )
        return

    def unavailable(_: str) -> None:
        msg = "missing PyRORB"
        raise ImportError(msg)

    monkeypatch.setattr(bom_point, "import_module", unavailable)
    with pytest.raises(RuntimeError, match="approved PyRORB"):
        read_bom_point_csv(
            path,
            receipt,
            CONTEXT,
            EVENTS,
            requested=REQUEST,
            issued_on=ISSUED,
            as_of=AS_OF,
            max_age_days=30,
        )


def test_capture_manifest_is_exclusive_and_reproducible(
    source: tuple[Path, Receipt, SimpleNamespace], tmp_path: Path
) -> None:
    path, receipt, _ = source
    result = read_bom_point_csv(
        path,
        receipt,
        CONTEXT,
        EVENTS,
        requested=REQUEST,
        issued_on=ISSUED,
        as_of=AS_OF,
        max_age_days=30,
    )
    manifest = tmp_path / "evidence.json"
    digest = result.write_manifest(manifest)
    raw = manifest.read_bytes()
    assert sha256(raw).hexdigest() == digest
    assert digest == result.write_manifest(tmp_path / "evidence-copy.json")
    assert b'"bom_csv_capture"' in raw
    assert b'"1 in 200"' in raw
    with pytest.raises(FileExistsError):
        result.write_manifest(manifest)
    assert manifest.read_bytes() == raw
