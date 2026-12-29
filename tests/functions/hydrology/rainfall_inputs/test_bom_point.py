from dataclasses import replace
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


def test_exact_events_rare_label_and_sampled_node(source: tuple[Path, Receipt, SimpleNamespace]) -> None:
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
    assert [row.value for row in result.normalized.rows] == [10, 45, 12]  # caller's exact event order
    assert result.original_labels == ("0.5EY", "1 in 200", "50%")
    assert result.normalized.context.location == NODE
    assert result.requested == REQUEST
    assert result.issued_on == ISSUED
    assert result.manifest()["status"] == "input_checks_passed_not_engineering_approved"
    assert result.manifest()["bom_csv_capture"] == {
        "requested": {
            "latitude": REQUEST.latitude,
            "longitude": REQUEST.longitude,
            "crs": REQUEST.crs,
            "role": REQUEST.role,
            "geometry_sha256": None,
        },
        "issued_on": ISSUED.isoformat(),
        "original_labels": ["0.5EY", "1 in 200", "50%"],
    }


@pytest.mark.parametrize(
    ("field", "value", "error"),
    [
        ("nearest_latitude", Decimal("-31.9375"), "coordinate mismatch"),
        ("latitude", Decimal("-31.95"), "coordinate mismatch"),
        ("longitude", None, "coordinate mismatch"),
        ("issued", "20 November 2026", "issue date mismatch"),
        ("table_kind", "ifd", "source/version/location/basis"),
        ("sha256", "0" * 64, "source identity"),
        (
            "raw_preamble",
            (("Issued:",), ("Issued:",), ("Requested coordinate:",), ("Nearest grid cell:",)),
            "one BoM issued",
        ),
        (
            "probabilities",
            (SimpleNamespace(kind="ARI_YEARS", value=Decimal(2), label="2 year ARI"),),
            "never legacy ARI",
        ),
        (
            "probabilities",
            (SimpleNamespace(kind="AEP_ONE_IN", value=Decimal(333), label="1 in 333"),),
            "represented exactly",
        ),
        (
            "probabilities",
            (
                SimpleNamespace(kind="AEP_ONE_IN", value=Decimal(200), label="1 in 200"),
                SimpleNamespace(kind="AEP_PERCENT", value=Decimal("0.5"), label="0.5%"),
            ),
            "Duplicate source event",
        ),
    ],
)
def test_bad_source(source: tuple[Path, Receipt, SimpleNamespace], field: str, value: object, error: str) -> None:
    path, receipt, table = source
    setattr(table, field, value)
    with pytest.raises(ValueError, match=error):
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


def test_no_missing_event_or_stale_capture(source: tuple[Path, Receipt, SimpleNamespace]) -> None:
    path, receipt, _ = source
    with pytest.raises(ValueError, match="Missing exact"):
        read_bom_point_csv(
            path,
            receipt,
            CONTEXT,
            (Event(30, 20, "AEP_percent"),),
            requested=REQUEST,
            issued_on=ISSUED,
            as_of=AS_OF,
            max_age_days=30,
        )
    with pytest.raises(ValueError, match="Stale"):
        read_bom_point_csv(
            path,
            receipt,
            CONTEXT,
            EVENTS,
            requested=REQUEST,
            issued_on=ISSUED,
            as_of=AS_OF,
            max_age_days=1,
        )
    reference = read_bom_point_csv(
        path,
        replace(receipt, retrieved_on=None, location_verified=False),
        CONTEXT,
        EVENTS,
        requested=REQUEST,
        issued_on=ISSUED,
        as_of=AS_OF,
        max_age_days=1,
        reference_only=True,
    )
    assert reference.normalized.reference_only
    assert reference.manifest()["status"] == "reference_only"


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


def test_tie_uses_declared_echo_not_inferred_rounding(source: tuple[Path, Receipt, SimpleNamespace]) -> None:
    path, receipt, table = source
    table.latitude = Decimal("-31.95")
    tied = replace(REQUEST, latitude=-31.95)
    result = read_bom_point_csv(
        path,
        receipt,
        CONTEXT,
        EVENTS,
        requested=tied,
        issued_on=ISSUED,
        as_of=AS_OF,
        max_age_days=30,
    )
    assert result.normalized.context.location == NODE
    with pytest.raises(ValueError, match="coordinate mismatch"):
        read_bom_point_csv(
            path,
            receipt,
            CONTEXT,
            EVENTS,
            requested=replace(tied, latitude=-31.96),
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


def test_unqualified_datum_wrong_sample_and_impossible_issue_date(
    source: tuple[Path, Receipt, SimpleNamespace],
) -> None:
    path, receipt, table = source
    with pytest.raises(ValueError, match="declared geographic datum"):
        read_bom_point_csv(
            path,
            receipt,
            CONTEXT,
            EVENTS,
            requested=replace(REQUEST, crs="EPSG:4283"),
            issued_on=ISSUED,
            as_of=AS_OF,
            max_age_days=30,
        )
    with pytest.raises(ValueError, match="later than source capture"):
        read_bom_point_csv(
            path,
            replace(receipt, retrieved_on=date(2026, 11, 23)),
            CONTEXT,
            EVENTS,
            requested=REQUEST,
            issued_on=ISSUED,
            as_of=AS_OF,
            max_age_days=30,
        )
    table.nearest_latitude = Decimal("-31.9125")
    wrong_node = replace(NODE, latitude=-31.9125)
    with pytest.raises(ValueError, match="not a nearest"):
        read_bom_point_csv(
            path,
            replace(receipt, location=wrong_node),
            replace(CONTEXT, location=wrong_node),
            EVENTS,
            requested=REQUEST,
            issued_on=ISSUED,
            as_of=AS_OF,
            max_age_days=30,
        )
