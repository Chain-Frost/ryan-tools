from dataclasses import replace
from datetime import date
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import pytest

from ryan_library.functions.hydrology.rainfall_inputs import Event, Location, Receipt, ancillary
from ryan_library.functions.hydrology.rainfall_inputs.ancillary import (
    exact_event_cell,
    read_arr_point_layers,
)

AS_OF = date(2026, 12, 3)
LOCATION = Location(-30, 120, "EPSG:4283", "point")
EVENT = Event(60, 1, "AEP_percent")
TABLE = {"index": [30, 60], "columns": [10, "1.0"], "data": [[1, 2], [3, "Use PB TP"]]}
REQUIRED = {"burst": ("BurstLossesNew", "2026_v1", "2026v1", "mm or explicit marker")}


class DummyResponse:
    def __init__(self, raw: dict[str, object]) -> None:
        self.raw = raw

    def layer(self, name: str, required: bool = False) -> object:
        del required
        # The mocked boundary is intentionally small; actual wheel replay is separate.
        return TABLE if name == "BurstLossesNew" and self.raw["layers"] else None


def fixture(path: Path, text: str) -> Receipt:
    path.write_text(text, encoding="utf-8")
    return Receipt(
        "burst",
        "BurstLossesNew",
        "2026_v1",
        "2026v1",
        "https://example.invalid",
        "synthetic",
        LOCATION,
        AS_OF,
        AS_OF,
        sha256(path.read_bytes()).hexdigest(),
        "mock",
        ("synthetic only",),
        "mm or explicit marker",
        True,
    )


def run(path: Path, receipt: Receipt, reference_only: bool = False) -> dict[str, dict[str, object]]:
    return read_arr_point_layers(
        path, [receipt], REQUIRED, location=LOCATION, as_of=AS_OF, max_age_days=0, reference_only=reference_only
    )


VALID = '{"datahub_version":"2026v1","input_data":{"Latitude":-30,"Longitude":120,"Centroid_Used":"True Centroid"},"layers":{"BurstLossesNew":{"data":[1]}}}'


def test_read_exact_layer_and_marker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_import(name: str) -> SimpleNamespace:
        assert name == "pytuflow.arr.api_client"
        return SimpleNamespace(ArrApiResponse=DummyResponse)

    monkeypatch.setattr(ancillary, "import_module", fake_import)
    path = tmp_path / "raw.json"
    receipt = fixture(path, VALID)
    layer = run(path, receipt)["burst"]
    assert exact_event_cell(layer, EVENT) == "Use PB TP"
    assert exact_event_cell(layer, Event(30, 10, "AEP_percent")) == 1


@pytest.mark.parametrize(
    "replacement",
    [
        VALID.replace("2026v1", "older"),
        VALID.replace("-30", "-31"),
        VALID.replace("True Centroid", "Representative"),
        VALID.replace('"Latitude":-30,', ""),
        "[]",
        "not json",
    ],
)
def test_reject_invalid_provider_identity(tmp_path: Path, replacement: str) -> None:
    path = tmp_path / "raw.json"
    with pytest.raises(ValueError):
        run(path, fixture(path, replacement))


def test_receipt_mismatch_before_reader(tmp_path: Path) -> None:
    path = tmp_path / "raw.json"
    receipt = fixture(path, VALID)
    with pytest.raises(ValueError, match="unit"):
        run(path, replace(receipt, units="mm/h"))
    path.write_text("{}")
    with pytest.raises(ValueError, match="SHA-256"):
        run(path, receipt)


@pytest.mark.parametrize(
    "table",
    [
        {"index": [60, 60], "columns": [1], "data": [[1], [2]]},
        {"index": [60], "columns": [1, "1.0"], "data": [[1, 2]]},
        {"index": [60], "columns": [1, 10], "data": [[1]]},
        {"index": [60], "columns": [1], "data": [[None]]},
        {"index": [60], "columns": [1], "data": [[float("inf")]]},
        {"index": [60], "columns": [1], "data": [[""]]},
        {"index": [60], "columns": [1], "data": [[True]]},
        {"index": [30], "columns": [1], "data": [[1]]},
        {"index": [60], "columns": [float("nan")], "data": [[1]]},
    ],
)
def test_invalid_event_tables_are_rejected(table: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        exact_event_cell(table, EVENT)


def test_no_ari_substitution() -> None:
    with pytest.raises(ValueError, match="annual AEP"):
        exact_event_cell(TABLE, Event(60, 100, "ARI_year"))


def test_unversioned_reference_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_import(_name: str) -> SimpleNamespace:
        return SimpleNamespace(ArrApiResponse=DummyResponse)

    monkeypatch.setattr(ancillary, "import_module", fake_import)
    path = tmp_path / "raw.json"
    receipt = replace(fixture(path, VALID.replace('"datahub_version":"2026v1",', "")), provider_version="unversioned")
    required = {"burst": ("BurstLossesNew", "2026_v1", "unversioned", "mm or explicit marker")}
    # Keep explicit arguments for strict static checking.
    with pytest.raises(ValueError, match="reference-only"):
        read_arr_point_layers(path, [receipt], required, location=LOCATION, as_of=AS_OF, max_age_days=0)
    result = read_arr_point_layers(
        path, [receipt], required, location=LOCATION, as_of=AS_OF, max_age_days=0, reference_only=True
    )
    assert result["burst"] == TABLE


def test_missing_layer_or_receipts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_import(_name: str) -> SimpleNamespace:
        return SimpleNamespace(ArrApiResponse=DummyResponse)

    monkeypatch.setattr(ancillary, "import_module", fake_import)
    path = tmp_path / "raw.json"
    receipt = fixture(path, VALID)
    missing = replace(receipt, source_key="NewStormLosses")
    expected = {"burst": ("NewStormLosses", "2026_v1", "2026v1", "mm or explicit marker")}
    with pytest.raises(ValueError, match="Missing, empty or invalid NewStormLosses"):
        read_arr_point_layers(path, [missing], expected, location=LOCATION, as_of=AS_OF, max_age_days=0)
    with pytest.raises(ValueError, match="Exactly"):
        read_arr_point_layers(path, [], REQUIRED, location=LOCATION, as_of=AS_OF, max_age_days=0)
    with pytest.raises(ValueError, match="Duplicate"):
        read_arr_point_layers(path, [receipt, receipt], REQUIRED, location=LOCATION, as_of=AS_OF, max_age_days=0)


def test_optional_reader_missing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_import(name: str) -> SimpleNamespace:
        raise ImportError(name)

    monkeypatch.setattr(ancillary, "import_module", fake_import)
    path = tmp_path / "raw.json"
    with pytest.raises(RuntimeError, match="approved PyTUFLOW"):
        run(path, fixture(path, VALID))
