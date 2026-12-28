"""Verify existing HU/HD PO consumers against independent EG02 source values (issue #237)."""

from pathlib import Path
from typing import Protocol, cast

import numpy as np
import pandas as pd
import pytest

from ryan_library.orchestrators.tuflow.po_combine import export_results
from ryan_library.processors.tuflow.base_processor import BaseProcessor
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection

EG02: Path = Path(__file__).parents[3] / "test_data" / "tuflow" / "TUFLOW_Example_Model_Dataset" / "EG02"


class _TPCStructureReader(Protocol):
    """The public subset of TPC needed for the numerical acceptance test."""

    def time_series(self, locations: str, data_types: str | list[str]) -> pd.DataFrame: ...


@pytest.fixture(scope="module")
def bridge_po() -> BaseProcessor:
    """Use the real combined PO file; retain both measurement types at Bridge."""
    processor = BaseProcessor.from_file(EG02 / "EG02_011_PO.csv", entity_filter=["Bridge"])
    processor.process()
    assert processor.processed
    return processor


@pytest.mark.parametrize(
    ("measurement", "split_suffix", "first_wet", "valid_max"),
    [
        ("U/S Structure Water Level", "HU", 38.6572, 40.7877),
        ("D/S Structure Water Level", "HD", 38.3981, 40.6995),
    ],
)
def test_combined_po_preserves_source_hu_hd_and_split_numerical_parity(
    bridge_po: BaseProcessor,
    measurement: str,
    split_suffix: str,
    first_wet: float,
    valid_max: float,
) -> None:
    """The split and combined PO representations are the same observations, not two events."""
    rows = bridge_po.df.loc[bridge_po.df["Type"] == measurement].sort_values("Time")
    assert len(rows) == 181
    assert (rows["Location"] == "Bridge").all()
    assert (rows["Value"].iloc[:44] == -99999).all()
    np.testing.assert_array_equal(rows["AbsValue"].isna().to_numpy(), rows["Value"].eq(-99999).to_numpy())
    assert rows["AbsValue"].max() == pytest.approx(valid_max)
    assert rows["Time"].iloc[44] == pytest.approx(0.733333)
    assert rows["Value"].iloc[44] == pytest.approx(first_wet)
    assert rows["Value"].iloc[44:].max() == pytest.approx(valid_max)

    # Independent, native TUFLOW one-header CSV; no production split adapter is assumed.
    split = pd.read_csv(EG02 / "plot" / "csv" / f"EG02_011_2d_{split_suffix}.csv")
    assert len(split) == 181
    np.testing.assert_array_equal(rows["Time"].to_numpy(dtype=float), split.iloc[:, 1].to_numpy(dtype=float))
    np.testing.assert_array_equal(rows["Value"].to_numpy(dtype=float), split.iloc[:, 2].to_numpy(dtype=float))


def test_pomm_preserves_raw_minimum_and_excludes_dry_marker_from_extrema() -> None:
    """Check the signed and absolute peaks independently of the raw dry marker."""
    processor = BaseProcessor.from_file(EG02 / "EG02_011_POMM.csv", entity_filter=["Bridge"])
    processor.process()
    assert processor.processed
    for measurement, maximum in (
        ("U/S Structure Water Level", 40.7877),
        ("D/S Structure Water Level", 40.6995),
    ):
        row = processor.df.loc[processor.df["Type"] == measurement]
        assert len(row) == 1
        assert row["Location"].iloc[0] == "Bridge"
        assert row["Max"].iloc[0] == pytest.approx(maximum)
        assert row["Tmax"].iloc[0] == pytest.approx(1.1333)
        assert row["Min"].iloc[0] == -99999
        assert row["AbsMax"].iloc[0] == pytest.approx(maximum)
        assert row["SignedAbsMax"].iloc[0] == pytest.approx(maximum)


def test_po_hu_hd_survive_collection_filter_and_parquet_export(
    bridge_po: BaseProcessor, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test the real factory→collection→export path with data read back from disk."""
    collection = ProcessorCollection()
    collection.add_processor(bridge_po)
    collection.filter_locations(["Bridge"])
    combined = collection.po_combine()
    assert set(combined["Location"].astype(str)) == {"Bridge"}
    for measurement in ("U/S Structure Water Level", "D/S Structure Water Level"):
        assert (combined["Type"] == measurement).sum() == 181

    monkeypatch.chdir(tmp_path)
    assert export_results(results=collection, export_mode="parquet")
    reports = list(tmp_path.glob("*_combined_PO_combined_PO.parquet.gzip"))
    assert len(reports) == 1
    output = pd.read_parquet(reports[0])
    for measurement, maximum in (
        ("U/S Structure Water Level", 40.7877),
        ("D/S Structure Water Level", 40.6995),
    ):
        rows = output.loc[output["Type"] == measurement]
        assert len(rows) == 181
        assert rows.loc[rows["Value"] != -99999, "Value"].max() == pytest.approx(maximum)
        assert (rows["Value"] == -99999).sum() == 44
        np.testing.assert_array_equal(rows["AbsValue"].isna().to_numpy(), rows["Value"].eq(-99999).to_numpy())
        assert rows["AbsValue"].max() == pytest.approx(maximum)


@pytest.mark.parametrize(
    ("split_suffix", "data_type"),
    [
        ("HU", "u-s structure water level"),
        ("HD", "d-s structure water level"),
    ],
)
def test_pinned_pytuflow_tpc_returns_independent_hu_hd_source_levels(split_suffix: str, data_type: str) -> None:
    """Compare every timestamp and wet measurement to the original CSV."""
    from pytuflow import (
        TPC,
    )  # Delayed import keeps the ordinary PO regression separate.

    reader = cast("_TPCStructureReader", TPC(EG02 / "plot" / "EG02_011.tpc"))
    frame = reader.time_series("Bridge", data_type)
    assert frame.shape == (181, 1)
    assert frame.columns.tolist() == [f"po/{data_type}/Bridge"]
    source = pd.read_csv(EG02 / "plot" / "csv" / f"EG02_011_2d_{split_suffix}.csv")
    expected = source.iloc[:, 2].to_numpy(dtype=float)
    dry = expected == -99999
    actual = frame.iloc[:, 0].to_numpy(dtype=float)
    assert dry.sum() == 44
    np.testing.assert_array_equal(np.isnan(actual), dry)
    # The current pinned CSV reader stores both axes as float32. These fixture-specific
    # rounding bounds are not general hydraulic or native-format acceptance tolerances.
    np.testing.assert_allclose(actual[~dry], expected[~dry], rtol=0, atol=2e-6)
    np.testing.assert_allclose(
        frame.index.to_numpy(dtype=float),
        source.iloc[:, 1].to_numpy(dtype=float),
        rtol=0,
        atol=2e-7,
    )


def test_pinned_pytuflow_tpc_keeps_hu_hd_selection_distinct() -> None:
    """Request both sides together without mixing the measurements or adding observations."""
    from pytuflow import TPC

    reader = cast("_TPCStructureReader", TPC(EG02 / "plot" / "EG02_011.tpc"))
    types = ["u-s structure water level", "d-s structure water level"]
    both = reader.time_series("Bridge", types)
    assert both.shape == (181, 2)
    assert both.columns.tolist() == [f"po/{data_type}/Bridge" for data_type in types]
    for data_type in types:
        single = reader.time_series("Bridge", data_type)
        pd.testing.assert_series_equal(both[single.columns[0]], single.iloc[:, 0])
