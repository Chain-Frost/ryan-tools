"""Tests for File Geodatabase export orchestration."""

from __future__ import annotations

import importlib
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

from ryan_library.functions.gdal.vector_conversion import get_vector_layer_names, translate_vector_dataset
from ryan_library.orchestrators.gdal.file_geodatabase_export import (
    discover_file_geodatabases,
    export_file_geodatabase,
    export_file_geodatabases,
)

gdal: Any = importlib.import_module("osgeo.gdal")
ogr: Any = importlib.import_module("osgeo.ogr")
gdal.UseExceptions()


def _create_gdb(path: Path, layer_names: tuple[str, ...]) -> None:
    driver = ogr.GetDriverByName("OpenFileGDB")
    dataset = driver.CreateDataSource(str(path))
    if dataset is None:
        msg = "Could not create synthetic File Geodatabase"
        raise RuntimeError(msg)
    for index, layer_name in enumerate(layer_names):
        layer = dataset.CreateLayer(layer_name, geom_type=ogr.wkbPoint)
        feature = ogr.Feature(layer.GetLayerDefn())
        geometry = ogr.Geometry(ogr.wkbPoint)
        geometry.AddPoint_2D(float(index), float(index))
        feature.SetGeometry(geometry)
        if layer.CreateFeature(feature) != 0:
            msg = f"Could not add a feature to {layer_name}"
            raise RuntimeError(msg)
    dataset = None


def test_discover_file_geodatabases_accepts_roots_and_explicit_gdbs(tmp_path: Path) -> None:
    first = tmp_path / "first.gdb"
    second = tmp_path / "nested" / "second.gdb"
    second.parent.mkdir()
    _create_gdb(first, ("roads",))
    _create_gdb(second, ("structures",))

    assert discover_file_geodatabases([tmp_path, first]) == [first.resolve(), second.resolve()]


def test_export_file_geodatabase_defaults_to_separate_layer_files(tmp_path: Path) -> None:
    source = tmp_path / "source.gdb"
    output_root = tmp_path / "outputs"
    _create_gdb(source, ("roads", "structures"))

    result = export_file_geodatabase(source, output_root)

    assert (result.converted, result.skipped, result.errors) == (2, 0, ())
    assert result.skipped_outputs == ()
    assert sorted(path.name for path in (output_root / "source").glob("*.gpkg")) == [
        "roads.gpkg",
        "structures.gpkg",
    ]


def test_export_file_geodatabase_can_retain_one_database(tmp_path: Path) -> None:
    source = tmp_path / "source.gdb"
    output_root = tmp_path / "outputs"
    _create_gdb(source, ("roads", "structures"))

    result = export_file_geodatabase(source, output_root, single_database=True)

    assert (result.converted, result.skipped, result.errors) == (1, 0, ())
    output_dataset = gdal.OpenEx(str(output_root / "source.gpkg"), gdal.OF_VECTOR)
    assert output_dataset is not None
    assert output_dataset.GetLayerCount() == 2
    output_dataset = None


def test_export_file_geodatabases_returns_batch_summary(tmp_path: Path) -> None:
    source = tmp_path / "source.gdb"
    output_root = tmp_path / "outputs"
    _create_gdb(source, ("roads", "structures"))

    summary = export_file_geodatabases(source, output_root, max_workers=1)

    assert summary.source_count == 1
    assert summary.converted == 2
    assert summary.skipped == 0
    assert summary.skipped_outputs == ()
    assert summary.succeeded is True


def test_combined_export_reports_valid_corrupt_and_unrelated_destinations_as_unchecked(tmp_path: Path) -> None:
    source = tmp_path / "source.gdb"
    output_root = tmp_path / "outputs"
    destination = output_root / "source.gpkg"
    _create_gdb(source, ("roads", "structures"))
    unrelated = tmp_path / "unrelated.gdb"
    _create_gdb(unrelated, ("other",))
    unrelated_output = tmp_path / "unrelated.gpkg"
    translate_vector_dataset(unrelated, unrelated_output, vector_format="gpkg")
    clean = export_file_geodatabases(source, output_root, single_database=True, max_workers=1)
    assert (clean.converted, clean.skipped, clean.errors, clean.skipped_outputs) == (1, 0, (), ())

    # Both files pass database integrity checks. Only the converted source has the expected layers.
    for database in (destination, unrelated_output):
        with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as connection:
            assert connection.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    assert get_vector_layer_names(destination) == ["roads", "structures"]
    assert get_vector_layer_names(unrelated_output) == ["other"]

    for contents in (destination.read_bytes(), b"corrupt placeholder", unrelated_output.read_bytes()):
        destination.write_bytes(contents)
        summary = export_file_geodatabases(source, output_root, single_database=True, max_workers=1)

        assert (summary.source_count, summary.converted, summary.skipped, summary.errors) == (1, 0, 1, ())
        assert summary.succeeded
        (skipped,) = summary.skipped_outputs
        assert skipped.status == "skipped_unchecked"
        assert skipped.source == source
        assert skipped.destination == destination
        assert skipped.layer is None
        assert destination.read_bytes() == contents


def test_separate_export_records_only_the_skipped_layer(tmp_path: Path) -> None:
    source = tmp_path / "source.gdb"
    _create_gdb(source, ("roads", "structures"))
    output_root = tmp_path / "outputs"
    destination = output_root / "source" / "roads.gpkg"
    destination.parent.mkdir(parents=True)
    destination.write_bytes(b"existing roads")

    result = export_file_geodatabase(source, output_root)

    assert (result.converted, result.skipped, result.errors) == (1, 1, ())
    (skipped,) = result.skipped_outputs
    assert (skipped.source, skipped.destination, skipped.layer, skipped.status) == (
        source,
        destination,
        "roads",
        "skipped_unchecked",
    )
    assert get_vector_layer_names(destination.with_name("structures.gpkg")) == ["structures"]
    assert destination.read_bytes() == b"existing roads"


def test_separate_export_reports_blocked_output_directory_as_error(tmp_path: Path) -> None:
    source = tmp_path / "source.gdb"
    _create_gdb(source, ("roads",))
    output_root = tmp_path / "outputs"
    output_root.mkdir()
    (output_root / "source").write_bytes(b"blocks layer directory creation")

    result = export_file_geodatabase(source, output_root)

    assert (result.converted, result.skipped, result.skipped_outputs) == (0, 0, ())
    (error,) = result.errors
    assert error.startswith("roads:")
