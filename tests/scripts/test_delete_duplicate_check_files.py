"""Regression tests for the standalone TUFLOW check-folder deduplicator."""

from __future__ import annotations

import csv
import importlib.util
import os
import sqlite3
import struct
import sys
from collections.abc import Callable, Sequence
from datetime import date
from pathlib import Path
from types import ModuleType
from typing import Protocol, cast

import pytest
from rich.progress import Progress

SCRIPT = (
    Path(__file__).resolve().parents[2]
    / "ryan-scripts"
    / "TUFLOW-python"
    / "model_management"
    / "delete_duplicate_check_files.py"
)


class DeleteRecord(Protocol):
    @property
    def delete_file(self) -> Path: ...


class PlaceholderRecord(Protocol):
    @property
    def keep_file(self) -> Path: ...

    @property
    def check_folder(self) -> Path: ...

    @property
    def deleted_files(self) -> tuple[Path, ...]: ...


def respond_delete(_prompt: str) -> str:
    return "DELETE"


def respond_restore(_prompt: str) -> str:
    return "RESTORE"


def respond_cancel(_prompt: str) -> str:
    return "CANCEL"


@pytest.fixture
def utility(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    spec = importlib.util.spec_from_file_location("test_duplicate_check_utility", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)

    monkeypatch.setattr(module, "ROOT_DIR", tmp_path)
    monkeypatch.setattr(module, "REPORT_FILE", tmp_path / "deletions.txt")
    monkeypatch.setattr(module, "MANIFEST_FILE", tmp_path / "deletions.csv")
    monkeypatch.setattr(module, "PROPOSAL_MANIFEST_FILE", tmp_path / "proposal.csv")
    return module


def test_default_output_names_include_local_run_date() -> None:
    before = date.today().isoformat()
    spec = importlib.util.spec_from_file_location("test_duplicate_default_paths", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    after = date.today().isoformat()

    assert module.RUN_DATE in {before, after}
    assert Path(f"duplicate_files_to_delete_{module.RUN_DATE}.txt") == module.REPORT_FILE
    assert Path(f"duplicate_files_manifest_{module.RUN_DATE}.csv") == module.MANIFEST_FILE
    assert Path(f"duplicate_files_proposed_{module.RUN_DATE}.csv") == module.PROPOSAL_MANIFEST_FILE


def check_folder(root: Path, name: str) -> Path:
    folder = root / name / "01.0p" / "check"
    folder.mkdir(parents=True)
    return folder


def write_duplicates(folder: Path, *names: str, content: bytes = b"identical-style") -> list[Path]:
    paths = [folder / name for name in names]
    for path in paths:
        path.write_bytes(content)
    return paths


def planned_actions(utility: ModuleType, root: Path) -> tuple[list[DeleteRecord], list[PlaceholderRecord]]:
    records = utility.iter_files_in_check_folders(utility.find_check_folders(root))
    hashed_records = utility.add_hashes_to_candidates(records)
    groups = utility.find_duplicate_groups(hashed_records)
    actions = utility.build_delete_actions(groups, hashed_records)
    placeholders = utility.build_placeholder_actions(actions, records)
    return cast(list[DeleteRecord], actions), cast(list[PlaceholderRecord], placeholders)


def read_rows(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def write_geopackage(
    path: Path,
    run: str,
    *,
    rows: Sequence[tuple[bytes | None, str | None]],
    timestamp: str,
    page_size: int = 4096,
) -> None:
    """Write a small anonymised GeoPackage fixture with TP-derived layer names."""
    layer = f"Model_32m_{run}_Result"
    attribute_layer = f"Model_32m_{run}_Lookup"
    path.unlink(missing_ok=True)
    connection = sqlite3.connect(path)
    try:
        connection.execute(f"PRAGMA page_size={page_size}")
        connection.executescript(
            """
            PRAGMA application_id=1196444487;
            PRAGMA user_version=10300;
            CREATE TABLE gpkg_spatial_ref_sys (
                srs_name TEXT NOT NULL, srs_id INTEGER NOT NULL PRIMARY KEY,
                organization TEXT NOT NULL, organization_coordsys_id INTEGER NOT NULL,
                definition TEXT NOT NULL, description TEXT
            );
            CREATE TABLE gpkg_contents (
                table_name TEXT NOT NULL PRIMARY KEY, data_type TEXT NOT NULL,
                identifier TEXT UNIQUE, description TEXT DEFAULT '',
                last_change DATETIME NOT NULL, min_x DOUBLE, min_y DOUBLE,
                max_x DOUBLE, max_y DOUBLE, srs_id INTEGER
            );
            CREATE TABLE gpkg_geometry_columns (
                table_name TEXT NOT NULL, column_name TEXT NOT NULL,
                geometry_type_name TEXT NOT NULL, srs_id INTEGER NOT NULL,
                z TINYINT NOT NULL, m TINYINT NOT NULL,
                PRIMARY KEY (table_name, column_name)
            );
            """
        )
        connection.execute(
            "INSERT INTO gpkg_spatial_ref_sys VALUES (?,4326,'EPSG',4326,?,'')",
            ("WGS 84", 'GEOGCS["WGS 84"]'),
        )
        connection.execute(
            "INSERT INTO gpkg_contents VALUES (?, 'features', ?, '', ?, NULL, NULL, NULL, NULL, 4326)",
            (layer, layer, timestamp),
        )
        connection.execute(
            "INSERT INTO gpkg_contents VALUES (?, 'attributes', ?, '', ?, NULL, NULL, NULL, NULL, NULL)",
            (attribute_layer, attribute_layer, timestamp),
        )
        connection.execute("INSERT INTO gpkg_geometry_columns VALUES (?, 'geom', 'POINT', 4326, 0, 0)", (layer,))
        connection.execute(f'CREATE TABLE "{layer}" (fid INTEGER PRIMARY KEY, geom BLOB, value TEXT)')
        connection.executemany(
            f'INSERT INTO "{layer}" VALUES (?, ?, ?)',  # noqa: S608
            [(i + 1, geom, value) for i, (geom, value) in enumerate(rows)],
        )
        connection.execute(f'CREATE TABLE "{attribute_layer}" (fid INTEGER PRIMARY KEY, label TEXT)')
        connection.executemany(
            f'INSERT INTO "{attribute_layer}" VALUES (?, ?)',  # noqa: S608
            [(1, None), (2, "duplicate"), (3, "duplicate")],
        )
        connection.commit()
    finally:
        connection.close()


def point_blob(x: float, y: float) -> bytes:
    return b"GP\x00\x01" + struct.pack("<i", 4326) + struct.pack("<BI2d", 1, 1, x, y)


def test_logical_gpkg_comparator_maps_run_names_and_preserves_duplicate_null_rows(
    utility: ModuleType, tmp_path: Path
) -> None:
    from shapely import from_wkb, to_wkb

    first = tmp_path / "unicode space" / "Model_32m_TP01_Check.gpkg"
    second = tmp_path / "unicode space" / "Model_32m_TP02_Check.gpkg"
    first.parent.mkdir()
    row_geom = point_blob(1.25, -4.5)
    rows = [(row_geom, None), (row_geom, None), (None, "attribute-only nullable geometry")]
    write_geopackage(first, "TP01", rows=rows, timestamp="2026-01-01T00:00:00.000Z")
    write_geopackage(second, "TP02", rows=rows, timestamp="2026-01-02T00:00:00.000Z", page_size=8192)

    assert first.stat().st_size != second.stat().st_size
    assert utility.compare_geopackages(first, second) == (
        (
            ("Model_32m_TP01_Lookup", "Model_32m_TP02_Lookup"),
            ("Model_32m_TP01_Result", "Model_32m_TP02_Result"),
        ),
        utility._GPKG_EXCLUSIONS,
    )

    records = [
        utility.FileRecord(first.parent, path, ".gpkg", path.stat().st_size, path.stat().st_mtime_ns)
        for path in (first, second)
    ]
    logical_matches, failures = utility.find_logical_geopackage_matches(records, [])
    assert len(logical_matches) == 1
    assert not failures
    assert not utility.build_delete_actions([], records)
    report = utility.write_report(
        duplicate_groups=[],
        actions=[],
        placeholder_actions=[],
        report_file=tmp_path / "report.txt",
        proposal_file=tmp_path / "proposal.csv",
        totals=utility.ScanTotals(file_count=2, total_bytes=sum(record.size_bytes for record in records)),
        logical_matches=logical_matches,
        logical_failures=failures,
    )
    report_text = report.read_text(encoding="utf-8")
    assert "Logical GeoPackage comparisons (report only)" in report_text
    assert "Logical match 1" in report_text
    assert "cannot be restored by the byte-identical recovery workflow" in report_text

    # Different valid WKB byte order encodings must yield the same geometry.
    geometry = from_wkb(row_geom[8:])
    other_order = b"GP\x00\x01" + struct.pack("<i", 4326) + to_wkb(geometry, byte_order=0)
    write_geopackage(
        second,
        "TP02",
        rows=[(other_order, None), (row_geom, None), (None, "attribute-only nullable geometry")],
        timestamp="2026-01-02T00:00:00.000Z",
    )
    assert utility.compare_geopackages(first, second)[0]


@pytest.mark.parametrize(
    "change", ["geometry", "invalid_wkb", "attribute", "schema", "crs", "timestamp", "extra_metadata"]
)
def test_logical_gpkg_comparator_fails_closed_on_data_schema_crs_or_metadata_changes(
    utility: ModuleType, tmp_path: Path, change: str
) -> None:
    first = tmp_path / "Model_32m_TP01_Check.gpkg"
    second = tmp_path / "Model_32m_TP02_Check.gpkg"
    original = [(point_blob(1, 2), "same"), (point_blob(3, 4), None)]
    write_geopackage(first, "TP01", rows=original, timestamp="2026-01-01T00:00:00Z")
    replacement = original.copy()
    if change == "geometry":
        replacement[0] = (point_blob(1, 2.5), "same")
    elif change == "invalid_wkb":
        replacement[0] = (point_blob(1, 2) + b"trailing bytes", "same")
    elif change == "attribute":
        replacement[0] = (point_blob(1, 2), "changed")
    second_timestamp = "not-a-timestamp" if change == "timestamp" else "2026-01-02T00:00:00Z"
    write_geopackage(second, "TP02", rows=replacement, timestamp=second_timestamp)
    with sqlite3.connect(second) as connection:
        if change == "schema":
            layer = "Model_32m_TP02_Result"
            connection.execute(f'ALTER TABLE "{layer}" ADD COLUMN extra TEXT')
        elif change == "crs":
            connection.execute("UPDATE gpkg_spatial_ref_sys SET definition='different' WHERE srs_id=4326")
        elif change == "extra_metadata":
            connection.execute("CREATE TABLE project_metadata (key TEXT PRIMARY KEY, value TEXT)")
            connection.execute("INSERT INTO project_metadata VALUES ('unexpected', 'value')")
    with pytest.raises(utility.GeoPackageComparisonError):
        utility.compare_geopackages(first, second)


@pytest.mark.parametrize("layer_change", ["missing", "extra", "unmapped"])
def test_logical_gpkg_comparator_rejects_missing_extra_or_unmapped_layers(
    utility: ModuleType, tmp_path: Path, layer_change: str
) -> None:
    first = tmp_path / "Model_32m_TP01_Check.gpkg"
    second = tmp_path / "Model_32m_TP02_Check.gpkg"
    rows = [(point_blob(1, 2), "same")]
    write_geopackage(first, "TP01", rows=rows, timestamp="2026-01-01T00:00:00Z")
    write_geopackage(second, "TP02", rows=rows, timestamp="2026-01-02T00:00:00Z")
    with sqlite3.connect(second) as connection:
        if layer_change == "missing":
            connection.execute("DELETE FROM gpkg_contents WHERE table_name LIKE '%_Lookup'")
            connection.execute('DROP TABLE "Model_32m_TP02_Lookup"')
        elif layer_change == "extra":
            connection.execute(
                "INSERT INTO gpkg_contents VALUES ('Model_32m_TP02_Extra', 'attributes', 'Model_32m_TP02_Extra', '', '2026-01-02T00:00:00Z', NULL, NULL, NULL, NULL, NULL)"
            )
            connection.execute('CREATE TABLE "Model_32m_TP02_Extra" (fid INTEGER PRIMARY KEY, value TEXT)')
        else:
            connection.execute(
                "UPDATE gpkg_contents SET table_name='Model_32m_TP02_Other', identifier='Model_32m_TP02_Other' WHERE table_name='Model_32m_TP02_Lookup'"
            )
            connection.execute('ALTER TABLE "Model_32m_TP02_Lookup" RENAME TO "Model_32m_TP02_Other"')
    with pytest.raises(utility.GeoPackageComparisonError):
        utility.compare_geopackages(first, second)


def test_logical_gpkg_comparator_streams_large_rows_and_rejects_ambiguous_names(
    utility: ModuleType, tmp_path: Path
) -> None:
    first = tmp_path / "Model_32m_TP01_Check.gpkg"
    second = tmp_path / "Model_32m_TP02_Check.gpkg"
    rows = [(point_blob(float(index), float(index + 1)), str(index % 17)) for index in range(2_100)]
    write_geopackage(first, "TP01", rows=rows, timestamp="2026-01-01T00:00:00Z")
    write_geopackage(second, "TP02", rows=rows, timestamp="2026-01-02T00:00:00Z")
    assert utility.compare_geopackages(first, second)[0]
    assert utility._gpkg_filename(tmp_path / "Model_TP01_TP02_Check.gpkg") is None


def test_geopackage_sqlite_uri_escapes_network_share_path_components(utility: ModuleType) -> None:
    path = Path("//server/share/Model Results/Run #1.gpkg")
    uri = utility._sqlite_readonly_uri(path)
    assert uri.endswith("/Model%20Results/Run%20%231.gpkg?mode=ro")


def test_logical_gpkg_comparator_rejects_sqlite_sidecars(utility: ModuleType, tmp_path: Path) -> None:
    first = tmp_path / "Model_32m_TP01_Check.gpkg"
    second = tmp_path / "Model_32m_TP02_Check.gpkg"
    rows = [(point_blob(1, 2), "same")]
    write_geopackage(first, "TP01", rows=rows, timestamp="2026-01-01T00:00:00Z")
    write_geopackage(second, "TP02", rows=rows, timestamp="2026-01-02T00:00:00Z")
    Path(f"{first}-shm").touch()
    with pytest.raises(utility.GeoPackageComparisonError, match="sidecar"):
        utility.compare_geopackages(first, second)


def test_cleanly_closed_wal_database_is_refused_without_creating_sidecars(utility: ModuleType, tmp_path: Path) -> None:
    first = tmp_path / "Model_32m_TP01_Check.gpkg"
    second = tmp_path / "Model_32m_TP02_Check.gpkg"
    rows = [(point_blob(1, 2), "same")]
    write_geopackage(first, "TP01", rows=rows, timestamp="2026-01-01T00:00:00Z")
    write_geopackage(second, "TP02", rows=rows, timestamp="2026-01-02T00:00:00Z")
    connection = sqlite3.connect(first)
    try:
        assert connection.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    finally:
        connection.close()
    assert set(tmp_path.iterdir()) == {first, second}
    before = {path: (path.read_bytes(), path.stat().st_mtime_ns) for path in (first, second)}
    with pytest.raises(utility.GeoPackageComparisonError, match="WAL mode"):
        utility.compare_geopackages(first, second)
    assert set(tmp_path.iterdir()) == {first, second}
    assert {path: (path.read_bytes(), path.stat().st_mtime_ns) for path in (first, second)} == before


def test_geometry_wkb_normalises_xyz_without_losing_elevation(utility: ModuleType) -> None:
    header = b"GP\x00\x01" + struct.pack("<i", 4326)
    little = header + struct.pack("<BI3d", 1, 1001, 1, 2, 3)
    big = header + struct.pack(">BI3d", 0, 1001, 1, 2, 3)
    changed = header + struct.pack("<BI3d", 1, 1001, 1, 2, 4)
    assert utility._geometry_wkb(little, 4326) == utility._geometry_wkb(big, 4326)
    assert utility._geometry_wkb(little, 4326) != utility._geometry_wkb(changed, 4326)


def test_geometry_wkb_refuses_lost_measured_ordinate(
    utility: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    import shapely

    def without_measure(_geometry: object, **_kwargs: object) -> bytes:
        return struct.pack("<BI2d", 1, 1, 1, 2)

    monkeypatch.setattr(shapely, "to_wkb", without_measure)
    header = b"GP\x00\x01" + struct.pack("<i", 4326)
    measured = header + struct.pack("<BI3d", 1, 2001, 1, 2, 3)
    with pytest.raises(utility.GeoPackageComparisonError, match="invalid or unsupported WKB"):
        utility._geometry_wkb(measured, 4326)


def test_fresh_scan_compares_different_size_gpkg_even_when_hash_candidates_are_filtered(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "model")
    first = folder / "Model_32m_TP01_Check.gpkg"
    second = folder / "Model_32m_TP02_Check.gpkg"
    rows = [(point_blob(1, 2), "same")]
    write_geopackage(first, "TP01", rows=rows, timestamp="2026-01-01T00:00:00Z")
    write_geopackage(second, "TP02", rows=rows, timestamp="2026-01-02T00:00:00Z", page_size=8192)
    assert first.stat().st_size != second.stat().st_size

    # Logical reporting must not depend on the byte-hash candidate boundary.
    def no_hash_candidates(_records: list[object]) -> list[object]:
        return []

    monkeypatch.setattr(utility, "add_hashes_to_candidates", no_hash_candidates)
    monkeypatch.setattr(utility, "DRY_RUN", True)
    utility.main()

    assert "Logical match 1" in (tmp_path / "deletions.txt").read_text(encoding="utf-8")
    assert not read_rows(tmp_path / "proposal.csv")
    assert first.is_file()
    assert second.is_file()


@pytest.mark.parametrize("column", ["identifier", "table_name"])
def test_logical_gpkg_preserves_user_attributes_named_like_metadata(
    utility: ModuleType, tmp_path: Path, column: str
) -> None:
    first = tmp_path / "Model_32m_TP01_Check.gpkg"
    second = tmp_path / "Model_32m_TP02_Check.gpkg"
    for path, run in ((first, "TP01"), (second, "TP02")):
        write_geopackage(path, run, rows=[(point_blob(1, 2), "same")], timestamp="2026-01-01T00:00:00Z")
        layer = f"Model_32m_{run}_Result"
        with sqlite3.connect(path) as connection:
            connection.execute(f'ALTER TABLE "{layer}" ADD COLUMN "{column}" TEXT')
            connection.execute(f'UPDATE "{layer}" SET "{column}"=?', (layer,))  # noqa: S608
    with pytest.raises(utility.GeoPackageComparisonError, match="row values differ"):
        utility.compare_geopackages(first, second)


@pytest.mark.parametrize("invalid_geometry", ["not a geometry", 1, 1.5])
def test_logical_gpkg_rejects_non_blob_geometry_even_if_equal(
    utility: ModuleType, tmp_path: Path, invalid_geometry: str | int | float
) -> None:
    first = tmp_path / "Model_32m_TP01_Check.gpkg"
    second = tmp_path / "Model_32m_TP02_Check.gpkg"
    for path, run in ((first, "TP01"), (second, "TP02")):
        write_geopackage(path, run, rows=[(point_blob(1, 2), "same")], timestamp="2026-01-01T00:00:00Z")
        layer = f"Model_32m_{run}_Result"
        with sqlite3.connect(path) as connection:
            connection.execute(f'UPDATE "{layer}" SET geom=?', (invalid_geometry,))  # noqa: S608
    with pytest.raises(utility.GeoPackageComparisonError, match="declared geometry is not a BLOB"):
        utility.compare_geopackages(first, second)


def test_logical_gpkg_skips_byte_group_members_but_not_unrelated_candidates(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first, second, third = (tmp_path / f"Model_32m_TP{i:02}_Check.gpkg" for i in range(1, 4))
    records = [utility.FileRecord(tmp_path, path, ".gpkg", 1, 1) for path in (first, second, third)]
    groups = [
        utility.DuplicateGroup(".gpkg", 1, "same", first, (second,)),
        utility.DuplicateGroup(".qml", 1, "other", tmp_path / "style.qml", (tmp_path / "copy.qml",)),
    ]
    comparisons: list[tuple[Path, Path]] = []

    def compare(left: Path, right: Path) -> tuple[tuple[tuple[str, str], ...], tuple[str, ...]]:
        comparisons.append((left, right))
        return (), ()

    monkeypatch.setattr(utility, "compare_geopackages", compare)
    matches, failures = utility.find_logical_geopackage_matches(records, groups)
    assert comparisons == [(first, third)]
    assert len(matches) == 1
    assert not failures


def test_non_scan_report_does_not_claim_a_logical_comparison(utility: ModuleType, tmp_path: Path) -> None:
    report = utility.write_report(
        duplicate_groups=[],
        actions=[],
        placeholder_actions=[],
        report_file=tmp_path / "apply-report.txt",
        proposal_file=tmp_path / "proposal.csv",
        totals=utility.ScanTotals(file_count=0, total_bytes=0),
    )
    assert "Logical GeoPackage comparisons" not in report.read_text(encoding="utf-8")


def test_find_check_folders_walks_nested_directories_only(utility: ModuleType, tmp_path: Path) -> None:
    root = tmp_path / "results"
    first = root / "GD2" / "01.0p" / "ChEcK"
    second = root / "MLTP" / "v01" / "checks"
    third = root / "misc" / "CHECKS"
    first.mkdir(parents=True)
    second.mkdir(parents=True)
    third.mkdir(parents=True)
    unrelated = root / "logs"
    unrelated.mkdir()
    (unrelated / "check").write_text("not a directory", encoding="utf-8")
    (unrelated / "checks").write_text("not a directory", encoding="utf-8")
    (root / "GD2" / "ordinary.txt").write_text("not a directory", encoding="utf-8")

    assert utility.find_check_folders(root) == sorted((first, second, third), key=lambda path: str(path).casefold())


def test_check_discovery_excludes_linked_directories(utility: ModuleType, tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    (outside / "checks").mkdir(parents=True)
    alias = root / "checks"
    try:
        alias.symlink_to(outside, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"Directory symlinks unavailable: {exc}")
    assert utility.find_check_folders(root) == []


def test_check_discovery_prunes_junctions(utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "root"
    linked = root / "checks"
    (linked / "nested" / "checks").mkdir(parents=True)

    def junction(path: Path) -> bool:
        return path == linked

    monkeypatch.setattr(utility, "is_junction", junction)
    assert utility.find_check_folders(root) == []


def test_nested_check_folders_scan_each_file_once(utility: ModuleType, tmp_path: Path) -> None:
    """Nested check directories must not make a file its own duplicate."""
    outer = tmp_path / "result" / "check"
    inner = outer / "nested" / "checks"
    inner.mkdir(parents=True)
    (outer / "outer.qml").write_bytes(b"outer")
    inner_file = inner / "inner.qml"
    inner_file.write_bytes(b"inner")

    folders = utility.find_check_folders(tmp_path)
    assert set(folders) == {outer, inner}
    records = utility.iter_files_in_check_folders(folders)

    assert len(records) == 2
    assert {record.path for record in records} == {outer / "outer.qml", inner_file}
    assert next(record.check_folder for record in records if record.path == inner_file) == inner

    groups = utility.find_duplicate_groups(utility.add_hashes_to_candidates(records))
    assert groups == []


@pytest.mark.parametrize("use_alias", [False, True])
def test_self_delete_action_is_rejected(utility: ModuleType, tmp_path: Path, use_alias: bool) -> None:
    """Never unlink a path if it also names the retained copy, even through '..'."""
    folder = check_folder(tmp_path, "same-file")
    source = folder / "kept.qml"
    source.write_bytes(b"important")
    if use_alias:
        (folder / "nested").mkdir()
    deletion_path = folder / "nested" / ".." / "kept.qml" if use_alias else source
    metadata = source.stat()
    action = utility.DeleteAction(
        delete_file=deletion_path,
        keep_file=source,
        delete_mtime_ns=metadata.st_mtime_ns,
        keep_mtime_ns=metadata.st_mtime_ns,
        suffix=".qml",
        size_bytes=metadata.st_size,
        content_hash=utility.file_hash(source),
    )

    assert utility.delete_duplicate_file(action) is False
    assert source.read_bytes() == b"important"


def test_duplicates_compare_across_check_and_checks_folders(utility: ModuleType, tmp_path: Path) -> None:
    first = tmp_path / "GD2" / "check"
    second = tmp_path / "MLTP" / "checks"
    first.mkdir(parents=True)
    second.mkdir(parents=True)
    write_duplicates(first, "a.qml", "b.qml", content=b"same")
    write_duplicates(second, "c.qml", "d.qml", content=b"same")

    actions, placeholders = planned_actions(utility, tmp_path)

    assert len(actions) == 3
    assert len(placeholders) == 2
    assert {placeholder.check_folder for placeholder in placeholders} == {first, second}
    assert {action.delete_file.parent for action in actions} == {first, second}


def test_safe_defaults(utility: ModuleType) -> None:
    assert utility.DRY_RUN is False
    assert utility.COMPARE_ACROSS_CHECK_FOLDERS is True
    assert utility.INCLUDE_RASTER_FILES is True
    assert utility.RESTORE_FROM_MANIFEST is False
    assert utility.APPLY_PROPOSAL_MANIFEST is False


def test_storage_totals_include_delete_fraction_and_remaining_gb(utility: ModuleType) -> None:
    action = utility.DeleteAction(
        delete_file=Path("delete.tif"),
        keep_file=Path("keep.tif"),
        delete_mtime_ns=1,
        keep_mtime_ns=1,
        suffix=".tif",
        size_bytes=1_000_000_000,
        content_hash="0" * 64,
    )
    lines = utility.storage_summary_lines(utility.ScanTotals(file_count=4, total_bytes=4_000_000_000), [action])
    assert "4.000 GB" in lines[0]
    assert "1.000 GB" in lines[1]
    assert "25.0%" in lines[1]
    assert "3.000 GB" in lines[2]
    assert "75.0%" in lines[2]
    actual_lines = utility.storage_summary_lines(
        utility.ScanTotals(file_count=4, total_bytes=4_000_000_000), [action], actual=True
    )
    assert "Actually deleted" in actual_lines[1]


def test_proposal_mode_reuses_previous_scan_without_rehash(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "model")
    duplicates = write_duplicates(folder, "a.tif", "b.tif", content=b"0123456789")
    (folder / "unique.tif").write_bytes(b"unique")
    monkeypatch.setattr(utility, "DRY_RUN", True)
    utility.main()

    rows = read_rows(tmp_path / "proposal.csv")
    assert len(rows) == 1
    assert rows[0]["scan_file_count"] == "3"
    assert rows[0]["scan_total_bytes"] == "26"
    assert rows[0]["delete_mtime_ns"]
    assert rows[0]["keep_mtime_ns"]
    assert "Estimated remaining" in (tmp_path / "deletions.txt").read_text(encoding="utf-8")

    monkeypatch.setattr(utility, "APPLY_PROPOSAL_MANIFEST", True)
    monkeypatch.setattr(utility, "DRY_RUN", False)
    monkeypatch.setattr("builtins.input", respond_delete)

    def forbid_hash(_path: Path, **_kwargs: object) -> str:
        message = "Apply mode must not rehash saved proposals"
        raise AssertionError(message)

    monkeypatch.setattr(utility, "file_hash", forbid_hash)
    utility.main()

    assert duplicates[0].exists()
    assert not duplicates[1].exists()
    assert (folder / "unique.tif").exists()
    assert len(read_rows(tmp_path / "deletions.csv")) == 1
    assert (tmp_path / "deletions_001.txt").is_file()


def test_apply_rejects_path_that_escapes_check_folder(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lexical check/.. prefix must not make an out-of-scope path deletable."""
    folder = check_folder(tmp_path, "escape")
    inside_files = write_duplicates(folder, "a.qml", "b.qml", content=b"same")
    outside = folder.parent / "outside.qml"
    outside.write_bytes(b"same")
    monkeypatch.setattr(utility, "DRY_RUN", True)
    utility.main()

    proposal = tmp_path / "proposal.csv"
    rows = read_rows(proposal)
    assert len(rows) == 1
    rows[0]["original_path"] = str(folder / ".." / outside.name)
    rows[0]["delete_mtime_ns"] = str(outside.stat().st_mtime_ns)
    with proposal.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=utility.PROPOSAL_FIELDS)
        writer.writeheader()
        writer.writerows(rows)

    with pytest.raises(ValueError, match="not inside a check/checks folder"):
        utility.actions_from_proposal(proposal)
    monkeypatch.setattr(utility, "APPLY_PROPOSAL_MANIFEST", True)
    monkeypatch.setattr(utility, "DRY_RUN", False)
    utility.main()
    assert outside.read_bytes() == b"same"
    assert all(file.exists() for file in inside_files)
    assert not (tmp_path / "deletions.csv").exists()


def test_apply_rejects_deletion_alias_of_retained_file(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two spellings of the same file must never count as distinct copies."""
    folder = check_folder(tmp_path, "self-alias")
    files = write_duplicates(folder, "a.qml", "b.qml", content=b"same")
    (folder / "nested").mkdir()
    monkeypatch.setattr(utility, "DRY_RUN", True)
    utility.main()

    proposal = tmp_path / "proposal.csv"
    rows = read_rows(proposal)
    rows[0]["original_path"] = str(folder / "nested" / ".." / files[0].name)
    rows[0]["delete_mtime_ns"] = str(files[0].stat().st_mtime_ns)
    with proposal.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=utility.PROPOSAL_FIELDS)
        writer.writeheader()
        writer.writerows(rows)

    with pytest.raises(ValueError, match="self-reference"):
        utility.actions_from_proposal(proposal)
    monkeypatch.setattr(utility, "APPLY_PROPOSAL_MANIFEST", True)
    monkeypatch.setattr(utility, "DRY_RUN", False)
    utility.main()
    assert all(file.read_bytes() == b"same" for file in files)
    assert not (tmp_path / "deletions.csv").exists()


def test_apply_rejects_retained_alias_of_another_deletion_target(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A retained copy cannot also be a proposed deletion via a path alias."""
    folder = check_folder(tmp_path, "retained-alias")
    files = write_duplicates(folder, "a.qml", "b.qml", "c.qml", content=b"same")
    (folder / "nested").mkdir()
    monkeypatch.setattr(utility, "DRY_RUN", True)
    utility.main()

    proposal = tmp_path / "proposal.csv"
    rows = read_rows(proposal)
    assert len(rows) == 2
    rows[0]["kept_path"] = str(folder / "nested" / ".." / files[2].name)
    rows[0]["keep_mtime_ns"] = str(files[2].stat().st_mtime_ns)
    with proposal.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=utility.PROPOSAL_FIELDS)
        writer.writeheader()
        writer.writerows(rows)

    with pytest.raises(ValueError, match="file used as a retained copy"):
        utility.actions_from_proposal(proposal)
    monkeypatch.setattr(utility, "APPLY_PROPOSAL_MANIFEST", True)
    monkeypatch.setattr(utility, "DRY_RUN", False)
    utility.main()
    assert all(file.read_bytes() == b"same" for file in files)
    assert not (tmp_path / "deletions.csv").exists()


def test_apply_rejects_changed_mtime_even_if_file_size_matches(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "model")
    duplicates = write_duplicates(folder, "a.qml", "b.qml")
    monkeypatch.setattr(utility, "DRY_RUN", True)
    utility.main()
    stat = duplicates[1].stat()
    os.utime(duplicates[1], ns=(stat.st_atime_ns, stat.st_mtime_ns + 2_000_000_000))
    monkeypatch.setattr(utility, "APPLY_PROPOSAL_MANIFEST", True)
    monkeypatch.setattr(utility, "DRY_RUN", False)

    def unexpected_confirmation(_prompt: str) -> str:
        message = "Stale proposals must be rejected before prompting"
        raise AssertionError(message)

    monkeypatch.setattr("builtins.input", unexpected_confirmation)
    utility.main()
    assert all(path.exists() for path in duplicates)
    assert not (tmp_path / "deletions.csv").exists()


@pytest.mark.parametrize("missing_index", [0, 1])
def test_apply_rejects_missing_retained_or_duplicate_file(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, missing_index: int
) -> None:
    """A missing file invalidates the entire saved proposal before any unlink."""
    folder = check_folder(tmp_path, "missing-file")
    files = write_duplicates(folder, "a.qml", "b.qml", "c.qml")
    monkeypatch.setattr(utility, "DRY_RUN", True)
    utility.main()
    files[missing_index].unlink()

    monkeypatch.setattr(utility, "APPLY_PROPOSAL_MANIFEST", True)
    monkeypatch.setattr(utility, "DRY_RUN", False)
    utility.main()

    assert all(file.exists() for i, file in enumerate(files) if i != missing_index)
    assert not (tmp_path / "deletions.csv").exists()


def test_apply_rejects_old_proposal_without_scan_timestamps(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "model")
    duplicates = write_duplicates(folder, "a.qml", "b.qml")
    actions, _ = planned_actions(utility, tmp_path)
    utility.write_manifest(tmp_path / "proposal.csv", utility.manifest_rows(actions))
    monkeypatch.setattr(utility, "APPLY_PROPOSAL_MANIFEST", True)
    monkeypatch.setattr(utility, "DRY_RUN", False)
    utility.main()
    assert all(path.exists() for path in duplicates)
    assert not (tmp_path / "deletions.csv").exists()


def test_apply_rejects_proposal_that_deletes_its_retained_file(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "model")
    duplicates = write_duplicates(folder, "a.qml", "b.qml", "c.qml")
    monkeypatch.setattr(utility, "DRY_RUN", True)
    utility.main()
    proposal = tmp_path / "proposal.csv"
    rows = read_rows(proposal)
    # A would-be retained copy becomes another row's deletion target.
    rows[1]["kept_path"] = str(duplicates[1])
    rows[1]["keep_mtime_ns"] = str(duplicates[1].stat().st_mtime_ns)
    with proposal.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=utility.PROPOSAL_FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    monkeypatch.setattr(utility, "APPLY_PROPOSAL_MANIFEST", True)
    monkeypatch.setattr(utility, "DRY_RUN", False)
    utility.main()
    assert all(path.exists() for path in duplicates)
    assert not (tmp_path / "deletions.csv").exists()


def test_apply_rejects_conflicting_hashes_for_one_retained_file(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A proposal must not assign different SHA-256 identities to one retained copy."""
    folder = check_folder(tmp_path, "conflicting-hash")
    files = write_duplicates(folder, "a.qml", "b.qml", "c.qml")
    monkeypatch.setattr(utility, "DRY_RUN", True)
    utility.main()

    proposal = tmp_path / "proposal.csv"
    rows = read_rows(proposal)
    assert len(rows) == 2
    assert rows[0]["kept_path"] == rows[1]["kept_path"]
    rows[1]["sha256"] = "f" * 64 if rows[0]["sha256"] != "f" * 64 else "e" * 64
    with proposal.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=utility.PROPOSAL_FIELDS)
        writer.writeheader()
        writer.writerows(rows)

    with pytest.raises(ValueError, match="contradictory retained-file evidence"):
        utility.actions_from_proposal(proposal)

    monkeypatch.setattr(utility, "APPLY_PROPOSAL_MANIFEST", True)
    monkeypatch.setattr(utility, "DRY_RUN", False)
    utility.main()
    assert all(file.is_file() for file in files)
    assert not (tmp_path / "deletions.csv").exists()


def test_conflicting_run_modes_refuse_before_any_file_operation(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "mode-conflict")
    files = write_duplicates(folder, "a.qml", "b.qml")
    monkeypatch.setattr(utility, "RESTORE_FROM_MANIFEST", True)
    monkeypatch.setattr(utility, "APPLY_PROPOSAL_MANIFEST", True)
    utility.main()
    assert all(file.exists() for file in files)
    assert not (tmp_path / "proposal.csv").exists()
    assert not (tmp_path / "deletions.csv").exists()
    assert not (tmp_path / "deletions.txt").exists()


def test_one_placeholder_per_hash_within_one_folder(utility: ModuleType, tmp_path: Path) -> None:
    folder = check_folder(tmp_path, "GD2")
    files = write_duplicates(folder, "a.qml", "b.qml", "c.qml")
    actions, placeholders = planned_actions(utility, tmp_path)
    assert len(actions) == 2
    assert len(placeholders) == 1
    assert placeholders[0].keep_file == files[0]
    assert {path.name for path in placeholders[0].deleted_files} == {"b.qml", "c.qml"}
    assert "in this or another check folder" in utility.placeholder_text(placeholders[0])


def test_placeholder_for_each_affected_folder_and_content_group(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder_a = check_folder(tmp_path, "GD2")
    folder_b = check_folder(tmp_path, "MLTP")
    write_duplicates(folder_a, "a.qml", "b.qml")
    write_duplicates(folder_b, "c.qml", "d.qml")
    write_duplicates(folder_b, "e.qml", "f.qml", content=b"different-hash")
    monkeypatch.setattr(utility, "COMPARE_ACROSS_CHECK_FOLDERS", True)

    actions, placeholders = planned_actions(utility, tmp_path)
    assert len(actions) == 4
    assert len(placeholders) == 3
    assert sorted(p.check_folder for p in placeholders).count(folder_a) == 1
    assert sorted(p.check_folder for p in placeholders).count(folder_b) == 2


def test_raster_and_sidecar_are_opt_in(utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    folder = check_folder(tmp_path, "GD2")
    write_duplicates(folder, "a.qml", "b.qml")
    for name in ("a.tif", "b.tif", "a.tif.ovr", "b.tif.ovr", "a.tif.aux.xml", "b.tif.aux.xml"):
        (folder / name).write_bytes(b"some-raster-or-sidecar")
    monkeypatch.setattr(utility, "INCLUDE_RASTER_FILES", False)
    default_files = utility.iter_files_in_check_folders([folder])
    assert {record.path.name for record in default_files} == {"a.qml", "b.qml"}
    monkeypatch.setattr(utility, "INCLUDE_RASTER_FILES", True)
    all_files = utility.iter_files_in_check_folders([folder])
    assert len(all_files) == 8


def test_dry_run_writes_report_and_proposal_without_mutation(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    paths = write_duplicates(folder, "a.qml", "b.qml", "c.qml")
    monkeypatch.setattr(utility, "DRY_RUN", True)
    utility.main()
    assert all(path.is_file() for path in paths)
    assert (tmp_path / "deletions.txt").is_file()
    assert len(read_rows(tmp_path / "proposal.csv")) == 2
    assert not (tmp_path / "deletions.csv").exists()
    assert not list(folder.glob("*.DUPLICATE_REMOVED.txt"))


def test_delete_creates_manifest_and_same_folder_placeholder(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    paths = write_duplicates(folder, "a.qml", "b.qml", "c.qml")
    monkeypatch.setattr(utility, "DRY_RUN", False)
    monkeypatch.setattr("builtins.input", respond_delete)
    utility.main()
    assert paths[0].is_file()
    assert not paths[1].exists()
    assert not paths[2].exists()
    placeholders = list(folder.glob("*.DUPLICATE_REMOVED.txt"))
    assert len(placeholders) == 1
    content = placeholders[0].read_text(encoding="utf-8")
    assert "b.qml" in content
    assert "c.qml" in content
    rows = read_rows(tmp_path / "deletions.csv")
    assert len(rows) == 2
    assert all(row["status"] == "deleted" for row in rows)
    assert all(Path(row["kept_path"]) == paths[0] for row in rows)


def test_changed_keep_or_duplicate_is_not_deleted(utility: ModuleType, tmp_path: Path) -> None:
    folder = check_folder(tmp_path, "GD2")
    files = write_duplicates(folder, "a.qml", "b.qml", "c.qml")
    actions, _ = planned_actions(utility, tmp_path)
    files[0].write_bytes(b"changed-kept-file")
    assert utility.delete_duplicate_files(actions) == []
    assert all(path.exists() for path in files)


def test_recovery_restores_original_paths(utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    folder = check_folder(tmp_path, "GD2")
    files = write_duplicates(folder, "a.qml", "b.qml", "c.qml")
    monkeypatch.setattr(utility, "DRY_RUN", False)
    monkeypatch.setattr("builtins.input", respond_delete)
    utility.main()
    monkeypatch.setattr(utility, "RESTORE_FROM_MANIFEST", True)
    monkeypatch.setattr("builtins.input", respond_restore)
    utility.main()
    assert all(path.read_bytes() == b"identical-style" for path in files)
    assert all(row["status"] == "restored" for row in read_rows(tmp_path / "deletions.csv"))


def test_restoration_preserves_existing_different_file(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    files = write_duplicates(folder, "a.qml", "b.qml")
    monkeypatch.setattr(utility, "DRY_RUN", False)
    monkeypatch.setattr("builtins.input", respond_delete)
    utility.main()
    files[1].write_bytes(b"new-user-content")
    monkeypatch.setattr("builtins.input", respond_restore)
    assert utility.restore_files_from_manifest(tmp_path / "deletions.csv") == (0, 0)
    assert files[1].read_bytes() == b"new-user-content"


def test_restore_pending_manifest_after_interruption(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    files = write_duplicates(folder, "a.qml", "b.qml")
    actions, _ = planned_actions(utility, tmp_path)
    utility.write_manifest(tmp_path / "deletions.csv", utility.manifest_rows(actions, status="pending"))
    files[1].unlink()
    monkeypatch.setattr(utility, "DRY_RUN", False)
    monkeypatch.setattr("builtins.input", respond_restore)
    assert utility.restore_files_from_manifest(tmp_path / "deletions.csv") == (1, 0)
    assert files[1].read_bytes() == files[0].read_bytes()


def test_partial_failure_updates_manifest_and_appends_actual_report(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed unlink is not counted as deleted; a successful one can be restored."""
    folder = check_folder(tmp_path, "partial")
    files = write_duplicates(folder, "a.qml", "b.qml", "c.qml", content=b"same")
    original_delete = utility.delete_duplicate_file

    def delete_except_last(action: DeleteRecord) -> bool:
        if action.delete_file.name == "c.qml":
            return False
        return cast(bool, original_delete(action))

    monkeypatch.setattr(utility, "delete_duplicate_file", delete_except_last)
    monkeypatch.setattr("builtins.input", respond_delete)
    utility.main()

    assert files[0].exists()
    assert not files[1].exists()
    assert files[2].exists()
    rows = read_rows(tmp_path / "deletions.csv")
    assert {Path(row["original_path"]).name: row["status"] for row in rows} == {
        "b.qml": "deleted",
        "c.qml": "failed",
    }
    report = (tmp_path / "deletions.txt").read_text(encoding="utf-8")
    assert "Actual deletion results" in report
    assert "Requested files: 2" in report
    assert "Successfully deleted: 1" in report
    assert "Failed/skipped: 1" in report
    assert "Actually deleted" in report

    monkeypatch.setattr("builtins.input", respond_restore)
    assert utility.restore_files_from_manifest(tmp_path / "deletions.csv") == (1, 0)
    assert all(file.read_bytes() == b"same" for file in files)
    assert {Path(row["original_path"]).name: row["status"] for row in read_rows(tmp_path / "deletions.csv")} == {
        "b.qml": "restored",
        "c.qml": "failed",
    }


def test_interrupted_deletion_keeps_pending_manifest_recoverable(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An interruption after one unlink leaves pending rows for selective recovery."""
    folder = check_folder(tmp_path, "interrupted")
    files = write_duplicates(folder, "a.qml", "b.qml", "c.qml", content=b"same")
    original_delete = utility.delete_duplicate_file
    completed = 0

    def interrupted_delete(action: DeleteRecord) -> bool:
        nonlocal completed
        if completed:
            raise KeyboardInterrupt
        deleted: bool = original_delete(action)
        if deleted:
            completed += 1
        return deleted

    monkeypatch.setattr(utility, "delete_duplicate_file", interrupted_delete)
    monkeypatch.setattr("builtins.input", respond_delete)
    with pytest.raises(KeyboardInterrupt):
        utility.main()

    assert completed == 1
    assert files[0].exists()
    assert not files[1].exists()
    assert files[2].exists()
    manifest = tmp_path / "deletions.csv"
    assert {row["status"] for row in read_rows(manifest)} == {"pending"}

    monkeypatch.setattr("builtins.input", respond_restore)
    assert utility.restore_files_from_manifest(manifest) == (1, 0)
    assert all(file.read_bytes() == b"same" for file in files)
    statuses = {Path(row["original_path"]).name: row["status"] for row in read_rows(manifest)}
    assert statuses == {"b.qml": "restored", "c.qml": "pending"}


def test_existing_recovery_manifest_blocks_new_delete(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    files = write_duplicates(folder, "a.qml", "b.qml")
    (tmp_path / "deletions.csv").write_text("old recovery state", encoding="utf-8")
    monkeypatch.setattr(utility, "DRY_RUN", False)
    utility.main()
    assert all(path.exists() for path in files)
    assert (tmp_path / "deletions.csv").read_text(encoding="utf-8") == "old recovery state"


def test_conflicting_placeholder_blocks_delete(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    files = write_duplicates(folder, "a.qml", "b.qml")
    (folder / "b.qml.DUPLICATE_REMOVED.txt").write_text("important unrelated data", encoding="utf-8")
    monkeypatch.setattr(utility, "DRY_RUN", False)
    utility.main()
    assert all(path.exists() for path in files)
    assert not (tmp_path / "deletions.csv").exists()


def test_two_folders_three_groups_of_100_leave_six_placeholders(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder_a = check_folder(tmp_path, "GD2")
    folder_b = check_folder(tmp_path, "MLTP")
    groups = [
        ("_Z.qml", b"style"),
        ("_DEM_Z.tif", b"terrain"),
        ("_DEM_Z_HR.tif", b"hires"),
    ]
    for folder in (folder_a, folder_b):
        for suffix, data in groups:
            for index in range(100):
                (folder / f"run_{index:03}{suffix}").write_bytes(data)

    hash_calls: list[Path] = []
    hash_once = utility.file_hash

    def tracking_hash(path: Path, *, on_chunk: Callable[[int], None] | None = None) -> str:
        hash_calls.append(path)
        return hash_once(path, on_chunk=on_chunk)

    monkeypatch.setattr(utility, "file_hash", tracking_hash)
    monkeypatch.setattr("builtins.input", respond_delete)
    utility.main()

    assert len(hash_calls) == 600  # One content read per candidate; none during deletion.
    assert len(list(folder_a.glob("*.DUPLICATE_REMOVED.txt"))) == 3
    assert len(list(folder_b.glob("*.DUPLICATE_REMOVED.txt"))) == 3
    assert len([path for path in folder_a.iterdir() if not utility.is_placeholder_file(path)]) == 3
    assert len([path for path in folder_b.iterdir() if not utility.is_placeholder_file(path)]) == 0
    rows = read_rows(tmp_path / "deletions.csv")
    assert len(rows) == 597
    assert all(row["status"] == "deleted" for row in rows)


def test_retained_file_checked_before_each_delete(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    paths = write_duplicates(folder, "a.qml", "b.qml", "c.qml")
    actions, _ = planned_actions(utility, tmp_path)
    original_delete = utility.delete_duplicate_file
    deletion_count = 0

    def change_retained_after_first(action: object) -> bool:
        nonlocal deletion_count
        deleted: bool = original_delete(action)
        if deleted:
            deletion_count += 1
            paths[0].write_bytes(b"modified-retained")
        return deleted

    monkeypatch.setattr(utility, "delete_duplicate_file", change_retained_after_first)
    deleted_actions = utility.delete_duplicate_files(actions)
    assert deletion_count == 1
    assert len(deleted_actions) == 1
    assert paths[2].exists()


def test_proposal_and_report_are_not_overwritten(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    paths = write_duplicates(folder, "a.qml", "b.qml")
    proposal = tmp_path / "proposal.csv"
    report = tmp_path / "deletions.txt"
    proposal.write_text("old proposal", encoding="utf-8")
    report.write_text("old report", encoding="utf-8")
    monkeypatch.setattr("builtins.input", respond_cancel)

    utility.main()

    assert all(path.exists() for path in paths)
    assert proposal.read_text(encoding="utf-8") == "old proposal"
    assert report.read_text(encoding="utf-8") == "old report"
    assert len(read_rows(tmp_path / "proposal_001.csv")) == 1
    assert (tmp_path / "deletions_001.txt").is_file()
    assert not (tmp_path / "deletions.csv").exists()


def test_sha256_progress_tracks_bytes_during_large_file(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    content = b"0123456789ABCDEF"
    paths = write_duplicates(folder, "a.qml", "b.qml", content=content)
    monkeypatch.setattr(utility, "HASH_CHUNK_SIZE", 3)
    dashboard = Progress(disable=True)

    def make_dashboard() -> Progress:
        return dashboard

    monkeypatch.setattr(utility, "hash_progress_display", make_dashboard)
    result = utility.add_hashes_to_candidates(utility.iter_files_in_check_folders([folder]))

    assert all(record.content_hash is not None for record in result)
    assert len(result) == 2
    assert len(dashboard.tasks) == 1
    assert dashboard.tasks[0].completed == len(content) * 2
    assert dashboard.tasks[0].total == len(content) * 2
    assert dashboard.tasks[0].fields["files_done"] == 2
    assert dashboard.tasks[0].description == "SHA-256 complete"
    assert all(path.exists() for path in paths)


def test_hashing_progress_skips_non_candidates(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    (folder / "small.qml").write_bytes(b"a")
    (folder / "large.qml").write_bytes(b"abcdef")
    dashboard = Progress(disable=True)

    def make_dashboard() -> Progress:
        return dashboard

    monkeypatch.setattr(utility, "hash_progress_display", make_dashboard)
    records = utility.iter_files_in_check_folders([folder])
    output = utility.add_hashes_to_candidates(records)
    assert len(output) == 2
    assert all(record.content_hash is None for record in output)
    assert not dashboard.tasks


def test_hashing_progress_disabled_preserves_hashes(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    write_duplicates(folder, "a.qml", "b.qml", content=b"equal")
    records = utility.iter_files_in_check_folders([folder])
    monkeypatch.setattr(utility, "SHOW_HASH_PROGRESS", False)
    output = utility.add_hashes_to_candidates(records)
    assert output[0].content_hash is not None
    assert output[0].content_hash == output[1].content_hash


def test_sha256_progress_handles_zero_length_files(
    utility: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = check_folder(tmp_path, "GD2")
    write_duplicates(folder, "a.qml", "b.qml", content=b"")
    dashboard = Progress(disable=True)

    def make_dashboard() -> Progress:
        return dashboard

    monkeypatch.setattr(utility, "hash_progress_display", make_dashboard)
    output = utility.add_hashes_to_candidates(utility.iter_files_in_check_folders([folder]))
    assert len(output) == 2
    assert output[0].content_hash == output[1].content_hash
    assert dashboard.tasks[0].total == 0
    assert dashboard.tasks[0].fields["files_done"] == 2


def test_symlinked_duplicate_is_not_deleted(utility: ModuleType, tmp_path: Path) -> None:
    """Metadata can match, but a linked candidate must not pass the final unlink guard."""
    folder = check_folder(tmp_path, "linked-model")
    retained = folder / "retained.txt"
    retained.write_bytes(b"identical")
    alias = folder / "linked.txt"
    try:
        alias.symlink_to(retained)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"File symlinks unavailable: {exc}")

    stat = alias.stat()
    assert not utility.matches_snapshot(alias, size_bytes=stat.st_size, mtime_ns=stat.st_mtime_ns)
    assert utility.matches_snapshot(retained, size_bytes=stat.st_size, mtime_ns=stat.st_mtime_ns)
    action = utility.DeleteAction(
        delete_file=alias,
        keep_file=retained,
        delete_mtime_ns=stat.st_mtime_ns,
        keep_mtime_ns=retained.stat().st_mtime_ns,
        suffix=".txt",
        size_bytes=stat.st_size,
        content_hash=utility.file_hash(retained),
    )
    assert utility.delete_duplicate_files([action]) == []
    assert alias.is_symlink()
    assert retained.read_bytes() == b"identical"
