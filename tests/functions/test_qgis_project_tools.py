"""Check QGIS project URI handling with native Windows paths."""

# The internal Windows URI fallback is intentionally tested directly.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import os
from pathlib import Path
from xml.etree import ElementTree as ET

import pytest
from ryan_spatial.functions.qgis_project import (
    _render_source_uri,
    plan_source_path_changes,
)


def _xml(*layers: tuple[str, str, str, str]) -> bytes:
    root = ET.Element("qgis", version="3.34")
    parent = ET.SubElement(root, "projectlayers")
    for identifier, name, provider, uri in layers:
        layer = ET.SubElement(parent, "maplayer")
        for tag, value in (("id", identifier), ("layername", name), ("provider", provider), ("datasource", uri)):
            ET.SubElement(layer, tag).text = value
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


@pytest.mark.skipif(os.name != "nt", reason="Requires Windows drive-letter semantics")
def test_windows_cross_drive_repair_keeps_absolute_drive_path() -> None:
    output = Path("C:/models/fixed.qgs")
    source = Path("D:/survey/roads.gpkg")
    uri = _render_source_uri(output, "./old/roads.gpkg|layername=roads", source, relative=True)
    assert uri == "D:/survey/roads.gpkg|layername=roads"


@pytest.mark.skipif(os.name != "nt", reason="Windows drive and UNC paths are native only on Windows")
def test_windows_root_remapping_accepts_equivalent_drive_and_unc_paths(tmp_path: Path) -> None:
    project = tmp_path / "network.qgs"
    project.write_bytes(_xml(("road-id", "Roads", "ogr", r"Q:\Project\GIS\..\Data\roads.gpkg")))
    changes = plan_source_path_changes(
        project,
        replace_root=(
            Path(r"\\server\share\Project\Data"),
            Path(r"\\server\share\NewData"),
        ),
        drive_mappings=(("Q:", r"\\server\share"),),
        relative=False,
    )
    assert len(changes) == 1
    assert changes[0].new_uri.lower() == "//server/share/newdata/roads.gpkg"
