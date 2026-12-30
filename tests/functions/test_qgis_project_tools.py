"""Verify the consumer passes mapped drive settings to the installed QGIS repair API."""

from __future__ import annotations

import os
import runpy
import sys
from pathlib import Path

import pytest


@pytest.mark.skipif(os.name != "nt", reason="Windows drive and UNC paths are native only on Windows")
def test_repair_script_preserves_input_and_rewrites_mapped_drive_in_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    script = Path(__file__).absolute().parents[2] / "ryan-scripts/other/repair_qgis_project_paths.py"
    project = tmp_path / "network.qgs"
    source = (
        r"<qgis><projectlayers><maplayer><id>roads</id><layername>Roads</layername><provider>ogr</provider>"
        r"<datasource>Q:\Project\GIS\..\Data\roads.gpkg|layername=roads</datasource></maplayer></projectlayers></qgis>"
    )
    project.write_text(source, encoding="utf-8")
    output = tmp_path / "fixed.qgs"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(script),
            "--working-directory",
            str(tmp_path),
            "--project",
            project.name,
            "--output",
            output.name,
            "--drive-map",
            "Q:",
            r"\\server\share",
            "--replace-root",
            r"\\server\share\Project\Data",
            r"\\server\share\NewData",
            "--absolute-paths",
            "--write",
            "--no-pause",
        ],
    )
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit) as result:
        runpy.run_path(str(script), run_name="__main__")
    assert result.value.code == 0
    assert project.read_text(encoding="utf-8") == source
    assert "//server/share/newdata/roads.gpkg|layername=roads" in output.read_text(encoding="utf-8").lower()
