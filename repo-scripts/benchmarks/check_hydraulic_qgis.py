"""Check the generated hydraulic demo using a QGIS Python interpreter, without changing the project."""

import argparse
import csv
from importlib import import_module
from pathlib import Path
from typing import Any


def _require(ok: bool, message: str) -> None:
    if not ok:
        raise ValueError(message)


def _render(core: Any, layer: Any, extent: Any) -> set[str]:
    qt = import_module("qgis.PyQt.QtCore")
    gui = import_module("qgis.PyQt.QtGui")
    settings = core.QgsMapSettings()
    settings.setDestinationCrs(layer.crs())
    settings.setLayers([layer])
    settings.setExtent(extent)
    settings.setOutputSize(qt.QSize(256, 256))
    settings.setBackgroundColor(gui.QColor(255, 255, 255))
    job = core.QgsMapRendererParallelJob(settings)
    job.start()
    job.waitForFinished()
    image = job.renderedImage()
    _require(not job.errors() and not image.isNull(), f"Render errors for {layer.name()}")
    pixels = {image.pixelColor(x, y).name() for x in range(256) for y in range(256)}
    _require(bool(pixels - {"#ffffff"}), f"Blank map for {layer.name()}")
    return pixels


def check_demo(core: Any, folder: Path) -> None:
    """Check known constructed evidence, including class colours, line order and mapped areas."""
    spatial = folder / "spatial"
    audit = folder / "audit_bundle"
    grid = core.QgsRasterLayer(str(spatial / "spatial.tif"), "evidence")
    findings = core.QgsVectorLayer(str(spatial / "findings.gpkg") + "|layername=findings", "findings", "ogr")
    lines = core.QgsVectorLayer(str(audit / "po_audit.gpkg") + "|layername=sections", "sections", "ogr")
    for layer in (grid, findings, lines):
        _require(layer.isValid() and layer.crs().authid() == "EPSG:28350", f"Invalid demo layer or CRS: {layer.name()}")
    _require(grid.bandCount() == 11 and grid.width() == grid.height() == 9, "Unexpected evidence bands or dimensions")
    areas = {feature["status"]: feature.geometry().area() for feature in findings.getFeatures()}
    _require(
        findings.featureCount() == 4
        and areas == {"persistent": 100, "single_occurrence": 100, "disconnected": 400, "potential_obstruction": 100},
        f"Unexpected areas: {areas}",
    )
    message, ok = lines.loadNamedStyle(str(audit / "po_audit.qml"))
    _require(ok, str(message))
    renderer = lines.renderer()
    _require(
        renderer.type() == "categorizedSymbol" and renderer.classAttribute() == "status", "Missing PO status renderer"
    )
    colours = {c.value(): c.symbol().color().name() for c in renderer.categories()}
    _require(
        len(colours) == 3 and colours.get("screened") == "#2171b5" and len(set(colours.values())) == 3,
        f"Unexpected PO style: {colours}",
    )
    roles = {"proposed": ("screened", 100.0), "existing": ("review_required", -100.0)}
    _require(lines.featureCount() == 2, "Expected two opposite line orientations")
    for feature in lines.getFeatures():
        status, flow = roles[feature["role"]]
        vertices = feature.geometry().asPolyline()
        _require(
            feature["status"] == status
            and feature["screen_net_m3s"] == flow
            and vertices[-1].x() - vertices[0].x() == flow / 2
            and feature.geometry().length() == 50,
            f"Unexpected sign or line geometry for {feature['role']}",
        )
    with (audit / "po_audit_snapshots.csv").open(encoding="utf-8-sig", newline="") as stream:
        observed = sorted(
            (r["role"], float(r["time_hours"]), float(r["section_net_m3s"])) for r in csv.DictReader(stream)
        )
    expected = sorted((role, t, flow) for role, (_, flow) in roles.items() for t in (0, 1, 2))
    _require(observed == expected, f"Unexpected signed fluxes: {observed}")
    for layer in (grid, findings):
        _render(core, layer, grid.extent())
    pixels = _render(core, lines, grid.extent())
    _require({colours["screened"], colours["review_required"]} <= pixels, "Missing rendered status colours")
    print(core.Qgis.QGIS_VERSION, areas, colours, observed)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("demo", type=Path)
    args = parser.parse_args()
    qgis = import_module("qgis.core")
    app = qgis.QgsApplication([], False)
    app.initQgis()
    try:
        check_demo(qgis, args.demo.absolute())
    finally:
        app.exitQgis()
