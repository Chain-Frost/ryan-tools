"""Focused real GDAL/QGIS acceptance; optional native bindings, no project data.

Run with the QGIS Python interpreter (set QT_QPA_PLATFORM=offscreen for headless
Linux). The ordinary Python suite also checks the no-clobber filesystem helper.
"""

# Native QGIS Python does not necessarily supply pytest; use unittest so these
# same cases run directly in the application interpreter and under normal pytest.
# ruff: noqa: PT009, PT027
from __future__ import annotations

import importlib.util
import os
import struct
import sys
import tempfile
import unittest
from importlib import import_module
from pathlib import Path
from typing import Any
from unittest.mock import patch

SCRIPT = Path(__file__).absolute().parents[2] / "ryan-scripts" / "gdal-python" / "qgis_convert_selected_flt_to_tif.py"


def load_script() -> Any:
    spec = importlib.util.spec_from_file_location("selected_flt_to_tif", SCRIPT)
    if spec is None or spec.loader is None:
        msg = f"Cannot load {SCRIPT}"
        raise RuntimeError(msg)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


script = load_script()


class FakeInterface:
    """Only selection and message-bar/canvas integration is simulated; raster providers are real."""

    def __init__(self) -> None:
        self.layers: list[Any] = []
        self.messages: list[str] = []
        self.message_details: list[tuple[object, int]] = []
        self.refreshes = 0

    def layerTreeView(self) -> FakeInterface:
        return self

    def selectedLayers(self) -> list[Any]:
        return self.layers

    def messageBar(self) -> FakeInterface:
        return self

    def pushMessage(self, _title: str, message: str, *, level: object, duration: int) -> None:
        self.messages.append(message)
        self.message_details.append((level, duration))

    def mapCanvas(self) -> FakeInterface:
        return self

    def refresh(self) -> None:
        self.refreshes += 1

    def mainWindow(self) -> None:
        return None


class PublicationTests(unittest.TestCase):
    def test_late_creator_is_never_replaced(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "input.flt"
            staged = Path(folder) / "staged.tif"
            output = source.with_suffix(".tif")
            source.write_bytes(b"original")
            staged.write_bytes(b"new")
            output.write_bytes(b"late creator")
            with self.assertRaisesRegex(ValueError, "created during"):
                script.publish_new(source, staged, output)
            self.assertEqual(output.read_bytes(), b"late creator")
            self.assertEqual(source.read_bytes(), b"original")

    def test_concurrent_creator_at_publication_is_not_overwritten(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "input.flt"
            staged = Path(folder) / "staged.tif"
            output = source.with_suffix(".tif")
            source.write_bytes(b"original")
            staged.write_bytes(b"candidate")

            def collide_link(src: Path, dst: Path) -> None:
                dst.write_bytes(b"external")
                original_link(src, dst)

            def collide_rename(src: Path, dst: Path) -> Path:
                dst.write_bytes(b"external")
                return original_rename(src, dst)

            original_link, original_rename = os.link, Path.rename
            if os.name == "nt":
                operation = patch.object(Path, "rename", collide_rename)
            else:
                operation = patch.object(os, "link", collide_link)
            with operation, self.assertRaises(FileExistsError):
                script.publish_new(source, staged, output)
            self.assertEqual(output.read_bytes(), b"external")
            self.assertEqual(staged.read_bytes(), b"candidate")

    def test_symlink_or_case_colliding_destination_is_refused(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "input.flt"
            output = source.with_suffix(".tif")
            source.write_bytes(b"original")
            alias = output.with_suffix(".TIF")
            alias.write_bytes(b"other")
            if os.name != "nt":
                with self.assertRaisesRegex(ValueError, "Case-conflicting"):
                    script.check_destination(source, output)
            alias.unlink()
            try:
                output.symlink_to(source)
            except OSError:
                self.skipTest("Symlink creation is unavailable")
            with self.assertRaisesRegex(ValueError, "Linked"):
                script.check_destination(source, output)
            self.assertEqual(source.read_bytes(), b"original")


@unittest.skipUnless(
    importlib.util.find_spec("qgis") is not None and importlib.util.find_spec("osgeo") is not None,
    "Requires the QGIS Desktop Python and GDAL bindings",
)
class NativeQgisTests(unittest.TestCase):
    app: Any
    gdal: Any
    osr: Any
    core: Any
    iface: FakeInterface
    runtime: Any
    directory: tempfile.TemporaryDirectory[str]
    root: Path
    project: Any

    @classmethod
    def setUpClass(cls) -> None:
        cls.gdal = import_module("osgeo.gdal")
        cls.osr = import_module("osgeo.osr")
        cls.core = import_module("qgis.core")
        if cls.gdal.GetDriverByName("COG") is None or not hasattr(cls.gdal, "ExceptionMgr"):
            msg = "Requires GDAL 3.8+ with the COG driver"
            raise unittest.SkipTest(msg)
        cls.app = cls.core.QgsApplication([], False)
        cls.app.initQgis()

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory(prefix="qgis-flt-test-")
        self.root = Path(self.directory.name)
        self.project = self.core.QgsProject.instance()
        self.project.clear()
        self.iface = FakeInterface()
        bindings = script.Runtime.load()
        self.runtime = script.Runtime(
            bindings.gdal, bindings.osr, bindings.core, bindings.qtcore, bindings.widgets, bindings.xml, self.iface
        )

    def tearDown(self) -> None:
        self.iface.layers.clear()
        self.project.clear()
        self.directory.cleanup()

    def create_flt(self, name: str, *, epsg: int | None = 28350, value: float = 2.5, size: int = 600) -> Path:
        path = self.root / f"{name}.flt"
        dataset = self.gdal.GetDriverByName("EHdr").Create(str(path), size, size, 1, self.gdal.GDT_Float32)
        dataset.SetGeoTransform([123000, 2, 0, 6789000, 0, -2])
        if epsg is not None:
            spatial_ref = self.osr.SpatialReference()
            spatial_ref.ImportFromEPSG(epsg)
            dataset.SetProjection(spatial_ref.ExportToWkt())
        band = dataset.GetRasterBand(1)
        band.SetNoDataValue(-9999)
        band.Fill(value)
        band.WriteRaster(0, 0, 1, 1, struct.pack("f", -9999.0), buf_type=self.gdal.GDT_Float32)
        band = None
        dataset = None
        return path

    def add_layer(self, path: Path, name: str) -> Any:
        layer = self.core.QgsRasterLayer(str(path), name, "gdal")
        self.project.addMapLayer(layer)
        return layer

    def run_selection(
        self,
        *layers: Any,
        dry_run: bool = False,
        fallback: str | None = None,
        allow_missing: bool = False,
        show_progress: bool = False,
    ) -> dict[str, int]:
        self.iface.layers = list(layers)
        with (
            patch.object(script, "DRY_RUN", dry_run),
            patch.object(script, "FALLBACK_CRS", fallback),
            patch.object(script, "ALLOW_UNVERIFIED_EXISTING_TIFF", allow_missing),
            patch.object(script, "SHOW_PROGRESS", show_progress),
        ):
            result: dict[str, int] = script.main(runtime=self.runtime)
        return result

    def test_preview_conversion_and_project_save_reopen(self) -> None:
        source = self.create_flt("Selected raster")
        untouched = self.create_flt("Unselected")
        layer = self.add_layer(source, "Chosen layer")
        other = self.add_layer(untouched, "Other")
        layer.renderer().setOpacity(0.42)
        layer_id = str(layer.id())
        other_id = str(other.id())
        project_path = self.root / "layers.qgs"
        self.project.setFileName(str(project_path))
        self.assertTrue(self.project.write())
        original_project = project_path.read_bytes()
        # An existing project read populates originalXmlProperties.
        self.iface.layers.clear()
        self.assertTrue(self.project.read(str(project_path)))
        layer = self.project.mapLayer(layer_id)
        other = self.project.mapLayer(other_id)
        self.assertTrue(layer.originalXmlProperties())
        source_bytes = {path.name: path.read_bytes() for path in self.root.iterdir() if path.suffix != ".qgs"}
        output = source.with_suffix(".tif")
        self.project.setDirty(False)
        self.assertEqual(self.run_selection(layer, dry_run=True)["planned"], 1)
        self.assertFalse(output.exists())
        self.assertFalse(self.project.isDirty())
        self.assertEqual(self.run_selection(layer, show_progress=True)["converted"], 1)
        self.assertTrue(self.project.isDirty())
        self.assertEqual(layer.id(), layer_id)
        self.assertEqual(layer.name(), "Chosen layer")
        self.assertAlmostEqual(layer.renderer().opacity(), 0.42)
        self.assertEqual(Path(layer.source()), output)
        self.assertEqual(Path(other.source()), untouched)
        self.assertFalse(untouched.with_suffix(".tif").exists())
        self.assertEqual(project_path.read_bytes(), original_project)
        self.assertEqual(source_bytes, {name: (self.root / name).read_bytes() for name in source_bytes})
        dataset = self.gdal.Open(str(output))
        self.assertEqual(dataset.GetMetadata("IMAGE_STRUCTURE")["LAYOUT"], "COG")
        self.assertEqual(dataset.GetMetadata("IMAGE_STRUCTURE")["COMPRESSION"], "LZW")
        self.assertGreater(dataset.GetRasterBand(1).GetOverviewCount(), 0)
        self.assertTrue(dataset.GetProjectionRef())
        for name in dataset.GetFileList():
            if Path(name) != output:
                self.assertTrue(script.stats_only_pam(Path(name)))
        dataset = None
        self.assertTrue(self.project.write())
        self.assertTrue(self.project.read(str(project_path)))
        reopened = self.project.mapLayer(layer_id)
        self.assertEqual(Path(reopened.source()), output)
        self.assertAlmostEqual(reopened.renderer().opacity(), 0.42)
        # Rendering can produce a harmless external statistics cache. A later
        # selection of the FLT may still reuse this verified COG.
        another = self.add_layer(source, "Original again")
        self.assertEqual(self.run_selection(another)["relinked"], 1)
        self.assertEqual(Path(another.source()), output)

    def test_matching_tiff_reused_wrong_pixels_refused_batch_continues(self) -> None:
        bad = self.create_flt("Wrong TIFF", value=7)
        good = self.create_flt("Matching TIFF")
        wrong_source = self.create_flt("Different data", value=8)
        for source, output in ((wrong_source, bad.with_suffix(".tif")), (good, good.with_suffix(".tif"))):
            converted = self.gdal.Translate(str(output), str(source), format="COG", creationOptions=["COMPRESS=LZW"])
            self.assertIsNotNone(converted)
            converted = None
        bad_layer = self.add_layer(bad, "Wrong")
        good_layer = self.add_layer(good, "Good")
        tiff_layer = self.add_layer(good.with_suffix(".tif"), "Already TIFF")
        before = {path: path.read_bytes() for path in (bad.with_suffix(".tif"), good.with_suffix(".tif"))}
        counts = self.run_selection(bad_layer, good_layer, tiff_layer)
        self.assertEqual(counts["failed"], 1)
        self.assertEqual(counts["relinked"], 1)
        self.assertEqual(counts["skipped"], 1)
        self.assertEqual(Path(bad_layer.source()), bad)
        self.assertEqual(Path(good_layer.source()), good.with_suffix(".tif"))
        self.assertEqual(before, {path: path.read_bytes() for path in before})

    def test_existing_tiff_with_external_sidecar_refused(self) -> None:
        source = self.create_flt("Sidecar")
        output = source.with_suffix(".tif")
        converted = self.gdal.Translate(str(output), str(source), format="COG", creationOptions=["COMPRESS=LZW"])
        self.assertIsNotNone(converted)
        converted = None
        sidecar = Path(str(output) + ".aux.xml")
        sidecar.write_text("<PAMDataset><GeoTransform>0,1,0,0,0,-1</GeoTransform></PAMDataset>", encoding="utf-8")
        layer = self.add_layer(source, "Sidecar")
        before = output.read_bytes()
        self.assertEqual(self.run_selection(layer)["failed"], 1)
        self.assertEqual(Path(layer.source()), source)
        self.assertEqual(output.read_bytes(), before)
        self.assertIn("<GeoTransform>", sidecar.read_text(encoding="utf-8"))

    def test_fallback_is_explicit_and_assigns_without_reprojection(self) -> None:
        source = self.create_flt("Missing CRS", epsg=None)
        layer = self.add_layer(source, "Untagged")
        layer.setCrs(self.core.QgsCoordinateReferenceSystem())
        self.assertEqual(self.run_selection(layer)["failed"], 1)
        self.assertFalse(source.with_suffix(".tif").exists())
        self.assertEqual(self.run_selection(layer, fallback="EPSG:28350")["converted"], 1)
        output = self.gdal.Open(str(source.with_suffix(".tif")))
        self.assertEqual(output.GetGeoTransform(), (123000.0, 2.0, 0.0, 6789000.0, 0.0, -2.0))
        self.assertEqual(output.GetSpatialRef().GetAuthorityCode(None), "28350")
        self.assertTrue(any("without reprojection" in message for message in self.iface.messages))
        output = None

    def test_missing_flt_needs_explicit_unverified_relink(self) -> None:
        source = self.create_flt("Missing")
        output = source.with_suffix(".tif")
        converted = self.gdal.Translate(str(output), str(source), format="COG", creationOptions=["COMPRESS=LZW"])
        self.assertIsNotNone(converted)
        converted = None
        source.unlink()
        layer = self.add_layer(source, "Broken")
        self.assertEqual(self.run_selection(layer)["failed"], 1)
        self.assertEqual(self.run_selection(layer, allow_missing=True)["relinked"], 1)
        self.assertTrue(layer.isValid())
        self.assertEqual(Path(layer.source()), output)
        self.assertTrue(any("cannot verify" in message for message in self.iface.messages))

    def test_failed_relink_restores_original_and_preserves_new_tiff(self) -> None:
        source = self.create_flt("Rollback")
        layer = self.add_layer(source, "Original")
        original_id = layer.id()
        layer.renderer().setOpacity(0.31)
        self.project.setDirty(False)
        with patch.object(script, "verify_relink", side_effect=ValueError("Injected serialization failure")):
            self.assertEqual(self.run_selection(layer)["failed"], 1)
        self.assertEqual(layer.id(), original_id)
        self.assertEqual(Path(layer.source()), source)
        self.assertAlmostEqual(layer.renderer().opacity(), 0.31)
        self.assertFalse(self.project.isDirty())
        self.assertTrue(source.with_suffix(".tif").is_file())

    def test_qgis_console_namespace_is_supported(self) -> None:
        utils: Any = import_module("qgis.utils")
        self.iface.layers = []
        namespace: dict[str, Any] = {"__name__": "__console__", "__file__": str(SCRIPT)}
        with patch.object(utils, "iface", self.iface):
            exec(compile(SCRIPT.read_bytes(), str(SCRIPT), "exec"), namespace)  # noqa: S102 - Actual QGIS console execution.
        self.assertTrue(any("Select one or more" in msg for msg in self.iface.messages))


if __name__ == "__main__":
    unittest.main()
