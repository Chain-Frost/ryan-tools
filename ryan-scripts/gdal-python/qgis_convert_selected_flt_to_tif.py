"""Convert selected local Esri FLT rasters to self-contained COG TIFFs in QGIS.

Use the QGIS Desktop Python editor (QGIS 3.34+ with GDAL 3.8+ and COG driver).
Select layers in the Layers panel and run the script. Preview is the default;
edit DRY_RUN=False to convert and relink. Save the project yourself afterwards.
Only selected GDAL FLT rasters are processed, independently; no source raster
or existing TIFF is replaced. The same QGIS layer ID, name and renderer are kept.

An existing same-stem TIFF is reused only after validation against the FLT.
Missing source relinking is a separate, unverified opt-in. Missing FLT CRS
requires an explicitly configured FALLBACK_CRS; assignment is not reprojection.

For example, in the QGIS Python console (adjust the path):
    exec(compile(Path(r"D:\\Scripts\\qgis_convert_selected_flt_to_tif.py").read_bytes(), "qgis_convert_selected_flt_to_tif.py", "exec"))
or open the script in the Python editor and run it after reviewing its settings.
"""

from pathlib import Path

SCRIPT_VERSION = "2026-12-01.6"
DRY_RUN = True  # False writes new TIFFs and relinks selected layers in memory.
FALLBACK_CRS: str | None = None  # e.g. "EPSG:28350"; only if the FLT has no CRS.
ALLOW_UNVERIFIED_EXISTING_TIFF = False  # True permits relinking when the FLT is missing; pixels cannot be verified.
SHOW_PROGRESS = True

import math
import os
import stat
import tempfile
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable
from importlib import import_module
from threading import Lock
from typing import Any, NamedTuple, NoReturn


# QGIS and GDAL Python bindings are optional, application-owned and not part of
# the ordinary ryan-tools Python environment. Keep dynamic binding objects at
# this boundary; the filesystem and configuration helpers are fully typed.
class Runtime(NamedTuple):
    gdal: Any
    osr: Any
    core: Any
    qtcore: Any
    widgets: Any
    xml: Any
    iface: Any

    @classmethod
    def load(cls) -> "Runtime":
        utils: Any = import_module("qgis.utils")
        return cls(
            import_module("osgeo.gdal"),
            import_module("osgeo.osr"),
            import_module("qgis.core"),
            import_module("qgis.PyQt.QtCore"),
            import_module("qgis.PyQt.QtWidgets"),
            import_module("qgis.PyQt.QtXml"),
            utils.iface,
        )


class Settings(NamedTuple):
    dry_run: bool
    fallback_crs: str | None
    allow_unverified_existing: bool
    show_progress: bool


def fail(message: str) -> NoReturn:
    raise ValueError(message)


def path_key(path: Path) -> str:
    """Compare lexical paths without altering mapped-drive or UNC spelling."""
    return os.path.normcase(os.path.normpath(str(path.absolute())))


def reject_links(path: Path) -> None:
    """Refuse symlinks and Windows reparse points on conversion paths."""
    for component in (path, *path.parents):
        try:
            attrs = component.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(attrs.st_mode) or getattr(attrs, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            fail(f"Linked raster paths are unsupported: {component}")


def read_pam(path: Path) -> ET.Element | None:
    """Parse only bounded UTF-8 PAM documents without DTDs or entities."""
    reject_links(path)
    if not path.is_file():
        return None
    limit = 256 * 1024
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        return None
    try:
        xml = data.decode("utf-8-sig")
        if "<!DOCTYPE" in xml.upper() or "<!ENTITY" in xml.upper():
            return None
        return ET.fromstring(xml)  # noqa: S314 - Bounded UTF-8 local XML, explicitly excludes DTD/entities.
    except (UnicodeError, ET.ParseError):
        return None


def stats_only_pam(path: Path) -> bool:
    """Recognize a QGIS/GDAL statistics cache, never a raster override."""
    root = read_pam(path)
    if root is None or root.tag != "PAMDataset" or root.attrib:
        return False
    allowed = {
        "STATISTICS_MINIMUM",
        "STATISTICS_MAXIMUM",
        "STATISTICS_MEAN",
        "STATISTICS_STDDEV",
        "STATISTICS_VALID_PERCENT",
        "STATISTICS_APPROXIMATE",
    }
    for band in root:
        if band.tag != "PAMRasterBand" or set(band.attrib) != {"band"} or not band.attrib["band"].isdigit():
            return False
        for metadata in band:
            if metadata.tag != "Metadata" or metadata.attrib:
                return False
            for entry in metadata:
                if (
                    entry.tag != "MDI"
                    or set(entry.attrib) != {"key"}
                    or entry.attrib["key"] not in allowed
                    or len(entry)
                ):
                    return False
    return True


def check_destination(source: Path, output: Path) -> None:
    reject_links(output)
    for entry in output.parent.iterdir():
        if entry.name.casefold() == output.name.casefold() and entry.name != output.name:
            fail(f"Case-conflicting TIFF exists: {entry}")
    for suffix in (".aux.xml", ".ovr", ".msk", ".msk.aux.xml", ".ovr.tmp"):
        sidecar = output.with_name(output.name + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            if suffix == ".aux.xml" and output.is_file() and stats_only_pam(sidecar):
                continue
            fail(f"TIFF sidecar requires manual review: {sidecar}")
    if output.exists():
        if not output.is_file():
            fail(f"TIFF destination is not a regular file: {output}")
        if source.exists() and output.samefile(source):
            fail(f"TIFF aliases the source raster: {output}")


def project_path(runtime: Runtime, source: str) -> Path:
    """Use the QGIS project folder for a relative, plain local GDAL path."""
    decoded = runtime.core.QgsProviderRegistry.instance().decodeUri("gdal", source)
    name = str(decoded.get("path") or "")
    if not name or name != source or "|" in source or source.startswith(("/vsi", "http:", "https:")):
        fail(f"Only plain local GDAL file paths are supported: {source}")
    path = Path(name)
    if not path.is_absolute():
        project_folder = str(runtime.core.QgsProject.instance().absolutePath())
        if not project_folder:
            fail(f"Relative source requires a saved project location: {source}")
        path = Path(project_folder) / path
    return path.absolute()


def warning(runtime: Runtime, message: str) -> None:
    print(f"[FLT conversion] WARNING: {message}", flush=True)
    runtime.iface.messageBar().pushMessage(
        "FLT conversion", message, level=runtime.core.Qgis.MessageLevel.Warning, duration=0
    )


def source_crs(runtime: Runtime, dataset: Any, settings: Settings, source: Path) -> str:
    wkt = str(dataset.GetProjectionRef() or "")
    if wkt:
        return wkt
    if settings.fallback_crs is None:
        fail(f"Source has no CRS: {source}. Set FALLBACK_CRS explicitly after verifying its coordinates.")
    fallback = runtime.osr.SpatialReference()
    if fallback.SetFromUserInput(settings.fallback_crs) != 0:
        fail(f"Invalid FALLBACK_CRS: {settings.fallback_crs}")
    warning(runtime, f"Assigning {settings.fallback_crs} to {source} without reprojection. Verify this assumption.")
    return str(fallback.ExportToWkt())


def open_raster(runtime: Runtime, path: Path) -> Any:
    dataset = runtime.gdal.Open(str(path), runtime.gdal.GA_ReadOnly)
    if dataset is None:
        fail(f"GDAL could not open {path}")
    return dataset


def file_signature(dataset: Any) -> tuple[tuple[str, int, int, int], ...]:
    """Detect ordinary concurrent source changes, including header/auxiliary files."""
    records: list[tuple[str, int, int, int]] = []
    for name in dataset.GetFileList():
        path = Path(str(name))
        reject_links(path)
        info = path.stat()
        records.append((path_key(path), info.st_size, info.st_mtime_ns, info.st_ino))
    return tuple(sorted(records))


def check_cog(runtime: Runtime, dataset: Any, path: Path, expected_wkt: str | None) -> None:
    structure = dataset.GetMetadata("IMAGE_STRUCTURE")
    if dataset.GetDriver().ShortName != "GTiff" or structure.get("LAYOUT") != "COG":
        fail(f"Not a GDAL-reported COG: {path}")
    if structure.get("COMPRESSION") in (None, "NONE"):
        fail(f"COG is not compressed: {path}")
    dependencies = {path_key(Path(str(name))) for name in dataset.GetFileList()}
    allowed = {path_key(path)}
    pam = path.with_name(path.name + ".aux.xml")
    if pam.exists() and stats_only_pam(pam):
        allowed.add(path_key(pam))
    if path_key(path) not in dependencies or not dependencies <= allowed:
        fail(f"COG relies on external raster or georeferencing files: {path}")
    if dataset.RasterCount < 1 or dataset.GetGeoTransform(can_return_null=True) is None:
        fail(f"COG has no raster bands or affine georeferencing: {path}")
    if max(dataset.RasterXSize, dataset.RasterYSize) > 512 and any(
        dataset.GetRasterBand(number).GetOverviewCount() == 0 for number in range(1, dataset.RasterCount + 1)
    ):
        fail(f"COG is missing internal overviews: {path}")
    wkt = str(dataset.GetProjectionRef() or "")
    if not wkt:
        fail(f"COG has no internal CRS: {path}")
    if expected_wkt is not None and not runtime.osr.SpatialReference(expected_wkt).IsSame(
        runtime.osr.SpatialReference(wkt)
    ):
        fail(f"COG CRS does not match the source or explicitly assigned CRS: {path}")


def same_nodata(first: float | None, second: float | None) -> bool:
    if first is None or second is None:
        return first is second
    return first == second or (math.isnan(first) and math.isnan(second))


def compare_rasters(source: Any, output: Any, path: Path) -> None:
    """Check grid, native band data, NoData and validity masks in bounded windows."""
    if (source.RasterXSize, source.RasterYSize, source.RasterCount) != (
        output.RasterXSize,
        output.RasterYSize,
        output.RasterCount,
    ) or source.GetGeoTransform(can_return_null=True) != output.GetGeoTransform(can_return_null=True):
        fail(f"TIFF grid, dimensions or band count differ from the FLT: {path}")
    for number in range(1, source.RasterCount + 1):
        original = source.GetRasterBand(number)
        converted = output.GetRasterBand(number)
        if original.DataType != converted.DataType or not same_nodata(
            original.GetNoDataValue(), converted.GetNoDataValue()
        ):
            fail(f"TIFF band {number} data type or NoData differs from the FLT: {path}")
        if original.GetScale() != converted.GetScale() or original.GetOffset() != converted.GetOffset():
            fail(f"TIFF band {number} scale or offset differs from the FLT: {path}")
        for y in range(0, source.RasterYSize, 256):
            for x in range(0, source.RasterXSize, 256):
                window = (x, y, min(256, source.RasterXSize - x), min(256, source.RasterYSize - y))
                pixels = original.ReadRaster(*window)
                mask = original.GetMaskBand().ReadRaster(*window)
                if (
                    pixels is None
                    or mask is None
                    or pixels != converted.ReadRaster(*window)
                    or mask != converted.GetMaskBand().ReadRaster(*window)
                ):
                    fail(f"TIFF band {number} pixels or validity mask differ from the FLT at ({x}, {y}): {path}")


def fingerprint(path: Path) -> tuple[int, int, int]:
    info = path.stat()
    return info.st_size, info.st_mtime_ns, info.st_ino


def validate_tiff(runtime: Runtime, path: Path, source: Any | None, expected_wkt: str | None) -> tuple[int, int, int]:
    before = fingerprint(path)
    dataset = open_raster(runtime, path)
    try:
        check_cog(runtime, dataset, path, expected_wkt)
        if source is not None:
            compare_rasters(source, dataset, path)
    finally:
        dataset = None
    if fingerprint(path) != before:
        fail(f"TIFF changed during validation: {path}")
    return before


def publish_new(source: Path, staged: Path, output: Path) -> None:
    """Publish a complete TIFF without replacing a late concurrent creator."""
    check_destination(source, output)
    if output.exists():
        fail(f"TIFF was created during conversion; no files replaced: {output}")
    if os.name == "nt":
        staged.rename(output)  # Windows rename refuses an existing destination.
    else:
        os.link(staged, output)  # POSIX rename can replace; link creation cannot.


def progress_reporter(
    runtime: Runtime, label: str, enabled: bool
) -> tuple[Callable[[float, str], None], Callable[[], None]]:
    """Throttled console and optional QGIS progress dialog; no nested user input."""
    started = time.monotonic()
    previous = -10
    last_refresh = 0.0
    dialog = None
    if enabled:
        dialog = runtime.widgets.QProgressDialog(runtime.iface.mainWindow())
        dialog.setWindowTitle(f"FLT conversion: {label}")
        dialog.setCancelButton(None)
        dialog.setRange(0, 1000)
        dialog.setMinimumDuration(0)
        dialog.setAutoClose(False)
        dialog.setAutoReset(False)

    def update(fraction: float, stage: str) -> None:
        nonlocal previous, last_refresh
        now = time.monotonic()
        percent = int(fraction * 100)
        if percent >= previous + 10 or percent == 100:
            print(f"[{label}] {stage}: {percent}% ({now - started:.0f} s)", flush=True)
            previous = percent
        if dialog is not None and (now - last_refresh >= 0.2 or fraction >= 0.99):
            dialog.setLabelText(f"{label}\n{stage}\nElapsed: {now - started:.0f} s")
            dialog.setValue(int(fraction * 1000))
            runtime.widgets.QApplication.processEvents(
                runtime.qtcore.QEventLoop.ProcessEventsFlag.ExcludeUserInputEvents
            )
            last_refresh = now

    def close() -> None:
        if dialog is not None:
            dialog.close()

    return update, close


def convert_tiff(
    runtime: Runtime, source: Path, output: Path, dataset: Any, wkt: str, label: str, settings: Settings
) -> tuple[int, int, int]:
    if runtime.gdal.GetDriverByName("COG") is None:
        fail("This QGIS GDAL installation has no COG driver.")
    signature = file_signature(dataset)
    update, close = progress_reporter(runtime, label, settings.show_progress)

    def callback(complete: float, _message: str, _data: object) -> int:
        update(max(0.0, min(1.0, complete)) * 0.98, "Converting")
        return 1

    try:
        with tempfile.TemporaryDirectory(prefix=".flt-cog-", dir=output.parent) as temporary:
            staged = Path(temporary) / output.name
            update(0.0, "Starting conversion")
            converted = runtime.gdal.Translate(
                str(staged),
                dataset,
                options=runtime.gdal.TranslateOptions(
                    format="COG",
                    outputSRS=wkt,
                    creationOptions=[
                        "COMPRESS=LZW",
                        "OVERVIEWS=IGNORE_EXISTING",
                        "OVERVIEW_COMPRESS=LZW",
                        "NUM_THREADS=1",
                        "BIGTIFF=IF_SAFER",
                    ],
                    callback=callback,
                ),
            )
            if converted is None:
                fail(f"GDAL conversion failed: {source}")
            try:
                converted.FlushCache()
            finally:
                converted = None
            update(0.99, "Validating COG and comparing raster cells")
            validated = validate_tiff(runtime, staged, dataset, wkt)
            if file_signature(dataset) != signature:
                fail(f"FLT or its sidecars changed during conversion: {source}")
            publish_new(source, staged, output)
            if fingerprint(output) != validated:
                fail(f"TIFF changed during publication: {output}")
        update(1.0, "Created validated TIFF")
        return validated
    finally:
        close()


def revised_original_xml(runtime: Runtime, original: str, output: Path) -> str:
    if not original:
        return original
    document = runtime.xml.QDomDocument()
    result = document.setContent(original)
    if not (result[0] if isinstance(result, tuple) else bool(result)):
        fail("Cannot parse original layer XML; layer unchanged.")
    matches = document.elementsByTagName("datasource")
    if matches.count() != 1:
        fail("Cannot identify exactly one original datasource; layer unchanged.")
    datasource = matches.at(0)
    while not datasource.firstChild().isNull():
        datasource.removeChild(datasource.firstChild())
    datasource.appendChild(document.createTextNode(str(output)))
    return str(document.toString())


def require_fingerprint(output: Path, expected: tuple[int, int, int]) -> None:
    if fingerprint(output) != expected:
        fail(f"TIFF changed before or during relinking: {output}")


def verify_relink(
    runtime: Runtime, layer: Any, layer_id: str, old_name: str, output: Path, expected: tuple[int, int, int]
) -> None:
    """Check the live and serialized datasource after relinking."""
    if (
        layer.id() != layer_id
        or layer.name() != old_name
        or path_key(project_path(runtime, str(layer.source()))) != path_key(output)
    ):
        fail("QGIS did not retain the layer identity or requested live datasource.")
    document = runtime.xml.QDomDocument()
    element = document.createElement("maplayer")
    document.appendChild(element)
    if not layer.writeLayerXml(element, document, runtime.core.QgsReadWriteContext()):
        fail("QGIS could not serialize the updated layer.")
    saved = str(element.firstChildElement("datasource").text())
    if path_key(project_path(runtime, saved)) != path_key(output):
        fail(f"QGIS would save an unexpected datasource: {saved}")
    require_fingerprint(output, expected)


def relink_tiff(
    runtime: Runtime, layer: Any, expected_source: str, output: Path, expected: tuple[int, int, int]
) -> None:
    """Preserve the live layer and verify serialized source, rolling back on failure."""
    project = runtime.core.QgsProject.instance()
    layer_id = str(layer.id())
    if project.mapLayer(layer_id) is not layer or layer.source() != expected_source:
        fail("Selected layer or its source changed while converting; no relink performed.")
    require_fingerprint(output, expected)
    old_name, old_provider = str(layer.name()), str(layer.providerType())
    old_valid, old_dirty = bool(layer.isValid()), bool(project.isDirty())
    old_crs = layer.crs()
    old_xml = str(layer.originalXmlProperties())
    updated_xml = revised_original_xml(runtime, old_xml, output)
    candidate = runtime.core.QgsRasterLayer(str(output), old_name, "gdal")
    if not candidate.isValid():
        fail(f"QGIS cannot open TIFF: {output}")
    candidate = None
    original_renderer = layer.renderer()
    renderer = original_renderer.clone() if original_renderer is not None else None
    try:
        layer.setDataSource(str(output), old_name, "gdal", runtime.core.QgsDataProvider.ProviderOptions(), False)
        if not layer.isValid():
            fail(f"QGIS rejected the TIFF: {output}")
        if renderer is not None:
            layer.setRenderer(renderer.clone())
        if old_crs.isValid():
            layer.setCrs(old_crs)  # Retain an existing per-layer CRS override.
        layer.setOriginalXmlProperties(updated_xml)
        verify_relink(runtime, layer, layer_id, old_name, output, expected)
        check_destination(project_path(runtime, expected_source), output)
    except Exception as error:
        try:
            layer.setDataSource(
                expected_source, old_name, old_provider, runtime.core.QgsDataProvider.ProviderOptions(), False
            )
            if renderer is not None:
                layer.setRenderer(renderer)
            layer.setCrs(old_crs)
            layer.setOriginalXmlProperties(old_xml)
            if layer.source() != expected_source or bool(layer.isValid()) != old_valid:
                fail("Restoring the original datasource failed.")
            project.setDirty(old_dirty)
        except Exception as rollback_error:
            msg = f"Relink failed ({error}); rollback failed ({rollback_error}). Inspect the layer; do not save the project."
            raise RuntimeError(msg) from rollback_error
        raise
    project.setDirty(True)
    layer.triggerRepaint()
    runtime.iface.mapCanvas().refresh()
    print(
        f"Relinked '{old_name}' to {output}; verified live and serialized paths. Save the project to retain this.",
        flush=True,
    )


def prepare_source(
    runtime: Runtime, source: Path, output: Path, settings: Settings
) -> tuple[Any | None, str | None, tuple[tuple[str, int, int, int], ...] | None]:
    if source.is_file():
        dataset = open_raster(runtime, source)
        if dataset.GetDriver().ShortName != "EHdr" or dataset.RasterCount != 1:
            fail(f"Expected a single-band Esri FLT raster: {source}")
        if dataset.GetGeoTransform(can_return_null=True) is None:
            fail(f"FLT has no affine georeferencing: {source}")
        signature = file_signature(dataset)
        wkt = source_crs(runtime, dataset, settings, source)
        return dataset, wkt, signature
    if source.exists() or not output.is_file() or not settings.allow_unverified_existing:
        fail(
            f"FLT unavailable: {source}. Existing TIFF cannot be matched; inspect the source or explicitly allow unverified relink."
        )
    warning(
        runtime, f"FLT is missing; cannot verify raster equality. Inspect the existing TIFF before saving: {output}"
    )
    return None, None, None


def process_layer(runtime: Runtime, layer: Any, settings: Settings) -> str:
    if not isinstance(layer, runtime.core.QgsRasterLayer) or str(layer.providerType()).lower() != "gdal":
        return "skipped"
    original_source = str(layer.source())
    # Skip non-FLT layers before decoding potentially complex non-file URIs.
    if Path(original_source.split("|", 1)[0]).suffix.lower() != ".flt":
        return "skipped"
    source = project_path(runtime, original_source)
    output = source.with_suffix(".tif")
    reject_links(source)
    check_destination(source, output)
    dataset, wkt, signature = prepare_source(runtime, source, output, settings)
    validated = None
    try:
        if output.is_file():
            validated = validate_tiff(runtime, output, dataset, wkt)
            outcome = "relinked"
        elif dataset is not None and wkt is not None:
            outcome = "converted"
            if not settings.dry_run:
                validated = convert_tiff(runtime, source, output, dataset, wkt, str(layer.name()), settings)
        else:
            fail(f"No readable FLT or TIFF: {source}")
        if signature is not None and file_signature(dataset) != signature:
            fail(f"FLT or its sidecars changed during validation: {source}")
    finally:
        dataset = None
    if settings.dry_run:
        print(
            f"Preview: would {'convert and relink' if outcome == 'converted' else 'relink to existing TIFF'}: {output}",
            flush=True,
        )
        return "planned"
    if validated is None:
        fail("No validated TIFF available for relinking.")
    check_destination(source, output)
    relink_tiff(runtime, layer, original_source, output, validated)
    return outcome


def show_identity() -> None:
    source = globals().get("__file__")
    if isinstance(source, str):
        try:
            banner = import_module("ryan_library.functions.wrapper_utils")
            banner.print_wrapper_banner(
                wrapper_file=Path(source),
                wrapper_version=SCRIPT_VERSION,
                wrapper_source="gdal-python/qgis_convert_selected_flt_to_tif.py",
            )
            return
        except (ImportError, TypeError):
            pass
    print(f"Script: qgis_convert_selected_flt_to_tif.py (version {SCRIPT_VERSION})", flush=True)


_RUN_LOCK = Lock()


def validated_settings(runtime: Runtime) -> Settings:
    settings = Settings(DRY_RUN, FALLBACK_CRS, ALLOW_UNVERIFIED_EXISTING_TIFF, SHOW_PROGRESS)
    if not all(
        type(value) is bool for value in (settings.dry_run, settings.allow_unverified_existing, settings.show_progress)
    ):
        fail("DRY_RUN, ALLOW_UNVERIFIED_EXISTING_TIFF and SHOW_PROGRESS must be booleans.")
    if settings.fallback_crs is not None:
        if type(settings.fallback_crs) is not str or not settings.fallback_crs.strip():
            fail("FALLBACK_CRS must be None or a valid CRS string.")
        if runtime.osr.SpatialReference().SetFromUserInput(settings.fallback_crs) != 0:
            fail(f"Invalid FALLBACK_CRS: {settings.fallback_crs}")
    return settings


def main(*, runtime: Runtime | None = None) -> dict[str, int]:
    """Run once against a snapshot of the current QGIS selection, never save the project."""
    counts: dict[str, int] = dict.fromkeys(("converted", "relinked", "planned", "skipped", "failed"), 0)
    runtime = runtime if runtime is not None else Runtime.load()
    if runtime.iface is None:
        fail("Run this script in QGIS Desktop's Python editor, not a terminal.")
    settings = validated_settings(runtime)
    show_identity()
    layers = list(runtime.iface.layerTreeView().selectedLayers())
    print(f"QGIS FLT conversion: {len(layers)} selected layer(s); preview={settings.dry_run}.", flush=True)
    if not _RUN_LOCK.acquire(blocking=False):
        fail("A conversion is already running.")
    try:
        with runtime.gdal.ExceptionMgr(useExceptions=True):
            for layer in layers:
                name = "(unavailable layer)"
                try:
                    name = str(layer.name())
                    result = process_layer(runtime, layer, settings)
                    counts[result] += 1
                except Exception as error:  # noqa: BLE001 - Independent selected layers must continue.
                    counts["failed"] += 1
                    print(f"[FLT conversion] ERROR for '{name}': {error}", flush=True)
    finally:
        _RUN_LOCK.release()
    message = ", ".join(f"{number} {key}" for key, number in counts.items())
    if counts["converted"] or counts["relinked"]:
        message += ". Save the project to retain the updated paths."
    if not layers:
        message += ". Select one or more FLT layers first."
    print(f"[FLT conversion] {message}", flush=True)
    level = (
        runtime.core.Qgis.MessageLevel.Warning
        if counts["failed"] or not layers
        else runtime.core.Qgis.MessageLevel.Success
    )
    runtime.iface.messageBar().pushMessage("FLT conversion", message, level=level, duration=0)
    return counts


if __name__ == "__main__":
    main()

if __name__ == "__console__":  # QGIS editor executes in the InteractiveInterpreter namespace.
    main()
