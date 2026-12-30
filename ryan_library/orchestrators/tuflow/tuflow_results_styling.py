# ryan_library/orchestrators/tuflow/tuflow_results_styling.py
"""TUFLOW Results Styling.

Recursively scan a directory and copy QGIS layer styles (.qml) next to matching TUFLOW result files.
For example, *_d_Max.flt gets depth_for_legend_max2m.qml. GeoPackage layers are left to QGIS.
"""

from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import TypedDict

from loguru import logger


class BaseMappingEntry(TypedDict):
    """Base type for style mapping configuration.

    Attributes:
        exts: List of file extensions to apply this style to (e.g. ["flt", "tif"]).
        qml: Path to the QML style file.
    """

    exts: list[str]
    qml: Path


class MappingEntry(BaseMappingEntry, total=False):
    """Extended mapping type allowing for optional layer name (for GPKG/database styles)."""

    layer_name: str


@dataclass(frozen=True)
class StylingFailure:
    """A result file or directory that could not be processed."""

    path: Path
    reason: str


@dataclass(frozen=True)
class StylingResult:
    """Counts of applied sidecar styles and details of failures in a batch."""

    styled_count: int
    failures: tuple[StylingFailure, ...] = ()


class TUFLOWResultsStyler:
    """Handles the recursive scanning and application of QML styles to TUFLOW results."""

    def __init__(
        self,
        user_qml_overrides: dict[str, str] | None = None,
        styles_path: Path | None = None,
    ) -> None:
        """Initialize the styler with QGIS resources or an explicit styles path.

        Args:
            user_qml_overrides: Optional mapping of result keys to custom QML files.
            styles_path: Directory containing the default TUFLOW QML files. When omitted, use the
                ``qgis-resources`` submodule in a source checkout or the styles bundled in an installed wheel.
        """
        repository_styles_path: Path = Path(__file__).absolute().parents[3] / "qgis-resources" / "styles" / "TUFLOW"
        packaged_styles_path: Path = Path(__file__).absolute().parents[2] / "resources" / "qgis" / "tuflow"
        self.default_styles_path: Path = styles_path or (
            repository_styles_path if repository_styles_path.is_dir() else packaged_styles_path
        )
        logger.debug("Default styles path: {}", self.default_styles_path)
        self.user_qml_overrides: dict[str, str] = user_qml_overrides or {}
        self.mappings: dict[str, MappingEntry] = self.get_file_mappings()

    def get_file_mappings(self) -> dict[str, MappingEntry]:
        """Returns a mapping of file keys to their extensions and QML paths.
        Allows user to override default QML paths.
        """
        raster_exts: list[str] = ["flt", "tif"]

        mapping_dict: dict[str, MappingEntry] = {
            "d_Max": {
                "exts": raster_exts,
                "qml": self.default_styles_path / "depth_for_legend_max2m.qml",
            },
            "h_Max": {
                "exts": raster_exts,
                "qml": self.default_styles_path / "hmax.qml",
            },
            "V_Max": {
                "exts": raster_exts,
                "qml": self.default_styles_path / "velocities scour protection mrwa.qml",
            },
            "DEM_Z": {
                "exts": raster_exts,
                "qml": self.default_styles_path / "hillshade.qml",
            },
            # The TUFLOW QGIS plugin supplies 1d_ccA styles, including Results1D GeoPackage layers.
            "DIFF_P2-P1": {
                "exts": raster_exts,
                "qml": self.default_styles_path / "Depth Diff GOOOD.qml",
            },
        }

        # Add HR variants
        mapping_dict["d_HR_Max"] = mapping_dict["d_Max"]
        mapping_dict["h_HR_Max"] = mapping_dict["h_Max"]
        mapping_dict["DEM_Z_HR"] = mapping_dict["DEM_Z"]

        # Override with user-provided QML paths if available
        for key, qml_path in self.user_qml_overrides.items():
            if key in mapping_dict:
                mapping_dict[key]["qml"] = Path(qml_path)

        return mapping_dict

    def get_qml_content(self, qml_path: Path) -> str:
        """Retrieves the content of a QML file, either from user-provided path or default styles path."""
        style_path = qml_path if qml_path.is_absolute() else self.default_styles_path / qml_path.name
        logger.debug("Loading QML from {}", style_path)
        try:
            return style_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            logger.error("QML file not found: {}", style_path)
            return ""

    def process_data(self, filename: str, ext: str, current_path: Path, qml_path: Path) -> StylingFailure | None:
        """Write the adjacent QML style and return details if it could not be applied."""
        source_file = current_path / filename
        destination = current_path / f"{source_file.stem}.{ext}"
        try:
            qml_content = self.get_qml_content(qml_path)
            if not qml_content.strip():
                return _report_failure(source_file, f"QML style is missing or empty: {qml_path}")

            destination.write_text(qml_content, encoding="utf-8")
        except OSError as exc:
            # OSError renders filenames with repr(), escaping Windows separators.
            reason = f"{exc.strerror}: {exc.filename}" if exc.strerror and exc.filename else str(exc)
            return _report_failure(source_file, reason)
        except UnicodeError as exc:
            return _report_failure(source_file, str(exc))

        logger.info("Wrote QML style for {} to {}", source_file, destination)
        return None

    def process_gpkg(
        self,
        filename: str,
        layer_name: str,
        current_path: Path,
        qml_path: Path,
    ) -> StylingFailure:
        """Report an unsupported GeoPackage style request without opening the database."""
        return _report_failure(
            current_path / filename,
            f"GeoPackage styling is unsupported for layer {layer_name!r} (requested style: {qml_path})",
        )

    def tree_process(self, current_path: Path) -> StylingResult:
        """Apply mapped styles recursively and collect failures after all jobs finish."""
        logger.info("Processing directory: {}", current_path)
        try:
            items = list(current_path.iterdir())
        except OSError as exc:
            return StylingResult(styled_count=0, failures=(_report_failure(current_path, str(exc)),))

        styled_count = 0
        failures: list[StylingFailure] = []
        with ThreadPoolExecutor() as executor:
            futures: dict[Future[StylingResult], Path] = {}
            for item in items:
                try:
                    self._submit_item(item, executor, futures)
                except OSError as exc:
                    failures.append(_report_failure(item, str(exc)))

            for future in as_completed(futures):
                try:
                    result = future.result()
                except Exception as exc:  # noqa: BLE001 - Collect a failed worker with its path and continue joining later jobs.
                    logger.exception("Worker failed while processing {}", futures[future])
                    failures.append(StylingFailure(futures[future], str(exc)))
                else:
                    styled_count += result.styled_count
                    failures.extend(result.failures)

        return StylingResult(
            styled_count=styled_count, failures=tuple(sorted(failures, key=lambda entry: (entry.path, entry.reason)))
        )

    def _submit_item(
        self,
        item: Path,
        executor: ThreadPoolExecutor,
        futures: dict[Future[StylingResult], Path],
    ) -> None:
        if item.is_dir():
            futures[executor.submit(self.tree_process, item)] = item
            return
        if not item.is_file():
            return

        for key, value in self.mappings.items():
            for ext in value["exts"]:
                if not item.name.lower().endswith(f"{key.lower()}.{ext.lower()}"):
                    continue
                futures[executor.submit(self._process_style, item, ext, value)] = item

    def _process_style(self, item: Path, ext: str, mapping: MappingEntry) -> StylingResult:
        if ext.lower() == "gpkg":
            failure = self.process_gpkg(item.name, mapping.get("layer_name", ""), item.parent, mapping["qml"])
        else:
            failure = self.process_data(item.name, "qml", item.parent, mapping["qml"])

        if failure is None:
            return StylingResult(styled_count=1)
        return StylingResult(styled_count=0, failures=(failure,))

    def validate_qml_paths(self) -> None:
        """Warn about missing paths supplied as user overrides."""
        for key, qml_path_str in self.user_qml_overrides.items():
            qml_path = Path(qml_path_str)
            if qml_path.is_absolute() and not qml_path.exists():
                logger.warning("User-provided QML path for '{}' does not exist: {}", key, qml_path)

    def apply_styles(self) -> StylingResult:
        """Apply styles in the working directory and report completed writes and failures."""
        self.validate_qml_paths()
        current_path = Path.cwd()
        logger.debug("File mappings: {}", self.mappings)
        result = self.tree_process(current_path=current_path)
        if result.failures:
            logger.error(
                "Styling completed with failures. Styles written: {}. Failures: {}.",
                result.styled_count,
                len(result.failures),
            )
        else:
            logger.info("Styles written: {}.", result.styled_count)
        return result


def _report_failure(path: Path, reason: str) -> StylingFailure:
    logger.error("Could not apply QGIS styles for {}: {}", path, reason)
    return StylingFailure(path, reason)


def main() -> int:
    """Run the styling workflow and return its process exit code."""
    from ryan_library.functions.loguru_helpers import is_loguru_configured, setup_logger

    if is_loguru_configured():
        return int(bool(TUFLOWResultsStyler().apply_styles().failures))

    with setup_logger(console_log_level="INFO"):
        return int(bool(TUFLOWResultsStyler().apply_styles().failures))


if __name__ == "__main__":
    raise SystemExit(main())
