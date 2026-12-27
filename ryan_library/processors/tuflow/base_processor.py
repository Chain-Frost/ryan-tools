# ryan_library/processors/tuflow/base_processor.py

from __future__ import annotations

__lazy_modules__: list[str] = ["pandas"]
import importlib
import re
from abc import ABC, abstractmethod
from collections.abc import Collection
from dataclasses import dataclass, field
from enum import IntEnum
from pathlib import Path
from typing import Any, ClassVar, cast

import pandas as pd
from loguru import logger
from pandas import DataFrame, Series
from pandas._libs.missing import NAType

from ryan_library.classes.suffixes_and_dtypes import (
    Config,
    DataTypeDefinition,
    ProcessingParts,
    SuffixesConfig,
)
from ryan_library.classes.tuflow_string_classes import TuflowStringParser
from ryan_library.functions.dataframe_helpers import reorder_long_columns
from ryan_library.functions.engineering_units import Quantity

from .source_fingerprint import source_signature


# Custom Exceptions
class ProcessorError(Exception):
    """Base exception for processor errors."""


class ConfigurationError(ProcessorError):
    """Exception raised for configuration-related errors."""


class ImportProcessorError(ProcessorError):
    """Exception raised when importing a processor class fails."""


class DataValidationError(ProcessorError):
    """Exception raised for data validation errors."""


# Standard status codes returned by processor helpers.
class ProcessorStatus(IntEnum):
    """Named status codes shared by processor helpers."""

    SUCCESS = 0
    EMPTY_DATAFRAME = 1
    HEADER_MISMATCH = 2
    FAILURE = 3


# the processors are imported as required within the class (importlib)


@dataclass
class BaseProcessor(ABC):
    """Base class for processing different types of TUFLOW CSV and CCA files.

    Concrete processors generally inherit from intermediate helpers such as
    :class:`MaxDataProcessor` or :class:`TimeSeriesProcessor` to ingest CSV data
    before applying dataset specific reshaping or validation steps.
    """

    file_path: Path
    file_name: str = field(init=False)
    resolved_file_path: Path = field(init=False)
    name_parser: TuflowStringParser = field(init=False)
    data_type: str = field(init=False)
    df: pd.DataFrame = field(default_factory=pd.DataFrame)
    raw_df: pd.DataFrame = field(default_factory=pd.DataFrame)
    processed: bool = field(default=False)
    filtered_empty: bool = field(default=False, init=False)
    selected_unusable: bool = field(default=False, init=False)
    input_health: str = field(default="OK", init=False)
    rejected_samples: int = field(default=0, init=False)
    rejection_reasons: dict[str, int] = field(default_factory=lambda: cast("dict[str, int]", {}), init=False)
    # An immutable input fingerprint captured before processing, not when exporting.
    source_at_processing: dict[str, object] | None = field(default=None, init=False, repr=False)
    source_entity_presence: dict[str, list[str]] = field(
        default_factory=lambda: cast("dict[str, list[str]]", {}), init=False, repr=False
    )
    # Explicit source declarations only; no units inferred from the SI schema.
    source_column_units: dict[str, str] = field(init=False, default_factory=lambda: cast("dict[str, str]", {}))
    include_path_columns: bool = field(default=True, repr=False)
    applied_location_filter: frozenset[str] | None = field(default=None, init=False, repr=False)
    applied_entity_filter: frozenset[str] | None = field(default=None, init=False, repr=False)
    entity_filter: frozenset[str] | None = field(default=None, repr=False)

    # Define _processor_cache as a ClassVar to make it a class variable
    _processor_cache: ClassVar[dict[tuple[str, str], type[BaseProcessor]]] = {}
    ENTITY_ID_COLUMNS: ClassVar[tuple[str, ...]] = (
        "Chan ID",
        "Location",
        "Node ID",
        "ID",
    )
    PATH_INFO_COLUMNS: ClassVar[tuple[str, ...]] = (
        "file",
        "rel_path",
        "path",
        "directory_path",
        "rel_directory",
    )

    # Attributes to hold configuration
    output_columns: dict[str, str] = field(init=False, default_factory=lambda: cast("dict[str, str]", {}))
    dataformat: str = field(init=False, default="")
    processor_module: str | None = field(init=False, default=None)
    columns_to_use: dict[str, str] = field(init=False, default_factory=lambda: cast("dict[str, str]", {}))
    expected_in_header: list[str] = field(init=False, default_factory=lambda: cast("list[str]", []))

    def __post_init__(self) -> None:
        self.file_name = self.file_path.name
        self.resolved_file_path = self.file_path.absolute()  # Preserve public attribute name for existing callers.
        self.source_at_processing = (
            source_signature(self.resolved_file_path) if self.resolved_file_path.is_file() else None
        )
        self.name_parser = TuflowStringParser(file_path=self.file_path)
        if self.name_parser.data_type is None:
            msg = "data_type was not set in TuflowStringParser for self.file_path.name"
            raise ValueError(msg)
        self.data_type = self.name_parser.data_type
        logger.debug("{}: Data type identified as '{}'", self.file_name, self.data_type)
        self._load_configuration()
        self.entity_filter = self.normalize_locations(locations=self.entity_filter)

    def _record_time_header_unit(self, *headers: str) -> None:
        """Retain explicitly declared model-hour labels; reject incompatible scales."""
        for header in headers:
            match = re.fullmatch(r"Time\s*\(([^()]+)\)", header.strip(), flags=re.IGNORECASE)
            if match is None:
                continue
            unit = match.group(1).strip()
            if not Quantity(1, unit).matches_unit("h"):
                msg = f"{self.file_name}: Unsupported time declaration {header!r}; expected model hours."
                raise DataValidationError(msg)
            self.source_column_units.setdefault("Time", unit)

    def expected_unit(self, column: str, *, measurement: str | None = None) -> str | None:
        """Return a registered schema unit; this does not verify the source file's units."""
        definition = Config.get_instance().data_types.get(self.data_type)
        return definition.expected_unit(column, measurement=measurement) if definition is not None else None

    @property
    def log_path(self) -> str:
        """Return the relative path from CWD if possible, else absolute path."""
        try:
            return str(self.resolved_file_path.relative_to(Path.cwd().absolute()))
        except ValueError:
            return str(self.resolved_file_path)

    @classmethod
    def from_file(
        cls,
        file_path: Path,
        entity_filter: Collection[str] | None = None,
        *,
        include_path_columns: bool = True,
    ) -> BaseProcessor:
        """Factory method to create the appropriate processor instance based on the file suffix."""
        logger.debug("Attempting to process file: {}", file_path)

        # Use TuflowStringParser to determine data_type
        name_parser = TuflowStringParser(file_path=file_path)
        data_type: str | None = name_parser.data_type

        if not data_type:
            error_msg: str = f"No data type found for file: {file_path}"
            logger.error(error_msg)
            raise ValueError(error_msg)

        # Get processor class name based on data type
        suffixes_config: SuffixesConfig = SuffixesConfig.get_instance()
        data_type_def: DataTypeDefinition | None = suffixes_config.get_definition_for_data_type(data_type=data_type)

        processor_class_name: str | None = None
        processor_dataformat: str | None = None
        processor_module: str | None = None
        if data_type_def is not None:
            processor_class_name = data_type_def.processor
            processor_parts = data_type_def.processing_parts
            processor_dataformat = processor_parts.dataformat or None
            processor_module = processor_parts.processor_module

        if not processor_class_name:
            error_msg = f"No processor class specified for data type '{data_type}'."
            logger.error(error_msg)
            raise KeyError(error_msg)

        # Dynamically import the processor class
        processor_cls: type[BaseProcessor] = cls.get_processor_class(
            class_name=processor_class_name,
            processor_module=processor_module,
            dataformat=processor_dataformat,
        )

        # Instantiate the processor class
        normalized_filter: frozenset[str] | None = cls.normalize_locations(locations=entity_filter)

        try:
            processor: BaseProcessor = processor_cls(
                file_path=file_path,
                entity_filter=normalized_filter,
                include_path_columns=include_path_columns,
            )
            return processor
        except Exception as e:
            logger.exception(f"Error instantiating processor '{processor_class_name}' for file {file_path}: {e}")
            raise

    @staticmethod
    def get_processor_class(
        class_name: str,
        processor_module: str | None = None,
        dataformat: str | None = None,
    ) -> type[BaseProcessor]:
        """Dynamically import and return a processor class by name with caching."""
        cache_namespace: str = processor_module or dataformat or ""
        cache_key: tuple[str, str] = (cache_namespace, class_name)
        if cache_key in BaseProcessor._processor_cache:
            logger.debug(
                "Using cached processor class '%s' for module hint '%s'.",
                class_name,
                cache_namespace or "<default>",
            )
            return BaseProcessor._processor_cache[cache_key]

        base_package = "ryan_library.processors.tuflow"
        candidate_modules: list[str] = []

        def extend_with_module(module_hint: str) -> None:
            module_hint = module_hint.strip()
            if not module_hint:
                return
            is_absolute: bool = module_hint.startswith("ryan_library.")
            normalized: str = module_hint.lstrip(".") if not is_absolute else module_hint
            module_base: str = normalized if is_absolute else f"{base_package}.{normalized}"
            candidate_modules.append(f"{module_base}.{class_name}")
            candidate_modules.append(module_base)

        if processor_module:
            extend_with_module(module_hint=processor_module)

        candidate_modules.append(f"{base_package}.{class_name}")
        candidate_modules.append(base_package)

        seen: set[str] = set()
        ordered_candidates: list[str] = []
        for module_path in candidate_modules:
            if module_path not in seen:
                seen.add(module_path)
                ordered_candidates.append(module_path)

        last_exception: Exception | None = None
        attempted_paths: list[str] = []

        for module_path in ordered_candidates:
            attempted_paths.append(module_path)
            try:
                module = importlib.import_module(module_path)
                processor_cls: type[BaseProcessor] = cast("type[BaseProcessor]", getattr(module, class_name))
                BaseProcessor._processor_cache[cache_key] = processor_cls
                logger.debug("Imported processor class '{}' from '{}'.", class_name, module_path)
                return processor_cls
            except ImportError as exc:
                logger.debug("Failed to import module '{}': {}", module_path, exc)
                last_exception = exc
            except AttributeError as exc:
                logger.debug("Module '{}' does not define '{}': {}", module_path, class_name, exc)
                last_exception = exc

        attempted: str = ", ".join(attempted_paths)
        msg: str = f"Processor class '{class_name}' not found in modules: {attempted}."
        logger.exception(msg)
        if last_exception is not None:
            raise ImportProcessorError(msg) from last_exception
        raise ImportProcessorError(msg)

    def _load_configuration(self) -> None:
        """Load configuration for expected headers and output columns from the config."""
        if not self.data_type:
            msg = "data_type was not set in TuflowStringParser."
            raise ValueError(msg)

        data_type_def: DataTypeDefinition | None = Config.get_instance().data_types.get(self.data_type)
        if data_type_def is None:
            msg = f"Data type '{self.data_type}' is not defined in the config."
            raise KeyError(msg)

        # Load output_columns
        self.output_columns: dict[str, str] = data_type_def.output_columns
        logger.debug("{}: Loaded output_columns: {}", self.file_name, self.output_columns)

        # Load processingParts
        processing_parts: ProcessingParts = data_type_def.processing_parts
        self.dataformat = processing_parts.dataformat
        self.processor_module = processing_parts.processor_module
        self.columns_to_use: dict[str, str] = processing_parts.columns_to_use
        self.expected_in_header: list[str] = processing_parts.expected_in_header
        logger.debug(
            "{}: Loaded processingParts - dataformat: {}, processor_module: {}",
            self.file_name,
            self.dataformat,
            self.processor_module,
        )
        processing_parts_payload: dict[str, Any] = processing_parts.to_dict()
        if not self.dataformat:
            msg = f"{self.file_name}: '{self.data_type}' is missing 'processingParts.dataformat' in the configuration."
            raise ConfigurationError(msg)

        def has_section_content(section: str) -> bool:
            value: object = processing_parts_payload.get(section)
            if isinstance(value, dict):
                return value != {}
            if isinstance(value, list):
                return value != []
            if isinstance(value, str):
                return value != ""
            return value is not None

        required_sections: dict[str, tuple[str, ...]] = {
            "Maximums": ("columns_to_use",),
            "ccA": ("columns_to_use",),
            "Timeseries": ("expected_in_header",),
            "POMM": ("columns_to_use", "expected_in_header"),
        }
        required_keys: tuple[str, ...] = required_sections.get(self.dataformat, ())
        missing_sections: list[str] = [section for section in required_keys if not has_section_content(section)]

        if missing_sections:
            missing_str: str = ", ".join(missing_sections)
            msg = f"{self.file_name}: '{self.data_type}' configuration is missing {missing_str} in processingParts for '{self.dataformat}' files."
            raise ConfigurationError(msg)

        # Depending on dataformat, load columns_to_use or expected_in_header
        handled_formats: set[str] = {
            "Maximums",
            "ccA",
            "Timeseries",
            "POMM",
            "EOF",
            "TLF",
            "StructureState",
            "SplitPO",
            "LossCoefficient",
            "NodeMassBalanceHistory",
            "ModelMassBalanceHistory",
            "NodeMassBalanceSummary",
        }

        if self.dataformat in {"Maximums", "ccA", "POMM"}:
            self.columns_to_use: dict[str, str] = processing_parts.columns_to_use
            logger.debug("{}: Loaded columns_to_use: {}", self.file_name, self.columns_to_use)
            return

        if self.dataformat in {"Timeseries", "POMM"}:
            self.expected_in_header = processing_parts.expected_in_header
            logger.debug(
                "{}: Loaded expected_in_header: {}",
                self.file_name,
                self.expected_in_header,
            )
            return

        if self.dataformat == "POMM":
            logger.debug("{}: POMM type", self.file_name)
            return
        if self.dataformat == "PO":
            logger.debug("{}: PO type", self.file_name)
            return

        if self.dataformat not in handled_formats:
            logger.warning(f"{self.file_name}: Unknown dataformat '{self.dataformat}'.")
            return

    @abstractmethod
    def process(self) -> None:
        """Process the file and modify the instance's DataFrame (``self.df``) in place.

        Subclasses are expected to orchestrate reading via an intermediate
        processor helper (e.g. ``MaxDataProcessor.read_maximums_csv``) and then
        apply any bespoke transformations.
        """

    def reset_processing_state(self) -> None:
        """Clear outputs, outcomes and cached filters before a new processing attempt."""
        self.df = pd.DataFrame()
        self.raw_df = pd.DataFrame()
        self.processed = False
        self.filtered_empty = False
        self.selected_unusable = False
        self.applied_entity_filter = None
        self.applied_location_filter = None
        self.input_health = "OK"
        self.rejected_samples = 0
        self.rejection_reasons = {}
        self.source_entity_presence = {}
        self.source_column_units = {}
        # Refresh the source identity before each WP04 processing retry.
        self.source_at_processing = (
            source_signature(self.resolved_file_path) if self.resolved_file_path.is_file() else None
        )

    def record_rejections(self, reasons: dict[str, int]) -> None:
        """Retain input-health evidence independently from hydraulic calculations."""
        for reason, count in reasons.items():
            if count > 0:
                self.rejected_samples += count
                self.rejection_reasons[reason] = self.rejection_reasons.get(reason, 0) + count
        if self.rejected_samples:
            self.input_health = "PARTIAL"

    def reorder_long_text_columns(self) -> None:
        """Move large width column names to the right side."""
        self.df = reorder_long_columns(df=self.df)

    @staticmethod
    def normalize_locations(locations: Collection[str] | None) -> frozenset[str]:
        """Return a normalized frozenset of non-empty locations."""
        if not locations:
            return frozenset()

        normalized: set[str] = {str(location).strip() for location in locations if str(location).strip()}
        return frozenset(normalized)

    def get_entity_id_columns(self) -> tuple[str, ...]:
        """Columns that uniquely identify rows for entity filtering."""
        return self.ENTITY_ID_COLUMNS

    def apply_entity_filter(self) -> frozenset[str] | None:
        """Filter rows by the configured entity identifiers (Chan ID / Location, etc.)."""
        normalized_filter: frozenset[str] = self.normalize_locations(self.entity_filter)
        if not normalized_filter:
            return None

        if self.applied_entity_filter == normalized_filter:
            logger.debug("{}: Entity filter already applied; skipping.", self.file_name)
            return normalized_filter

        if self.df.empty:
            logger.debug("{}: DataFrame empty before entity filtering; skipping.", self.file_name)
            return None

        candidate_column: str | None = next(
            (col for col in self.get_entity_id_columns() if col in self.df.columns),
            None,
        )
        if candidate_column is None:
            logger.debug(
                "{}: Entity filter provided but none of the identifier columns {} are present; skipping filter.",
                self.file_name,
                self.get_entity_id_columns(),
            )
            return None

        before_count: int = len(self.df)
        id_series: Series[str] = self.df[candidate_column].astype(str).str.strip()
        filtered_df: DataFrame = self.df.loc[id_series.isin(normalized_filter)].copy()
        after_count: int = len(filtered_df)

        log_method = logger.info if after_count != before_count else logger.debug
        log_method(
            f"{self.file_name}: Filtered rows to {after_count}/{before_count} using {len(normalized_filter)} "
            f"identifier(s) on '{candidate_column}'."
        )

        self.df = filtered_df

        if after_count == 0:
            logger.info(
                "{}: No rows remain after applying the entity filter on '{}'.",
                self.file_name,
                candidate_column,
            )

        self.applied_entity_filter = normalized_filter
        return normalized_filter

    def filter_locations(self, locations: Collection[str] | None) -> frozenset[str]:
        """Filter processed rows by Location, or by another supported entity ID.

        Args:
            locations: Collection of location identifiers to retain.

        Returns:
            frozenset[str]: The normalized set of locations that were applied.
        """
        normalized_locations: frozenset[str] = self.normalize_locations(locations=locations)
        if not normalized_locations:
            return normalized_locations

        if self.applied_location_filter == normalized_locations:
            logger.debug("{}: Location filter already applied; skipping.", self.file_name)
            return normalized_locations

        if self.df.empty:
            logger.debug(
                "{}: DataFrame empty before location filtering; skipping.",
                self.file_name,
            )
            return normalized_locations

        identifier_column: str | None = (
            "Location"
            if "Location" in self.df.columns
            else next(
                (column for column in self.get_entity_id_columns() if column in self.df.columns),
                None,
            )
        )
        if identifier_column is None:
            logger.debug(
                "{}: Location filter provided but no supported identifier column is present; skipping filter.",
                self.file_name,
            )
            return normalized_locations

        before_count: int = len(self.df)
        location_series: Series[str] = self.df[identifier_column].astype(str).str.strip()
        filtered_df: DataFrame = self.df.loc[location_series.isin(normalized_locations)].copy()
        after_count: int = len(filtered_df)

        log_method = logger.info if after_count != before_count else logger.debug
        log_method(
            "{file_name}: Filtered rows to {after_count}/{before_count} using {location_count} locations on '{column}'.",
            file_name=self.file_name,
            after_count=after_count,
            before_count=before_count,
            location_count=len(normalized_locations),
            column=identifier_column,
        )

        self.df = filtered_df

        if after_count == 0:
            logger.info(
                "{}: No rows remain after filtering '{}'.",
                self.file_name,
                identifier_column,
            )

        self.applied_location_filter = normalized_locations
        return normalized_locations

    def add_common_columns(self, include_path_columns: bool | None = None) -> None:
        """Add all common columns by delegating to specific methods."""
        if include_path_columns is None:
            include_path_columns = self.include_path_columns
        self.add_basic_info_to_df(include_path_columns=include_path_columns)
        self.run_code_parts_to_df()
        self.additional_attributes_to_df()
        self.reorder_long_text_columns()

    def build_basic_info_payload(self) -> dict[str, str | NAType]:
        """Build the core metadata payload derived from the source file."""
        resolved_path: Path = self.resolved_file_path
        cwd_resolved: Path = Path.cwd().absolute()
        parent_path: Path = resolved_path.parent
        return {
            "internalName": self.name_parser.raw_run_code,
            "rel_path": self._relative_or_na(path=resolved_path, base=cwd_resolved),
            "path": str(resolved_path),
            "directory_path": str(parent_path),
            "rel_directory": self._relative_or_na(path=parent_path, base=cwd_resolved),
            "file": self.file_name,
        }

    def add_basic_info_to_df(self, include_path_columns: bool = True) -> None:
        """Add basic information columns to the DataFrame."""
        data: dict[str, str | NAType] = self.build_basic_info_payload()
        if not include_path_columns:
            data = {
                key: value for key, value in data.items() if key == "internalName" or key not in self.PATH_INFO_COLUMNS
            }
        logger.debug("{}: Adding basic info columns: {}", self.file_name, data)
        # Assign basic info columns as strings
        self.df = self.df.assign(**data).astype(dict.fromkeys(data, "string"))  # pyright: ignore[reportArgumentType]
        # Convert columns to 'category' dtype before ordering
        basic_info_columns = list(data.keys())
        self.df[basic_info_columns] = self.df[basic_info_columns].astype(dtype="category")
        self.order_categorical_columns(df=self.df, columns=basic_info_columns)
        logger.debug(
            "{}: Basic info columns added and converted to ordered categorical.",
            self.file_name,
        )

    def run_code_parts_to_df(self) -> None:
        """Extract and add R01, R02, etc., based on the run code."""
        run_code_keys = list(self.name_parser.run_code_parts.keys())
        logger.debug("{}: Run code keys: {}", self.file_name, run_code_keys)
        for key, value in self.name_parser.run_code_parts.items():
            self.df[key] = value
        # Convert run code parts to 'category' dtype before ordering
        self.df[run_code_keys] = self.df[run_code_keys].astype(dtype="category")
        self.order_categorical_columns(df=self.df, columns=run_code_keys)
        logger.debug(
            "{}: Run code parts added and converted to ordered categorical.",
            self.file_name,
        )

    def additional_attributes_to_df(self) -> None:
        """Extract and add TP, Duration, and AEP using the parser."""
        # Build the attributes dictionary conditionally
        attributes: dict[str, str | int | float | None] = {"trim_runcode": self.name_parser.trim_run_code}
        for attribute_name, component in (
            ("tp", self.name_parser.tp),
            ("duration", self.name_parser.duration),
            ("aep", self.name_parser.aep),
        ):
            if component is not None:
                attributes[f"{attribute_name}_text"] = component.text_repr
                attributes[f"{attribute_name}_numeric"] = component.numeric_value
        logger.debug("{}: Additional attributes to add: {}", self.file_name, attributes)

        # Assign attributes to DataFrame
        self.df = self.df.assign(**attributes)

        # Define the complete type mapping
        complete_type_mapping: dict[str, str] = {
            "trim_runcode": "string",
            "tp_text": "string",
            "duration_text": "string",
            "aep_text": "string",
            "tp_numeric": "Int32",
            "duration_numeric": "Int32",
            "aep_numeric": "float32",
        }

        # Create a dynamic dtype mapping based on present attributes
        dtype_mapping: dict[str, str] = {
            col: dtype for col, dtype in complete_type_mapping.items() if col in attributes
        }

        # Apply data types
        if dtype_mapping:
            try:
                self.df = self.df.astype(dtype=dtype_mapping)
                logger.debug(
                    "{}: Applied additional attributes datatype mapping: {}",
                    self.file_name,
                    dtype_mapping,
                )
            except (KeyError, ValueError, TypeError) as e:
                logger.error(f"{self.file_name}: Error applying additional attributes datatypes: {e}")
                raise

        # Convert the added columns to 'category' dtype before ordering
        category_columns = list(attributes.keys())
        existing_category_columns: list[str] = [col for col in category_columns if col in self.df.columns]
        self.df[existing_category_columns] = self.df[existing_category_columns].astype(dtype="category")
        self.order_categorical_columns(df=self.df, columns=existing_category_columns)
        logger.debug(
            "{}: Additional attributes converted to ordered categorical.",
            self.file_name,
        )

    def apply_output_transformations(self) -> None:
        """Apply output column transformations:
        - Checks if DataFrame is empty or if no output_columns are defined.
        - Applies data types as specified in output_columns.
        """
        if self.df.empty:
            logger.warning(f"{self.file_name}: DataFrame is empty, skipping datatype transformations.")
            return

        if not self.output_columns:
            logger.warning(f"{self.file_name}: No output_columns mapping for '{self.data_type}'.")
            return
        missing_columns: list[str] = [col for col in self.output_columns if col not in self.df.columns]
        if missing_columns:
            logger.warning(f"{self.file_name}: Missing columns in DataFrame: {missing_columns}")
        dtype_mapping: dict[str, str] = {
            col: dtype for col, dtype in self.output_columns.items() if col in self.df.columns
        }
        if not dtype_mapping:
            logger.debug(
                "{}: No matching columns found for output datatype mapping.",
                self.file_name,
            )
            return
        # Apply data types based on output_columns configuration
        try:
            self.df = self.df.astype(dtype_mapping)
            logger.debug(
                "{}: Applied output_columns datatype mapping: {}",
                self.file_name,
                dtype_mapping,
            )
        except (KeyError, ValueError, TypeError) as e:
            logger.error(f"{self.file_name}: Error applying output_columns datatypes: {e}")
            raise

    def discard_raw_dataframe(self) -> None:
        """Release raw rows, retaining source-location evidence for later snapshots."""
        if self.raw_df.empty:
            return
        if self.data_type in {"PO", "POMM"} and len(self.raw_df) > 1:
            start_column = 1 if self.data_type == "PO" else 2
            locations = {
                str(item).strip()
                for item in self.raw_df.iloc[1, start_column:].dropna()
                if str(item).strip() and str(item).strip().casefold() != "time"
            }
            existing = set(self.source_entity_presence.get("Location", []))
            self.source_entity_presence["Location"] = sorted(locations | existing)
        logger.debug("{}: Discarding raw_df with {} rows.", self.file_name, len(self.raw_df))
        self.raw_df = pd.DataFrame()

    def validate_data(self) -> bool:
        """Validate the processed data.
        By default, just checks if DataFrame is non-empty, but can be overridden by subclasses.

        Returns:
            bool: True if data is valid, False otherwise.
        """
        if self.df.empty:
            logger.warning(f"{self.file_name}: DataFrame is empty for file: {self.log_path}")
            return False
        if self.entity_filter and self.applied_entity_filter != self.normalize_locations(self.entity_filter):
            logger.error(
                "{}: Requested entity filter has not been applied to canonical IDs.",
                self.file_name,
            )
            return False
        return True

    def check_headers_match(self, test_headers: list[str]) -> bool:
        """Check if the CSV headers match the expected headers.

        Args:
            test_headers (list[str]): The headers from the CSV file.

        Returns:
            bool: True if headers match, False otherwise.
        """
        if self.columns_to_use:
            expected = list(self.columns_to_use.keys())
            got_set = set(test_headers)
            expected_set = set(expected)
            # First—ensure nothing is missing or extra:
            if got_set != expected_set:
                missing: set[str] = expected_set - got_set
                extra: set[str] = got_set - expected_set
                logger.error(
                    f"Error reading {self.file_name}, header mismatch. "
                    f"Missing columns: {sorted(missing)}; Extra columns: {sorted(extra)}."
                )
                return False
            # If the sets match but the order is different:
            if test_headers != expected:
                logger.warning(
                    f"{self.file_name}: column order differs. "
                    f"Expected {expected}, got {test_headers}. Proceeding by reordering."
                )
            else:
                logger.debug("Test headers matched expected columns_to_use in order.")
            return True
        if self.expected_in_header:
            if test_headers != self.expected_in_header:
                header_error: str = (
                    f"Error reading {self.file_name}, headers did not match expected_in_header format "
                    f"{self.expected_in_header}. Got {test_headers}"
                )
                logger.error(header_error)
                return False
            logger.debug("Test headers matched expected_in_header.")
            return True
        logger.warning(f"{self.file_name}: No headers to validate against.")
        return True

    def read_maximums_csv(self) -> ProcessorStatus:
        """Read a ``Maximums`` or ``ccA`` CSV into :attr:`self.df`.

        The helper uses the configuration on the processor instance to select
        the expected columns, loads the file and validates the header order
        before storing the DataFrame on the object.

        Returns:
            ProcessorStatus: ``ProcessorStatus.SUCCESS`` if the CSV was loaded
            successfully. ``ProcessorStatus.EMPTY_DATAFRAME`` signals a file
            without data, ``ProcessorStatus.HEADER_MISMATCH`` indicates the
            headers did not align with the configuration and
            ``ProcessorStatus.FAILURE`` captures read failures.
        """
        usecols: list[str] = list(self.columns_to_use.keys())
        dtype: dict[str, str] = {col: self.columns_to_use[col] for col in usecols}

        try:
            df: pd.DataFrame = pd.read_csv(
                filepath_or_buffer=self.file_path,
                usecols=usecols,
                header=0,
                dtype=dtype,
                skipinitialspace=True,
            )
            logger.debug("CSV file '{}' read successfully with {} rows.", self.file_name, len(df))
        except Exception as e:
            logger.exception(f"{self.file_name}: Failed to read CSV file '{self.log_path}': {e}")
            return ProcessorStatus.FAILURE

        if df.empty:
            logger.error(f"{self.file_name}: No data found in file: {self.log_path}")
            return ProcessorStatus.EMPTY_DATAFRAME

        # Validate headers
        if not self.check_headers_match(df.columns.tolist()):
            return ProcessorStatus.HEADER_MISMATCH

        self.df = df
        return ProcessorStatus.SUCCESS

    def apply_dtype_mapping(self, dtype_mapping: dict[str, str], context: str = "") -> None:
        """Apply dtype mapping to the DataFrame.

        Args:
            dtype_mapping (dict[str, str]): Mapping of column names to data types.
            context (str): Contextual information for logging.

        Raises:
            ProcessorError: If :meth:`pandas.DataFrame.astype` fails for any column.
        """
        try:
            self.df = self.df.astype(dtype=dtype_mapping)
            logger.debug(
                "{}: Applied dtype mapping in {}: {}",
                self.file_name,
                context,
                dtype_mapping,
            )
        except (KeyError, ValueError, TypeError) as e:
            msg: str = f"{self.file_name}: Error applying dtype mapping in {context}: {e}"
            logger.error(msg)
            raise ProcessorError(msg) from e

    def separate_metrics(self, metric_columns: dict[str, str], new_columns: dict[str, Any]) -> pd.DataFrame:
        """Separate metrics into distinct rows based on provided column mappings.

        Args:
            metric_columns (dict[str, str]): Mapping of original columns to new columns.
            new_columns (dict[str, Any]): Additional columns to add with default values.

        Returns:
            pd.DataFrame: Reshaped DataFrame.
        """
        reshaped_dfs: list[pd.DataFrame] = []
        for original, new in metric_columns.items():
            temp_df: pd.DataFrame = self.df[[original]].copy()
            temp_df = temp_df.rename(columns={original: new})
            for col, val in new_columns.items():
                temp_df[col] = val
            reshaped_dfs.append(temp_df)

        return pd.concat(reshaped_dfs, ignore_index=True)

    def order_categorical_columns(self, df: pd.DataFrame, columns: list[str]) -> None:
        """Convert specified columns to ordered categorical types with categories sorted alphabetically.

        Args:
            df (pd.DataFrame): The DataFrame containing the columns.
            columns (list[str]): List of column names to convert.
        """
        for col in columns:
            if df[col].dtype.name == "category" and not df[col].cat.ordered:
                sorted_categories: list[str] = sorted(df[col].cat.categories)
                df[col] = df[col].cat.set_categories(new_categories=sorted_categories, ordered=True)
                logger.debug("Column '{}' ordered alphabetically.", col)

    @staticmethod
    def _relative_or_na(path: Path, base: Path) -> str | NAType:
        """Return ``path`` relative to ``base`` or ``pd.NA`` if not possible."""
        try:
            return str(path.relative_to(base))
        except ValueError:
            logger.debug("Path %s is not under %s; storing NA for relative column.", path, base)
            return pd.NA
