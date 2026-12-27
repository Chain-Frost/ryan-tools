# ryan_library/processors/tuflow/other_processors/POProcessor.py
"""Processor for TUFLOW point output (``*_PO.csv``) timeseries files."""

from __future__ import annotations

__lazy_modules__: list[str] = ["numpy", "pandas"]

from collections.abc import Callable, Collection, Iterable
from typing import ClassVar

import numpy as np
import pandas as pd
from loguru import logger
from pandas import DataFrame, Series

from ....functions.tuflow.sample_validity import (
    clean_hydraulic_samples,
    has_consistent_csv_widths,
    is_water_level_measurement,
)
from ..base_processor import BaseProcessor, DataValidationError


class POProcessor(BaseProcessor):
    """Load PO timeseries CSV files into a tidy DataFrame."""

    # A valid parsed file can be excluded entirely by a location filter.
    # Keep this separate from processing failures and from exported processors.
    filtered_empty: bool = False
    # Source header IDs, including locations whose samples are all rejected.
    source_locations: frozenset[str] = frozenset()
    # Source locations with at least one usable derived hydraulic value.
    usable_source_locations: frozenset[str] = frozenset()

    VALUE_COLUMNS: ClassVar[list[str]] = ["Time", "Location", "Type", "Value"]

    def filter_locations(self, locations: Collection[str] | None) -> frozenset[str]:
        """Preserve known, wholly rejected locations through public selection."""
        selected = super().filter_locations(locations)
        if not selected:
            return selected
        if self.df.empty:
            self.applied_location_filter = selected
            if selected & (self.source_locations - self.usable_source_locations):
                # Invalid samples were dropped during parsing, but the source
                # contained the location: INVALID/FAIL, not absent/SKIP.
                self.selected_unusable = True
                self.filtered_empty = False
                self.input_health = "INVALID"
            else:
                self.selected_unusable = False
                self.filtered_empty = True
            return selected

        self.selected_unusable = False
        if (
            self.applied_location_filter == selected
            and "AbsValue" in self.df.columns
            and not self.df["AbsValue"].notna().any()
        ):
            self.input_health = "INVALID"
        return selected

    _BATCH_CELLS: ClassVar[int] = 262_144

    def process(self, *, retain_raw: bool = True) -> None:
        """Parse the CSV, reshape it to long format, and add common columns."""
        logger.info(f"Starting processing of PO file: {self.log_path}")
        self.reset_processing_state()
        self._selected_source_present = False
        self._source_row_count = 0
        self.source_locations = frozenset()
        self.usable_source_locations = frozenset()

        try:
            if self.entity_filter and not retain_raw:
                # The C parser can silently truncate surplus fields at a
                # chunk boundary. Check logical records before reading batches.
                if not has_consistent_csv_widths(self.file_path):
                    self.input_health = "INVALID"
                    logger.warning("{}: Could not validate CSV record widths.", self.file_name)
                    return
                with pd.read_csv(self.file_path, header=None, dtype=str, iterator=True) as reader:
                    header = reader.get_chunk(2)
                    self.raw_df = header
                    size = max(1, self._BATCH_CELLS // len(header.columns))
                    tidy_df = self._parse_point_output(
                        header,
                        batches=self._remaining_rows(reader.get_chunk, size),
                    )
            else:
                raw_df: DataFrame = pd.read_csv(self.file_path, header=None, dtype=str)
                if raw_df.isna().any().any() and not has_consistent_csv_widths(self.file_path):
                    self.input_health = "INVALID"
                    logger.warning("{}: CSV record widths are inconsistent; processing failed.", self.file_name)
                    return
                # Parsing does not mutate the input table. Retain it once for diagnostics.
                self.raw_df = raw_df
                tidy_df = self._parse_point_output(raw_df=raw_df)
        except StopIteration:
            self.input_health = "INVALID"
            logger.warning("{}: PO file has no sample rows.", self.file_name)
            return
        except Exception as exc:  # pragma: no cover - IO errors handled here
            logger.exception(f"{self.file_name}: Failed to read CSV file: {exc}")
            self.input_health = "IO_FAILURE"
            self.df = pd.DataFrame()
            return

        if tidy_df.empty:
            self.df = tidy_df
            if self._source_row_count and self.entity_filter:
                # Valid source rows existed but none survived selection. Keep
                # the same empty derived schema and failure/skip distinction
                # as filtering the original fully expanded table.
                self.df["AbsValue"] = self.df["Value"].abs()
                self.applied_entity_filter = self.normalize_locations(self.entity_filter)
                if self._selected_source_present:
                    self.input_health = "INVALID"
                    logger.warning("{}: Selected PO locations contain no usable samples.", self.file_name)
                else:
                    self.filtered_empty = True
                    logger.info("{}: No requested PO locations found; skipping file.", self.file_name)
                return
            # An all-rejected but structurally readable file can still have
            # a genuinely absent selection. Malformed inputs have no source IDs.
            if (
                self.entity_filter
                and self.source_locations
                and self.entity_filter.isdisjoint(self.source_locations)
                and has_consistent_csv_widths(self.file_path)
            ):
                self.applied_entity_filter = self.entity_filter
                self.filtered_empty = True
                logger.info("{}: No requested PO locations found; skipping file.", self.file_name)
                return
            logger.warning(f"{self.file_name}: No point output values found after processing.")
            self.input_health = "INVALID"
            return

        self.df = tidy_df
        self.df["AbsValue"] = self.df["Value"].abs()
        # Preserve raw TUFLOW level values and row counts for source/split parity,
        # but prevent the -99999 dry marker from contributing to derived extrema.
        level_types: set[str] = {
            str(name) for name in self.df["Type"].unique() if is_water_level_measurement(str(name))
        }
        levels = self.df["Type"].isin(level_types)
        dry = levels & self.df["Value"].eq(-99999).fillna(False)
        self.df.loc[dry, "AbsValue"] = float("nan")

        # Determine usability before direct/collection selection. A valid
        # location removed by an earlier filter is not rejected source data.
        usable_labels: list[object] = self.df.loc[self.df["AbsValue"].notna(), "Location"].unique().tolist()
        self.usable_source_locations |= frozenset(str(label).strip() for label in usable_labels if str(label).strip())

        self.apply_entity_filter()
        if self.applied_entity_filter and self.df.empty:
            if self._selected_source_present:
                # Present but wholly rejected is a file failure, not no-match.
                self.input_health = "INVALID"
                logger.warning("{}: Selected PO locations contain no usable samples.", self.file_name)
            else:
                self.filtered_empty = True
                logger.info("{}: No requested PO locations found; skipping file.", self.file_name)
            return
        if not self.df["AbsValue"].notna().any():
            self.input_health = "INVALID"
        self.add_common_columns()
        self.apply_output_transformations()

        if not self.validate_data():
            logger.error(f"{self.file_name}: Data validation failed.")
            self.input_health = "INVALID"
            self.df = pd.DataFrame()
            return

        self.processed = True
        if self.input_health in {"INVALID", "IO_FAILURE", "INCOMPLETE"}:
            logger.error("{}: PO input completed parsing but failed data validation.", self.log_path)
        else:
            logger.info("Completed processing of PO file: {}", self.log_path)

    @staticmethod
    def _remaining_rows(get_chunk: Callable[[int], DataFrame], size: int) -> Iterable[DataFrame]:
        while True:
            try:
                yield get_chunk(size)
            except StopIteration:
                return

    def _parse_point_output(self, raw_df: pd.DataFrame, *, batches: Iterable[DataFrame] | None = None) -> pd.DataFrame:
        """Convert source columns to long rows, retaining whole-file health evidence."""
        self._source_row_count = 0
        self._selected_source_present = False
        if raw_df.empty:
            logger.error(f"{self.file_name}: CSV file is empty.")
            return pd.DataFrame(columns=self.VALUE_COLUMNS)

        if raw_df.shape[1] < 2 or len(raw_df) < (3 if batches is None else 2):
            logger.error(f"{self.file_name}: CSV file does not contain the expected header or data rows.")
            return pd.DataFrame(columns=self.VALUE_COLUMNS)

        trimmed: DataFrame = raw_df.iloc[:, 1:]
        measurement_row: Series = trimmed.iloc[0].fillna("")
        location_row: Series = trimmed.iloc[1].fillna("")
        if measurement_row.empty or location_row.empty:
            logger.error(f"{self.file_name}: Missing measurement or location headers.")
            return pd.DataFrame(columns=self.VALUE_COLUMNS)

        time_idx: int | None = self._locate_time_column(measurement_row=measurement_row, location_row=location_row)
        if time_idx is None:
            logger.error(f"{self.file_name}: Unable to locate a time column in the CSV header.")
            return pd.DataFrame(columns=self.VALUE_COLUMNS)

        try:
            self._record_time_header_unit(str(measurement_row.iloc[time_idx]), str(location_row.iloc[time_idx]))
        except DataValidationError as exc:
            logger.error("{}: Invalid time declaration: {}", self.file_name, exc)
            return pd.DataFrame(columns=self.VALUE_COLUMNS)

        tidy_frames: list[pd.DataFrame] = []
        source_locations: set[str] = set()
        usable_locations: set[str] = set()
        selection = self.normalize_locations(self.entity_filter)
        omitted_counts: dict[str, int] = {}
        kinds: dict[int, set[str]] = {}
        populated: set[int] = set()
        last_time: float | None = None
        for batch in (raw_df.iloc[2:],) if batches is None else batches:
            data_rows = batch.iloc[:, 1:]
            time_values = pd.to_numeric(data_rows.iloc[:, time_idx], errors="coerce")
            if not np.isfinite(time_values.to_numpy(dtype="float64", na_value=np.nan)).all():
                self._source_row_count = 0
                logger.error("{}: PO timestamps contain invalid or nonfinite values.", self.file_name)
                return pd.DataFrame(columns=self.VALUE_COLUMNS)
            if (time_values.diff().iloc[1:] <= 0).any() or (
                last_time is not None and float(time_values.iloc[0]) <= last_time
            ):
                self._source_row_count = 0
                logger.error("{}: PO timestamps must increase strictly without duplicates.", self.file_name)
                return pd.DataFrame(columns=self.VALUE_COLUMNS)
            time_values = time_values.astype("float64")
            last_time = float(time_values.iloc[-1])

            for idx, (measurement, location) in enumerate(zip(measurement_row, location_row, strict=True)):
                measurement_text: str = str(measurement).strip()
                location_text: str = str(location).strip()

                if idx == time_idx:
                    continue
                if not measurement_text or not location_text:
                    continue

                source_locations.add(location_text)
                if location_text in selection:
                    self._selected_source_present = True

                values, rejected = clean_hydraulic_samples(data_rows.iloc[:, idx], measurement=measurement_text)
                is_level = is_water_level_measurement(measurement_text)
                if is_level and rejected.get("no_data"):
                    source_values = pd.to_numeric(data_rows.iloc[:, idx], errors="coerce")
                    # A dry-level sentinel remains in the raw Value column for
                    # exact source provenance; derived AbsValue is masked later.
                    values = values.mask(source_values.eq(-99999).fillna(False), -99999)
                self.record_rejections(rejected)
                if selection:
                    # Include all-rejected slices of otherwise usable columns in
                    # numeric promotion, but never retain their underlying arrays.
                    kinds.setdefault(idx, set()).add(str(values.dtype))
                valid = values.dropna()
                if valid.empty:
                    logger.debug(
                        "Skipping column '{}'/'{}' because it contains only NaN values.", measurement, location
                    )
                    continue

                self._source_row_count += len(valid)
                if not is_level or valid.ne(-99999).any():
                    usable_locations.add(location_text)
                if selection:
                    populated.add(idx)
                    if location_text not in selection:
                        omitted_counts[location_text] = omitted_counts.get(location_text, 0) + len(valid)
                        continue

                tidy_frames.append(
                    pd.DataFrame(
                        {
                            "Time": time_values.loc[valid.index],
                            "Location": location_text,
                            "Type": measurement_text,
                            "Value": valid,
                        }
                    )
                )

        dtype_samples = [
            pd.Series([0], dtype=kind) for kind in sorted({kind for idx in populated for kind in kinds[idx]})
        ]
        self.source_locations = frozenset(source_locations)
        self.usable_source_locations = frozenset(usable_locations)
        if not tidy_frames:
            if omitted_counts:
                # Match the dtypes of a fully parsed but subsequently empty
                # selection, including pandas' inferred text dtype.
                sample_values = pd.concat(dtype_samples, ignore_index=True)
                return pd.DataFrame(
                    {"Time": [0.0], "Location": [""], "Type": [""], "Value": sample_values.iloc[:1]}
                ).iloc[:0]
            logger.warning("{}: No measurement columns were parsed from the CSV.", self.file_name)
            return pd.DataFrame(columns=self.VALUE_COLUMNS)

        combined: DataFrame = pd.concat(tidy_frames, ignore_index=True)
        combined = combined[self.VALUE_COLUMNS]
        combined = combined.sort_values(by=["Location", "Type", "Time"]).reset_index(drop=True)
        if dtype_samples and (omitted_counts or len(dtype_samples) > 1):
            combined["Value"] = combined["Value"].astype(pd.concat(dtype_samples, ignore_index=True).dtype)
        if omitted_counts:
            # The public filtered processor historically retains the row
            # positions of the fully sorted table. Every omitted location is
            # a complete sort-key block, so recover its offset without rows.
            offset = 0
            offsets: dict[str, int] = {}
            for location in sorted(source_locations):
                offsets[location] = offset
                offset += omitted_counts.get(location, 0)
            combined.index = pd.Index(
                combined.index.to_numpy(dtype="int64") + combined["Location"].map(offsets).to_numpy(dtype="int64")
            )
        return combined

    @staticmethod
    def _locate_time_column(measurement_row: pd.Series, location_row: pd.Series) -> int | None:
        """Locate the index of the time column using header metadata."""
        for idx, label in enumerate(location_row):
            if str(label).strip().lower() in {"time", "time (h)", "time(h)"}:
                return idx

        for idx, label in enumerate(measurement_row):
            if str(label).strip().lower() == "time":
                return idx

        return None
