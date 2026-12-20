# ryan_library/processors/tuflow/timeseries_1d/CFProcessor.py
"""Processor for TUFLOW channel flow regime (``_1d_CF``) time series."""

from __future__ import annotations

__lazy_modules__: list[str] = ["pandas"]

import pandas as pd
from typing_extensions import override

from ..base_processor import ProcessorStatus
from ..timeseries_processor import TimeSeriesProcessor


class CFProcessor(TimeSeriesProcessor):
    """Process ``_CF`` CSV exports using the shared timeseries pipeline."""

    @override
    def process(self) -> None:
        """Process a ``_CF`` CSV using the shared timeseries pipeline."""
        self._process_timeseries_pipeline(data_type="CF")

    @override
    def process_timeseries_raw_dataframe(self) -> ProcessorStatus:
        """Normalise the melted channel flow regime DataFrame."""
        return self._normalise_value_dataframe(value_column="CF")

    @override
    def _clean_column_names(self, columns: pd.Index, data_type: str) -> list[str]:
        """Normalise channel flow regime headers, which use the ``F`` prefix."""
        return super()._clean_column_names(columns=columns, data_type="F")

    @override
    def _apply_final_transformations(self, data_type: str) -> None:
        """Keep flow regime codes as strings and time numeric."""
        self.apply_dtype_mapping(
            dtype_mapping={"Time": "float64", "CF": "string"},
            context="final_transformations_cf",
        )
