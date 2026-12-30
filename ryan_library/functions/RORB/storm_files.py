"""TUFLOW rainfall CSV → single-pluviograph RORB DESIGN storm conversion.

The TUFLOW STEPPED rainfall convention assigns the depth at time t to the
preceding interval. RORB's first rainfall ordinate is the *first interval
after burst start*, not the zero-time placeholder.

References
----------
- RORB Version 6 User Manual (2010), §3.2 p.28 and Table 5-2 pp.56-57.
- RORBwin 6.52 release notes, §1.8 (2000-increment limit).
- TUFLOW Classic/HPC 2026.0 manual, §8.4.3.1.1.
"""

import csv
import math
import re
from dataclasses import dataclass
from decimal import Decimal
from itertools import pairwise
from pathlib import Path
from typing import Literal

from ryan_library.classes.tuflow_string_classes import TuflowStringParser
from ryan_library.functions.tuflow.tuflow_result_naming import validate_output_filename

from ._pyrorb import pyrorb_upgrade_error

TerminalZeroPolicy = Literal["auto", "keep", "drop"]

MAX_RORB_INCREMENTS = 2000
DEFAULT_RUN_INCREMENTS = 200  # RORBwin 6.52 default; may be too short for long routing tails.

_CSV_NAME_RE = re.compile(
    r"^(?P<catchment>.+?)_RF_(?P<aep>\d+(?:\.\d+)?)p(?P<duration>\d+)m\.csv$",
    re.IGNORECASE,
)
_TP_COLUMN_RE = re.compile(r"^TP(?P<digits>\d{1,2})(?:_|$)", re.IGNORECASE)
_AEP_RE = re.compile(r"^(?P<value>\d+(?:\.\d+)?)p$", re.IGNORECASE)
_PYRORB_TIME_HEADER = "time_hours"
_HOUR_HEADERS = {"time (hour)", "time (hours)", _PYRORB_TIME_HEADER}
_TIME_HEADER_RE = re.compile(r"time(?:\s*(?:\([^)]*\)|\[[^\]]*\])|_.+)?", re.IGNORECASE)
_PYRORB_DEPTH_HEADER_RE = re.compile(r"(?:catchment|subarea_.+)_mm", re.IGNORECASE)


class ConversionError(ValueError):
    """Invalid rainfall data or RORB storm configuration."""


@dataclass(frozen=True, slots=True)
class RainfallSeries:
    """Uniform interval depths in mm with the time-zero placeholder removed."""

    column_name: str
    timestep_hours: float
    values: tuple[float, ...]  # Actual interval depths, *excluding* TUFLOW time-zero placeholder.

    @property
    def depth_mm(self) -> float:
        """Return total storm rainfall in mm, including all retained intervals."""
        return math.fsum(self.values)


def normalise_aep(text: str) -> str:
    """Remove an all-zero decimal part from a TUFLOW AEP label.

    Parameters
    ----------
    text : str
        Percentage token ending in p.

    Returns
    -------
    str
        Label preserving leading zeros and any nonzero decimal part.

    Examples
    --------
    >>> from ryan_library.functions.RORB.storm_files import normalise_aep
    >>> normalise_aep("01.00p"), normalise_aep("0.5p")
    ('01p', '0.5p')
    """
    match = _AEP_RE.fullmatch(text.strip())
    if match is None:
        message = f"Invalid TUFLOW AEP: {text!r}"
        raise ConversionError(message)
    token = re.sub(r"\.0+$", "", match["value"])
    return f"{token}p"


def normalise_tp(text: str) -> str:
    """Extract a temporal pattern label from a rainfall column.

    Parameters
    ----------
    text : str
        Column starting with TP and one or two digits, optionally followed by an
        underscore and suffix.

    Returns
    -------
    str
        Canonical temporal pattern label.
    """
    match = _TP_COLUMN_RE.match(text.strip())
    if match is None:
        message = f"Expected TP## at the start of {text!r}."
        raise ConversionError(message)
    canonical = TuflowStringParser.normalize_tp_label(f"TP{match['digits']}")
    if canonical is None:
        message = f"Invalid temporal pattern: {text!r}."
        raise ConversionError(message)
    return canonical


def infer_output_details(csv_path: Path, column_name: str) -> tuple[str, str, str, str]:
    """Read storm identity from the filename and rainfall column.

    Parameters
    ----------
    csv_path : Path
        Source named like Basin_RF_01p060m.csv.
    column_name : str
        Column containing a leading temporal pattern label.

    Returns
    -------
    tuple
        Catchment, normalised AEP label, duration in minutes as an unpadded string and
        lowercase temporal pattern label.
    """
    match = _CSV_NAME_RE.fullmatch(csv_path.name)
    if match is None:
        message = f"Cannot infer filename from {csv_path.name!r}; use --output-name."
        raise ConversionError(message)
    return (
        match["catchment"],
        normalise_aep(f"{match['aep']}p"),
        str(int(match["duration"])),
        normalise_tp(column_name).lower(),
    )


def infer_model_name(csv_path: Path) -> str:
    """Find the nearest TUFLOW model name in a source path.

    Parameters
    ----------
    csv_path : Path
        Rainfall CSV path under a TUFLOW_<model> directory.

    Returns
    -------
    str
        Suffix after the first matching prefix when searching upwards.

    Raises
    ------
    ConversionError
        If no model name can be inferred.
    """
    for ancestor in (csv_path, *csv_path.parents):
        if ancestor.name.upper().startswith("TUFLOW_") and len(ancestor.name) > 7:
            return ancestor.name[7:]
    message = "Cannot infer the STM model name from a TUFLOW_* ancestor; set --model-name."
    raise ConversionError(message)


def _clean_cell(cell: str) -> str:
    return cell.strip().lstrip("\ufeff")


def _nominal_duration_hours(csv_path: Path) -> float | None:
    match = _CSV_NAME_RE.fullmatch(csv_path.name)
    return int(match["duration"]) / 60 if match is not None else None


def _read_csv_column(csv_path: Path, column_name: str) -> tuple[list[list[str]], int, int]:
    """Locate a requested rainfall column after optional TUFLOW metadata rows."""
    try:
        with csv_path.open(encoding="utf-8-sig", newline="") as stream:
            rows = [[_clean_cell(cell) for cell in row] for row in csv.reader(stream)]
    except OSError as exc:
        message = f"Could not read input CSV {csv_path}: {exc}"
        raise ConversionError(message) from exc

    header_positions = [index for index, row in enumerate(rows) if row and row[0].casefold() in _HOUR_HEADERS]
    if not header_positions:
        message = "No rainfall header beginning 'Time (hour)', 'Time (hours)' or 'Time_hours' was found."
        raise ConversionError(message)
    if len(header_positions) > 1:
        message = "Ambiguous rainfall time headers: found multiple header rows."
        raise ConversionError(message)
    header_pos = header_positions[0]
    header = rows[header_pos]
    if any(_TIME_HEADER_RE.fullmatch(name) for name in header[1:]):
        message = "Ambiguous rainfall time headers: expected a single time column."
        raise ConversionError(message)
    column_indices = [index for index, name in enumerate(header) if name.casefold() == column_name.casefold()]
    if not column_indices:
        message = f"Rainfall column {column_name!r} not found; available: {header[1:]}"
        raise ConversionError(message)
    if len(column_indices) != 1 or column_indices[0] == 0:
        message = f"Ambiguous or invalid rainfall column {column_name!r}."
        raise ConversionError(message)
    return rows, header_pos, column_indices[0]


def _validate_timestamps(times: list[float], depths: list[float], header_pos: int) -> float:
    """Validate time-zero placeholder and constant positive increment."""
    if len(times) < 2:
        message = "At least two timestamps are required for one rainfall interval."
        raise ConversionError(message)
    if not math.isclose(times[0], 0.0, abs_tol=1e-9):
        message = f"First TUFLOW rainfall timestamp must be zero; found {times[0]:g}."
        raise ConversionError(message)
    if not math.isclose(depths[0], 0.0, abs_tol=1e-12):
        message = "TUFLOW time-zero rainfall must be zero; it is not a RORB rainfall interval."
        raise ConversionError(message)
    timestep = times[1] - times[0]
    if timestep <= 0:
        message = "Rainfall times must increase."
        raise ConversionError(message)
    for line, (before, after) in enumerate(pairwise(times), start=header_pos + 3):
        if after <= before:
            message = f"Rainfall times must increase at CSV line {line}."
            raise ConversionError(message)
        if not math.isclose(after - before, timestep, rel_tol=1e-8, abs_tol=1e-9):
            message = f"Irregular rainfall timestep at CSV line {line}."
            raise ConversionError(message)
    return timestep


def _parse_csv_timesteps(
    rows: list[list[str]], header_pos: int, column_index: int
) -> tuple[list[float], list[float], float]:
    """Read mm-per-interval data and validate regular time intervals."""
    times: list[float] = []
    depths: list[float] = []
    for line, row in enumerate(rows[header_pos + 1 :], start=header_pos + 2):
        if not row or not any(row):
            continue
        if len(row) <= column_index or not row[0] or not row[column_index]:
            message = f"CSV line {line}: missing time or rainfall depth."
            raise ConversionError(message)
        try:
            time, depth = float(row[0]), float(row[column_index])
        except ValueError as exc:
            message = f"CSV line {line}: non-numeric time or depth."
            raise ConversionError(message) from exc
        if not math.isfinite(time) or not math.isfinite(depth):
            message = f"CSV line {line}: NaN/infinity is not allowed."
            raise ConversionError(message)
        if depth < 0:
            message = f"CSV line {line}: negative rainfall depth {depth:g} mm."
            raise ConversionError(message)
        times.append(time)
        depths.append(depth)

    timestep = _validate_timestamps(times, depths, header_pos)
    return times, depths, timestep


def _apply_terminal_zero_policy(
    csv_path: Path,
    times: list[float],
    depths: list[float],
    timestep: float,
    terminal_zero: TerminalZeroPolicy,
    *,
    pyrorb_export: bool,
) -> tuple[float, ...]:
    """Remove only the TUFLOW t=0 placeholder and a documented extra terminal zero."""
    interval_depths = depths[1:]
    duration = _nominal_duration_hours(csv_path)
    final_is_zero = interval_depths[-1] == 0 if pyrorb_export else math.isclose(interval_depths[-1], 0, abs_tol=1e-12)
    if terminal_zero == "drop":
        if not final_is_zero:
            message = "Cannot drop a non-zero terminal rainfall interval."
            raise ConversionError(message)
        interval_depths = interval_depths[:-1]
    elif terminal_zero == "auto" and duration is not None:
        if math.isclose(times[-1], duration + timestep, rel_tol=1e-8, abs_tol=1e-9):
            if not final_is_zero:
                message = "Extra terminal interval after named storm duration is non-zero."
                raise ConversionError(message)
            interval_depths = interval_depths[:-1]
        elif not math.isclose(times[-1], duration, rel_tol=1e-8, abs_tol=1e-9):
            message = (
                f"CSV duration {times[-1]:g} h differs from filename duration {duration:g} h; "
                "use --terminal-zero keep for an intentional extended series."
            )
            raise ConversionError(message)
    elif terminal_zero == "auto" and pyrorb_export and final_is_zero:
        message = (
            "Time_hours CSV ends with a zero and has no filename-defined storm duration. "
            "Confirm the event duration and use --terminal-zero keep or drop."
        )
        raise ConversionError(message)
    if not interval_depths:
        message = "No rainfall intervals remain after removing boundary placeholders."
        raise ConversionError(message)
    return tuple(interval_depths)


def read_rainfall_series(
    csv_path: Path,
    column_name: str,
    *,
    terminal_zero: TerminalZeroPolicy = "auto",
    gross_rainfall: bool = False,
) -> RainfallSeries:
    """Parse uniform rainfall increments for a RORB storm.

    Parameters
    ----------
    csv_path : Path
        Source CSV with times in hours, a time-zero anchor and interval depths in mm.
    column_name : str
        Rainfall column to read. For PyRORB Time_hours exports choose Catchment_mm or
        Subarea_<label>_mm.
    terminal_zero : {'auto', 'keep', 'drop'}, optional
        Retain or remove a final dry interval. Auto removes one zero only when the data
        extend one step past the filename duration.
    gross_rainfall : bool, optional
        Confirm gross rainfall from the source record before reading a Time_hours
        export.

    Returns
    -------
    RainfallSeries
        Step in hours and depths in mm for the preceding intervals. The time-zero
        placeholder is omitted and internal dry intervals remain.

    Raises
    ------
    ConversionError
        If the series is irregular, the requested boundary policy is invalid
        or the export lacks required gross rainfall confirmation.

    Notes
    -----
    For a Time_hours export ending dry without a filename duration, check
    the storm duration and explicitly choose keep or drop.
    """
    if terminal_zero not in {"auto", "keep", "drop"}:
        message = f"Unknown terminal zero policy: {terminal_zero!r}"
        raise ConversionError(message)
    rows, header_pos, column_index = _read_csv_column(csv_path, column_name)
    column = rows[header_pos][column_index]
    pyrorb_export = rows[header_pos][0].casefold() == _PYRORB_TIME_HEADER
    if pyrorb_export:
        if not gross_rainfall:
            message = (
                "Time_hours CSV requires confirmation of gross rainfall "
                "(gross_rainfall=True or --gross-rainfall). Verify the PyRORB export kind."
            )
            raise ConversionError(message)
        if not _PYRORB_DEPTH_HEADER_RE.fullmatch(column):
            message = "Time_hours CSV requires a PyRORB depth column (Catchment_mm or Subarea_<label>_mm)."
            raise ConversionError(message)
    times, depths, timestep = _parse_csv_timesteps(rows, header_pos, column_index)
    if pyrorb_export and (times[0] != 0 or depths[0] != 0):
        message = "Time_hours CSV requires an exact zero timestamp and depth in the anchor row."
        raise ConversionError(message)
    intervals = _apply_terminal_zero_policy(
        csv_path, times, depths, timestep, terminal_zero, pyrorb_export=pyrorb_export
    )
    return RainfallSeries(
        column_name=column,
        timestep_hours=timestep,
        values=intervals,
    )


def _format_number(value: float) -> str:
    return "0" if value == 0 else format(value, ".10g")


def build_stm(model_name: str, series: RainfallSeries, run_increments: int = DEFAULT_RUN_INCREMENTS) -> str:
    """Serialise a single-burst, single-pluviograph RORB DESIGN storm.

    Parameters
    ----------
    model_name : str
        Nonblank single-line storm identification of at most 68 characters.
    series : RainfallSeries
        Positive uniform time step in hours and finite nonnegative interval depths in
        mm, excluding the time-zero placeholder.
    run_increments : int, optional
        Total calculation steps from 1 to 2000, covering at least the rainfall. Allow
        enough additional steps to route the runoff tail.

    Returns
    -------
    str
        Direct-depth STM text for spatially uniform rainfall.

    Raises
    ------
    ConversionError
        If the inputs cannot be represented or the PyRORB writer is unavailable.

    Examples
    --------
    >>> from ryan_library.functions.RORB.storm_files import RainfallSeries, build_stm
    >>> storm = RainfallSeries("TP01", 0.5, (2.0, 0.0, 3.0))
    >>> storm.depth_mm, len(storm.values) * storm.timestep_hours
    (5.0, 1.5)
    >>> build_stm("Demo", storm, run_increments=2)
    Traceback (most recent call last):
        ...
    ryan_library.functions.RORB.storm_files.ConversionError: Run length (2) is shorter than rainfall (3 intervals); increase --run-increments and allow for the runoff tail.
    """
    if not model_name.strip() or "\n" in model_name or "\r" in model_name or len(model_name) > 68:
        message = "STM storm identification must be a non-empty single line of at most 68 characters."
        raise ConversionError(message)
    if not 1 <= run_increments <= MAX_RORB_INCREMENTS:
        message = f"RORB run increments must be 1-{MAX_RORB_INCREMENTS} (RORBwin 6.52)."
        raise ConversionError(message)
    if run_increments < len(series.values):
        message = (
            f"Run length ({run_increments}) is shorter than rainfall ({len(series.values)} intervals); "
            "increase --run-increments and allow for the runoff tail."
        )
        raise ConversionError(message)
    if not series.values or series.timestep_hours <= 0 or not math.isfinite(series.timestep_hours):
        message = "Rainfall series must have a positive finite timestep and at least one interval."
        raise ConversionError(message)
    if any(not math.isfinite(v) or v < 0 for v in series.values):
        message = "Rainfall series contains a negative or non-finite depth."
        raise ConversionError(message)
    dt = _format_number(series.timestep_hours)
    if series.timestep_hours.is_integer():
        dt = f"{series.timestep_hours:.1f}"
    try:
        from pyrorb.rorb_codec import serialize_direct_design_stm
        from pyrorb.rorb_model import DirectDepthStorm
    except ImportError as exc:
        upgrade = pyrorb_upgrade_error("direct-depth DESIGN STM export")
        raise ConversionError(str(upgrade)) from exc

    try:
        # Preserve the legacy ten-significant-digit tokens, not the binary float expansion.
        storm = DirectDepthStorm(
            title=model_name,
            timestep_hours=Decimal(dt),
            calculation_increments=run_increments,
            interval_depths_mm=tuple(Decimal(_format_number(value)) for value in series.values),
        )
        return serialize_direct_design_stm(storm).decode("utf-8")
    except ValueError as exc:
        raise ConversionError(str(exc)) from exc


def output_filename(csv_path: Path, column_name: str, *, override: str | None = None) -> str:
    """Construct a validated storm filename.

    Parameters
    ----------
    csv_path : Path
        Source CSV used to infer catchment, AEP and duration.
    column_name : str
        Rainfall column used to infer the temporal pattern.
    override : str or None, optional
        Explicit filename to use instead of inferring the storm identity.

    Returns
    -------
    str
        Validated filename including the STM extension.
    """
    if override is not None:
        name = override if override.lower().endswith(".stm") else f"{override}.stm"
    else:
        catchment, aep, duration, tp = infer_output_details(csv_path, column_name)
        name = f"Storm_{catchment}_{aep}_{duration}m_{tp}.stm"
    try:
        return validate_output_filename(name)
    except ValueError as exc:
        raise ConversionError(str(exc)) from exc


def validate_stm_output_path(path: Path, output_root: Path) -> None:
    """Verify physical containment before writing a storm.

    Parameters
    ----------
    path : Path
        Proposed file, which must not itself be a symbolic link.
    output_root : Path
        Permitted directory after resolving symbolic links and Windows junctions.

    Raises
    ------
    ConversionError
        If resolution fails, the destination escapes the root or the file is a link.
    """
    try:
        root_real = output_root.resolve()
        target_real = path.resolve()
        linked_file = path.is_symlink()
    except (OSError, RuntimeError) as exc:
        message = f"Cannot verify STM output path {path}: {exc}"
        raise ConversionError(message) from exc
    if not target_real.is_relative_to(root_real):
        message = f"STM output escapes configured output directory: {path} (target: {target_real})"
        raise ConversionError(message)
    if linked_file:
        message = f"STM output is a symbolic link and cannot be overwritten safely: {path}"
        raise ConversionError(message)


def write_stm(path: Path, content: str, *, overwrite: bool = False, output_root: Path | None = None) -> None:
    """Write a UTF-8 storm file and create missing parent directories.

    Parameters
    ----------
    path : Path
        Output storm file.
    content : str
        Serialised STM text.
    overwrite : bool, optional
        Replace an existing file. By default creation is exclusive.
    output_root : Path or None, optional
        If supplied, check containment before and after creating directories.

    Raises
    ------
    ConversionError
        If containment fails, the destination exists without overwrite permission
        or writing fails.
    """
    if output_root is not None:
        validate_stm_output_path(path, output_root)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        # Recheck after directory creation, immediately before the file is opened.
        if output_root is not None:
            validate_stm_output_path(path, output_root)
        with path.open("w" if overwrite else "x", encoding="utf-8", newline="\n") as stream:
            stream.write(content)
    except FileExistsError as exc:
        message = f"Output exists: {path}; pass --overwrite to replace it."
        raise ConversionError(message) from exc
    except OSError as exc:
        message = f"Could not write STM {path}: {exc}"
        raise ConversionError(message) from exc
