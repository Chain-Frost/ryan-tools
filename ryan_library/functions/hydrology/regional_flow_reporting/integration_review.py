"""Read the integration inventory and held traces without promoting them to flows."""

from pathlib import Path
from typing import cast

from .report import Cell, Sheet, decode_json, obj, sha, valid_hash

INVENTORY_COLUMNS = ("method_family", "method", "status", "rainfall_basis", "reason")
HELD_COLUMNS = (
    "catchment_id",
    "method_family",
    "method",
    "source_event_kind",
    "source_event_value",
    "source_ari_years",
    "nominal_aep_percent",
    "aep_percent",
    "flow_m3s",
    "status",
    "reason",
    "warnings",
    "source",
    "source_trace_sha256",
    "source_trace_path",
    "source_trace_record",
)


def objects(value: object) -> list[dict[str, object]]:
    """Require a JSON array of integration review records.

    Parameters
    ----------
    value : object
        Decoded JSON value.

    Returns
    -------
    list of dict
        Records in source order.

    Raises
    ------
    ValueError
        Input is not an array of objects.
    """
    if not isinstance(value, list):
        msg = "Expected integration review records"
        raise ValueError(msg)
    return [obj(item, "integration record") for item in cast(list[object], value)]


def cell(value: object) -> Cell:
    """Keep a scalar integration review value for display.

    Parameters
    ----------
    value : object
        Decoded source value.

    Returns
    -------
    str, int, float, bool or None
        Original scalar, with None displayed as a blank cell.

    Raises
    ------
    ValueError
        Input is not a supported report scalar.
    """
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    msg = "Invalid integration review cell"
    raise ValueError(msg)


def review_sheets(path: Path, manifest_sha256: str) -> tuple[tuple[Sheet, ...], str]:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Load the bound method inventory and held screening traces for review.

    Parameters
    ----------
    path : pathlib.Path
        Integration review JSON in the regional-common-results-v1 schema,
        beside the associated trace files.
    manifest_sha256 : str
        Expected SHA-256 of the original native run manifest bytes.

    Returns
    -------
    tuple
        Method inventory sheet, optionally followed by the held screening
        sheet, plus the SHA-256 of the integration review JSON as read.
        Rows retain source order. The held sheet preserves source event labels,
        ARI in years when supplied, nominal AEP in percent and trace pointers.
        Annual AEP and peak flow cells are blank for held screening rows.

    Raises
    ------
    ValueError
        Invalid schema or source binding, duplicate or unsupported inventory
        entries, a held numerical result, or an invalid trace pointer or digest.
    OSError
        Integration review JSON or associated trace cannot be read.

    Notes
    -----
    For ARR1987 batch screening the trace pointer includes a one-based record
    number. Other held records point to a per-record trace file. The report
    checks trace paths and exact file digests. Held or unsupported methods
    carry screening evidence for engineering review.

    References
    ----------
    The regional integration workflow and report are described in
    docs/REGIONAL_HYDROLOGY.md.

    Examples
    --------
    >>> from tempfile import TemporaryDirectory
    >>> digest = "a" * 64
    >>> with TemporaryDirectory() as directory:
    ...     artifact = Path(directory) / "review.json"
    ...     payload = (
    ...         '{"schema":"regional-common-results-v1",'
    ...         '"engineering_status":"REVIEW_ONLY_NO_DESIGN_ACCEPTANCE",'
    ...         f'"native_run_manifest_sha256":"{digest}",'
    ...         '"method_inventory":[],"held_screening_records":[]}'
    ...     )
    ...     _ = artifact.write_text(payload, encoding="utf-8")
    ...     sheets, artifact_digest = review_sheets(artifact, digest)
    >>> ([sheet.name for sheet in sheets], artifact_digest == sha(payload.encode()))
    (['Method inventory'], True)
    """
    raw = path.read_bytes()
    payload = obj(decode_json(raw), "integration review")
    if (
        payload.get("schema") != "regional-common-results-v1"
        or payload.get("engineering_status") != "REVIEW_ONLY_NO_DESIGN_ACCEPTANCE"
        or payload.get("native_run_manifest_sha256") != manifest_sha256
    ):
        msg = "Integration review source binding mismatch"
        raise ValueError(msg)
    inventory = objects(payload.get("method_inventory"))
    methods: dict[str, str] = {}
    for row in inventory:
        if set(row) != set(INVENTORY_COLUMNS) or any(not isinstance(v, str) or not v for v in row.values()):
            msg = "Invalid method inventory"
            raise ValueError(msg)
        method = str(row["method"])
        status = str(row["status"])
        if method in methods or status not in {"HELD", "UNSUPPORTED", "REVIEW_CALCULATION", "REVIEW_IMPORT"}:
            msg = "Duplicate or invalid method inventory"
            raise ValueError(msg)
        methods[method] = status
    sheets = [
        Sheet(
            "Method inventory",
            "Requested methods; held or unsupported entries have no authorised numerical result.",
            INVENTORY_COLUMNS,
            tuple(tuple(cell(row[key]) for key in INVENTORY_COLUMNS) for row in inventory),
        )
    ]
    held = objects(payload.get("held_screening_records"))
    if held:
        rows: list[tuple[Cell, ...]] = []
        for index, row in enumerate(held, 1):
            method = str(row["method_id"])
            if methods.get(method) not in {"HELD", "UNSUPPORTED"} or any(
                row[key] is not None for key in ("annual_aep_percent", "peak_flow_m3s", "lower_m3s", "upper_m3s")
            ):
                msg = "Held review must not report a numerical result"
                raise ValueError(msg)
            relative = str(row["source_trace_path"])
            batch_record = row.get("source_trace_record")
            if relative == "arr1987_screening.json":
                if row["method_family"] != "arr1987" or type(batch_record) is not int or batch_record < 1:
                    msg = "Invalid ARR1987 batch record pointer"
                    raise ValueError(msg)
            elif relative != f"screening_traces/{index:04d}.json" or batch_record is not None:
                msg = "Invalid held review trace pointer"
                raise ValueError(msg)
            actual = path.parent / relative
            if actual.is_symlink() or sha(actual.read_bytes()) != valid_hash(row["source_trace_sha256"]):
                msg = "Held review trace hash mismatch"
                raise ValueError(msg)
            rows.append(
                (
                    cell(row["catchment_id"]),
                    cell(row["method_family"]),
                    method,
                    cell(row["source_event_kind"]),
                    cell(row["source_event_value"]),
                    cell(row["source_ari_years"]),
                    cell(row["nominal_aep_percent"]),
                    None,
                    None,
                    cell(row["status"]),
                    cell(row["reason"]),
                    cell(row["warnings"]),
                    cell(row["methodology_reference"]),
                    cell(row["source_trace_sha256"]),
                    relative,
                    cell(batch_record),
                )
            )
        sheets.append(
            Sheet(
                "Held screening",
                "Original source events; annual AEP and peak flow intentionally blank.",
                HELD_COLUMNS,
                tuple(rows),
            )
        )
    return tuple(sheets), sha(raw)
