"""Coordinate a validated RFFE batch with one session and fresh output files."""

import hashlib
import json
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path

import pandas as pd
import requests
from loguru import logger
from pandas import DataFrame

from ...functions.hydrology.rffe import REQUEST_FAILED, RFFE_URL, Catchment
from ...functions.versioning import get_tools_version


def save_df(df: DataFrame, path: Path) -> None:
    df.to_csv(path, index=False, mode="x")


def _file_hash(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _preflight(inp: Path, out: Path, include_evidence: bool) -> tuple[list[Catchment], bytes | None, Path]:
    """Validate the whole batch and check names before the first request."""
    csv_fp = inp / "input_catchments.csv"
    data = csv_fp.read_bytes() if include_evidence else None
    df_in = pd.read_csv(BytesIO(data) if data is not None else csv_fp, dtype={"Catchment": str}, keep_default_na=False)
    out.mkdir(parents=True, exist_ok=True)
    catchments: list[Catchment] = [
        Catchment.from_record(rec=rec, idx=idx)
        for idx, rec in enumerate(iterable=df_in.to_dict(orient="records"), start=1)
    ]

    names = {ct.name.casefold() for ct in catchments}
    if not names or len(names) != len(catchments):
        msg = "Empty batch or duplicate catchment names"
        raise ValueError(msg)
    targets = [
        "rffe_results.csv",
        "all_catchment_results.csv",
        "failed_catchments.csv",
        *(f"{ct.name}_rffe.txt" for ct in catchments),
    ]
    receipt = out / "rffe_evidence.json"
    if include_evidence:
        targets.append(receipt.name)
    if any((out / name).exists() or (out / name).is_symlink() for name in targets):
        msg = "Choose a fresh output directory"
        raise FileExistsError(msg)
    return catchments, data, receipt


def _save_tables(out: Path, all_res: list[DataFrame], all_all: list[DataFrame], fails: list[dict[str, str]]) -> None:
    if all_res:
        save_df(df=pd.concat(objs=all_res, ignore_index=True), path=out / "rffe_results.csv")
    if all_all:
        save_df(
            df=pd.concat(objs=all_all, ignore_index=True),
            path=out / "all_catchment_results.csv",
        )
    if fails:
        save_df(df=pd.DataFrame(data=fails), path=out / "failed_catchments.csv")


def run_batch(inp: Path, out: Path, *, include_evidence: bool = False) -> int:
    """Submit authorised locations. Return 1 if any catchment fails.

    Set include_evidence=True to retain the input digest, submitted fields,
    per-request UTC bounds, outcome and saved file hashes in rffe_evidence.json.
    This sensitive file includes location data. It is a local processing record.
    It cannot establish the provider model, suitability or live acceptance.
    """
    catchments, data, receipt = _preflight(inp, out, include_evidence)
    all_res: list[DataFrame] = []
    all_all: list[DataFrame] = []
    fails: list[dict[str, str]] = []

    attempts: list[dict[str, object]] = []
    with requests.Session() as sess:
        for idx, ct in enumerate(iterable=catchments, start=1):
            logger.info("[{}/{}] Processing '{}'", idx, len(catchments), ct.name)
            started = datetime.now(UTC) if include_evidence else None
            df_r, df_a, err = ct.process(session=sess, out_dir=out)
            if started is not None:
                raw = out / f"{ct.name}_rffe.txt"
                attempts.append(
                    {
                        "catchment": ct.name,
                        "payload": ct.payload(),
                        "started_utc": started.isoformat(),
                        "finished_utc": datetime.now(UTC).isoformat(),
                        "error": err,
                        "raw_file": raw.name if err != REQUEST_FAILED else None,
                        "raw_sha256": _file_hash(raw) if err != REQUEST_FAILED else None,
                        "result_rows": len(df_r),
                        "detail_rows": len(df_a),
                    }
                )
            if err:
                fails.append({"Catchment": ct.name, "Error": err})
                logger.warning("{}: {}", ct.name, err)
                continue
            if not df_r.empty:
                all_res.append(df_r)
            if not df_a.empty:
                all_all.append(df_a)

    _save_tables(out, all_res, all_all, fails)
    if data is not None:
        outputs = {
            name: _file_hash(out / name)
            for name, written in (
                ("rffe_results.csv", all_res),
                ("all_catchment_results.csv", all_all),
                ("failed_catchments.csv", fails),
            )
            if written
        }
        record = {
            "schema": "rffe-evidence-v1",
            "url": RFFE_URL,
            "ryan_tools": get_tools_version(),
            "input_sha256": hashlib.sha256(data).hexdigest(),
            "attempts": attempts,
            "csv_sha256": outputs,
            "failures": len(fails),
        }
        encoded = json.dumps(record, indent=2, allow_nan=False) + "\n"
        with receipt.open("x", encoding="utf-8") as stream:
            stream.write(encoded)
    if fails:
        logger.error("Completed with {} failure(s).", len(fails))
        return 1

    logger.info("All catchments processed successfully.")
    return 0
