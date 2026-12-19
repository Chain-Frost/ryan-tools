"""Coordinate a validated RFFE batch with one session and fresh output files."""

from pathlib import Path

import pandas as pd
import requests
from loguru import logger
from pandas import DataFrame

from ...functions.hydrology.rffe import Catchment


def save_df(df: DataFrame, path: Path) -> None:
    df.to_csv(path, index=False, mode="x")


def run_batch(inp: Path, out: Path) -> int:
    """Submit authorised locations. Return 1 on a failed request, retaining its evidence."""
    csv_fp = inp / "input_catchments.csv"
    df_in = pd.read_csv(csv_fp, dtype={"Catchment": str}, keep_default_na=False)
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
    if any((out / name).exists() or (out / name).is_symlink() for name in targets):
        msg = "Choose a fresh output directory"
        raise FileExistsError(msg)
    all_res: list[DataFrame] = []
    all_all: list[DataFrame] = []
    fails: list[dict[str, str]] = []

    with requests.Session() as sess:
        for idx, ct in enumerate(iterable=catchments, start=1):
            logger.info("[{}/{}] Processing '{}'", idx, len(catchments), ct.name)
            df_r, df_a, err = ct.process(session=sess, out_dir=out)
            if err:
                fails.append({"Catchment": ct.name, "Error": err})
                logger.warning("{}: {}", ct.name, err)
                continue
            if not df_r.empty:
                all_res.append(df_r)
            if not df_a.empty:
                all_all.append(df_a)

    if all_res:
        save_df(df=pd.concat(objs=all_res, ignore_index=True), path=out / "rffe_results.csv")
    if all_all:
        save_df(
            df=pd.concat(objs=all_all, ignore_index=True),
            path=out / "all_catchment_results.csv",
        )
    if fails:
        save_df(df=pd.DataFrame(data=fails), path=out / "failed_catchments.csv")
        logger.error("Completed with {} failure(s).", len(fails))
        return 1

    logger.info("All catchments processed successfully.")
    return 0
