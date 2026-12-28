"""Apply one method selection and event set across a regional comparison batch."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from math import isfinite
from pathlib import Path

from ryan_hydrology.functions.hydrology.regional_methods import (
    Inputs,
    Mode,
    Outcome,
    Region,
    _compare_methods,  # pyright: ignore[reportPrivateUsage]
    _PilbaraRuns,  # pyright: ignore[reportPrivateUsage]
    suggest_methods,
    validate_selection,
)

from ...functions.hydrology.event_frequency import Basis
from ...functions.hydrology.kimberley_screening import Rainfall
from ...functions.hydrology.regional_flow.methods import ARIS
from .regional_flow_workflow import CatchmentColumn, read_catchments, write_rows


@dataclass(frozen=True)
class BatchSite:
    inputs: Inputs
    regions: Sequence[Region]
    kimberley_rainfall: tuple[Rainfall, ...] = ()


@dataclass(frozen=True)
class BatchRow:
    catchment_id: str
    ari_years: int
    method: str
    outcome: Outcome | None
    error: str = ""

    @property
    def flow_m3s(self) -> float | None:
        return self.outcome.result.flow_m3s if self.outcome and self.outcome.result else None

    def summary(self) -> dict[str, object]:
        item = self.outcome.suggestion if self.outcome else None
        result = self.outcome.result if self.outcome else None
        return {
            "catchment_id": self.catchment_id,
            "source_ari_years": self.ari_years,
            "method": self.method,
            "category": item.category if item else "",
            "region": item.region.name if item else "",
            "distance_km": item.region.distance_km if item else None,
            "region_source": item.region.source if item else "",
            "state": self.outcome.state if self.outcome else "error",
            "flow_m3s": self.flow_m3s,
            "reason": self.error or (self.outcome.reason if self.outcome else ""),
            "status": result.status if result else "",
            "warnings": " | ".join(result.warnings) if result else "",
        }


def pilbara_sites(path: Path, *, columns: Mapping[str, CatchmentColumn] | None = None) -> list[BatchSite]:
    """Read reviewed Pilbara sites with the optional alternate columns accepted by read_catchments."""
    return [
        BatchSite(
            Inputs(c.identifier, pilbara_site=c),
            (
                Region(
                    "flavell_pilbara", c.values.get("region_evidence", "").strip() or "Missing regional evidence", True
                ),
            ),
        )
        for c in read_catchments(path, columns=columns)
    ]


def _for_event(site: BatchSite, method: str, ari: int) -> Inputs:
    data = site.inputs
    if method.startswith("FLAVELL_KIMBERLEY_") and site.kimberley_rainfall and data.kimberley:
        matches = [r for r in site.kimberley_rainfall if r.ari_years == ari]
        if len(matches) > 1 or data.kimberley.rainfall is not None:
            msg = "Ambiguous Kimberley event rainfall"
            raise ValueError(msg)
        return replace(data, kimberley=replace(data.kimberley, rainfall=matches[0] if matches else None))
    return data


@dataclass(frozen=True)
class AnnualPoint:
    """External annual probability (%), peak (m³/s) and provenance, e.g. a reviewed RFFE result."""

    catchment_id: str
    method: str
    aep_percent: float
    flow_m3s: float
    reference: str


def project_rffe_points(project: Path) -> tuple[AnnualPoint, ...]:
    """Load reviewed RFFE estimates from a completed regional project for comparison.

    Parameters
    ----------
    project : Path
        Output directory returned by regional_hydrology_workflow.run_project.

    Returns
    -------
    tuple of AnnualPoint
        Imported peaks in m³/s on their original annual percent axis. The
        reference identifies the sealed source row, including interval limits.
        Missing and held events remain in the project and produce no chart point.

    Raises
    ------
    ValueError
        Inconsistent evidence or mismatch between common and native records.
    OSError
        Required project files cannot be read.
    """
    from . import regional_hydrology_workflow as workflow

    manifest = workflow.read_json(project / "integration_manifest.json")
    hashes = workflow.object_value(manifest.get("outputs"))
    if (
        manifest.get("schema") != workflow.CONFIG_VERSION
        or manifest.get("engineering_status") != "REVIEW_ONLY_NO_DESIGN_ACCEPTANCE"
    ):
        msg = "Expected a completed review project"
        raise ValueError(msg)
    run = project / "native_run"
    for name in ("common_results.json", "native_run/run_manifest.json"):
        path = project / name
        if path.is_symlink() or workflow.digest(path) != hashes.get(name):
            msg = f"Project evidence mismatch: {name}"
            raise ValueError(msg)
    common = workflow.read_json(project / "common_results.json")
    records = workflow.common_rows(run, workflow.geometry_holds(run / "catchments.csv"))
    if (
        common.get("schema") != workflow.RESULT_VERSION
        or common.get("project_id") != manifest.get("project_id")
        or common.get("native_run_manifest_sha256") != hashes["native_run/run_manifest.json"]
        or common.get("records") != records
    ):
        msg = "Project and native comparison records differ"
        raise ValueError(msg)
    return tuple(
        AnnualPoint(
            str(row["catchment_id"]),
            "ARR_RFFE",
            float(str(row["annual_aep_percent"])),
            float(str(row["peak_flow_m3s"])),
            f"{row['methodology_reference']} | flow_comparison.csv row {row['source_record']} sha256={row['source_flow_csv_sha256']}",
        )
        for row in records
        if row["method_id"] == "ARR_RFFE" and row["status"] == "EXTERNAL_RESULT_REVIEW"
    )


def compare_catchments(  # noqa: C901 - retain the benchmarked workflow order
    sites: Iterable[BatchSite],
    aris: Sequence[int],
    *,
    nearby_km: float = 0,
    methods: Sequence[str] | None = None,
    mode: Mode | None = None,
    output: Path | None = None,
    basis: Mapping[str, Basis] | None = None,
    external: Sequence[AnnualPoint] = (),
) -> list[BatchRow]:
    """Compare catchments using one method selection across all sites.

    Parameters
    ----------
    sites : iterable of BatchSite
        Unique IDs, reviewed inputs and geographic evidence. Provide one
        historical Kimberley rainfall receipt per required event.
    aris : sequence of int
        Distinct original ARIs in years. Unsupported method events fail locally.
    nearby_km : float
        Maximum edge distance in km. Zero includes boundary crossings.
    methods : sequence of str, optional
        IDs in desired order, shared by every catchment.
    mode : {'suggest', 'applicable', 'nearby', 'both'}, optional
        Defaults to suggestion unless explicit methods are given.
    output : Path, optional
        New CSV or XLSX. Excel requires the reporting and hydrology extras.
    basis : mapping, optional
        Excel only. Map method IDs to 'annual' or 'partial' using project
        evidence. Unresolved ARIs stay in Results with a blank AEP.
    external : sequence of AnnualPoint
        Excel only. Supply native annual percentages, m³/s and source.

    Returns
    -------
    list of BatchRow
        One regional result or error per attempted site, event and method.
        External points are chart inputs and do not change the returned rows.

    Raises
    ------
    ValueError
        Invalid shared options or ambiguous chart inputs.
    OSError
        Output publication failed.

    Notes
    -----
    Inspect row.error before using flow_m3s. Never replace failures with zero.
    Each chart covers one catchment. Markers show computed or supplied events
    without interpolation, ranking or selection of a design discharge.

    Examples
    --------
    compare_catchments(sites, [2, 5, 20], mode="both", nearby_km=5,
                       output=Path("comparison.xlsx"))
    """
    excel = output is not None and output.suffix.lower() == ".xlsx"
    if (basis or external) and not excel:
        msg = "Frequency options require XLSX output"
        raise ValueError(msg)
    validate_selection(methods)
    if mode is None:
        mode = "both" if methods is not None else "suggest"
    if (
        mode not in ("suggest", "applicable", "nearby", "both")
        or type(nearby_km) not in (int, float)
        or not isfinite(nearby_km)
        or nearby_km < 0
    ):
        msg = "Invalid batch mode or search radius"
        raise ValueError(msg)
    if not aris or any(type(y) is not int or y not in ARIS for y in aris) or len(set(aris)) != len(aris):
        msg = "Require distinct supported source ARIs"
        raise ValueError(msg)
    cases = list(sites)
    identities = [site.inputs.catchment_id.strip().casefold() for site in cases]
    if not cases or not all(identities) or len(set(identities)) != len(cases):
        msg = "Require unique nonblank catchment IDs"
        raise ValueError(msg)
    rows: list[BatchRow] = []
    for site in cases:
        cid = site.inputs.catchment_id
        if methods is None:
            try:
                keys = tuple(
                    s.method
                    for s in suggest_methods(site.regions, nearby_km=nearby_km)
                    if mode in ("suggest", "both", s.category)
                )
            except ValueError as exc:
                rows.extend(BatchRow(cid, y, "", None, str(exc)) for y in aris)
                continue
        else:
            keys = tuple(methods)
        pilbara_runs: _PilbaraRuns = {}
        for y in aris:
            if not keys:
                rows.append(BatchRow(cid, y, "", None, "No candidates in requested geographic scope"))
            for key in keys:
                try:
                    inputs = _for_event(site, key, y)
                    (outcome,) = _compare_methods(
                        inputs,
                        site.regions,
                        y,
                        nearby_km=nearby_km,
                        methods=(key,),
                        mode=mode,
                        pilbara_runs=pilbara_runs,
                    )
                except Exception as exc:  # noqa: BLE001 - isolate failures by site, method and event
                    # One method at one site and ARI is the recovery boundary.
                    # Leave interrupts and output publication errors to the caller.
                    rows.append(BatchRow(cid, y, key, None, f"{type(exc).__name__}: {exc}"))
                else:
                    rows.append(BatchRow(cid, y, key, outcome, outcome.reason if outcome.state == "blocked" else ""))
    if output is not None and excel:
        from .regional_workbook import write_comparisons

        write_comparisons(output, cases, rows, basis or {}, external)
    elif output is not None:
        write_rows(output, rows[0].summary().keys(), (row.summary() for row in rows))
    return rows
