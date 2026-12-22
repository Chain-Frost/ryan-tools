"""Experimental spatial screening of prepared hydraulic and terrain rasters."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from itertools import pairwise
from math import isfinite
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, cast

import fiona
import numpy as np
import rasterio
from numpy.typing import NDArray
from rasterio.features import shapes
from scipy import ndimage

from ..file_publication import staged_new_output
from .grid_review import FlagWriter, Grid, read_grid_band, validate_review_sources

if TYPE_CHECKING:
    from rasterio.io import DatasetReader

_ANOMALY_MODES = {"extrema", "difference", "checkerboard", "gradient"}
IntGrid = NDArray[np.int32]
Mask = NDArray[np.bool_]


class _ImageOperations(Protocol):
    """SciPy calls used here, restricted to 2D masks and an explicit label buffer."""

    def label(self, image: Mask, /, *, structure: Mask, output: IntGrid) -> int: ...

    def binary_dilation(self, image: Mask, /, *, structure: Mask) -> Mask: ...


_IMAGE = cast("_ImageOperations", ndimage)
_CROSS: Mask = np.array([[0, 1, 0], [1, 1, 1], [0, 1, 0]], dtype=bool)


@dataclass(frozen=True, slots=True)
class AnomalyReview:
    """Previously generated review.tif grids in corresponding timestep order.

    Multiple grids need increasing timestep values and an explicit time unit.
    Persistence defaults to a flag at every timestep. A lower occurrence count
    may be set, with complete evaluation still required for classification.
    """

    reviews: Sequence[Path]
    time_steps: Sequence[float] = ()
    time_unit: str | None = None
    minimum_occurrences: int | None = None


@dataclass(frozen=True, slots=True)
class WetReview:
    """Water depth and aligned reference mask (1 seed, 0 non-seed, NoData unknown)."""

    depth: Path
    reference: Path
    unit: str
    limit: float


@dataclass(frozen=True, slots=True)
class TerrainReview:
    """Terrain elevations and the minimum two-sided crest contrast of interest."""

    elevation: Path
    unit: str
    rise_limit: float


@dataclass(slots=True)
class _Finding:
    kind: str
    group: int
    cells: int
    geometry: Mapping[str, object]
    peak: float
    unit: str
    status: str
    evidence: Mapping[str, object]


@dataclass(slots=True)
class _SpatialPass:
    findings: list[_Finding]
    bands: list[tuple[str, Grid]]
    evidence: dict[str, object]


def _alignment(source: DatasetReader, baseline: DatasetReader) -> None:
    if (source.shape, source.transform, source.crs) != (baseline.shape, baseline.transform, baseline.crs):
        msg = "Expected exactly aligned grids in one projected CRS"
        raise ValueError(msg)


def _single_grid(path: Path, baseline: DatasetReader, unit: str) -> Grid:
    with rasterio.open(path) as source:
        _alignment(source, baseline)
        validate_review_sources([source], unit)
        return read_grid_band(source)


def _threshold(value: float, name: str) -> None:
    if not isfinite(value) or value < 0:
        msg = f"{name} must be finite and nonnegative"
        raise ValueError(msg)


def _label(mask: Mask) -> IntGrid:
    labels = np.empty(mask.shape, dtype=np.int32)
    _IMAGE.label(mask, structure=_CROSS, output=labels)
    return labels


def _counts(labels: IntGrid, mask: Mask, groups: int) -> NDArray[np.intp]:
    return np.bincount(labels[mask], minlength=groups)


def _group_findings(
    labels: IntGrid,
    scores: Grid,
    baseline: DatasetReader,
    *,
    kind: str,
    unit: str,
    statuses: Sequence[str],
    evidence: Sequence[Mapping[str, object]],
) -> list[_Finding]:
    selected = labels > 0
    cells = _counts(labels, selected, len(statuses))
    peaks = np.zeros(len(statuses), dtype=np.float64)
    np.maximum.at(peaks, labels[selected], scores[selected])
    findings: list[_Finding] = []
    for geometry, value in shapes(labels, mask=selected, connectivity=4, transform=baseline.transform):
        group = int(value)
        findings.append(
            _Finding(
                kind, group, int(cells[group]), geometry, float(peaks[group]), unit, statuses[group], evidence[group]
            )
        )
    return findings


def _anomaly_minimum(spec: AnomalyReview) -> int:
    count = len(spec.reviews)
    steps = spec.time_steps
    if not count:
        msg = "Supply at least one anomaly review grid"
        raise ValueError(msg)
    if (steps or spec.time_unit is not None or count > 1) and (
        len(steps) != count
        or not spec.time_unit
        or not spec.time_unit.strip()
        or any(not isfinite(step) or step < 0 for step in steps)
        or any(first >= second for first, second in pairwise(steps))
    ):
        msg = "Supply nonnegative, strictly increasing timestep values matching the review grids and a time unit"
        raise ValueError(msg)
    minimum = count if spec.minimum_occurrences is None else spec.minimum_occurrences
    if type(minimum) is not int or not min(2, count) <= minimum <= count:
        msg = "Minimum occurrences must be between two and the number of grids for a timestep comparison"
        raise ValueError(msg)
    return minimum


def _review_values(source: DatasetReader) -> tuple[tuple[str, float, str, str], Grid, Mask, str]:
    tags = source.tags()
    mode = tags.get("mode", "")
    unit = tags.get("source_unit", "")
    descriptions = source.descriptions
    if (
        mode not in _ANOMALY_MODES
        or len(descriptions) < 2
        or descriptions[1] != "exceeds_limit"
        or not unit.strip()
        or any(scale != 1 for scale in source.scales)
        or any(offset != 0 for offset in source.offsets)
        or any(dtype.startswith("complex") for dtype in source.dtypes)
    ):
        msg = "Anomaly inputs must be unscaled review.tif outputs from extrema, difference, checkerboard or gradient"
        raise ValueError(msg)
    limit = float(tags.get("limit", "nan"))
    _threshold(limit, "Review limit")
    score = np.abs(read_grid_band(source))
    flag = read_grid_band(source, band=2)
    valid = np.isfinite(score)
    if not np.array_equal(valid, np.isfinite(flag)) or np.any(flag[valid] != (score[valid] > limit)):
        msg = "Anomaly scores and flags have inconsistent support or thresholds"
        raise ValueError(msg)
    score_unit = tags.get("score_unit", unit)
    return (mode, limit, unit, score_unit), score, flag == 1, tags.get("source_paths", "")


def _temporal_classes(occurrences: IntGrid, valid: IntGrid, variants: int, minimum: int) -> IntGrid:
    # 0 no observed flags, 1 single, 2 repeated below minimum, 3 persistent, 4 incomplete.
    return np.select(
        [valid < variants, (variants > 1) & (occurrences >= minimum), occurrences > 1, occurrences == 1],
        [4, 3, 2, 1],
        default=0,
    ).astype(np.int32)


def _anomaly_groups(labels: IntGrid, temporal: IntGrid, groups: int) -> tuple[list[str], list[Mapping[str, object]]]:
    names = ("single_occurrence", "repeated_below_minimum", "persistent", "incomplete_support")
    counts = [_counts(labels, temporal == code, groups) for code in range(1, 5)]
    status: list[str] = []
    evidence: list[Mapping[str, object]] = []
    for group in range(groups):
        group_counts = [int(count[group]) for count in counts]
        active = [name for name, count in zip(names, group_counts, strict=True) if count]
        status.append(active[0] if len(active) == 1 else "mixed")
        evidence.append({name + "_cells": count for name, count in zip(names, group_counts, strict=True)})
    return status, evidence


def _anomalies(spec: AnomalyReview, baseline: DatasetReader) -> _SpatialPass:
    minimum = _anomaly_minimum(spec)
    occurrences = np.zeros(baseline.shape, dtype=np.int32)
    valid = np.zeros_like(occurrences)
    peak = np.full(baseline.shape, np.nan)
    signature: tuple[str, float, str, str] | None = None
    provenance: list[dict[str, object]] = []
    for path in spec.reviews:
        with rasterio.open(path) as source:
            _alignment(source, baseline)
            settings, score, flag, source_paths = _review_values(source)
        if signature is not None and signature != settings:
            msg = "Anomaly reviews must use the same mode, limit and units"
            raise ValueError(msg)
        signature = settings
        provenance.append({"review": str(path.absolute()), "source_paths": json.loads(source_paths)})
        occurrences += flag
        valid += np.isfinite(score)
        np.fmax(peak, score, out=peak)
    if signature is None or not valid.any():
        msg = "No evaluated anomaly anchors"
        raise ValueError(msg)

    labels = _label(occurrences > 0)
    temporal = _temporal_classes(occurrences, valid, len(spec.reviews), minimum)
    statuses, evidence = _anomaly_groups(labels, temporal, int(labels.max()) + 1)
    mode, limit, unit, score_unit = signature
    return _SpatialPass(
        _group_findings(labels, peak, baseline, kind="anomaly", unit=score_unit, statuses=statuses, evidence=evidence),
        [
            ("anomaly_group", np.where(valid > 0, labels, np.nan)),
            ("anomaly_occurrences", np.where(valid > 0, occurrences, np.nan)),
            ("anomaly_valid_grids", valid.astype(float)),
            ("anomaly_class", temporal.astype(float)),
            ("anomaly_peak_absolute_score", peak),
        ],
        {
            "reviews": provenance,
            "mode": mode,
            "limit": limit,
            "unit": unit,
            "score_unit": score_unit,
            "time_steps": list(spec.time_steps),
            "time_unit": spec.time_unit,
            "minimum_occurrences": minimum,
            "classes": {
                0: "evaluated_no_flags",
                1: "single_occurrence",
                2: "repeated_below_minimum",
                3: "persistent",
                4: "incomplete_support",
            },
        },
    )


def _wet_connectivity(wet: Mask, depth_known: Mask, reference: Grid) -> tuple[IntGrid, IntGrid]:
    labels = _label(wet)
    seeds = reference == 1
    connected = np.unique(labels[seeds & wet])
    if not connected.size:
        msg = "At least one supplied wet reference cell must be above the wet threshold"
        raise ValueError(msg)
    possible = _label(wet | ~depth_known)
    # An unresolved gap may conceal a route to a known or unknown seed, or outside the grid.
    potential = np.unique(
        np.concatenate(
            [
                possible[seeds | ~np.isfinite(reference)],
                possible[0, :],
                possible[-1, :],
                possible[:, 0],
                possible[:, -1],
            ]
        )
    )
    uncertain = np.unique(labels[wet & np.isin(possible, potential[potential > 0])])
    status = np.full(int(labels.max()) + 1, 2, dtype=np.int32)
    status[uncertain] = 3
    status[connected] = 1
    status[0] = 0
    return labels, status


def _wet_areas(spec: WetReview, baseline: DatasetReader) -> tuple[_SpatialPass, Grid]:
    _threshold(spec.limit, "Wet depth limit")
    depth = _single_grid(spec.depth, baseline, spec.unit)
    reference = _single_grid(spec.reference, baseline, "1")
    if np.any(np.isfinite(reference) & (reference != 0) & (reference != 1)):
        msg = "Wet reference must contain only 0, 1 and NoData"
        raise ValueError(msg)
    depth_known = np.isfinite(depth)
    if np.any(depth < 0):
        msg = "Depth grids must use nonnegative values and mask dry sentinels"
        raise ValueError(msg)
    wet = depth > spec.limit
    labels, classes = _wet_connectivity(wet, depth_known, reference)
    names = ("dry", "reference_connected", "disconnected", "uncertain_connectivity")
    statuses = [names[int(code)] for code in classes]
    group_labels = np.where(classes[labels] > 1, labels, 0).astype(np.int32)
    wet_class = np.where(depth_known, classes[labels], np.nan)
    result = _SpatialPass(
        _group_findings(
            group_labels,
            depth,
            baseline,
            kind="wet",
            unit=spec.unit,
            statuses=statuses,
            evidence=[{"reference_status": status} for status in statuses],
        ),
        [
            ("wet_group", np.where(depth_known, labels, np.nan)),
            ("wet_class", wet_class),
            ("wet_depth", np.where(wet, depth, np.nan)),
        ],
        {
            "depth": str(spec.depth.absolute()),
            "reference": str(spec.reference.absolute()),
            "unit": spec.unit,
            "limit": spec.limit,
            "wet_seed_cells": int(np.count_nonzero(wet & (reference == 1))),
            "unknown_depth_cells": int(np.count_nonzero(~depth_known)),
            "unknown_reference_cells": int(np.count_nonzero(~np.isfinite(reference))),
            "classes": dict(enumerate(names)),
        },
    )
    return result, wet_class


def _terrain_rises(elevation: Grid) -> tuple[Grid, Grid]:
    padded = np.pad(elevation, 1, constant_values=np.nan)
    with np.errstate(over="raise", invalid="ignore"):
        row = elevation - np.maximum(padded[:-2, 1:-1], padded[2:, 1:-1])
        col = elevation - np.maximum(padded[1:-1, :-2], padded[1:-1, 2:])
    return np.maximum(row, 0), np.maximum(col, 0)


def _terrain(spec: TerrainReview, baseline: DatasetReader, wet_class: Grid | None) -> _SpatialPass:
    _threshold(spec.rise_limit, "Terrain rise limit")
    elevation = _single_grid(spec.elevation, baseline, spec.unit)
    row, col = _terrain_rises(elevation)
    peak = np.fmax(row, col)
    if not np.isfinite(peak).any():
        msg = "No terrain cells with a valid opposing neighbour pair"
        raise ValueError(msg)
    labels = _label(peak > spec.rise_limit)
    groups = int(labels.max()) + 1
    evidence: list[Mapping[str, object]] = [{}] * groups
    if wet_class is not None:
        near_disconnected = _IMAGE.binary_dilation(wet_class == 2, structure=_CROSS)
        counts = _counts(labels, near_disconnected, groups)
        evidence = [{"on_or_next_to_disconnected_wet_cells": int(count)} for count in counts]
    return _SpatialPass(
        _group_findings(
            labels,
            peak,
            baseline,
            kind="terrain",
            unit=spec.unit,
            statuses=["potential_obstruction"] * groups,
            evidence=evidence,
        ),
        [
            ("terrain_group", np.where(np.isfinite(peak), labels, np.nan)),
            ("terrain_row_rise", row),
            ("terrain_column_rise", col),
        ],
        {"elevation": str(spec.elevation.absolute()), "unit": spec.unit, "rise_limit": spec.rise_limit},
    )


def _write_findings(path: Path, baseline: DatasetReader, findings: list[_Finding], cell_area: float) -> None:
    # Rank by mapped footprint only. The scores have different dimensions.
    findings.sort(key=lambda finding: (-finding.cells, finding.kind, finding.group))
    fields = {
        "rank": "int",
        "kind": "str",
        "group_id": "int",
        "status": "str",
        "cells": "int",
        "area_m2": "float",
        "peak_value": "float",
        "peak_unit": "str",
        "evidence": "str",
    }
    with fiona.open(
        path,
        "w",
        driver="GPKG",
        layer="findings",
        crs_wkt=baseline.crs.to_wkt(),
        schema={"geometry": "Polygon", "properties": fields},
    ) as target:
        cast(FlagWriter, target).writerecords(
            {
                "geometry": finding.geometry,
                "properties": {
                    "rank": rank,
                    "kind": finding.kind,
                    "group_id": finding.group,
                    "status": finding.status,
                    "cells": finding.cells,
                    "area_m2": finding.cells * cell_area,
                    "peak_value": finding.peak,
                    "peak_unit": finding.unit,
                    "evidence": json.dumps(finding.evidence),
                },
            }
            for rank, finding in enumerate(findings, 1)
        )


def _cell_area(source: DatasetReader) -> float:
    if not source.crs or not source.crs.is_projected or not all(isfinite(value) for value in source.transform):
        msg = "Expected a finite grid transform and a projected CRS"
        raise ValueError(msg)
    _, to_metres = source.crs.linear_units_factor
    area = abs(source.transform.determinant) * to_metres * to_metres
    if not isfinite(area) or area <= 0:
        msg = "Expected a finite positive projected cell area"
        raise ValueError(msg)
    return area


def _write_review(folder: Path, source: DatasetReader, passes: dict[str, _SpatialPass], cell_area: float) -> int:
    findings = [finding for review in passes.values() for finding in review.findings]
    bands = [band for review in passes.values() for band in review.bands]
    folder.mkdir()
    _write_findings(folder / "findings.gpkg", source, findings, cell_area)
    with rasterio.open(
        folder / "spatial.tif",
        "w",
        driver="GTiff",
        width=source.width,
        height=source.height,
        crs=source.crs,
        transform=source.transform,
        dtype="float64",
        count=len(bands),
        nodata=np.nan,
        tiled=True,
        compress="deflate",
        BIGTIFF="IF_SAFER",
    ) as target:
        for index, (name, values) in enumerate(bands, 1):
            target.set_band_description(index, name)
            target.write(values, index)
    receipt = {
        "experimental": True,
        "connectivity": "four_neighbour",
        "ranking": "descending cell count, then ascending kind and group_id",
        "findings": len(findings),
        "projected_cell_area_m2": cell_area,
        "crs": source.crs.to_string(),
        "band_names": [name for name, _ in bands],
        "reviews": {kind: review.evidence for kind, review in passes.items()},
    }
    (folder / "evidence.json").write_text(json.dumps(receipt, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    return len(findings)


def _source_paths(anomalies: AnomalyReview | None, wet: WetReview | None, terrain: TerrainReview | None) -> list[Path]:
    paths = list(anomalies.reviews) if anomalies is not None else []
    if not paths and anomalies is not None:
        msg = "Supply at least one anomaly review grid"
        raise ValueError(msg)
    if wet is not None:
        paths.extend((wet.depth, wet.reference))
    if terrain is not None:
        paths.append(terrain.elevation)
    if not paths:
        msg = "Select at least one spatial review"
        raise ValueError(msg)
    # Follow physical aliases so a single review grid cannot supply multiple observations.
    resolved = {path.resolve(strict=True) for path in paths}
    stats = [path.stat() for path in resolved]
    identities = [(stat.st_dev, stat.st_ino) for stat in stats if stat.st_ino]
    if len(resolved) != len(paths) or len(set(identities)) != len(identities):
        msg = "Repeated source grid"
        raise ValueError(msg)
    return paths


def review_spatial_grids(
    destination: Path,
    *,
    anomalies: AnomalyReview | None = None,
    wet: WetReview | None = None,
    terrain: TerrainReview | None = None,
) -> int:
    """Publish selected spatial diagnostics to a new directory and return finding count.

    All grids must be exactly aligned in one projected CRS. The workflow loads
    full rasters for global connectivity. Findings rank by mapped area and
    represent locations for engineering review. See the hydraulic trials note
    for input preparation, support rules and band definitions.
    """
    paths = _source_paths(anomalies, wet, terrain)
    with staged_new_output(destination) as folder, rasterio.open(paths[0]) as baseline:
        area = _cell_area(baseline)
        passes: dict[str, _SpatialPass] = {}
        if anomalies is not None:
            passes["anomaly"] = _anomalies(anomalies, baseline)
        wet_class = None
        if wet is not None:
            passes["wet"], wet_class = _wet_areas(wet, baseline)
        if terrain is not None:
            passes["terrain"] = _terrain(terrain, baseline, wet_class)
        return _write_review(folder, baseline, passes, area)
