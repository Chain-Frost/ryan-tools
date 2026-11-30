"""Group only observed co-located TUFLOW material/soil loss configurations.

Input pairs must be derived from aligned active-cell check grids or another
explicitly verified co-location source. Never manufacture a Cartesian product
from database inventories. This is an input-configuration audit, not a
prediction of actual infiltration or material loss depth.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Collection, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Literal, Never, Protocol, cast

from .soil_loss_validation import validated_soil_parameters


class MaterialWithLoss(Protocol):
    @property
    def material_id(self) -> int: ...

    @property
    def initial_loss_mm(self) -> float | None: ...

    @property
    def continuing_loss_mm_h(self) -> float | None: ...

    @property
    def fraction_impervious(self) -> float | None: ...

    @property
    def status(self) -> str: ...


class SoilWithLoss(Protocol):
    @property
    def soil_id(self) -> int: ...

    @property
    def method(self) -> str: ...

    @property
    def parameters(self) -> tuple[tuple[str, str], ...]: ...

    @property
    def status(self) -> str: ...


class _RasterInfo(Protocol):
    @property
    def count(self) -> int: ...

    @property
    def crs(self) -> object: ...


@dataclass(frozen=True, slots=True)
class ObservedPair:
    material_id: int
    soil_id: int
    cell_count: int


@dataclass(frozen=True, slots=True)
class EffectiveLossGroup:
    category: Literal["no-loss", "material-only", "soil-only", "coupled"]
    signature: tuple[str, ...]
    material_ids: tuple[int, ...]
    soil_ids: tuple[int, ...]
    observed_pairs: tuple[ObservedPair, ...]
    cell_count: int


class UnresolvedLossCombinationError(ValueError):
    """Spatial IDs or loss parameters cannot be interpreted without guessing."""


def _fail(message: str) -> Never:
    raise UnresolvedLossCombinationError(message)


def _number(value: str | float | int | None) -> str:
    if value is None:
        _fail("Missing loss parameter")
    try:
        number = Decimal(str(value).strip())
    except InvalidOperation:
        _fail(f"Invalid numeric loss parameter {value!r}")
    if not number.is_finite():
        _fail(f"Nonfinite loss parameter {value!r}")
    if number.is_zero():
        return "0"
    exact = format(number, "f")
    return exact.rstrip("0").rstrip(".") if "." in exact else exact


def _soil_signature(soil: SoilWithLoss) -> tuple[str, ...]:
    method = soil.method.strip().upper()
    if soil.status != "defined":
        _fail(f"Soil {soil.soil_id} is not resolved")
    try:
        values = validated_soil_parameters(method, dict(soil.parameters))
    except ValueError as exc:
        _fail(f"Unresolved soil {soil.soil_id}: {exc}")
    if method == "NONE" or (method == "ILCL" and dict(values) == {"il": "0", "cl": "0"}):
        return ()
    return (f"method={method}", *(f"{key}={value}" for key, value in values))


def _material_signature(material: MaterialWithLoss, *, soil_active: bool) -> tuple[str, ...]:
    if material.status != "defined":
        _fail(f"Material {material.material_id} is not resolved")
    il = _number(material.initial_loss_mm)
    cl = _number(material.continuing_loss_mm_h)
    if Decimal(il) < 0 or Decimal(cl) < 0:
        _fail(f"Negative material loss for ID {material.material_id}")
    parts: list[str] = []
    if il != "0" or cl != "0":
        parts.extend([f"il={il}", f"cl={cl}"])
    if soil_active:
        # A material without rainfall IL/CL can still change infiltration by
        # its impervious fraction, so the fraction cannot be ignored.
        if material.fraction_impervious is None:
            _fail(f"Material {material.material_id} has unspecified impervious fraction")
        fraction = _number(material.fraction_impervious)
        if Decimal(fraction) < 0 or Decimal(fraction) > 1:
            _fail(f"Invalid impervious fraction for material {material.material_id}")
        if fraction != "0":
            parts.append(f"impervious={fraction}")
    return tuple(parts)


def effective_loss_signature(
    material: MaterialWithLoss,
    soil: SoilWithLoss,
) -> tuple[Literal["no-loss", "material-only", "soil-only", "coupled"], tuple[str, ...]]:
    """Normalize loss-relevant properties; ignore IDs and hydraulic roughness."""
    soil_part = _soil_signature(soil)
    mat_part = _material_signature(material, soil_active=bool(soil_part))
    kind: Literal["no-loss", "material-only", "soil-only", "coupled"]
    if mat_part and soil_part:
        kind = "coupled"
    elif mat_part:
        kind = "material-only"
    elif soil_part:
        kind = "soil-only"
    else:
        kind = "no-loss"
    return kind, ("material", *mat_part, "soil", *soil_part)


def group_observed_pairs(
    pairs: Sequence[ObservedPair],
    materials: Mapping[int, MaterialWithLoss],
    soils: Mapping[int, SoilWithLoss],
) -> tuple[EffectiveLossGroup, ...]:
    """Group only provided observed cells, collapsing provably neutral dimensions."""
    indexed: dict[tuple[str, ...], list[ObservedPair]] = defaultdict(list)
    types: dict[tuple[str, ...], Literal["no-loss", "material-only", "soil-only", "coupled"]] = {}
    for item in pairs:
        if item.cell_count <= 0:
            _fail("Observed pair cell_count must be strictly positive")
        material = materials.get(item.material_id)
        soil = soils.get(item.soil_id)
        if material is None or soil is None:
            _fail(f"Undefined active material/soil pair {item.material_id}/{item.soil_id}")
        category, key = effective_loss_signature(material, soil)
        indexed[key].append(item)
        types[key] = category
    groups: list[EffectiveLossGroup] = []
    for signature, members in sorted(indexed.items()):
        groups.append(
            EffectiveLossGroup(
                types[signature],
                signature,
                tuple(sorted({v.material_id for v in members})),
                tuple(sorted({v.soil_id for v in members})),
                tuple(sorted(members, key=lambda v: (v.material_id, v.soil_id))),
                sum(v.cell_count for v in members),
            )
        )
    return tuple(groups)


@dataclass(frozen=True, slots=True)
class CellAssignment:
    """One ordered, already-resolved command and its cell-centre membership.

    None denotes a verified Set assignment to all supplied active cells.
    Empty membership denotes no intersection, never a Set assignment.
    """

    value: int
    source: str
    cell_ids: tuple[int, ...] | None = None


@dataclass(frozen=True, slots=True)
class AssignmentPairEvidence:
    material_id: int
    soil_id: int
    material_source: str
    soil_source: str
    cell_count: int


@dataclass(frozen=True, slots=True)
class ResolvedPairInventory:
    observed_pairs: tuple[ObservedPair, ...]
    assignment_evidence: tuple[AssignmentPairEvidence, ...]
    active_cell_count: int
    selected_cell_count: int


def _apply_assignments(
    cells: set[int], assignments: Sequence[CellAssignment], label: str
) -> dict[int, tuple[int, str]]:
    resolved: dict[int, tuple[int, str]] = {}
    for assignment in assignments:
        if assignment.value < 0 or not assignment.source.strip():
            _fail(f"Invalid {label} assignment or missing source")
        if assignment.cell_ids is not None and any(cell < 0 for cell in assignment.cell_ids):
            _fail(f"Invalid {label} cell identifier")
        selected = cells if assignment.cell_ids is None else cells.intersection(assignment.cell_ids)
        resolved.update(dict.fromkeys(selected, (assignment.value, assignment.source)))
    if len(resolved) != len(cells):
        _fail(f"Missing {label} assignment for {len(cells) - len(resolved)} active cells")
    return resolved


def observed_pairs_from_assignments(
    active_cells: Sequence[int],
    material_assignments: Sequence[CellAssignment],
    soil_assignments: Sequence[CellAssignment],
    *,
    rainfall_cells: Collection[int] | None = None,
) -> ResolvedPairInventory:
    """Apply already-resolved assignments in source order, with last assignment winning.

    The caller establishes domain, run context, command ordering and geometric
    cell-centre membership. This helper does not interpret control files or
    infer TUFLOW geometry, conditional selection, or rainfall-factor semantics.
    Counts apply only to the supplied cell inventory.
    """
    cells = set(active_cells)
    if len(cells) != len(active_cells) or any(cell < 0 for cell in cells):
        _fail("Active cell identifiers must be unique and nonnegative")
    if rainfall_cells is not None and any(cell < 0 for cell in rainfall_cells):
        _fail("Invalid rainfall cell identifier")
    materials = _apply_assignments(cells, material_assignments, "material")
    soils = _apply_assignments(cells, soil_assignments, "soil")
    selected = cells if rainfall_cells is None else cells.intersection(rainfall_cells)
    counts: Counter[tuple[int, int]] = Counter()
    provenance: Counter[tuple[int, int, str, str]] = Counter()
    for cell in selected:
        material, mat_source = materials[cell]
        soil, soil_source = soils[cell]
        counts[material, soil] += 1
        provenance[material, soil, mat_source, soil_source] += 1
    return ResolvedPairInventory(
        tuple(ObservedPair(mat, soil, count) for (mat, soil), count in sorted(counts.items())),
        tuple(AssignmentPairEvidence(*key, count) for key, count in sorted(provenance.items())),
        len(cells),
        len(selected),
    )


def observed_pairs_from_check_grids(
    material_grid: Path,
    soil_grid: Path,
    *,
    active_mask_grid: Path | None = None,
    rainfall_footprint_grid: Path | None = None,
) -> tuple[ObservedPair, ...]:
    """Stream aligned check-grid cell pairs, not GIS polygon combinations.

    The caller must verify the grids belong to the audited run; the function
    only proves aligned raster co-location. No implicit model/grid discovery.
    With an explicit active mask, a missing material/soil assignment inside an
    active cell is a fatal error rather than a silently excluded cell.
    """
    import numpy as np
    import rasterio

    if rainfall_footprint_grid is not None and active_mask_grid is None:
        _fail("Rainfall footprint requires an explicit active-cell mask")
    with rasterio.open(material_grid) as mat, rasterio.open(soil_grid) as soil:
        with ExitStack() as stack:
            active = stack.enter_context(rasterio.open(active_mask_grid)) if active_mask_grid is not None else None
            footprint = (
                stack.enter_context(rasterio.open(rainfall_footprint_grid))
                if rainfall_footprint_grid is not None
                else None
            )
            datasets = [mat, soil]
            if active is not None:
                datasets.append(active)
            if footprint is not None:
                datasets.append(footprint)
            _check_raster_alignment(datasets)
            counts: Counter[tuple[int, int]] = Counter()
            for _, window in mat.block_windows(1):
                m = mat.read(1, window=window)
                s = soil.read(1, window=window)
                missing = (mat.read_masks(1, window=window) == 0) | (soil.read_masks(1, window=window) == 0)
                if active is not None:
                    active_values = active.read(1, window=window)
                    present = active.read_masks(1, window=window) != 0
                    if bool(np.any(present & ~np.isfinite(active_values))):
                        _fail("Nonfinite active-cell mask values")
                    selected = present & (active_values != 0)
                    if bool(np.any(selected & missing)):
                        _fail("Explicitly active cells have missing material/soil assignments")
                    valid = selected & ~missing
                else:
                    valid = ~missing
                if footprint is not None:
                    values = footprint.read(1, window=window)
                    footprint_missing = footprint.read_masks(1, window=window) == 0
                    if bool(np.any(valid & (footprint_missing | ~np.isin(values, [0, 1])))):
                        _fail("Missing or nonbinary rainfall footprint inside active cells")
                    valid &= values == 1
                _add_raster_pairs(counts, m[valid], s[valid])
    return tuple(ObservedPair(a, b, count) for (a, b), count in sorted(counts.items()))


def _check_raster_alignment(datasets: Sequence[object]) -> None:
    first = datasets[0]
    for dataset in datasets:
        if (
            any(
                getattr(dataset, attribute) != getattr(first, attribute)
                for attribute in ("crs", "transform", "width", "height")
            )
            or cast("_RasterInfo", dataset).count != 1
        ):
            _fail("Check grids must be aligned single-band rasters with identical CRS and transforms")
    if cast("_RasterInfo", first).crs is None:
        _fail("Check grid CRS is unavailable")


def _add_raster_pairs(counts: Counter[tuple[int, int]], left: object, right: object) -> None:
    import numpy as np

    a, b = np.asarray(left), np.asarray(right)
    if not np.isfinite(a).all() or not np.isfinite(b).all():
        _fail("Active material/soil grids contain nonfinite IDs")
    if not np.equal(a, np.floor(a)).all() or not np.equal(b, np.floor(b)).all():
        _fail("Active material/soil IDs must be integers")
    if (a < 0).any() or (b < 0).any():
        _fail("Active material/soil IDs must be nonnegative")
    if a.size == 0:
        return
    combined = np.stack([a.astype("int64"), b.astype("int64")], axis=1)
    ids, frequency = np.unique(combined, axis=0, return_counts=True)
    for pair, count in zip(ids, frequency, strict=True):
        counts[int(pair[0]), int(pair[1])] += int(count)


def observed_pairs_from_grd_check(path: Path, *, layer: str | None = None) -> tuple[ObservedPair, ...]:
    """Read the actual TUFLOW ``_grd_check`` cell attributes, without GIS intersection.

    The TUFLOW check file contains one feature per grid cell, ``Material``,
    ``Code`` and (if soil infiltration was selected) ``Soil_ID`` or the single-
    layer TUFLOW 2026.3 ``Soil_ID_L1``. Only Code=1 is counted. Without a soil
    field, -1 denotes an absent assignment, not verified neutral infiltration.
    Multilayer or competing soil fields are not interpreted.

    The caller is responsible for matching the check file to the run and
    verifying whether its domain/SGS/Quadtree representation is complete.
    """
    import fiona

    if path.suffix.casefold() not in {".gpkg", ".shp"}:
        _fail("A TUFLOW grd_check source must be a .gpkg or .shp GIS file")
    if path.suffix.casefold() == ".gpkg":
        layer = _grd_check_layer(path, layer, fiona.listlayers(path))

    collection = fiona.open(path) if layer is None else fiona.open(path, layer=layer)
    with collection as source:
        fields = {name.casefold(): name for name in source.schema["properties"]}
        if "material" not in fields or "code" not in fields:
            message = f"TUFLOW grd_check requires Material and Code attributes; found {sorted(fields.values())}"
            _fail(message)
        soil_column = _grd_check_soil_column(fields, path)
        counts: Counter[tuple[int, int]] = Counter()
        for feature in source:
            properties = feature["properties"]
            code = _integer_id(properties[fields["code"]], "Code", path, nonnegative=False)
            if code == -1:
                continue
            if code != 1:
                _fail(f"Unsupported _grd_check cell Code {code} in {path}")
            material = _integer_id(properties[fields["material"]], "Material", path)
            soil = _integer_id(properties[soil_column], soil_column, path) if soil_column is not None else -1
            counts[material, soil] += 1
    return tuple(ObservedPair(material, soil, count) for (material, soil), count in sorted(counts.items()))


def _grd_check_layer(path: Path, layer: str | None, names: Sequence[str]) -> str:
    if layer is not None:
        if layer not in names:
            _fail(f"Layer {layer!r} absent from {path}; available: {list(names)}")
        return layer
    candidates = [name for name in names if name.casefold().endswith(("_grd_check", "_grd_check_r"))]
    if len(candidates) == 1:
        return candidates[0]
    if len(names) == 1:
        return names[0]
    _fail(f"Expected unique _grd_check layer in {path}; available: {list(names)}. Supply --grd-check-layer")


def _grd_check_soil_column(fields: Mapping[str, str], path: Path) -> str | None:
    soil_fields = [name for name in fields if name == "soil_id" or name.startswith("soil_id_l")]
    if not soil_fields:
        return None
    if len(soil_fields) != 1 or soil_fields[0] not in {"soil_id", "soil_id_l1"}:
        _fail(f"Unsupported multilayer or competing soil fields in {path}: {soil_fields}")
    return fields[soil_fields[0]]


def _integer_id(raw: object, name: str, path: Path, *, nonnegative: bool = True) -> int:
    try:
        parsed = Decimal(str(raw))
    except InvalidOperation:
        _fail(f"Invalid {name} {raw!r} in {path}")
    if not parsed.is_finite() or parsed != parsed.to_integral_value():
        _fail(f"Noninteger {name} {raw!r} in {path}")
    value = int(parsed)
    if nonnegative and value < 0:
        _fail(f"Negative {name} {raw!r} in {path}")
    return value
