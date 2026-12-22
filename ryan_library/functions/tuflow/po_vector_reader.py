"""Read co-timed, signed hydraulic components for coarse-model PO placement."""

from __future__ import annotations

import math
from contextlib import contextmanager
from dataclasses import dataclass
from importlib import import_module
from numbers import Real
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, Protocol, cast

import numpy as np

if TYPE_CHECKING:
    from collections.abc import Generator

    import pandas as pd
    from numpy.typing import NDArray
    from pyproj import CRS


class PoVectorReaderError(ValueError):
    """The supplied inputs or reader cannot satisfy the hydraulic sampling contract."""


class _Cell(Protocol):
    @property
    def center(self) -> tuple[float, float, float]: ...


class _Mesh(Protocol):
    @property
    def bounds(self) -> tuple[float, float, float, float, float, float]: ...

    @property
    def points(self) -> NDArray[np.float64]: ...

    @property
    def n_cells(self) -> int: ...

    def get_cell(self, index: int) -> _Cell: ...

    def find_containing_cell(self, point: tuple[float, float, float]) -> int: ...


class _Xmdf(Protocol):
    def data_types(self, filter_by: str) -> list[str]: ...

    def mesh_dataset(self, *, mesh_geometry: str, location_ref: str) -> _Mesh: ...

    def time_series(self, location: tuple[float, float], data_type: str) -> pd.DataFrame: ...

    def surface(self, data_type: str, time: float, *, to_vertex: bool) -> pd.DataFrame: ...

    def data_point(self, location: tuple[float, float], data_type: str, time: float) -> object: ...


class _XmdfFactory(Protocol):
    def __call__(self, path: Path, *, twodm: Path, driver: str) -> _Xmdf: ...


_BACKEND_ERRORS = (ValueError, TypeError, LookupError, RuntimeError, AttributeError, ImportError, OSError, EOFError)


@dataclass(slots=True)
class PoVectorReader:
    """An XMDF snapshot with 2DM support, using projected x/y as grid east/north."""

    time_units: ClassVar[str] = "h"

    time: float
    crs: CRS
    vector_source: str
    vector_units: str
    pytuflow_version: str
    bounds: tuple[float, float, float, float]
    cell_count: int
    _result: _Xmdf | None
    _mesh: _Mesh | None

    def support_id(self, x: float, y: float) -> int | None:
        """Return the zero-based containing 2DM face index, even when that cell is dry."""
        if self._mesh is None:
            msg = "The XMDF snapshot is closed."
            raise PoVectorReaderError(msg)
        if not (math.isfinite(x) and math.isfinite(y)):
            return None
        cell = self._mesh.find_containing_cell((x, y, 0.0))
        return cell if cell >= 0 else None

    def sample(self, x: float, y: float) -> tuple[float, float, float] | None:
        """Return signed grid-east, grid-north and coincident depth in metres where valid."""
        if self._result is None:
            msg = "The XMDF snapshot is closed."
            raise PoVectorReaderError(msg)
        if self.support_id(x, y) is None:
            return None
        point = (x, y)
        try:
            raw_vector = self._result.data_point(point, self.vector_source, self.time)
            raw_depth = self._result.data_point(point, "depth", self.time)
        except _BACKEND_ERRORS as exc:
            message = f"PyTuflow could not read the selected XMDF at {point}, {self.time!r} h: {exc}"
            raise PoVectorReaderError(message) from exc

        return _valid_components(raw_vector, raw_depth, self.vector_source)

    def close(self) -> None:
        """Release the cached snapshot and mesh."""
        self._result = None
        self._mesh = None


def _valid_components(vector: object, depth: object, data_type: str) -> tuple[float, float, float] | None:
    # PyTuflow returns scalar NaN for inactive or out-of-domain vector points.
    if isinstance(vector, Real) and not math.isfinite(float(vector)):
        return None
    if not isinstance(vector, tuple) or len(cast(tuple[object, ...], vector)) != 2:
        msg = f"Unexpected signed component result from PyTuflow for {data_type!r}."
        raise PoVectorReaderError(msg)
    east, north = cast(tuple[object, object], vector)
    if not (isinstance(east, Real) and isinstance(north, Real) and isinstance(depth, Real)):
        msg = "PyTuflow returned non-numeric components or depth."
        raise PoVectorReaderError(msg)
    east_value, north_value, depth_value = float(east), float(north), float(depth)
    if not all(math.isfinite(value) for value in (east_value, north_value, depth_value)) or depth_value < 0:
        return None
    return east_value, north_value, depth_value


def _check_inputs(xmdf_path: Path, mesh_path: Path, time: float, crs: CRS) -> None:
    if xmdf_path.suffix.casefold() != ".xmdf" or mesh_path.suffix.casefold() != ".2dm":
        msg = "The supported input is one .xmdf result with its matching .2dm mesh."
        raise PoVectorReaderError(msg)
    for path in (xmdf_path, mesh_path):
        if not path.is_file():
            msg = f"Required model result file does not exist: {path}"
            raise PoVectorReaderError(msg)
    if not math.isfinite(time):
        msg = "Select a finite XMDF time in relative hours."
        raise PoVectorReaderError(msg)
    axes = crs.axis_info
    if (
        not crs.is_projected
        or crs.is_compound
        or len(axes) != 2
        or {axis.direction.casefold() for axis in axes} != {"east", "north"}
        or any(axis.unit_name.casefold() != "metre" for axis in axes)
    ):
        msg = "The confirmed 2DM CRS must be projected in metres with easting and northing axes."
        raise PoVectorReaderError(msg)


def _choose_datasets(result: _Xmdf) -> tuple[str, str]:
    vector_names = set(result.data_types("vector/temporal/2d"))
    scalar_names = set(result.data_types("scalar/temporal/2d"))
    if "depth" not in scalar_names or "depth" in vector_names:
        msg = "XMDF requires unambiguous scalar depth at the selected time for wetness screening."
        raise PoVectorReaderError(msg)
    for name in ("vector unit flow", "unit flow", "vector velocity", "velocity"):
        if name in vector_names:
            if name in scalar_names:
                msg = f"PyTuflow resolves both scalar and vector data to {name!r}."
                raise PoVectorReaderError(msg)
            return name, "m^2/s" if "unit flow" in name else "m/s"
    msg = "XMDF has no temporal signed unit-flow or velocity vector dataset. Scalar speed and maxima are unsupported."
    raise PoVectorReaderError(msg)


def _require_native_time(result: _Xmdf, point: tuple[float, float], data_type: str, time: float) -> None:
    # XMDF.times() can reconstruct an approximate timeline, and data_point()
    # can silently use a nearest timestamp. A separate public point-series
    # read for each dataset exposes its native index without merging time axes.
    series = result.time_series(point, data_type)
    times = series.index.to_numpy(dtype=np.float64)
    if not times.size or not np.isfinite(times).all() or not (times[1:] > times[:-1]).all():
        msg = f"XMDF {data_type!r} has no valid, strictly increasing native time index."
        raise PoVectorReaderError(msg)
    if not (times == time).any():
        nearest = float(times[np.abs(times - time).argmin()])
        msg = f"XMDF {data_type!r} has no exact result at {time!r} h. Nearest recorded result: {nearest!r} h."
        raise PoVectorReaderError(msg)


def _check_surface(result: _Xmdf, data_type: str, time: float, n_points: int, *, vector: bool) -> None:
    # Reading one slice with the public API exercises the full vertex and
    # active-cell dimensions against the companion mesh before sampling points.
    surface = result.surface(data_type, time, to_vertex=False)
    columns = {"x", "y", "active", "value-x", "value-y"} if vector else {"x", "y", "active", "value"}
    if len(surface) != n_points or set(surface.columns) != columns:
        msg = f"XMDF {data_type!r} does not have the expected vertex layout on the supplied 2DM."
        raise PoVectorReaderError(msg)


def _load_snapshot(xmdf_path: Path, mesh_path: Path, time: float, crs: CRS) -> PoVectorReader:
    try:
        backend = import_module("pytuflow")
        factory = getattr(backend, "XMDF", None)
        if not callable(factory):
            msg = "pytuflow.XMDF is unavailable."
            raise ImportError(msg)
        # Select the qualified HDF5 path explicitly instead of allowing the
        # result reader to switch engines with the environment.
        result = cast(_XmdfFactory, factory)(xmdf_path, twodm=mesh_path, driver="h5py")
        vector_source, vector_units = _choose_datasets(result)
        mesh = result.mesh_dataset(mesh_geometry="bed level", location_ref="global")
        x_min, x_max, y_min, y_max, _, _ = mesh.bounds
        bounds = (x_min, y_min, x_max, y_max)
        if mesh.n_cells < 1 or not all(map(math.isfinite, bounds)) or x_min >= x_max or y_min >= y_max:
            msg = "The companion 2DM has no finite, nonempty horizontal mesh extent."
            raise PoVectorReaderError(msg)
        # PyVista's locator works on the horizontal mesh plane, while the
        # public mesh export carries bed elevations in its geometry.
        mesh.points[:, 2] = 0.0
        x, y, _ = mesh.get_cell(0).center
        if mesh.find_containing_cell((x, y, 0.0)) < 0:
            msg = "The companion 2DM does not provide a usable interior mesh sampling point."
            raise PoVectorReaderError(msg)
        for data_type in (vector_source, "depth"):
            _require_native_time(result, (x, y), data_type, time)
            _check_surface(result, data_type, time, len(mesh.points), vector=data_type == vector_source)
    except PoVectorReaderError:
        raise
    except _BACKEND_ERRORS as exc:
        message = (
            f"Could not open the XMDF/2DM snapshot from {xmdf_path} and {mesh_path}: {exc}. "
            "Use the repository's pinned PyTuflow wheel with its mesh extra (PyVista/VTK and h5py), "
            "matching source files, and temporal signed vectors plus depth."
        )
        raise PoVectorReaderError(message) from exc
    return PoVectorReader(
        time=time,
        crs=crs,
        vector_source=vector_source,
        vector_units=vector_units,
        pytuflow_version=str(getattr(backend, "__version__", "unknown")),
        bounds=bounds,
        cell_count=mesh.n_cells,
        _result=result,
        _mesh=mesh,
    )


@contextmanager
def open_po_vector_reader(
    xmdf_path: Path, mesh_path: Path, *, time: float, result_crs: CRS
) -> Generator[PoVectorReader, None, None]:
    """Use an actual result timestamp, a matching 2DM and the caller-confirmed SI model CRS.

    The operator must verify provenance and hydraulic units in the originating
    model. PyTuflow's public XMDF API does not certify the CRS, pairing or units.
    """
    _check_inputs(xmdf_path, mesh_path, time, result_crs)
    reader = _load_snapshot(xmdf_path, mesh_path, time, result_crs)
    try:
        yield reader
    finally:
        reader.close()
