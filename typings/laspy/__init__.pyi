from collections.abc import Iterator, Sequence
from enum import Enum
from os import PathLike
from typing import Any, Literal, NamedTuple, Protocol, Self, overload

import numpy as np
from numpy.typing import ArrayLike, NDArray

class LazBackend(Enum):
    LazrsParallel = 0
    Lazrs = 1
    Laszip = 2
    def is_available(self) -> bool: ...

class _Version(NamedTuple):
    major: int
    minor: int

class PointFormat:
    id: int

class _VLR(Protocol):
    @property
    def user_id(self) -> str: ...
    @property
    def record_id(self) -> int: ...
    def record_data_bytes(self) -> bytes: ...

class VLR(_VLR):
    def __init__(self, user_id: str, record_id: int, description: str = ..., record_data: bytes = ...) -> None: ...
    @property
    def user_id(self) -> str: ...
    @property
    def record_id(self) -> int: ...
    def record_data_bytes(self) -> bytes: ...

class LasHeader:
    are_points_compressed: bool
    point_format: PointFormat
    version: _Version
    point_count: int
    mins: NDArray[np.float64]
    maxs: NDArray[np.float64]
    number_of_points_by_return: NDArray[np.uint64]
    vlrs: list[_VLR]
    offsets: NDArray[np.float64]
    scales: NDArray[np.float64]
    def __init__(self, *, point_format: int = ..., version: str = ...) -> None: ...

class ScaledArrayView:
    def __len__(self) -> int: ...
    def __array__(self, dtype: np.dtype[Any] | None = ..., copy: bool | None = ...) -> NDArray[np.generic[Any]]: ...

class ScaleAwarePointRecord:
    array: NDArray[np.void]
    x: ScaledArrayView
    y: ScaledArrayView
    z: ScaledArrayView
    def __getitem__(self, item: NDArray[np.bool_]) -> ScaleAwarePointRecord: ...

class LasReader:
    header: LasHeader
    def chunk_iterator(self, points_per_iteration: int) -> Iterator[ScaleAwarePointRecord]: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> None: ...

class LasWriter:
    def write_points(self, points: ScaleAwarePointRecord) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> None: ...

class LasData:
    header: LasHeader
    points: ScaleAwarePointRecord
    x: ArrayLike
    y: ArrayLike
    z: ArrayLike
    X: ArrayLike
    Y: ArrayLike
    Z: ArrayLike
    intensity: ArrayLike
    classification: ArrayLike
    return_number: ArrayLike
    number_of_returns: ArrayLike
    gps_time: ArrayLike
    red: ArrayLike
    @property
    def xyz(self) -> NDArray[np.float64]: ...
    def __init__(self, header: LasHeader) -> None: ...
    def write(
        self,
        destination: str | PathLike[str],
        do_compress: bool | None = ...,
        laz_backend: LazBackend | Sequence[LazBackend] | None = ...,
    ) -> None: ...

def read(
    source: str | PathLike[str], *, laz_backend: LazBackend | Sequence[LazBackend] | None = ...
) -> LasData: ...

@overload
def open(source: str | PathLike[str], mode: Literal["r"] = ..., **kwargs: object) -> LasReader: ...  # noqa: A001 - public dependency API
@overload
def open(source: str | PathLike[str], mode: Literal["w"], *, header: LasHeader, **kwargs: object) -> LasWriter: ...  # noqa: A001 - public dependency API
