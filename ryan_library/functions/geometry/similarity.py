"""Fit a 3D similarity transform using the retained third-party simil solver."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TypeAlias

import numpy as np
from numpy.typing import NDArray

from vendor.simil import find

FloatArray: TypeAlias = NDArray[np.float64]
PointRows: TypeAlias = Sequence[Sequence[float]] | FloatArray


def find_similarity_transform(
    source_points: PointRows,
    target_points: PointRows,
    *,
    weights: Sequence[float] | FloatArray | None = None,
    estimate_scale: bool = True,
    initial_scale: float = 1.0,
) -> tuple[float, FloatArray, FloatArray]:
    """Fit a 3D similarity transform to paired control points.

    Parameters
    ----------
    source_points : array-like
        Source coordinates with one XYZ point per row, in consistent source units.
    target_points : array-like
        Corresponding XYZ rows in the target frame and its units, in the same order.
    weights : array-like, optional
        One finite nonnegative weight per pair. Zero-weight pairs are ignored,
        including nonfinite placeholders. The default weights all pairs equally.
    estimate_scale : bool, optional
        Fit the scale when true. Otherwise keep the supplied initial scale.
    initial_scale : float, optional
        Nonzero starting multiplier. A negative value requests reflection.

    Returns
    -------
    scale : float
        Dimensionless multiplier for the source coordinates.
    rotation : numpy.ndarray
        Rotation matrix of shape (3, 3).
    translation : numpy.ndarray
        Column vector of shape (3, 1) in target units.

    Raises
    ------
    ValueError
        If the arrays or weights are invalid, an active coordinate is nonfinite,
        fewer than two distinct source points retain positive weight, or the
        initial scale is zero.

    Notes
    -----
    The vendored simil solver fits the supplied coordinates without CRS reprojection.
    Two distinct points can constrain scale without uniquely determining rotation.

    Examples
    --------
    >>> import numpy as np
    >>> from ryan_library.functions.geometry import find_similarity_transform
    >>> source = np.array([[0., 0., 0.], [1., 0., 0.], [0., 1., 0.], [0., 0., 1.]])
    >>> target = 2 * source + [3., 4., 5.]
    >>> scale, rotation, translation = find_similarity_transform(source, target)
    >>> np.testing.assert_allclose((scale * rotation @ source.T + translation).T, target)
    """
    return find(
        source_points,
        target_points,
        alpha_0=weights,
        scale=estimate_scale,
        lambda_0=initial_scale,
    )
