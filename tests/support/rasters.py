"""Georeferencing for synthetic raster fixtures."""

from affine import Affine


def north_up(west: float, north: float, cell_width: float, cell_height: float) -> Affine:
    """Position the outer northwest corner, with row indices increasing southward."""
    return Affine(cell_width, 0, west, 0, -cell_height, north)
