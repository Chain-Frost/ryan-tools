"""Tests for the GDAL flood-extent orchestrator.

These tests verify the public API of the orchestrator module. The underlying
``calculate_flood_extent`` and ``polygonize_flood_extent`` calls are mocked so
the suite does not require real GDAL rasters.
"""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from ryan_library.orchestrators.gdal.gdal_flood_extent import (
    format_cutoff_value,
    generate_flood_extents,
    main_processing,
    process_file,
)


def _touch_raster(*, output_raster: Path, **_kwargs: object) -> None:
    output_raster.touch()


def _touch_vector(*, output_vector: Path, **_kwargs: object) -> None:
    output_vector.touch()


class TestFormatCutoff:
    """Test the filename-safe cutoff formatter."""

    def test_zero(self) -> None:
        assert format_cutoff_value(0.0) == "0"

    def test_half(self) -> None:
        assert format_cutoff_value(0.5) == "05"

    def test_one_point_two(self) -> None:
        assert format_cutoff_value(1.2) == "12"

    def test_integer(self) -> None:
        assert format_cutoff_value(10.0) == "10"


class TestProcessFile:
    """Validate process_file delegate calls."""

    @patch(
        "ryan_library.orchestrators.gdal.gdal_flood_extent.polygonize_flood_extent",
    )
    @patch(
        "ryan_library.orchestrators.gdal.gdal_flood_extent.calculate_flood_extent",
    )
    def test_process_file_calls_calc_and_poly(self, mock_calc: MagicMock, mock_poly: MagicMock, tmp_path: Path) -> None:
        """Both flood-extent and polygonize should be called."""
        source: Path = tmp_path / "test_d_HR_Max.tif"
        source.write_bytes(b"\x00")

        mock_calc.side_effect = _touch_raster
        mock_poly.side_effect = _touch_vector

        outputs: list[Path] = process_file(source, cutoff_values=(0.0,), overwrite=True)

        mock_calc.assert_called_once()
        mock_poly.assert_called_once()
        assert len(outputs) == 2  # raster + vector pair


class TestMainProcessing:
    """Smoke-test main_processing with mocked internals."""

    @patch(
        "ryan_library.orchestrators.gdal.gdal_flood_extent.polygonize_flood_extent",
    )
    @patch(
        "ryan_library.orchestrators.gdal.gdal_flood_extent.calculate_flood_extent",
    )
    def test_main_processing_no_files(self, mock_calc: MagicMock, mock_poly: MagicMock, tmp_path: Path) -> None:
        """When no files match, an empty list is returned and no processing occurs."""
        result: list[Path] = main_processing(
            paths_to_process=[tmp_path],
            file_patterns=("*.nonexistent",),
        )
        assert result == []
        mock_calc.assert_not_called()
        mock_poly.assert_not_called()

    @patch(
        "ryan_library.orchestrators.gdal.gdal_flood_extent.polygonize_flood_extent",
    )
    @patch(
        "ryan_library.orchestrators.gdal.gdal_flood_extent.calculate_flood_extent",
    )
    def test_main_processing_with_files(self, mock_calc: MagicMock, mock_poly: MagicMock, tmp_path: Path) -> None:
        """Matched files should be processed."""
        raster: Path = tmp_path / "test_d_HR_Max.tif"
        raster.write_bytes(b"\x00")
        mock_calc.side_effect = _touch_raster
        mock_poly.side_effect = _touch_vector

        result: list[Path] = main_processing(
            paths_to_process=[tmp_path],
            file_patterns=("*_d_HR_Max.tif",),
            overwrite=True,
        )
        mock_calc.assert_called_once()
        mock_poly.assert_called_once()
        assert len(result) == 2


@pytest.mark.gdal
@pytest.mark.slow
class TestIntegration:
    """Integration tests running against actual GDAL bindings and test files."""

    def test_gdal_flood_extent_integration(self, tmp_path: Path) -> None:
        """Run the full flood extent process on a real raster without mocks."""
        import shutil

        # Use surface.flt and surface.hdr from the test data
        test_data_dir = Path("tests/test_data/raster/conversion")
        if not test_data_dir.exists():
            pytest.skip("Raster test data not found.")

        src_flt = test_data_dir / "surface.flt"
        src_hdr = test_data_dir / "surface.hdr"

        # Copy to tmp_path to avoid modifying the test_data directory
        target_flt = tmp_path / "test_d_HR_Max.flt"
        target_hdr = tmp_path / "test_d_HR_Max.hdr"
        shutil.copy(src_flt, target_flt)
        shutil.copy(src_hdr, target_hdr)

        # Run actual processing
        # cutoff=0.5 will create test_d_HR_Max_fextent05.tif and .gpkg
        result: list[Path] = main_processing(
            paths_to_process=[tmp_path], file_patterns=("test_d_HR_Max.flt",), cutoff_values=(0.5,), overwrite=True
        )

        assert len(result) == 2
        tif_path = next(p for p in result if p.suffix == ".tif")
        gpkg_path = next(p for p in result if p.suffix == ".gpkg")

        assert tif_path.exists()
        assert gpkg_path.exists()
        assert "FE_05m" in tif_path.name
        assert "FE_05m" in gpkg_path.name


@pytest.mark.gdal
def test_flood_extent_rerun_settings_and_missing_mask(tmp_path: Path) -> None:
    """Changing the sieve removes one isolated wet cell from a four-cell mask."""
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    source = tmp_path / "trial.tif"
    depth = np.array([[0, 0.125, 0.25, 0], [0, 0.5, 0, 0], [0, 0, 0, 0], [0, 0, 0, 0.5]], dtype="float32")
    with rasterio.open(
        source,
        "w",
        driver="GTiff",
        width=4,
        height=4,
        count=2,
        dtype="float32",
        transform=from_origin(500000, 7000010, 10, 10),
        crs="EPSG:7850",
    ) as dataset:
        dataset.write(depth, 1)
        dataset.write(np.ones_like(depth), 2)

    def run(*, sieve: int | None = None, overwrite: bool = False, band: int = 1) -> list[Path]:
        return process_file(
            source,
            cutoff_values=(0.125,),
            input_band=band,
            sieve_pixels=sieve,
            connectedness=4,
            keep_intermediate_masks=True,
            overwrite=overwrite,
        )

    raster, vector = run()
    raw = raster.with_name(f"{raster.stem}_mask.tif")
    with rasterio.open(raster) as dataset:
        assert dataset.read(1).sum() == 4
    with pytest.raises(FileExistsError, match="overwrite"):
        run(sieve=2)
    assert not raw.exists()
    run(sieve=2, overwrite=True)
    with rasterio.open(raster) as dataset:
        assert dataset.read(1).sum() == 3
    with rasterio.open(raw) as dataset:
        assert dataset.read(1).sum() == 4
    with patch("ryan_library.orchestrators.gdal.gdal_flood_extent.calculate_flood_extent") as calculate:
        assert run(sieve=2) == [raster, vector]
        calculate.assert_not_called()
    raw.unlink()
    run(sieve=2)
    assert raw.exists()
    with pytest.raises(FileExistsError, match="overwrite"):
        run()
    with pytest.raises(FileExistsError, match="overwrite"):
        run(sieve=2, band=2)
    run(band=2, overwrite=True)
    with rasterio.open(raster) as dataset:
        assert dataset.read(1).sum() == 16

    # The old input timestamp is unchanged when an external validity mask appears.
    with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=False), rasterio.open(source, "r+") as dataset:
        dataset.write_mask(np.where(depth > 0, 255, 0).astype("uint8"))
    assert source.with_suffix(".tif.msk").exists()
    run(band=2)
    with rasterio.open(raster) as dataset:
        assert dataset.read(1).sum() == 4

    with patch("ryan_library.orchestrators.gdal.gdal_flood_extent.polygonize_flood_extent", side_effect=RuntimeError):
        with pytest.raises(RuntimeError):
            run(overwrite=True)
    with pytest.raises(FileExistsError, match="overwrite"):
        run(band=2)


def test_cutoff_collision_is_rejected_before_overwrite(tmp_path: Path) -> None:
    source = tmp_path / "depth.tif"
    source.touch()
    with pytest.raises(ValueError, match="same flood extent filenames"):
        process_file(source, cutoff_values=(1.2, 12.0), overwrite=True)
    assert list(tmp_path.iterdir()) == [source]


def test_unknown_outputs_are_protected(tmp_path: Path) -> None:
    source = tmp_path / "depth.tif"
    source.touch()
    previous = tmp_path / "depth_FE_0m.tif"
    previous.write_bytes(b"prior mask")
    (tmp_path / "depth_FE_0m.gpkg").touch()
    with pytest.raises(FileExistsError, match="overwrite"):
        process_file(source)
    assert previous.read_bytes() == b"prior mask"


def test_copied_wrapper_entry_point_is_preserved() -> None:
    assert main_processing is generate_flood_extents
