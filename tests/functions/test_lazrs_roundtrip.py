"""Exercise real LAZ compression and the maintained streaming converter."""

# laspy does not publish complete typing information for the optional backends.
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false

from pathlib import Path

import laspy
import numpy as np
import pytest

from ryan_library.functions.lidar_processing import convert_laz_to_las


@pytest.mark.parametrize(("point_format", "version"), [(3, "1.2"), (7, "1.4")])
@pytest.mark.parametrize("parallel", [False, True])
def test_lazrs_roundtrip(tmp_path: Path, point_format: int, version: str, parallel: bool) -> None:
    backend = laspy.LazBackend.LazrsParallel if parallel else laspy.LazBackend.Lazrs
    assert backend.is_available()
    header = laspy.LasHeader(point_format=point_format, version=version)
    header.scales = np.array([0.25, 0.5, 0.125])
    header.offsets = np.array([1000.0, -2000.0, 10.0])
    # Construct the scale-aware point record with the same scaling as its header.
    original = laspy.LasData(header)
    original.X = np.array([-13, 0, 1, 42], dtype=np.int32)
    original.Y = np.array([8, -19, 22, 0], dtype=np.int32)
    original.Z = np.array([100, 101, -3, 0], dtype=np.int32)
    original.intensity = np.array([0, 65535, 5, 42], dtype=np.uint16)
    original.classification = np.array([2, 5, 1, 7], dtype=np.uint8)
    original.return_number = np.array([1, 2, 1, 2], dtype=np.uint8)
    original.number_of_returns = np.array([1, 2, 1, 2], dtype=np.uint8)
    original.gps_time = np.array([1.0, 2.5, 3.0, 4.25])
    original.red = np.array([0, 123, 456, 65535], dtype=np.uint16)
    original.header.vlrs.append(laspy.VLR(user_id="ryan-tools", record_id=42, record_data=b"synthetic LAZ"))

    expected_xyz = np.array(
        [[996.75, -1996.0, 22.5], [1000.0, -2009.5, 22.625], [1000.25, -1989.0, 9.625], [1010.5, -2000.0, 10.0]]
    )
    np.testing.assert_array_equal(original.xyz, expected_xyz)

    compressed_path = tmp_path / "source.laz"
    original.write(compressed_path, laz_backend=backend)
    compressed = laspy.read(compressed_path, laz_backend=backend)
    assert compressed.header.are_points_compressed

    output_path = tmp_path / "converted.las"
    assert convert_laz_to_las(compressed_path, output_path, chunk_size=2) == output_path
    converted = laspy.read(output_path)
    assert not converted.header.are_points_compressed

    for actual in (compressed, converted):
        np.testing.assert_array_equal(actual.points.array, original.points.array)
        assert actual.header.point_format.id == point_format
        assert str(actual.header.version) == version
        assert actual.header.point_count == 4
        np.testing.assert_array_equal(actual.header.scales, original.header.scales)
        np.testing.assert_array_equal(actual.header.offsets, original.header.offsets)
        np.testing.assert_array_equal(actual.xyz, expected_xyz)
        np.testing.assert_array_equal(actual.header.mins, expected_xyz.min(axis=0))
        np.testing.assert_array_equal(actual.header.maxs, expected_xyz.max(axis=0))
        np.testing.assert_array_equal(actual.header.number_of_points_by_return[:2], [2, 2])
        assert [
            (vlr.user_id, vlr.record_id, vlr.record_data) for vlr in actual.header.vlrs if vlr.user_id == "ryan-tools"
        ] == [("ryan-tools", 42, b"synthetic LAZ")]
