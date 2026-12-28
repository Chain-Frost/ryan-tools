"""File workflow controls for explicit TUFLOW PO engineering trials."""

import csv
import json
from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from typing import ClassVar

import fiona
import pytest
from pyproj import CRS, Transformer
from shapely.geometry import LineString, Point, box, mapping, shape
from shapely.geometry.base import BaseGeometry

from ryan_library.orchestrators.tuflow import po_placement
from ryan_library.orchestrators.tuflow.po_placement import PoPlacementReport, run_po_placement
from ryan_library.orchestrators.tuflow.po_placement_config import LayerSource, PoPlacementConfig, read_po_config

_METRES = CRS("EPSG:28350")
_GEOGRAPHIC = CRS("EPSG:4326")
_EAST = 300_000.0
_NORTH = 6_170_000.0


class _Snapshot:
    time_units: ClassVar[str] = "h"
    time = 0.5
    vector_source = "vector velocity"
    vector_units = "m/s"
    crs = _METRES
    pytuflow_version = "synthetic"
    bounds = (0.0, 0.0, 10.0, 10.0)
    cell_count = 42

    def sample(self, _x: float, _y: float) -> tuple[float, float, float]:
        return 0, 1, 2

    def support_id(self, x: float, y: float) -> int:
        return hash((x, y))


def _layer(
    gpkg: Path,
    name: str,
    geom_type: str,
    columns: dict[str, str],
    features: list[tuple[BaseGeometry, dict[str, str]]],
    *,
    crs: CRS = _METRES,
) -> None:
    with fiona.open(
        gpkg,
        "w",
        driver="GPKG",
        layer=name,
        crs_wkt=crs.to_wkt(),
        schema={"geometry": geom_type, "properties": columns},
    ) as output:
        for geom, props in features:
            output.write({"geometry": mapping(geom), "properties": props})


@pytest.fixture
def trial(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> PoPlacementConfig:
    project = tmp_path / "TUFLOW_PARABURDOO"
    project.mkdir()
    for name in ("coarse.xmdf", "coarse.2dm"):
        (project / name).write_text("Input sentinel", encoding="utf-8")
    site = box(_EAST - 9, _NORTH - 12, _EAST + 9, _NORTH + 12)
    _layer(project / "gis.gpkg", "site", "Polygon", {"site": "str"}, [(site, {"site": "reach"})])
    to_geographic = Transformer.from_crs(_METRES, _GEOGRAPHIC, always_xy=True)
    stations = [(55.0, "B"), (2.0, "A")]
    _layer(
        project / "gis.gpkg",
        "station",
        "Point",
        {"station": "str", "site": "str"},
        [
            (
                Point(*to_geographic.transform(_EAST, _NORTH + offset)),
                {"station": name, "site": "reach"},
            )
            for offset, name in stations
        ],
        crs=_GEOGRAPHIC,
    )
    _layer(
        project / "gis.gpkg",
        "history",
        "Point",
        {"Label": "str"},
        [(Point(_EAST, _NORTH), {"Label": "PARA_001"})],
    )
    config = tmp_path / "trial.toml"
    config.write_text(
        """project_root = "TUFLOW_PARABURDOO"
run_id = "Fixture"
xmdf = "TUFLOW_PARABURDOO/coarse.xmdf"
mesh = "TUFLOW_PARABURDOO/coarse.2dm"
project_crs = "EPSG:28350"
result_crs = "EPSG:28350"
confirm_result_si = true
time_hours = 0.5
station_mode = "points"
channel_id_field = "site"
station_id_field = "station"
station_channel_field = "site"
output_directory = "trial_results"
output_layer = "2d_po_PARA_L"
criteria_rationale = "Analytical trial in a square mesh"

[channels]
path = "TUFLOW_PARABURDOO/gis.gpkg"
layer = "site"

[stations]
path = "TUFLOW_PARABURDOO/gis.gpkg"
layer = "station"

[[existing_po]]
path = "TUFLOW_PARABURDOO/gis.gpkg"
layer = "history"

[criteria]
radius_m = 6
spacing_m = 2
cell_size_m = 2
min_depth_m = 0.1
min_vector_magnitude = 0.05
min_vector_quantity = "velocity"
min_coverage = 0.8
min_coherence = 0.8
min_samples = 2
min_crossing_cells = 2
geometry_tolerance_m = 0.001
""",
        encoding="utf-8",
    )

    def open_fixture(_config: PoPlacementConfig) -> nullcontext[_Snapshot]:
        return nullcontext(_Snapshot())

    monkeypatch.setattr(po_placement, "_open_reader", open_fixture)
    return read_po_config(config)


def _require_outputs(report: PoPlacementReport) -> tuple[Path, Path, Path, Path]:
    assert report.candidate is not None
    assert report.qa is not None
    assert report.register is not None
    assert report.manifest is not None
    return report.candidate, report.qa, report.register, report.manifest


def test_multilayer_reprojection_readback_and_repeat(trial: PoPlacementConfig) -> None:
    source_paths = (trial.channels.path, trial.configuration, trial.xmdf, trial.mesh)
    before = {path: path.read_bytes() for path in source_paths}
    assert trial.prefix == "PARA"
    assert trial.criteria.min_vector_quantity == "velocity"
    preview = run_po_placement(trial)
    assert preview.counts == {"accepted": 1, "rejected": 1}
    assert not trial.output_directory.exists()

    report = run_po_placement(trial, write=True, wrapper_version="trial")
    candidate, qa, register, manifest = _require_outputs(report)
    metadata = json.loads(manifest.read_text(encoding="utf-8"))
    assert metadata["status"] == "engineering_trial"
    assert metadata["source"]["run_id"] == "Fixture"
    assert metadata["vector_threshold_evidence"] == {
        "declared_quantity": "velocity",
        "effective_quantity": "velocity",
        "effective_unit": "m/s",
        "basis": "reader_dataset_convention_and_operator_confirmation",
    }
    assert metadata["software"]["wrapper"] == "trial"
    assert report.read_gis_po == f"Read GIS PO == {candidate} >> {trial.output_layer}"
    assert {path: path.read_bytes() for path in source_paths} == before
    with fiona.open(candidate, layer=trial.output_layer) as layer:
        assert CRS.from_wkt(layer.crs_wkt or "").to_epsg() == 28350
        assert list(layer.schema["properties"].items()) == [
            ("Type", "str:20"),
            ("Label", "str:30"),
            ("Comment", "str:250"),
        ]
        feature = next(iter(layer))
        assert feature.properties["Type"] == "Q_"
        assert feature.properties["Label"] == "PARA_002"
        assert feature.geometry is not None
        line = shape(feature.geometry)
        assert isinstance(line, LineString)
        assert line.coords[0] == pytest.approx((_EAST - 9, _NORTH + 2), abs=1e-7)
        assert line.coords[1] == pytest.approx((_EAST + 9, _NORTH + 2), abs=1e-7)

    assert set(fiona.listlayers(qa)) == {"stations", "directions"}
    with fiona.open(qa, layer="stations") as stations:
        station_a, station_b = list(stations)
        assert station_a.properties["station_id"] == "A"
        assert station_a.properties["outcome"] == "accepted"
        assert station_a.properties["crossing_directional"] == station_a.properties["crossing_positions"]
        assert station_a.properties["crossing_reverse"] == station_a.properties["crossing_oblique"] == 0
        assert station_a.properties["crossing_net_normal_fraction"] == pytest.approx(1)
        assert station_b.properties["reason"] == "station_outside_or_on_site_boundary"
        assert station_b.geometry is not None
    with fiona.open(qa, layer="directions") as directions:
        assert len(directions) == 1

    with pytest.raises(FileExistsError, match="new output directory"):
        run_po_placement(trial, write=True)
    repeated = run_po_placement(
        replace(
            trial,
            prior_register=register,
            existing_po=(*trial.existing_po, LayerSource(candidate, trial.output_layer)),
            prefix="COPY",
            output_directory=trial.output_directory.with_name("repeat"),
        ),
        write=True,
    )
    assert [item.label for item in repeated.results] == ["PARA_002", None]


def test_above_999_and_retired_ids(trial: PoPlacementConfig) -> None:
    prior = trial.configuration.with_name("prior.csv")
    with prior.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(("channel_id", "station_id", "label"))
        writer.writerows(("retired", number, f"PARA_{number:03d}") for number in range(2, 1000))
    report = run_po_placement(replace(trial, prior_register=prior), write=True)
    _, _, register, _ = _require_outputs(report)
    assert report.results[0].label == "PARA_1000"
    assert "retired,2,PARA_002" in register.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    ("label", "expected"),
    [
        ("PARA_001", "Conflicting historical PO label"),
        ("para_001", "Conflicting historical PO label"),
        ("COPY_1", "Conflicting or invalid project-wide numeric PO ID"),
    ],
)
def test_existing_label_collisions_abort_before_analysis(
    trial: PoPlacementConfig, monkeypatch: pytest.MonkeyPatch, label: str, expected: str
) -> None:
    prior = trial.configuration.with_name("prior.csv")
    prior.write_text(f"channel_id,station_id,label\nreach,A,{label}\n", encoding="utf-8")

    def broken_reader(_config: PoPlacementConfig) -> None:
        pytest.fail("Invalid reservations should be detected before the hydraulic reader is opened")

    monkeypatch.setattr(po_placement, "_open_reader", broken_reader)
    with pytest.raises(ValueError, match=expected):
        run_po_placement(replace(trial, prior_register=prior), write=True)
    assert not trial.output_directory.exists()


def test_existing_candidate_for_another_station_cannot_claim_a_prior_label(trial: PoPlacementConfig) -> None:
    prior = trial.configuration.with_name("prior.csv")
    prior.write_text("channel_id,station_id,label\nreach,A,PARA_002\n", encoding="utf-8")
    _layer(
        trial.channels.path,
        "other_candidates",
        "LineString",
        {"Type": "str:20", "Label": "str:30", "Comment": "str:250"},
        [(LineString([(0, 1), (2, 1)]), {"Type": "Q_", "Label": "PARA_002", "Comment": "reach / B"})],
    )
    conflicting = replace(
        trial,
        existing_po=(*trial.existing_po, LayerSource(trial.channels.path, "other_candidates")),
        prior_register=prior,
    )
    with pytest.raises(ValueError, match="Conflicting historical PO label"):
        run_po_placement(conflicting, write=True)
    assert not trial.output_directory.exists()


def test_duplicate_ids_and_case_insensitive_existing_collisions(trial: PoPlacementConfig) -> None:
    _layer(
        trial.channels.path,
        "duplicate_sites",
        "Polygon",
        {"site": "str"},
        [(box(0, 0, 1, 1), {"site": "reach"}), (box(2, 2, 3, 3), {"site": "reach"})],
    )
    with pytest.raises(ValueError, match="Duplicate persistent ID"):
        run_po_placement(replace(trial, channels=LayerSource(trial.channels.path, "duplicate_sites")), write=True)
    _layer(
        trial.channels.path,
        "conflict",
        "Point",
        {"Label": "str"},
        [(Point(0, 0), {"Label": "para_001"})],
    )
    with pytest.raises(ValueError, match="Conflicting existing PO labels"):
        run_po_placement(
            replace(trial, existing_po=(*trial.existing_po, LayerSource(trial.channels.path, "conflict"))), write=True
        )
    assert not trial.output_directory.exists()


@pytest.mark.parametrize(
    ("old", "new", "reason"),
    [
        ('result_crs = "EPSG:28350"', 'result_crs = "EPSG:28351"', "must match project_crs"),
        ('project_crs = "EPSG:28350"', 'project_crs = "EPSG:4326"', "projected east/north CRS"),
        ("confirm_result_si = true", "confirm_result_si = false", "confirm_result_si"),
        ("radius_m = 6", "radius_m = inf", "criteria.radius_m"),
        ('min_vector_quantity = "velocity"', 'min_vector_quantity = "discharge"', "criteria.min_vector_quantity"),
    ],
)
def test_explicit_qualification_settings(trial: PoPlacementConfig, old: str, new: str, reason: str) -> None:
    path = trial.configuration
    path.write_text(path.read_text(encoding="utf-8").replace(old, new), encoding="utf-8")
    with pytest.raises(ValueError, match=reason):
        read_po_config(path)


def test_vector_quantity_mismatch_refuses_before_publication(trial: PoPlacementConfig) -> None:
    criteria = replace(trial.criteria, min_vector_quantity="unit_discharge")
    with pytest.raises(ValueError, match=r"min_vector_quantity.*selected"):
        run_po_placement(replace(trial, criteria=criteria), write=True)
    assert not trial.output_directory.exists()


def test_legacy_vector_quantity_remains_selected_dataset(trial: PoPlacementConfig) -> None:
    path = trial.configuration
    path.write_text(
        path.read_text(encoding="utf-8").replace('min_vector_quantity = "velocity"\n', ""), encoding="utf-8"
    )
    legacy = read_po_config(path)
    assert legacy.criteria.min_vector_quantity is None
    assert run_po_placement(legacy).counts == {"accepted": 1, "rejected": 1}


def test_concurrent_destination_or_failed_write_preserves_existing_files(
    trial: PoPlacementConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_qa: Callable[..., None] = po_placement._write_qa  # pyright: ignore[reportPrivateUsage]

    def race(*args: object, **kwargs: object) -> None:
        write_qa(*args, **kwargs)
        trial.output_directory.mkdir()
        (trial.output_directory / "lock.txt").write_text("existing output", encoding="utf-8")

    monkeypatch.setattr(po_placement, "_write_qa", race)
    with pytest.raises(FileExistsError):
        run_po_placement(trial, write=True)
    assert sorted(path.name for path in trial.output_directory.iterdir()) == ["lock.txt"]
    assert (trial.output_directory / "lock.txt").read_text(encoding="utf-8") == "existing output"
    assert not list(trial.output_directory.parent.glob(".ryan-stage-*"))
