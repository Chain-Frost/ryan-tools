"""Read-only TUFLOW rain/loss inventory fixture tests."""

# Tests deliberately exercise internal validation and use of private helpers.
# pyright: reportPrivateUsage=false

import importlib.util
import json
import shutil
import sys
from collections.abc import Iterator
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from types import ModuleType
from typing import ClassVar, Self

import fiona
import pandas as pd
import pytest
from shapely.geometry import Polygon, box, mapping

import ryan_library.orchestrators.tuflow.rainfall_input_audit as audit_module
from ryan_library.functions.tuflow.command_plan import CommandPlan, PlannedRun
from ryan_library.orchestrators.tuflow.rainfall_generation_evidence import associate_generation
from ryan_library.orchestrators.tuflow.rainfall_input_audit import (
    _material_definition,
    _soil_definition,
    audit_command_plan,
    factor_groups,
    forcing_groups,
)


class GisPath:
    def __str__(self) -> str:
        return "gis.gpkg >> rf_R"

    def gis_attributes(self) -> list[dict[str, object]]:
        return [{"Name": "RF1", "f1": 1.5, "f2": 0.0}]


class GisInput:
    lhs = "Read GIS RF"

    def __init__(self) -> None:
        self.files = [GisPath()]


class BC:
    df = pd.DataFrame(
        {"Source": ["event.csv"], "Column 2": ["TP01"], "Mult Col 2": [1.2], "Add Col 2": [0.0]},
        index=["RF1"],
    )

    def value(self, name: str) -> pd.DataFrame:
        assert name == "RF1"
        return pd.DataFrame({"TP01": [10.0, 20.0]})


class Materials:
    df = pd.DataFrame({"Rainfall Losses": ["30,5", "0,0"], "Fraction Impervious": [0.0, 0.5]}, index=[1, 2])


class Soils:
    df = pd.DataFrame({"Method": ["ILCL"]}, index=[3])

    def value(self, soil_id: int) -> dict[str, str | float]:
        assert soil_id == 3
        return {"method": "ILCL", "IL": 20.0, "CL": 3.0}


class Context:
    def find_input(self, *, recursive: bool = False) -> list[GisInput]:
        assert recursive
        return [GisInput()]

    def bc_dbase(self) -> BC:
        return BC()

    def mat_file(self) -> Materials:
        return Materials()

    def soils_file(self) -> Soils:
        return Soils()


class Model:
    def __init__(self, path: Path) -> None:
        self.path = path

    def context(self, flags: dict[str, str]) -> Context:
        assert flags
        return Context()


def test_selected_run_inventory_and_factor_groups(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_gis_records(path: object) -> tuple[dict[str, object], ...]:
        assert isinstance(path, GisPath)
        return tuple(path.gis_attributes())

    monkeypatch.setattr(audit_module, "_gis_records", fake_gis_records)
    runs = tuple(
        PlannedRun(
            index=number,
            source=Path("runs.txt"),
            line_start=number,
            line_end=number,
            tcf=Path("model.tcf"),
            working_directory=Path.cwd(),
            flag_pairs=(("e1", event),),
            arguments=("-e1", event),
            executable=None,
        )
        for number, event in ((1, "a"), (2, "b"))
    )
    plan = CommandPlan(source=Path("runs.txt"), runs=runs, directories=(), ignored_statements=0, syntax="commands")
    audit = audit_command_plan(plan, model_factory=Model)
    assert len(audit.runs) == 2
    assert audit.runs[0].rainfall[0].bc_adjusted_sum_mm == 30.0
    assert audit.runs[0].rainfall[0].bc_adjusted_series == ((0.0, 10.0), (1.0, 20.0))
    assert audit.runs[0].rainfall[0].gis_sources == ("gis.gpkg >> rf_R",)
    assert audit.runs[0].selected_inputs[0].command == "Read GIS RF"
    assert audit.runs[0].working_directory == str(Path.cwd())
    assert audit.runs[0].rainfall[0].spatially_adjusted_sum_mm is None
    assert audit.runs[0].materials[0].initial_loss_mm == 30.0
    assert audit.runs[0].soils[0].parameters[0] == ("CL", "3.0")
    assert audit.runs[0].spatial_combinations_verified is False
    assert len(factor_groups(audit)) == 1
    assert list(factor_groups(audit).values()) == [(1, 2)]
    assert list(forcing_groups(audit).values()) == [(1, 2)]
    first, second = audit.runs
    changed = replace(second.rainfall[0], bc_adjusted_series=((0.0, 15.0), (1.0, 15.0)))
    different = audit_module.RainfallAudit((first, replace(second, rainfall=(changed,))))
    assert list(factor_groups(different).values()) == [(1, 2)]
    assert list(forcing_groups(different).values()) == [(1,), (2,)]
    assert any(finding.code == "SPATIAL_COMBINATION_UNRESOLVED" for finding in audit.runs[0].findings)


def test_missing_optional_material_losses_and_impervious_default_to_zero() -> None:
    material = _material_definition(1, {"Manning's n": 0.03, "Rainfall Losses": ""})
    assert material.status == "defined"
    assert material.initial_loss_mm == 0.0
    assert material.continuing_loss_mm_h == 0.0
    assert material.fraction_impervious == 0.0
    roughness_only = _material_definition(2, {"Manning's n": 0.03})
    assert roughness_only.status == "defined"
    assert roughness_only.initial_loss_mm == 0.0
    assert roughness_only.continuing_loss_mm_h == 0.0
    assert roughness_only.fraction_impervious == 0.0
    assert _material_definition(3, {"Unexpected": 0.03}).status == "unresolved"


def test_invalid_explicit_material_loss_remains_unresolved() -> None:
    material = _material_definition(1, {"Rainfall Losses": "invalid", "Fraction Impervious": 0.0})
    assert material.status == "unresolved"
    assert material.initial_loss_mm is None


def test_missing_material_schema_is_unresolved() -> None:
    class MaterialWithUnknownColumns:
        df: ClassVar[pd.DataFrame] = pd.DataFrame([[0.03, "30,5", 0.5]], index=[1])

    rows = audit_module._db_rows(MaterialWithUnknownColumns())
    assert _material_definition(1, rows[0][1]).status == "unresolved"

    class MaterialWithSupportedColumns:
        COLUMN_NAMES: ClassVar[list[str]] = ["Manning's n", "Rainfall Losses", "Fraction Impervious"]
        df: ClassVar[pd.DataFrame] = pd.DataFrame([[0.03, "30,5", 0.5]], index=[1])

    parsed = _material_definition(1, audit_module._db_rows(MaterialWithSupportedColumns())[0][1])
    assert parsed.initial_loss_mm == 30
    assert parsed.continuing_loss_mm_h == 5
    assert parsed.fraction_impervious == 0.5


def test_invalid_soil_parameters_cannot_be_reported_defined() -> None:
    assert _soil_definition(1, {"method": "ILCL", "IL": float("nan"), "CL": 2.0}).status == "unresolved"
    assert _soil_definition(1, {"method": "GA", "Suction": 3}).status == "unresolved"
    assert _soil_definition(1, {"method": "ILCL", "IL": 0, "CL": 0}).status == "defined"


def test_selected_empty_soil_database_cannot_be_treated_as_absent() -> None:
    class EmptySoils:
        df: ClassVar[pd.DataFrame] = pd.DataFrame({"Method": []})

    class EmptySoilContext:
        def soils_file(self) -> EmptySoils:
            return EmptySoils()

    findings: list[audit_module.Finding] = []
    assert not audit_module._soil_rows(EmptySoilContext(), findings, 1)
    assert any(item.code == "SOIL_UNRESOLVED" for item in findings)


def test_ts1_group_uses_group_metadata_and_selected_column(monkeypatch: pytest.MonkeyPatch) -> None:
    class Groups(Context):
        def bc_dbase(self) -> BC:
            class GroupBC(BC):
                df = pd.DataFrame({"Source": ["rain.ts1"], "Column 2": [""], "Mult Col 2": [1.2]}, index=["Group"])

                def value(self, name: str) -> pd.DataFrame:
                    assert name == "N1|Group"
                    return pd.DataFrame({"N1": [3.0, 4.0]})

            return GroupBC()

    def selected_names(*_args: object) -> dict[str, tuple[str | None, str | None]]:
        return {"N1|Group": (None, None)}

    monkeypatch.setattr(audit_module, "_active_rainfall_names", selected_names)
    findings: list[audit_module.Finding] = []
    rows = audit_module._rainfall_rows(Groups(), findings, 1)
    assert rows[0].column == "N1"
    assert rows[0].bc_adjusted_sum_mm == 7
    assert not any(item.code == "RF_BC_MISSING" for item in findings)


def test_bad_explicit_bc_multiplier_is_unresolved(monkeypatch: pytest.MonkeyPatch) -> None:
    class Bad(Context):
        def bc_dbase(self) -> BC:
            class BadBC(BC):
                df = pd.DataFrame(
                    {"Source": ["event.csv"], "Column 2": ["TP01"], "Mult Col 2": ["broken"]}, index=["RF1"]
                )

            return BadBC()

    def selected_names(*_args: object) -> dict[str, tuple[str | None, str | None]]:
        return {"RF1": (None, None)}

    monkeypatch.setattr(audit_module, "_active_rainfall_names", selected_names)
    findings: list[audit_module.Finding] = []
    rows = audit_module._rainfall_rows(Bad(), findings, 1)
    assert rows[0].status == "unresolved"
    assert rows[0].bc_adjusted_sum_mm is None
    assert any(item.code == "RF_SERIES_UNRESOLVED" for item in findings)


def test_partial_rainfall_not_grouped() -> None:
    boundary = audit_module.RainfallBoundary(
        "RF1", "rain.csv", "TP01", "1", "0", None, None, 10, None, "bc-adjusted-only"
    )
    valid = audit_module.RunAudit(1, "a.tcf", (), "runs.txt:1", (boundary,), (), (), ())
    partial = audit_module.RunAudit(
        2, "a.tcf", (), "runs.txt:2", (boundary,), (), (), (audit_module.Finding(2, "RF_BC_MISSING", "RF2"),)
    )
    assert list(factor_groups(audit_module.RainfallAudit((valid, partial))).values()) == [(1,)]


def test_gis_reader_uses_supported_context_manager_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    closed: list[str] = []

    class GISAttributes:
        def __init__(self, path: object) -> None:
            assert path == "gis.gpkg >> rf_R"

        def __enter__(self) -> Self:
            return self

        def __exit__(self, *_args: object) -> None:
            closed.append("closed")

        def __iter__(self) -> Iterator[dict[str, object]]:
            yield {"Name": "RF1", "f1": 1.2}

    root = ModuleType("pytuflow")
    util = ModuleType("pytuflow.util")
    gis = ModuleType("pytuflow.util.gis")
    gis.__dict__["GISAttributes"] = GISAttributes
    util.__dict__["gis"] = gis
    monkeypatch.setitem(sys.modules, "pytuflow", root)
    monkeypatch.setitem(sys.modules, "pytuflow.util", util)
    monkeypatch.setitem(sys.modules, "pytuflow.util.gis", gis)
    assert audit_module._gis_records("gis.gpkg >> rf_R") == ({"Name": "RF1", "f1": 1.2},)
    assert closed == ["closed"]


def test_conflicting_gis_rainfall_factors_do_not_enter_equivalence_group(monkeypatch: pytest.MonkeyPatch) -> None:
    def conflicting_records(_path: object) -> tuple[dict[str, object], ...]:
        return ({"Name": "RF1", "f1": 1.2}, {"Name": "RF1", "f1": 2.0})

    monkeypatch.setattr(audit_module, "_gis_records", conflicting_records)
    run = PlannedRun(
        index=1,
        source=Path("runs.txt"),
        line_start=1,
        line_end=1,
        tcf=Path("model.tcf"),
        working_directory=Path.cwd(),
        flag_pairs=(("e1", "a"),),
        arguments=("-e1", "a"),
        executable=None,
    )
    plan = CommandPlan(Path("runs.txt"), (run,), (), 0, "commands")
    audit = audit_command_plan(plan, model_factory=Model)
    assert any(item.code == "RF_FACTOR_CONFLICT" for item in audit.runs[0].findings)
    assert not factor_groups(audit)


@pytest.mark.parametrize("times", [(0.0, 0.0), (1.0, 0.0), (0.0, float("inf"))])
def test_unresolved_bc_time_coordinates(times: tuple[float, float]) -> None:
    class InvalidTimeBC:
        def value(self, name: str) -> pd.DataFrame:
            assert name == "RF1"
            return pd.DataFrame({"TP01": [10.0, 20.0]}, index=list(times))

    with pytest.raises(ValueError, match="strictly increasing"):
        audit_module._bc_series(InvalidTimeBC(), "RF1", {}, "TP01")


@pytest.mark.parametrize("value", ["nan", float("nan"), "inf", "<NA>"])
def test_explicit_invalid_material_values_are_not_neutral(value: str | float) -> None:
    assert _material_definition(1, {"Manning's n": 0.03, "Rainfall Losses": value}).status == "unresolved"
    assert _material_definition(1, {"Manning's n": 0.03, "Fraction Impervious": value}).status == "unresolved"


def test_installed_reader_distinguishes_blank_and_nan_material_fields(tmp_path: Path) -> None:
    from pytuflow import TCF

    materials = tmp_path / "materials.csv"
    materials.write_text(
        "Material ID,Manning's n,Rainfall Losses,Fraction Impervious\n"
        "1,0.03,,\n"
        "2,0.03,nan,0\n"
        '3,0.03,"0,0",nan\n'
        '4,0.03,"30,5",0.5\n',
        encoding="utf-8",
    )
    control = tmp_path / "model.tcf"
    control.write_text("Read Materials File == materials.csv\n", encoding="utf-8")
    findings: list[audit_module.Finding] = []
    rows = audit_module._material_rows(TCF(control).context(), findings, 1)
    assert [row.status for row in rows] == ["defined", "unresolved", "unresolved", "defined"]
    assert rows[0].initial_loss_mm == rows[0].continuing_loss_mm_h == rows[0].fraction_impervious == 0
    assert rows[3].initial_loss_mm == 30
    assert rows[3].continuing_loss_mm_h == 5
    assert rows[3].fraction_impervious == 0.5
    assert any(finding.code == "MATERIAL_LOSS_UNRESOLVED" for finding in findings)


def test_installed_context_preserves_nested_conditional_assignment_order(tmp_path: Path) -> None:
    from pytuflow import TCF

    control = tmp_path / "model.tcf"
    control.write_text("Geometry Control File == model.tgc\nRainfall Boundary Factor == 1.2\n", encoding="utf-8")
    (tmp_path / "model.tgc").write_text("Set Mat == 1\nRead File == nested.trd\nSet Soil == 10\n", encoding="utf-8")
    (tmp_path / "nested.trd").write_text(
        "If Scenario == DEV\nSet Mat == 2\nElse\nSet Mat == 3\nEnd If\n",
        encoding="utf-8",
    )
    model = TCF(control)
    for scenario, value in (("DEV", "2"), ("BASE", "3")):
        selected = audit_module.selected_input_inventory(model.context({"s1": scenario}))
        assignments = [item for item in selected if item.command.casefold() in {"set mat", "set soil"}]
        assert [item.value for item in assignments] == ["1", value, "10"]
        assert all(item.control_file and item.line_number for item in assignments)
        assert any(item.command.casefold() == "rainfall boundary factor" and item.value == "1.2" for item in selected)


@pytest.mark.parametrize("header", ["Rainfall Losses", "Rainfall Loss Parameters", "Infiltration Parameters"])
def test_material_loss_header_aliases(header: str) -> None:
    material = _material_definition(1, {"Manning's n": 0.03, header: "30,5"})
    assert (material.initial_loss_mm, material.continuing_loss_mm_h, material.status) == (30, 5, "defined")


def test_actual_pytuflow_global_boundary_bc_adjustments(tmp_path: Path) -> None:
    from pytuflow import TCF

    control = tmp_path / "model.tcf"
    control.write_text(
        "BC Control File == model.tbc\nBC Database == bc.csv\nRainfall Boundary Factor == 1.5\n",
        encoding="utf-8",
    )
    (tmp_path / "model.tbc").write_text("Global Rainfall BC == RF1\n", encoding="utf-8")
    (tmp_path / "bc.csv").write_text(
        "Name,Source,Column 1,Column 2,Add Col 1,Mult Col 2,Add Col 2\nRF1,rain.csv,Time,Depth,0.5,2,1\n",
        encoding="utf-8",
    )
    (tmp_path / "rain.csv").write_text("Time,Depth\n0,0\n1,2\n2,3\n", encoding="utf-8")
    findings: list[audit_module.Finding] = []
    rows = audit_module._rainfall_rows(TCF(control).context(), findings, 1)
    assert len(rows) == 1
    result = rows[0]
    assert result.boundary_kind == "global"
    assert result.bc_adjusted_series == ((0.5, 1.0), (1.5, 5.0), (2.5, 7.0))
    assert result.bc_adjusted_sum_mm == 13.0
    assert result.global_boundary_factor == 1.5
    assert result.boundary_factored_sum_mm == 19.5
    assert result.spatially_adjusted_sum_mm is None
    assert result.resolved_sources
    assert {item.code for item in findings} == {"SPATIAL_RF_UNVERIFIED"}


@pytest.mark.parametrize("token", ["nan", float("nan"), "inf", "<NA>"])
def test_invalid_gis_factor_is_not_treated_as_blank(token: str | float) -> None:
    findings: list[audit_module.Finding] = []
    locations: dict[str, tuple[str | None, str | None]] = {}
    audit_module._add_rainfall_location(locations, {"Name": "RF1", "f1": token}, "rf.shp", 1, findings)
    assert locations["RF1"][0] is not None
    assert any(item.code == "RF_FACTOR_UNRESOLVED" for item in findings)


def test_bc_aliases_and_proven_blank_adjustments(tmp_path: Path) -> None:
    from pytuflow import TCF

    control = tmp_path / "model.tcf"
    control.write_text("BC Control File == model.tbc\nBC Database == bc.csv\n", encoding="utf-8")
    (tmp_path / "model.tbc").write_text("Global Rainfall BC == RF1\nGlobal Rainfall BC == RF2\n", encoding="utf-8")
    (tmp_path / "bc.csv").write_text(
        "Name,Source,Time,Value,TimeAdd,ValueMult,ValueAdd\nRF1,rain.csv,Time,Depth,,,\nRF2,rain.csv,Time,Depth,,nan,\n",
        encoding="utf-8",
    )
    (tmp_path / "rain.csv").write_text("Time,Depth\n0,0\n1,2\n2,3\n", encoding="utf-8")
    findings: list[audit_module.Finding] = []
    rows = audit_module._rainfall_rows(TCF(control).context(), findings, 1)
    assert len(rows) == 2
    assert rows[0].bc_adjusted_sum_mm == 5.0
    assert rows[0].database_multiplier == "1"
    assert rows[1].bc_adjusted_sum_mm is None
    assert rows[1].database_multiplier.casefold() == "nan"
    assert any(item.code == "RF_SERIES_UNRESOLVED" and "RF2" in item.detail for item in findings)


@pytest.mark.parametrize("decimal_source", [False, True])
def test_fractional_bc_multiplier_matches_native_integer_source(tmp_path: Path, decimal_source: bool) -> None:
    from pytuflow import TCF

    control = tmp_path / "model.tcf"
    control.write_text("BC Control File == model.tbc\nBC Database == bc.csv\n", encoding="utf-8")
    (tmp_path / "model.tbc").write_text("Global Rainfall BC == RF1\n", encoding="utf-8")
    (tmp_path / "bc.csv").write_text(
        "Name,Source,Column 1,Column 2,Add Col 1,Mult Col 2,Add Col 2\nRF1,rain.csv,Time,Depth,,1.2,\n",
        encoding="utf-8",
    )
    source = tmp_path / "rain.csv"
    values = (0, 3, 0, 2, 0)
    text = "Time,Depth\n" + "".join(
        f"{i},{float(value) if decimal_source else value}\n" for i, value in enumerate(values)
    )
    source.write_text(text, encoding="utf-8")
    original = source.read_bytes()
    findings: list[audit_module.Finding] = []
    result = audit_module._rainfall_rows(TCF(control).context(), findings, 1)[0]
    assert result.status == "bc-adjusted-only"
    assert [time for time, _ in result.bc_adjusted_series] == list(range(5))
    assert [depth for _, depth in result.bc_adjusted_series] == pytest.approx([0, 3.6, 0, 2.4, 0])
    assert result.bc_adjusted_sum_mm == pytest.approx(6.0)
    assert source.read_bytes() == original
    assert {finding.code for finding in findings} == {"SPATIAL_RF_UNVERIFIED"}


def test_installed_none_soil_method_is_not_missing(tmp_path: Path) -> None:
    from pytuflow import TCF

    control = tmp_path / "model.tcf"
    control.write_text("Read Soils File == soils.tsoilf\n", encoding="utf-8")
    (tmp_path / "soils.tsoilf").write_text(
        "! Soil ID,Method,IL,CL\n1,ILCL,20,3\n2,ILCL,30,4\n3,NONE\n", encoding="utf-8"
    )
    findings: list[audit_module.Finding] = []
    rows = audit_module._soil_rows(TCF(control).context(), findings, 1)
    assert {row.soil_id: row.status for row in rows} == {1: "defined", 2: "defined", 3: "defined"}
    none = next(row for row in rows if row.soil_id == 3)
    assert none == audit_module.SoilDefinition(3, "NONE", (), "defined")
    assert not findings


def _generation_record_id(record: dict[str, object]) -> str:
    return sha256(json.dumps(record, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _generation_manifest(
    csv_path: Path, *, wrong_state: bool = False, location: dict[str, object] | None = None
) -> dict[str, object]:
    curves: dict[str, dict[str, object]] = {}
    events: dict[str, dict[str, object]] = {}
    columns: dict[str, dict[str, str]] = {}
    for column, token, duration, aep, scenario, arf, factor, upstream, kind in (
        ("Rainfall", "base", 30, "1%", None, 1, 1, False, "gross"),
        ("future", "future", 60, "2%", "2040", 0.85, 1.1, True, "excess"),
    ):
        curve: dict[str, object] = {
            "source": "source rainfall data",
            "aep": aep,
            "scenario": scenario,
            "climate_input_adjusted": upstream,
            "location": location or {"latitude": -27.4, "longitude": 153.1, "crs": "EPSG:4283", "role": "point"},
            "anchors": [{"duration_min": duration, "point_depth_mm": 10, "arf": arf, "rainfall_factor": factor}],
        }
        curve_id = _generation_record_id(curve)
        event: dict[str, object] = {
            "aep": aep,
            "scenario": scenario,
            "duration_min": duration,
            "timestep_min": 1,
            "rainfall_kind": kind,
            "curve": curve_id,
            "loading": "ML",
            "temporal_pattern": {"method": "nested_frequency", "loading": "ML"},
            "arf": {"target_factor": arf, "applied": arf != 1},
            "climate": {
                "input_adjusted": upstream,
                "target_factor": factor,
                "applied_during_generation": factor != 1,
            },
            "losses_applied": (kind == "excess") ^ wrong_state,
        }
        event_id = _generation_record_id(event)
        columns[column] = {"event": token, "evidence": event_id}
        curves[curve_id] = curve
        events[event_id] = event
    return {
        "native_qualified": False,
        "rainfall_provenance": {
            "schema_version": 1,
            "units": {"time": "h", "rainfall": "mm/interval", "anchor_depth": "mm"},
            "files": {csv_path.name: {"sha256": sha256(csv_path.read_bytes()).hexdigest(), "columns": columns}},
            "events": events,
            "curves": curves,
        },
    }


def _generation_run(csv_path: Path, column: str, token: str, index: int = 1) -> audit_module.RunAudit:
    boundary = audit_module.RainfallBoundary(
        "RF1",
        str(csv_path),
        column,
        "1.2",
        "0.2",
        "1.5",
        None,
        12.2,
        None,
        "bc-adjusted-only",
        bc_adjusted_series=((0.0, 0.0), (1.0, 12.2)),
        resolved_sources=(str(csv_path),),
    )
    return audit_module.RunAudit(index, "a.tcf", (("e1", token),), "runs.txt:1", (boundary,), (), (), ())


def test_generation_evidence_is_exact_and_shared(tmp_path: Path) -> None:
    csv_path = tmp_path / "model.csv"
    csv_path.write_text("Time,Rainfall,future\n0,0,0\n1,10,15\n", encoding="utf-8")
    receipt = tmp_path / "manifest.json"
    receipt.write_text(json.dumps(_generation_manifest(csv_path)), encoding="utf-8")
    runs = (
        _generation_run(csv_path, "Rainfall", "base"),
        _generation_run(csv_path, "future", "future", 2),
        *(_generation_run(csv_path, "Rainfall", "base", index) for index in range(3, 50)),
    )
    legacy = audit_module.RainfallAudit(runs)
    assert "rainfall_generation" not in legacy.to_dict()
    report = associate_generation(runs, (receipt,))
    audit = audit_module.RainfallAudit(runs, report)
    assert len(report.files) == 1
    assert len(report.events) == len(report.curves) == 2
    assert all(link.status == "verified" for link in report.links)
    assert report.links[0].event == report.links[-1].event
    assert {event["rainfall_kind"] for event in report.events.values()} == {"gross", "excess"}
    assert {event["duration_min"] for event in report.events.values()} == {30, 60}
    assert all(
        curve["location"] == {"latitude": -27.4, "longitude": 153.1, "crs": "EPSG:4283", "role": "point"}
        for curve in report.curves.values()
    )
    assert audit.to_dict()["runs"] == legacy.to_dict()["runs"]
    assert factor_groups(audit) == factor_groups(legacy)
    assert forcing_groups(audit) == forcing_groups(legacy)
    exported = json.loads(json.dumps(report.to_dict()))
    assert len(exported["datasets"]) == 1
    for key, row in exported["curves"].items():
        dataset = exported["datasets"][row.pop("dataset")]
        assert {**dataset, **row} == report.curves[key]
    serialized = json.dumps(audit.to_dict(), sort_keys=True)
    assert serialized == json.dumps(json.loads(serialized), sort_keys=True)


def test_generation_evidence_reports_rejected_and_missing_claims(tmp_path: Path) -> None:
    csv_path = tmp_path / "model.csv"
    csv_path.write_text("Time,Rainfall,future\n0,0,0\n1,10,15\n", encoding="utf-8")
    receipt = tmp_path / "manifest.json"
    document = _generation_manifest(csv_path)
    receipt.write_text(json.dumps(document), encoding="utf-8")
    first = _generation_run(csv_path, "Rainfall", "base")
    second = _generation_run(csv_path, "future", "base", 2)
    other = _generation_run(tmp_path / "unlisted.csv", "future", "future", 3)
    assert [link.status for link in associate_generation((first, second, other), (receipt,)).links] == [
        "verified",
        "rejected",
        "unknown",
    ]
    duplicate = associate_generation((first,), (receipt, receipt))
    assert duplicate.links[0].status == "rejected"
    assert duplicate.links[0].detail is not None
    assert "found 2" in duplicate.links[0].detail
    receipt.write_text('{"rainfall_provenance": {}, "rainfall_provenance": {}}', encoding="utf-8")
    malformed = associate_generation((first,), (receipt,))
    assert malformed.links[0].status == "unknown"
    assert "Duplicate JSON key" in malformed.manifest_diagnostics[0]
    receipt.write_text(json.dumps(_generation_manifest(csv_path, wrong_state=True)), encoding="utf-8")
    invalid = associate_generation((first,), (receipt,))
    assert invalid.links[0].status == "rejected"
    assert invalid.links[0].detail is not None
    assert "adjustment states" in invalid.links[0].detail
    receipt.write_text(json.dumps(document), encoding="utf-8")
    csv_path.write_text("Time,Rainfall,future\n0,0,0\n1,11,15\n", encoding="utf-8")
    stale = associate_generation((first,), (receipt,))
    assert stale.links[0].status == "rejected"
    assert stale.links[0].detail is not None
    assert "SHA-256 mismatch" in stale.links[0].detail


def _write_polygons(path: Path, layer: str, field: str, polygons: dict[str, Polygon]) -> None:
    with fiona.open(
        path,
        "w",
        driver="GPKG",
        layer=layer,
        crs="EPSG:4283",
        schema={"geometry": "Polygon", "properties": {field: "str"}},
    ) as stream:
        for name, polygon in polygons.items():
            stream.write({"geometry": mapping(polygon), "properties": {field: name}})


@pytest.mark.parametrize("cli_layers", [False, True])
@pytest.mark.parametrize("cli_inventory", [False, True])
def test_copied_wrapper_region_review(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cli_layers: bool, cli_inventory: bool
) -> None:
    """Review two layers and a crossing footprint, overriding each setting independently."""
    source = Path(__file__).parents[3] / "ryan-scripts/TUFLOW-python/model_management/audit_tuflow_rainfall.py"
    script = shutil.copy(source, tmp_path)
    spec = importlib.util.spec_from_file_location("audit_tuflow_rainfall", script)
    assert spec is not None
    assert spec.loader is not None
    wrapper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(wrapper)
    base = tmp_path / "model inputs"
    base.mkdir()
    (base / "runs.txt").write_text("TUFLOW.exe -e1 base model.tcf\n", encoding="utf-8")
    (base / "model.tcf").write_text("BC Control File == model.tbc\nBC Database == bc.csv\n", encoding="utf-8")
    (base / "model.tbc").write_text("Global Rainfall BC == RF1\n", encoding="utf-8")
    (base / "bc.csv").write_text("Name,Source,Column 1,Column 2\nRF1,rain.csv,Time,Rainfall\n", encoding="utf-8")
    rain = base / "rain.csv"
    rain.write_text("Time,Rainfall,future\n0,0,0\n1,10,15\n", encoding="utf-8")
    footprint = box(116.99, -31.01, 117.01, -30.99)
    location: dict[str, object] = {
        "latitude": -31,
        "longitude": 117,
        "crs": "EPSG:4283",
        "role": "centroid",
        "geometry_sha256": sha256(footprint.wkb).hexdigest(),
    }
    (base / "manifest.json").write_text(json.dumps(_generation_manifest(rain, location=location)), encoding="utf-8")
    _write_polygons(base / "inventory.gpkg", "catchments", "catchment", {"A": footprint})
    regions = Path("regions.gpkg")
    _write_polygons(
        base / regions,
        "patterns",
        "name",
        {"West": box(116.98, -31.02, 117.005, -30.98), "East": box(117.005, -31.02, 117.02, -30.98)},
    )
    _write_polygons(base / regions, "arf", "zone", {"Central": box(116.98, -31.02, 117.02, -30.98)})

    monkeypatch.setattr(wrapper, "WORKING_DIR", base)
    monkeypatch.setattr(wrapper, "RUN_FILES", [Path("runs.txt")])
    monkeypatch.setattr(wrapper, "RAINFALL_MANIFESTS", [Path("manifest.json")])
    layers = [
        ("PointTP.Region", regions, "patterns", "name"),
        ("ARFParams.Zone", regions, "arf", "zone"),
    ]
    inventory = Path("inventory.gpkg")
    monkeypatch.setattr(wrapper, "JSON_REPORT", Path("audit.json"))
    argv = [str(script), "--no-pause"]
    if cli_layers:
        layers = [("unused", Path("missing.gpkg"), "unused", "unused")]
        argv.extend(["--region-layer", "PointTP.Region", str(regions), "patterns", "name"])
        argv.extend(["--region-layer", "ARFParams.Zone", str(base / regions), "arf", "zone"])
    if cli_inventory:
        inventory = Path("missing.gpkg")
        argv.extend(["--catchment-inventory", "inventory.gpkg"])
    monkeypatch.setattr(wrapper, "REGION_LAYERS", layers)
    monkeypatch.setattr(wrapper, "CATCHMENT_INVENTORY", inventory)
    monkeypatch.setattr(sys, "argv", argv)
    assert wrapper.main() == 1  # The global rainfall boundary still has unverified spatial application.
    report = json.loads((base / "audit.json").read_text(encoding="utf-8"))
    assert "SPATIAL_RF_UNVERIFIED" in {item["code"] for item in report["runs"][0]["findings"]}
    generation = report["rainfall_generation"]
    assert generation["links"][0]["status"] == "verified"
    assert generation["catchment_inventory"] == str(base / "inventory.gpkg")
    patterns, arf = generation["region_reviews"]
    assert (patterns["purpose"], arf["purpose"]) == ("PointTP.Region", "ARFParams.Zone")
    assert patterns["status"] == "inside"
    assert patterns["footprint"]["status"] == "crossing"
    assert {item["name"]: item["percent"] for item in patterns["footprint"]["shares"]} == pytest.approx(
        {"West": 75, "East": 25}, abs=0.01
    )
    assert arf["footprint"]["status"] == "inside"
    assert arf["footprint"]["shares"][0]["name"] == "Central"
