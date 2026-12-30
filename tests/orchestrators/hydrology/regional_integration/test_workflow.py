"""Portable contract checks and opt-in-by-availability actual component replay."""

import csv
import json
import os
from importlib.util import find_spec
from math import isclose
from pathlib import Path
from typing import cast

import pytest

from ryan_library.orchestrators.hydrology.regional_hydrology_workflow import (
    INPUT_FIELDS,
    bound_manifest,
    digest,
    geometry_holds,
    load_config,
    object_value,
    read_json,
    run_project,
)

FIXTURES = Path(__file__).parents[3] / "fixtures" / "regional-integration"


def make_config(tmp_path: Path, source: Path) -> Path:
    path = tmp_path / "project.json"
    path.write_text(
        json.dumps(
            {
                "schema": "regional-project-v1",
                "project_id": "synthetic",
                "output_dir": "review",
                "reviewed_catchments": {
                    "path": str(source),
                    "sha256": digest(source),
                    "review_evidence": "Synthetic replay only; no engineering approval",
                },
                "reviewed_rffe": None,
                "rffp_comparison": True,
                "requested_method_families": ["pilbara", "rffe", "wheatbelt"],
            }
        ),
        encoding="utf-8",
    )
    return path


def test_config_and_input_hash(tmp_path: Path) -> None:
    source = tmp_path / "input.csv"
    source.write_bytes((FIXTURES / "catchments.csv").read_bytes())
    config = make_config(tmp_path, source)
    assert load_config(config).catchments.path == source.resolve()
    source.write_text("changed", encoding="utf-8")
    with pytest.raises(ValueError, match="changed reviewed input"):
        load_config(config)


def test_duplicate_json(tmp_path: Path) -> None:
    path = tmp_path / "duplicate.json"
    path.write_text('{"schema": 1, "schema": 2}', encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate JSON key"):
        read_json(path)


def test_held_geometry_cannot_be_enriched(tmp_path: Path) -> None:
    source = tmp_path / "held.csv"
    row: dict[str, str] = dict.fromkeys(INPUT_FIELDS, "")
    row.update(
        catchment_id="HELD", geometry_source="ENGINEERING HOLD; original warning", slope_source="ENGINEERING HOLD"
    )
    with source.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=sorted(INPUT_FIELDS))
        writer.writeheader()
        writer.writerow(row)
    assert "original warning" in geometry_holds(source)["HELD"]
    row["mar_mm"] = "300"
    with source.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=sorted(INPUT_FIELDS))
        writer.writeheader()
        writer.writerow(row)
    with pytest.raises(ValueError, match="Held geometry enriched"):
        geometry_holds(source)


def test_manifest_tamper(tmp_path: Path) -> None:
    artifact = tmp_path / "a.csv"
    artifact.write_bytes(b"expected")
    (tmp_path / "manifest.json").write_text(json.dumps({"outputs": {"a.csv": digest(artifact)}}), encoding="utf-8")
    bound_manifest(tmp_path, "manifest.json", {"a.csv"})
    artifact.write_bytes(b"changed")
    with pytest.raises(ValueError, match="Artifact hash mismatch"):
        bound_manifest(tmp_path, "manifest.json", {"a.csv"})


@pytest.mark.parametrize("dictionary", [False, True])
def test_real_offline_replay(tmp_path: Path, dictionary: bool) -> None:
    for module in (
        "ryan_library.functions.hydrology.regional_flow",
        "ryan_library.functions.hydrology.regional_flow_comparison",
        "ryan_library.functions.hydrology.regional_flow_reporting",
        "openpyxl",
    ):
        if find_spec(module) is None:
            pytest.skip(f"Pending integrated component or dependency: {module}")
    source = FIXTURES / "catchments.csv"
    original = digest(source)
    config = make_config(tmp_path, source)
    if dictionary:
        if find_spec("ryan_library") is None and os.environ.get("REQUIRE_RYAN_TOOLS") != "1":
            pytest.skip("Optional hydrology extra not installed")
        payload = read_json(config)
        payload["data_dictionary"] = True
        config.write_text(json.dumps(payload), encoding="utf-8")
    output = run_project(config, report_format="legacy")
    assert digest(source) == original
    assert (output / "excel" / "regional_flow_report.xlsx").is_file()
    assert not list(tmp_path.glob(".regional-stage-*"))
    manifest = read_json(output / "integration_manifest.json")
    hashes = manifest["component_source_hashes"]
    assert isinstance(hashes, dict)
    assert "ryan_library.functions.hydrology.regional_schema" in hashes
    assert "ryan_library.orchestrators.hydrology.regional_hydrology_workflow" in hashes
    assert "ryan_library.orchestrators.hydrology.regional_flow_workflow" in hashes
    report = read_json(output / "excel" / "report_manifest.json")
    assert ("data_dictionary_builder" in report) is dictionary
    assert report["integration_results_sha256"] == digest(output / "common_results.json")
    sheet_counts = object_value(report["sheet_data_rows"])
    assert sheet_counts["Method inventory"] == 4
    payload = read_json(output / "common_results.json")
    inventory = payload["method_inventory"]
    assert isinstance(inventory, list)
    assert any(object_value(row)["method"] == "FLAVELL_WHEATBELT_2012" for row in cast(list[object], inventory))
    records = payload["records"]
    assert isinstance(records, list)
    # Native CSV is also independently checked against a pre-existing reference benchmark.
    with (output / "native_run" / "flow_comparison.csv").open(encoding="utf-8-sig", newline="") as stream:
        native = list(csv.DictReader(stream))
    assert len(native) == 36
    node = next(
        row
        for row in native
        if row["catchment_id"] == "NODE" and row["method"] == "FLAVELL_PILBARA_2000" and row["source_ari_years"] == "20"
    )
    assert isclose(float(node["flow_m3s"]), 739.742556553, rel_tol=1e-9)
    assert all(not row["flow_m3s"] for row in native if row["catchment_id"] == "HELD")


def test_dictionary_config_is_explicit(tmp_path: Path) -> None:
    path = make_config(tmp_path, FIXTURES / "catchments.csv")
    assert load_config(path).data_dictionary is False
    payload = read_json(path)
    payload["data_dictionary"] = True
    path.write_text(json.dumps(payload), encoding="utf-8")
    assert load_config(path).data_dictionary is True
    payload["data_dictionary"] = "true"
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="data_dictionary must be boolean"):
        load_config(path)


def test_stage_failure_does_not_publish(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from ryan_library.orchestrators.hydrology import regional_hydrology_workflow as workflow

    config = make_config(tmp_path, FIXTURES / "catchments.csv")

    def fail(_path: Path, _config: workflow.Config, stage: Path) -> None:
        (stage / "partial.txt").write_text("incomplete", encoding="utf-8")
        msg = "injected failure"
        raise ValueError(msg)

    monkeypatch.setattr(workflow, "_run_staged", fail)
    with pytest.raises(ValueError, match="injected failure"):
        run_project(config, report_format="legacy")
    assert not (tmp_path / "review").exists()
    assert not list(tmp_path.glob(".regional-stage-*"))


def test_publication_collision_preserves_existing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from ryan_library.orchestrators.hydrology import regional_hydrology_workflow as workflow

    config = make_config(tmp_path, FIXTURES / "catchments.csv")

    def race(_path: Path, settings: workflow.Config, stage: Path) -> None:
        workflow.write_json(stage / "integration_manifest.json", {"outputs": {}})
        settings.output.mkdir()
        (settings.output / "existing.txt").write_text("preserve", encoding="utf-8")

    monkeypatch.setattr(workflow, "_run_staged", race)
    with pytest.raises(FileExistsError):
        run_project(config, report_format="legacy")
    assert (tmp_path / "review" / "existing.txt").read_text(encoding="utf-8") == "preserve"
    assert not (tmp_path / "review" / "integration_manifest.json").exists()


def test_arr1987_batch_preserves_refusal_and_historical_basis(tmp_path: Path) -> None:
    if find_spec("openpyxl") is None:
        pytest.skip("Optional reporting dependency not installed")
    source = FIXTURES / "catchments.csv"
    config = make_config(tmp_path, source)
    with source.open(encoding="utf-8-sig", newline="") as stream:
        node = next(row for row in csv.DictReader(stream) if row["catchment_id"] == "NODE")
    requests = tmp_path / "arr1987.json"
    requests.write_text(
        json.dumps(
            [
                {
                    "review": {
                        "catchment_id": "NODE",
                        "geometry_source": node["geometry_source"],
                        "slope_method": node["slope_method"],
                        "slope_source": node["slope_source"],
                        "regions": [],
                        "quantities": {},
                        "ifd_basis": "BoM2016",
                    },
                    "method": "ARR1987_PILBARA_PRM",
                    "frequency": 50,
                    "frequency_kind": "ARI_year",
                }
            ]
        ),
        encoding="utf-8",
    )
    payload = read_json(config)
    payload["requested_method_families"] = ["pilbara", "rffe", "arr1987"]
    payload["arr1987_requests"] = {
        "path": str(requests),
        "sha256": digest(requests),
        "review_evidence": "Synthetic rejection check",
    }
    config.write_text(json.dumps(payload), encoding="utf-8")
    output = run_project(config, report_format="legacy")
    common = read_json(output / "common_results.json")
    held = common["held_screening_records"]
    assert isinstance(held, list)
    held_records = cast(list[object], held)
    assert len(held_records) == 1
    record = object_value(held_records[0])
    assert record["peak_flow_m3s"] is None
    assert record["annual_aep_percent"] is None
    assert "HISTORICAL_RAINFALL_UNVERIFIED" in str(record["reason"])
    assert record["source_trace_sha256"] == digest(output / "arr1987_screening.json")
    report = read_json(output / "excel" / "report_manifest.json")
    counts = object_value(report["sheet_data_rows"])
    assert counts["Held screening"] == 1


def test_interrupted_publication_has_no_completion_marker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from ryan_library.orchestrators.hydrology import regional_hydrology_workflow as workflow

    config = make_config(tmp_path, FIXTURES / "catchments.csv")

    def stage(_path: Path, _settings: workflow.Config, staged: Path) -> None:
        for name in ("a.txt", "b.txt"):
            (staged / name).write_text(name, encoding="utf-8")
        workflow.write_json(
            staged / "integration_manifest.json",
            {"outputs": {name: digest(staged / name) for name in ("a.txt", "b.txt")}},
        )

    rename = Path.rename

    def interrupt(self: Path, target: Path) -> Path:
        if self.name == "b.txt":
            msg = "injected publication interruption"
            raise OSError(msg)
        return rename(self, target)

    monkeypatch.setattr(workflow, "_run_staged", stage)
    monkeypatch.setattr(Path, "rename", interrupt)
    with pytest.raises(OSError, match="injected publication interruption"):
        run_project(config, report_format="legacy")
    partial = tmp_path / "review"
    assert (partial / "a.txt").exists()
    assert not (partial / "integration_manifest.json").exists()
    with pytest.raises((FileExistsError, ValueError)):
        run_project(config, report_format="legacy")
