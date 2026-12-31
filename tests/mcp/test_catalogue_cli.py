"""Discovery shares MCP metadata without executing any target."""

import json

import pytest

from ryan_library.cli.catalogue import main
from ryan_library.mcp.guides import engineering_guide, start_guide


def test_search_and_describe(capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RYAN_MCP_PROFILE", "create")
    assert main(["search", "CULVERT", "maximums", "--domain", "tuflow", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert "tuflow_culvert_maximums" in {item["id"] for item in result["workflows"]}
    assert all(item["domain"] == "tuflow" for item in result["workflows"])
    assert main(["describe", "tuflow_culvert_maximums"]) == 0
    assert "combine_culvert_maximums.py" in capsys.readouterr().out
    assert main(["list", "--domain", "unknown"]) == 0
    assert "No matching workflows" in capsys.readouterr().out


def test_unknown_id_rejected() -> None:
    with pytest.raises(SystemExit, match="2"):
        main(["describe", "../invalid"])


@pytest.mark.parametrize("topic", ["start", "engineering"])
def test_installed_guide(capsys: pytest.CaptureFixture[str], topic: str) -> None:
    assert main(["guide"] if topic == "start" else ["guide", topic]) == 0
    expected = start_guide() if topic == "start" else engineering_guide()
    assert capsys.readouterr().out == expected
    assert "check_repo_health" in expected or "PMP Toolkit" in expected


def test_guide_rejects_arbitrary_paths() -> None:
    with pytest.raises(SystemExit, match="2"):
        main(["guide", "../README.md"])


def test_health_reports_entry_point_scope(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["health", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["workflow_availability_scope"] == "entry_point_only"
    assert result["workflow_count_visible"] <= result["workflow_count_total"]
    assert result["python_executable"]
