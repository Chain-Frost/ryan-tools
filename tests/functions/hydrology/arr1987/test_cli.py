import json
from pathlib import Path
from typing import cast

import pytest

from ryan_library.functions.hydrology.arr1987.batch import screen_file

FIXTURE = Path(__file__).parents[3] / "fixtures" / "arr1987" / "synthetic_requests.json"


def test_offline_replay_and_no_overwrite(tmp_path: Path) -> None:
    output = tmp_path / "results.json"
    second = tmp_path / "second.json"
    screen_file(FIXTURE, output)
    screen_file(FIXTURE, second)
    assert output.read_bytes() == second.read_bytes()
    data = cast(dict[str, object], json.loads(output.read_text(encoding="utf-8")))
    rows = cast(list[dict[str, object]], data["comparison_rows"])
    assert rows[0]["status"] == "METHOD_BLOCKED"
    assert rows[1]["status"] == "UNSUPPORTED_EVENT"
    assert all(row["flow_m3s"] is None and row["aep_percent"] is None for row in rows)
    with pytest.raises(FileExistsError):
        screen_file(FIXTURE, output)


@pytest.mark.parametrize("raw", ['[{"method": "x", "method": "y"}]', "[]", "[NaN]", '[{"review": {}}]'])
def test_malformed_requests_no_output(tmp_path: Path, raw: str) -> None:
    source = tmp_path / "bad.json"
    target = tmp_path / "results.json"
    source.write_text(raw, encoding="utf-8")
    with pytest.raises(ValueError):
        screen_file(source, target)
    assert not target.exists()
