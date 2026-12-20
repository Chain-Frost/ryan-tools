"""No external RFFE requests."""

import hashlib
import json
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
import requests

from ryan_library.functions.hydrology.rffe import Catchment, parse_response
from ryan_library.orchestrators.hydrology.rffe_workflow import run_batch

HTML = """<script>var results = [{"q":3.1,"label":"band ]"}]; var allCatchmentResults = [{'n':1,},];</script>"""


def test_parser() -> None:
    results, detail = parse_response(HTML)
    assert results.to_dict("records") == [{"q": 3.1, "label": "band ]"}]
    assert detail.to_dict("records") == [{"n": 1}]


@pytest.mark.parametrize(
    "html",
    ["", "results = []", "results = null; allCatchmentResults = [1]", "results = [1]", HTML + HTML, "results = ["],
)
def test_invalid(html: str) -> None:
    with pytest.raises(ValueError):
        parse_response(html)


@pytest.mark.parametrize("name", ["../a", "CON", "x\\y"])
def test_bad_name(name: str) -> None:
    with pytest.raises(ValueError):
        Catchment(name, 10, 117, -21, 117, -22)


def test_batch(tmp_path: Path) -> None:
    (tmp_path / "input_catchments.csv").write_text(
        "Catchment,AreaKm2,OutletX,OutletY,CentroidX,CentroidY\n001,10,117,-21,117,-22\nB,30,118,-21,118,-22\n",
        encoding="utf-8",
    )
    out = tmp_path / "out"
    with patch("requests.Session.post") as post:
        response = post.return_value
        response.status_code = 200
        response.content = HTML.encode()
        response.text = HTML
        post.side_effect = [response, requests.Timeout()]
        assert run_batch(tmp_path, out) == 1
        assert post.call_count == 2
        assert post.call_args.kwargs["allow_redirects"] is False
        assert post.call_args.kwargs["url"].startswith("https://")
        assert (out / "001_rffe.txt").read_bytes() == HTML.encode()
        assert "001" in (out / "rffe_results.csv").read_text()
        assert "B,fetch failed" in (out / "failed_catchments.csv").read_text()
        with pytest.raises(FileExistsError):
            run_batch(tmp_path, out)
        assert post.call_count == 2


def test_json_literals_and_trailing_commas() -> None:
    html = r"""results = [{"q":3.1,"lower":null,"label":"quote \" ,} ,]","flags":[true,false,],},];
    allCatchmentResults = [{"valid":false,},];"""
    results, detail = parse_response(html)
    assert results.to_dict("records") == [{"q": 3.1, "lower": None, "label": 'quote " ,} ,]', "flags": [True, False]}]
    assert detail.to_dict("records") == [{"valid": False}]


def test_evidence_partial_and_collision(tmp_path: Path) -> None:
    source = tmp_path / "input_catchments.csv"
    source.write_text(
        "Catchment,AreaKm2,OutletX,OutletY,CentroidX,CentroidY\n001,10,117,-21,117,-22\nB,10,117,-21,117,-22\nC,10,117,-21,117,-22\n"
    )
    out = tmp_path / "capture"
    with patch("requests.Session.post") as post:
        response = post.return_value
        response.status_code = 200
        response.content = HTML.encode()
        response.text = HTML
        bad = Mock(spec=requests.Response)
        bad.status_code = 200
        bad.text = "<script>results = []</script>"
        bad.content = bad.text.encode()
        post.side_effect = [requests.Timeout(), bad, response]
        assert run_batch(tmp_path, out, include_evidence=True) == 1
        log = json.loads((out / "rffe_evidence.json").read_bytes())
        assert log["input_sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()
        assert log["failures"] == 2
        a, b, c = log["attempts"]
        assert a["raw_sha256"] is None
        assert a["payload"]["catchment_name"] == "001"
        assert b["raw_sha256"] == hashlib.sha256(bad.content).hexdigest()
        assert c["payload"] == post.call_args.kwargs["data"]
        assert c["raw_sha256"] == hashlib.sha256(HTML.encode()).hexdigest()
        assert c["started_utc"] <= c["finished_utc"]
        for name, digest in log["csv_sha256"].items():
            assert hashlib.sha256((out / name).read_bytes()).hexdigest() == digest
        (tmp_path / "rffe_evidence.json").touch()
        with pytest.raises(FileExistsError):
            run_batch(tmp_path, tmp_path, include_evidence=True)
        assert post.call_count == 3
