"""No external RFFE requests."""

from pathlib import Path
from unittest.mock import patch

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
