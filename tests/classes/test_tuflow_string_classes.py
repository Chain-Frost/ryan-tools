import json
from pathlib import Path
from typing import TypedDict, cast

import pytest

from ryan_library.classes.tuflow_string_classes import TuflowStringParser

DATA_DIR: Path = Path(__file__).absolute().parent.parent / "test_data" / "tuflow"


class ExpectedRunCode(TypedDict):
    run_code_parts: dict[str, str]
    aep: str | None
    duration: str | None
    tp: str | None
    trim_run_code: str


class RunCodeExample(TypedDict):
    file_name: str
    expected: ExpectedRunCode


def locate_file(name: str) -> Path:
    matches: list[Path] = list(DATA_DIR.glob(f"tutorials/*/results/{name}"))
    if not matches:
        raise FileNotFoundError(name)
    return matches[0]


@pytest.fixture(scope="module")
def run_code_examples() -> list[RunCodeExample]:
    with (DATA_DIR / "pomm_run_codes.json").open(encoding="utf-8") as f:
        return cast("list[RunCodeExample]", json.load(f))


def test_file_name_parsing(run_code_examples: list[RunCodeExample]) -> None:
    for test_case in run_code_examples:
        file_name: str = test_case["file_name"]
        expected = test_case["expected"]

        parser = TuflowStringParser(file_path=locate_file(file_name))

        assert parser.file_name == file_name, f"File name mismatch for {file_name}"
        assert parser.run_code_parts == expected.get("run_code_parts"), f"Run code parts mismatch for {file_name}"
        assert (parser.aep.text_repr if parser.aep else None) == expected.get("aep"), f"AEP mismatch for {file_name}"
        assert (parser.duration.text_repr if parser.duration else None) == expected.get("duration"), (
            f"Duration mismatch for {file_name}"
        )
        assert (parser.tp.text_repr if parser.tp else None) == expected.get("tp"), f"TP mismatch for {file_name}"
        assert parser.trim_run_code == expected.get("trim_run_code"), f"Trimmed run code mismatch for {file_name}"
