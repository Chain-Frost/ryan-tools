"""Explicit false/zero CLI overrides and user-visible working-directory spelling."""

import os
import runpy
from collections.abc import Callable
from pathlib import Path
from types import FunctionType
from typing import Protocol, cast

import pytest

SCRIPTS = Path(__file__).absolute().parents[2] / "ryan-scripts/TUFLOW-python/raster_processing"


class Options(Protocol):
    write_source: bool | None
    dry_run: bool | None
    workers: int | None
    style_source: bool | None
    style_seed: int | None


@pytest.mark.parametrize("filename", ["run_asc_to_asc_maximum_searches.py", "run_asc_to_asc_median_then_maximum.py"])
def test_explicit_false_and_zero_override_edited_defaults(filename: str, monkeypatch: pytest.MonkeyPatch) -> None:
    namespace = runpy.run_path(str(SCRIPTS / filename))
    parse = cast(Callable[[], Options], namespace["_parse_cli_arguments"])
    args = [filename, "--no-source", "--no-dry-run", "--workers", "0"]
    if "median" in filename:
        args.extend(["--no-style-source", "--style-seed", "0"])
    monkeypatch.setattr("sys.argv", args)
    options = parse()
    assert options.write_source is False
    assert options.dry_run is False
    assert options.workers == 0
    if "median" in filename:
        assert options.style_source is False
        assert options.style_seed == 0


@pytest.mark.parametrize("filename", ["run_asc_to_asc_maximum_searches.py", "run_asc_to_asc_median_then_maximum.py"])
@pytest.mark.parametrize("spelling", ["relative-model", "W:/Project/model", r"\\server\share\model"])
def test_working_directory_is_absolute_before_chdir_and_preserves_spelling(
    filename: str, spelling: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    if os.name != "nt" and spelling != "relative-model":
        pytest.skip("Mapped-drive and UNC spellings have Windows semantics")
    namespace = runpy.run_path(str(SCRIPTS / filename))
    main = cast(FunctionType, namespace["main"])
    monkeypatch.chdir(tmp_path)
    requested = Path(spelling)
    expected = requested.absolute()
    captured: dict[str, object] = {}

    def change_directory(*, target_dir: Path) -> bool:
        captured["working_directory"] = target_dir
        return True

    def workflow(**kwargs: object) -> int:
        captured.update(kwargs)
        return 0

    def banner(**_kwargs: object) -> None:
        pass

    monkeypatch.setitem(main.__globals__, "print_wrapper_banner", banner)
    monkeypatch.setitem(main.__globals__, "change_working_directory", change_directory)
    key = "run_stat_then_max_workflow" if "median" in filename else "run_max_workflow"
    monkeypatch.setitem(main.__globals__, key, workflow)
    assert main(working_directory=requested) == 0
    assert captured["working_directory"] == expected
    assert captured["search_root"] == expected
