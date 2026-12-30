"""Check how legacy stubs handle incidental imports across specialist releases."""

import runpy
from pathlib import Path

import pytest

_GENERATOR = Path(__file__).parents[1] / "repo-scripts" / "migration" / "generate_compatibility.py"
_exports = runpy.run_path(str(_GENERATOR))["module_exports"]


@pytest.mark.parametrize("source", ["", "from .._internal import helper", "from ._internal import helper as _helper"])
def test_private_import_can_vary_by_release(tmp_path: Path, source: str) -> None:
    module = tmp_path / "owner.py"
    module.write_text(source + "\nvalue = 1\n", encoding="utf-8")
    assert _exports(module, ("_internal.helper",)) == (["value"], None)


@pytest.mark.parametrize(
    "source", ["from ._internal import helper as helper", "from .other import helper", "helper = 1"]
)
def test_intentional_exports_remain_visible(tmp_path: Path, source: str) -> None:
    module = tmp_path / "owner.py"
    module.write_text(source, encoding="utf-8")
    assert _exports(module, ("_internal.helper",)) == (["helper"], None)


def test_explicit_contracts_remain_strict(tmp_path: Path) -> None:
    module = tmp_path / "owner.py"
    module.write_text("from ._internal import helper\n__all__ = ['helper']\n", encoding="utf-8")
    for exclusions in [("_internal.helper",), ("missing",)]:
        with pytest.raises(ValueError, match="Undeclared exports"):
            _exports(module, exclusions)


def test_owner_preflight_checks_only_the_candidate(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Keep unrelated owners out of the check and never write a partial manifest."""
    tool = runpy.run_path(str(_GENERATOR))
    main = tool["main"]
    consumer = tmp_path / "tools"
    migration = consumer / "repo-scripts" / "migration"
    migration.mkdir(parents=True)
    mapping = migration / "compatibility-map.tsv"
    mapping.write_text(
        "legacy_path\ttarget_module\tforwarding\ttyping_exclusions\n"
        "ryan_library/one.py\tryan_core.one\tmodule\t\n"
        "ryan_library/two.py\tryan_spatial.two\tmodule\t\n",
        encoding="utf-8",
    )
    owner = tmp_path / "core" / "src" / "ryan_core"
    other = tmp_path / "spatial" / "src" / "ryan_spatial"
    owner.mkdir(parents=True)
    other.mkdir(parents=True)
    unrelated = other / "two.py"
    unrelated.write_text("B = 2\n", encoding="utf-8")
    source = owner / "one.py"
    original = "from typing import Any as Any\ndef flow(): pass\n__all__ = ['flow']\n"
    source.write_text(original, encoding="utf-8")
    args = ["--consumer-root", str(consumer)]
    assert main([*args, "--write"]) == 0
    unrelated.unlink()
    check = [*args, "--owner-root", str(owner)]
    manifest = migration / "public-api.tsv"
    before = manifest.read_bytes()
    source.write_text("from typing import Self as _Self\n" + original, encoding="utf-8")
    assert main(check) == 0
    for changed in (
        "from typing import Self\n" + original,
        original.replace("from typing import Any as Any", ""),
        original.replace("def flow", "def renamed").replace("'flow'", "'renamed'"),
        original.replace("['flow']", "['flow', 'Any']"),
        original.replace("from typing import Any as Any", "from other import Any as Any"),
    ):
        source.write_text(changed, encoding="utf-8")
        assert main(check) == 1
        assert "Drift in" in capsys.readouterr().err
    with pytest.raises(SystemExit) as exc:
        main([*check, "--write"])
    assert exc.value.code == 2
    assert manifest.read_bytes() == before
    assert main(args) == 1  # The full consumer check still requires the other owner.
