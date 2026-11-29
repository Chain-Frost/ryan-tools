"""Focused synthetic checks for non-blocking TUFLOW model option diagnostics."""

from pathlib import Path

import pytest

from ryan_library.functions.tuflow import model_features
from ryan_library.functions.tuflow.model_features import inspect_model_features


def test_explicit_sgs_target_and_quadtree_in_tcf(tmp_path: Path) -> None:
    tcf = tmp_path / "model.tcf"
    tcf.write_text(
        "! SGS == OFF\nSGS == ON ! actual\nSGS Sample Target Distance == 1.5\n"
        "Quadtree Control File == ..\\model\\grid.qcf\n",
        encoding="utf-8",
    )
    features = inspect_model_features(tcf)
    assert features.sgs == "ON"
    assert features.target_distance.startswith("1.5 ")
    assert features.quadtree == "ON (QCF declared)"


def test_read_file_precedence_and_frequency_override(tmp_path: Path) -> None:
    tcf = tmp_path / "model.tcf"
    included = tmp_path / "settings.trd"
    included.write_text("SGS == OFF\nSGS Sample Target Distance == 2\n", encoding="utf-8")
    tcf.write_text(
        "Read File == settings.trd\nSGS == ON\nSGS Sample Frequency == 11\nQuadtree Control File == Single Level\n",
        encoding="utf-8",
    )
    features = inspect_model_features(tcf)
    assert features.sgs == "ON"
    assert "SGS frequency 11" in features.target_distance
    assert features.quadtree == "ON (Single Level)"


def test_undeclared_target_is_solver_determined(tmp_path: Path) -> None:
    tcf = tmp_path / "model.tcf"
    tcf.write_text("SGS == ON\n", encoding="utf-8")
    features = inspect_model_features(tcf)
    assert features.sgs == "ON"
    assert "automatic" in features.target_distance
    assert features.quadtree == "OFF (no QCF declared)"


def test_conditionals_are_not_guessed(tmp_path: Path) -> None:
    tcf = tmp_path / "model.tcf"
    tcf.write_text(
        "If Scenario == DEV\nSGS == ON\nQuadtree Control File == grid.qcf\n"
        "Else If Scenario == EXG\nSGS == OFF\nEnd If\n",
        encoding="utf-8",
    )
    features = inspect_model_features(tcf)
    assert features.sgs.startswith("UNKNOWN")
    assert features.quadtree.startswith("UNKNOWN")


def test_missing_control_file_or_include_never_blocks(tmp_path: Path) -> None:
    tcf = tmp_path / "model.tcf"
    missing = inspect_model_features(tcf)
    assert missing.sgs.startswith("UNKNOWN")
    assert missing.quadtree.startswith("UNKNOWN")
    tcf.write_text("Read File == missing.trd\nSGS == ON\n", encoding="utf-8")
    included = inspect_model_features(tcf)
    assert included.sgs == "ON"
    assert included.target_distance.startswith("UNKNOWN")
    assert included.quadtree.startswith("UNKNOWN")


def test_cycles_do_not_recurse_indefinitely(tmp_path: Path) -> None:
    tcf = tmp_path / "model.tcf"
    tcf.write_text("Read File == model.tcf\n", encoding="utf-8")
    assert inspect_model_features(tcf).quadtree.startswith("UNKNOWN")


def test_later_frequency_overrides_uncertain_distance(tmp_path: Path) -> None:
    tcf = tmp_path / "model.tcf"
    tcf.write_text(
        "SGS == ON\nIf Event == A\nSGS Sample Target Distance == 3\nEnd If\nSGS Sample Frequency == 11\n",
        encoding="utf-8",
    )
    assert "SGS frequency 11" in inspect_model_features(tcf).target_distance


def test_nested_conditional_include_and_later_override(tmp_path: Path) -> None:
    tcf = tmp_path / "model.tcf"
    included = tmp_path / "settings.trd"
    included.write_text("SGS == OFF\nQuadtree Control File == grid.qcf\n", encoding="utf-8")
    tcf.write_text(
        'If Event == A\nIf Scenario == B\nRead File == "settings.trd"\nEnd If\nEnd If\nSGS == ON\n',
        encoding="utf-8",
    )
    features = inspect_model_features(tcf)
    assert features.sgs == "ON"
    assert features.quadtree.startswith("UNKNOWN")


def test_unresolved_variables_and_invalid_encoding(tmp_path: Path) -> None:
    tcf = tmp_path / "model.tcf"
    tcf.write_text("SGS == ON\nRead File == <<configuration>>.trd\n", encoding="utf-8")
    assert inspect_model_features(tcf).sgs.startswith("UNKNOWN")
    tcf.write_bytes(b"SGS == ON\n\xff")
    assert inspect_model_features(tcf).sgs.startswith("UNKNOWN")


def test_hash_comments_preserve_commands_and_include_paths(tmp_path: Path) -> None:
    tcf = tmp_path / "model.tcf"
    tcf.write_text(
        '# SGS == OFF\nRead File == "opts.trd" # shared settings\nSGS == ON # final selection\n',
        encoding="utf-8",
    )
    (tmp_path / "opts.trd").write_text(
        "SGS Sample Target Distance == 1.5 # metres ! ignored\nQuadtree Control File == Single Level ! note # extra\n",
        encoding="utf-8",
    )

    features = inspect_model_features(tcf)
    assert features.sgs == "ON"
    assert features.target_distance == "1.5 (model distance units; explicit)"
    assert features.quadtree == "ON (Single Level)"


@pytest.mark.parametrize("limit", ["visits", "bytes"])
def test_repeated_includes_share_a_budget_and_allow_later_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, limit: str
) -> None:
    tcf = tmp_path / "model.tcf"
    content = "Read File == branch.trd\n" * 3 + "SGS == ON\n"
    branch = "Read File == leaf.trd\n" * 3
    leaf = "SGS == OFF\nQuadtree Control File == Single Level\n"
    tcf.write_bytes(content.encode())
    (tmp_path / "branch.trd").write_bytes(branch.encode())
    (tmp_path / "leaf.trd").write_bytes(leaf.encode())
    if limit == "visits":
        monkeypatch.setattr(model_features, "_MAX_FILE_VISITS", 4)
    else:
        monkeypatch.setattr(model_features, "_MAX_TOTAL_BYTES", len(content) + len(branch) + 2 * len(leaf))

    features = inspect_model_features(tcf)
    assert features.sgs == "ON"
    assert features.target_distance == "UNKNOWN (conditional or unavailable)"
    assert features.quadtree == "UNKNOWN (conditional or unavailable)"
