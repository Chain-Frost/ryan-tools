"""Capture effective culvert scenario inputs and exact output file fingerprints."""

import hashlib
import json
import platform
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from shutil import rmtree
from tempfile import NamedTemporaryFile, mkdtemp
from typing import cast

from ...classes.culvert.project import CulvertProject
from ..versioning import get_tools_version
from .config import project_record

SCENARIO_OUTPUTS = ("scenario_results.json", "scenario_results.csv", "scenario_results.md")
WORKFLOW_OUTPUTS: dict[str, tuple[str, ...]] = {
    "scenario": SCENARIO_OUTPUTS,
    "design": ("design_results.json", "design_results.md"),
    "rating": ("rating_curve.json", "rating_curve.csv"),
    "uncertainty": (
        "uncertainty_results.json",
        "uncertainty_results.csv",
        "uncertainty_summary.csv",
        "uncertainty_results.md",
    ),
}


def workflow_outputs(workflow: str) -> tuple[str, ...]:
    """Return the fixed output set for a supported workflow."""
    if workflow not in WORKFLOW_OUTPUTS:
        msg = f"Unknown culvert report workflow: {workflow}"
        raise ValueError(msg)
    return WORKFLOW_OUTPUTS[workflow]


def _pending_path(directory: Path, workflow: str) -> Path:
    workflow_outputs(workflow)
    return directory / f".{workflow}_publication.pending"


def ensure_no_pending_publication(directory: Path, workflow: str) -> None:
    """Refuse to treat an interrupted publication as a completed run."""
    marker = _pending_path(directory, workflow)
    if marker.exists() or marker.is_symlink():
        msg = f"Incomplete or active {workflow} publication: {marker}. Use a new output directory or recover the interrupted run."
        raise ValueError(msg)


def read_verified_manifest(
    directory: Path,
    workflow: str,
    *,
    source_bytes: bytes | None = None,
    allow_legacy: bool = False,
) -> tuple[dict[str, object], str] | None:
    """Verify all output files and effective configuration against a completed manifest.

    An optional source snapshot is the exact JSON bytes being reported.
    Legacy scenario results without a manifest are allowed only explicitly.
    """
    names = workflow_outputs(workflow)
    ensure_no_pending_publication(directory, workflow)
    path = directory / f"{workflow}_manifest.json"
    if not path.exists() and not path.is_symlink() and allow_legacy:
        return None
    raw = path.read_bytes()
    decoded: object = json.loads(raw)
    if not isinstance(decoded, dict):
        msg = "Run manifest must be an object."
        raise ValueError(msg)
    manifest = cast("dict[str, object]", decoded)
    outputs = manifest.get("output_sha256")
    if not isinstance(outputs, dict):
        msg = "Run manifest is missing output checksums."
        raise ValueError(msg)
    checksums = cast("dict[str, object]", outputs)
    if source_bytes is not None and checksums.get(names[0]) != hashlib.sha256(source_bytes).hexdigest():
        msg = "Saved results do not match the run manifest."
        raise ValueError(msg)
    if (
        set(checksums) != set(names)
        or manifest.get("manifest_version") != 1
        or manifest.get("status") != "outputs_written"
        or manifest.get("workflow") != workflow
    ):
        msg = "Saved outputs do not match the run manifest workflow or completion status."
        raise ValueError(msg)
    for name in names:
        if hashlib.sha256((directory / name).read_bytes()).hexdigest() != checksums[name]:
            msg = f"Saved output {name} does not match the run manifest."
            raise ValueError(msg)
    canonical = json.dumps(
        manifest.get("effective_project"), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    if manifest.get("effective_project_sha256") != hashlib.sha256(canonical).hexdigest():
        msg = "Effective project does not match the run manifest."
        raise ValueError(msg)
    ensure_no_pending_publication(directory, workflow)
    if path.read_bytes() != raw:
        msg = "Run manifest changed during verification."
        raise ValueError(msg)
    return manifest, hashlib.sha256(raw).hexdigest()


def write_legacy_scenario_markdown(directory: Path, source_bytes: bytes, markdown: str) -> None:
    """Regenerate an unmanifested legacy report without racing a run publisher."""
    marker = _pending_path(directory, "scenario")
    with marker.open("x", encoding="utf-8") as stream:
        try:
            stream.write("legacy report regeneration\n")
            if (directory / "scenario_manifest.json").exists() or (
                directory / SCENARIO_OUTPUTS[0]
            ).read_bytes() != source_bytes:
                msg = "Saved scenario results changed during legacy report regeneration."
                raise ValueError(msg)
            target = directory / SCENARIO_OUTPUTS[2]
            if target.is_symlink() or (target.exists() and not target.is_file()):
                msg = f"Refusing to replace a linked or non-file legacy report: {target}"
                raise ValueError(msg)
            _write_atomic_text(target, markdown)
        finally:
            # On Windows the exclusive marker must be closed before removal.
            stream.close()
            marker.unlink()


@contextmanager
def staged_run(directory: Path, workflow: str) -> Generator[Path]:
    """Stage one workflow and publish its fixed outputs with the manifest last.

    Existing outputs are replaced only after staging succeeds. On ordinary
    publication failure the old set is restored. A marker and stage directory
    remain after an interrupted publication or failed rollback, preventing
    reports from treating a partial set as a completed run. Other workflows and
    existing audit workbooks are not touched.
    """
    names = (*workflow_outputs(workflow), f"{workflow}_manifest.json")
    directory.mkdir(parents=True, exist_ok=True)
    ensure_no_pending_publication(directory, workflow)
    stage = Path(mkdtemp(prefix=f".{workflow}_stage_", dir=directory))
    marker = _pending_path(directory, workflow)
    preserve_stage = False
    try:
        yield stage
        read_verified_manifest(stage, workflow)
        with marker.open("x", encoding="utf-8") as stream:
            preserve_stage = True
            stream.write(stage.name + "\n")
        _publish_staged_files(stage, directory, names)
        marker.unlink()
        preserve_stage = False
    finally:
        if not preserve_stage:
            rmtree(stage)


def _publish_staged_files(stage: Path, directory: Path, names: Sequence[str]) -> None:
    """Replace known names, rolling back all completed mutations on failure."""
    backup = stage / "previous"
    backup.mkdir()
    moved: list[str] = []
    published: list[str] = []
    try:
        for name in names:
            target = directory / name
            if target.is_symlink() or (target.exists() and not target.is_file()):
                msg = f"Refusing to replace a linked or non-file output: {target}"
                raise ValueError(msg)
        for name in names:
            target = directory / name
            if target.exists():
                target.replace(backup / name)
                moved.append(name)
            (stage / name).replace(target)
            published.append(name)
    except BaseException:
        for name in reversed(published):
            (directory / name).unlink()
        for name in reversed(moved):
            (backup / name).replace(directory / name)
        # The caller may safely clear the pending marker after a complete rollback.
        # Keep it and the backup if a rollback operation itself raises.
        _pending_path(directory, names[-1].removesuffix("_manifest.json")).unlink()
        rmtree(stage)
        raise


@dataclass(frozen=True)
class InputArtifact:
    """Identity of an original input file as consumed, not re-read afterwards."""

    role: str
    path: str
    sha256: str
    byte_count: int


def capture_input(path: Path, role: str) -> tuple[bytes, InputArtifact]:
    """Read an input once and fingerprint the exact bytes returned for parsing."""
    raw = path.read_bytes()
    return raw, InputArtifact(role, str(path.absolute()), hashlib.sha256(raw).hexdigest(), len(raw))


def write_scenario_manifest(
    project: CulvertProject,
    output_directory: Path,
    *,
    input_artifacts: Sequence[InputArtifact] = (),
    execution: dict[str, object] | None = None,
) -> Path:
    """Publish the scenario manifest after all scenario outputs exist."""
    return write_run_manifest(
        project,
        output_directory,
        "scenario",
        SCENARIO_OUTPUTS,
        input_artifacts=input_artifacts,
        execution=execution,
    )


def write_run_manifest(
    project: CulvertProject,
    output_directory: Path,
    workflow: str,
    output_names: Sequence[str],
    *,
    input_artifacts: Sequence[InputArtifact] = (),
    execution: dict[str, object] | None = None,
) -> Path:
    """Bind original inputs, effective project, execution selections and outputs."""
    config = project_record(project)
    canonical = json.dumps(config, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    outputs = {name: hashlib.sha256((output_directory / name).read_bytes()).hexdigest() for name in output_names}
    manifest: dict[str, object] = {
        "manifest_version": 1,
        "status": "outputs_written",
        "workflow": workflow,
        "input_artifacts": [asdict(artifact) for artifact in input_artifacts],
        "execution": execution or {},
        "software": {
            "python": platform.python_version(),
            "ryan-tools": get_tools_version(),
            "ryan-culverts": get_tools_version("ryan-culverts"),
        },
        "effective_project": config,
        "effective_project_sha256": hashlib.sha256(canonical).hexdigest(),
        "output_sha256": outputs,
    }
    destination = output_directory / f"{workflow}_manifest.json"
    # Publish the manifest last and atomically, never advertise completion early.
    _write_atomic_text(destination, json.dumps(manifest, indent=2, ensure_ascii=False) + "\n")
    return destination


def _write_atomic_text(destination: Path, content: str) -> None:
    temp: Path | None = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=destination.parent, delete=False) as stream:
            temp = Path(stream.name)
            stream.write(content)
        temp.replace(destination)
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)
