"""Archive compression checks that do not require the native 7-Zip executable."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
COMPRESS_INDIVIDUAL_SCRIPT = REPO_ROOT / "ryan-scripts" / "file-management-python" / "archive_compress_individual.py"


def test_compress_individual_dry_run_and_missing_input(tmp_path: Path) -> None:
    """Dry-run is non-writing, while a missing input is a process failure."""
    source = tmp_path / "source.bin"
    source.write_bytes(b"content")
    missing_7zip = tmp_path / "missing-7z.exe"
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(filter(None, (str(REPO_ROOT), env.get("PYTHONPATH"))))

    dry_run = subprocess.run(
        [
            sys.executable,
            str(COMPRESS_INDIVIDUAL_SCRIPT),
            "-i",
            str(source),
            "--seven-zip-exe",
            str(missing_7zip),
            "--dry-run",
            "--no-log-file",
            "--no-pause",
        ],
        capture_output=True,
        text=True,
        cwd=tmp_path,
        env=env,
        check=False,
    )
    assert dry_run.returncode == 0, dry_run.stdout + dry_run.stderr
    assert not source.with_suffix(f"{source.suffix}.7z").exists()

    missing_input = subprocess.run(
        [
            sys.executable,
            str(COMPRESS_INDIVIDUAL_SCRIPT),
            "-i",
            str(tmp_path / "missing.bin"),
            "--no-log-file",
            "--no-pause",
        ],
        capture_output=True,
        text=True,
        cwd=tmp_path,
        env=env,
        check=False,
    )
    assert missing_input.returncode == 1


@pytest.mark.parametrize("failed", [False, True])
def test_literal_volume_names(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failed: bool) -> None:
    from ryan_library.functions.archive_utils import create_7zip_archive

    archive = tmp_path / "result[1].7z"
    volume = tmp_path / "result[1].7z.001"
    unrelated = tmp_path / "result1.7z.001"
    unrelated.write_bytes(b"preserve")

    def fake_run(command: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        staged_archive = Path(command[-1])
        (staged_archive.parent / f"{staged_archive.name}.001").write_bytes(b"archive")
        return subprocess.CompletedProcess(command, int(failed), stdout="", stderr="failure" if failed else "")

    monkeypatch.setattr(subprocess, "run", fake_run)
    if failed:
        with pytest.raises(RuntimeError, match="7z exit code"):
            create_7zip_archive(executable=Path("7z"), output_archive=archive, inputs=[], max_part_size_gib=1)
        assert not volume.exists()
    else:
        assert create_7zip_archive(executable=Path("7z"), output_archive=archive, inputs=[], max_part_size_gib=1) == (
            volume,
        )
        with pytest.raises(FileExistsError):
            create_7zip_archive(executable=Path("7z"), output_archive=archive, inputs=[], max_part_size_gib=1)
    assert unrelated.read_bytes() == b"preserve"
