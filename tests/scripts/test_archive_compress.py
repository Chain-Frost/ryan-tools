import os
import subprocess
import sys
from pathlib import Path

import pytest

repo_root = Path(__file__).resolve().parents[2]
SCRIPT_DIR = repo_root / "ryan-scripts" / "file-management-python"
COMPRESS_FOLDER_SCRIPT = SCRIPT_DIR / "archive_compress_folder.py"
COMPRESS_INDIVIDUAL_SCRIPT = SCRIPT_DIR / "archive_compress_individual.py"


def _find_7z() -> Path | None:
    import shutil

    if which_7z := shutil.which("7z"):
        return Path(which_7z)
    paths = [
        Path(os.environ.get("ProgramFiles", "C:\\Program Files")) / "7-Zip" / "7z.exe",
        Path(os.environ.get("ProgramFiles(x86)", "C:\\Program Files (x86)")) / "7-Zip" / "7z.exe",
    ]
    for p in paths:
        if p.exists():
            return p
    return None


SEVEN_ZIP_EXE = _find_7z()


@pytest.fixture
def mock_project(tmp_path: Path) -> Path:
    """Sets up a mock folder structure with valid and excluded files."""
    project_dir = tmp_path / "project A"
    project_dir.mkdir()

    # Valid files
    (project_dir / "valid_data.csv").write_text("1,2,3")
    (project_dir / "valid_image.tif").write_text("fake tif")

    # Files to be excluded by extension
    (project_dir / "excluded_file.dat").write_text("skip this")
    (project_dir / "excluded_model.xmdf").write_text("skip this too")

    # Subfolder that should be excluded
    xf_dir = project_dir / "xf"
    xf_dir.mkdir()
    (xf_dir / "hidden.csv").write_text("skip because of folder")
    (xf_dir / "valid_image.tif").write_text("skip this one too")

    # Valid subfolder
    sub_dir = project_dir / "nested results"
    sub_dir.mkdir()
    (sub_dir / "sub_data.dbf").write_text("fake dbf")
    (sub_dir / "nested.dat").write_text("skip by extension at depth")
    (sub_dir / "xf").mkdir()
    (sub_dir / "xf" / "hidden.csv").write_text("skip by folder at depth")

    return project_dir


@pytest.mark.skipif(not SEVEN_ZIP_EXE, reason="7z.exe not found on system")
@pytest.mark.parametrize("split", [False, True])
def test_compress_folder_with_exclusions(mock_project: Path, split: bool) -> None:
    """Restore the real archive and verify exact contents, exclusions, and no overwrite."""
    assert SEVEN_ZIP_EXE is not None
    env = os.environ.copy()
    env["PYTHONPATH"] = str(repo_root)
    originals = {
        path.relative_to(mock_project): path.read_bytes() for path in mock_project.rglob("*") if path.is_file()
    }
    expected = {
        Path("valid_data.csv"): b"1,2,3",
        Path("valid_image.tif"): b"fake tif",
        Path("nested results/sub_data.dbf"): b"fake dbf",
    }

    args = [
        sys.executable,
        str(COMPRESS_FOLDER_SCRIPT),
        "-i",
        str(mock_project),
        "--seven-zip-exe",
        str(SEVEN_ZIP_EXE),
        "--exclude_folders",
        "xf",
        "--exclude_extensions",
        ".dat",
        ".xmdf",
        "--no-log-file",
        "--no-pause",
        *(["--max-part-size-gib", "5"] if split else []),
    ]
    result = subprocess.run(
        args,
        capture_output=True,
        text=True,
        env=env,
        cwd=mock_project.parent,
        check=False,
    )

    assert result.returncode == 0, f"Script failed with output:\n{result.stderr}\n{result.stdout}"

    expected_archive = mock_project.with_suffix(".7z.001" if split else ".7z")
    initial_archive = expected_archive.read_bytes()

    restored = mock_project.parent / "restored copy"
    subprocess.run(
        [str(SEVEN_ZIP_EXE), "x", f"-o{restored}", str(expected_archive)],
        capture_output=True,
        text=True,
        check=True,
    )
    assert {path.relative_to(restored): path.read_bytes() for path in restored.rglob("*") if path.is_file()} == expected
    assert {path.relative_to(restored) for path in restored.rglob("*") if path.is_dir()} == {Path("nested results")}

    repeated = subprocess.run(args, capture_output=True, text=True, env=env, cwd=mock_project.parent, check=True)
    assert "SKIPPED" in repeated.stdout
    assert expected_archive.read_bytes() == initial_archive
    assert {
        path.relative_to(mock_project): path.read_bytes() for path in mock_project.rglob("*") if path.is_file()
    } == originals


@pytest.mark.skipif(not SEVEN_ZIP_EXE, reason="7z.exe not found on system")
def test_compress_individual_with_exclusions(mock_project: Path):
    """Tests that archive_compress_individual processes files recursively but skips excluded ones."""
    # Run the script via CLI
    env = os.environ.copy()
    env["PYTHONPATH"] = str(repo_root)

    result = subprocess.run(
        [
            sys.executable,
            str(COMPRESS_INDIVIDUAL_SCRIPT),
            "-i",
            str(mock_project),
            "--exclude_folders",
            "xf",
            "--exclude_extensions",
            ".dat",
            ".xmdf",
            "--no-pause",
        ],
        capture_output=True,
        text=True,
        env=env,
        cwd=mock_project.parent,
        check=False,
    )

    assert result.returncode == 0, f"Script failed with output:\n{result.stderr}\n{result.stdout}"

    # Valid files should be compressed
    assert (mock_project / "valid_data.csv.7z").exists()
    assert (mock_project / "valid_image.tif.7z").exists()
    assert (mock_project / "nested results" / "sub_data.dbf.7z").exists()

    # Excluded files/folders should NOT have .7z equivalents
    assert not (mock_project / "excluded_file.dat.7z").exists()
    assert not (mock_project / "excluded_model.xmdf.7z").exists()
    assert not (mock_project / "xf" / "hidden.csv.7z").exists()
    assert not (mock_project / "xf" / "valid_image.tif.7z").exists()


@pytest.mark.skipif(not SEVEN_ZIP_EXE, reason="7z.exe not found on system")
def test_compress_individual_with_optional_five_gib_volume(mock_project: Path):
    """The opt-in upload limit creates a valid numbered 7-Zip volume."""
    source = mock_project / "valid_data.csv"
    env = os.environ.copy()
    env["PYTHONPATH"] = str(repo_root)

    result = subprocess.run(
        [
            sys.executable,
            str(COMPRESS_INDIVIDUAL_SCRIPT),
            "-i",
            str(source),
            "--max-part-size-gib",
            "5",
            "--no-pause",
        ],
        capture_output=True,
        text=True,
        env=env,
        cwd=mock_project,
        check=False,
    )

    assert result.returncode == 0, f"Script failed with output:\n{result.stderr}\n{result.stdout}"
    first_volume = source.with_suffix(f"{source.suffix}.7z.001")
    assert first_volume.exists()
    tested = subprocess.run(
        [str(SEVEN_ZIP_EXE), "t", str(first_volume)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert tested.returncode == 0, tested.stdout + tested.stderr


def test_compress_individual_dry_run_and_missing_input(tmp_path: Path):
    """Dry-run is non-writing, while a missing input is a process failure."""
    source = tmp_path / "source.bin"
    source.write_bytes(b"content")
    missing_7zip = tmp_path / "missing-7z.exe"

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


@pytest.mark.skipif(not SEVEN_ZIP_EXE, reason="7z.exe not found on system")
def test_individual_relative_executable_outside_input(tmp_path: Path) -> None:
    import shutil

    assert SEVEN_ZIP_EXE is not None
    tools = tmp_path / "tools"
    tools.mkdir()
    # Copy the native executable and its companion DLL into the launch directory.
    for dependency in SEVEN_ZIP_EXE.parent.iterdir():
        if dependency.name in {"7z.exe", "7z.dll"}:
            shutil.copy2(dependency, tools / dependency.name)
    source = tmp_path / "input" / "data.txt"
    source.parent.mkdir()
    source.write_text("content")
    env = os.environ.copy()
    env["PYTHONPATH"] = str(repo_root)
    result = subprocess.run(
        [
            sys.executable,
            str(COMPRESS_INDIVIDUAL_SCRIPT),
            "-i",
            str(source),
            "--seven-zip-exe",
            "tools/7z.exe",
            "--workers",
            "1",
            "--no-log-file",
            "--no-pause",
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert source.with_suffix(".txt.7z").is_file()
