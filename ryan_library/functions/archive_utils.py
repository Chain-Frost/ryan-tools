"""Shared discovery and checked execution helpers for 7-Zip workflows."""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
import tempfile
import uuid
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal


def _archive_staging_prefix(archive: Path) -> str:
    return f".{archive.name}.staging-"


@contextmanager
def _archive_staging_directory(output_archive: Path) -> Generator[str, None, None]:
    """Stage beside the destination, inheriting Windows share permissions."""
    prefix = _archive_staging_prefix(output_archive)
    if os.name != "nt":
        with tempfile.TemporaryDirectory(prefix=prefix, dir=output_archive.parent) as directory:
            yield directory
        return

    # tempfile.mkdtemp uses mode 0o700, which on Windows creates a protected
    # ACL that can exclude the actual user on domain-backed network shares.
    for _ in range(100):
        directory = output_archive.parent / f"{prefix}{uuid.uuid4().hex}"
        try:
            directory.mkdir()
        except FileExistsError:
            continue
        break
    else:
        msg = f"Could not create a unique archive staging directory in {output_archive.parent}"
        raise FileExistsError(msg)
    try:
        yield str(directory)
    finally:
        shutil.rmtree(directory)


def find_7zip() -> Path | None:
    """Return the available 7-Zip executable, including standard Windows installs."""
    if discovered := shutil.which("7z"):
        return Path(discovered).absolute()
    candidates = (
        Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / "7-Zip" / "7z.exe",
        Path(os.environ.get("ProgramFiles(x86)", r"C:\Program Files (x86)")) / "7-Zip" / "7z.exe",
    )
    return next((candidate.absolute() for candidate in candidates if candidate.is_file()), None)


def archive_path_for_folder(folder: Path) -> Path:
    """Append .7z without dropping the last component of a dotted folder name."""
    if not folder.name:
        msg = f"Cannot name an archive for a filesystem root: {folder}"
        raise ValueError(msg)
    return folder.with_name(f"{folder.name}.7z")


def plan_folder_archives(folders: Sequence[Path]) -> dict[Path, Path]:
    """Return sibling archive paths in input order, rejecting aliased destinations.

    The caller selects the source folders. Resolve the parent only for
    collision identity, preserving the supplied path spelling in the plan.
    """
    plan: dict[Path, Path] = {}
    owners: dict[tuple[str, str], Path] = {}
    for folder in dict.fromkeys(folders):
        destination = archive_path_for_folder(folder)
        identity = (str(destination.parent.resolve()).casefold(), destination.name.casefold())
        if (previous := owners.get(identity)) is not None:
            msg = (
                f"Multiple selected folders would publish to the same archive: {previous} and {folder} -> {destination}"
            )
            raise ValueError(msg)
        owners[identity] = folder
        plan[folder] = destination
    return plan


def staged_archive_output_size(archive: Path, *, started_at: float) -> int:
    """Measure new staging output, including 7-Zip temporary volume files."""
    prefix = _archive_staging_prefix(archive)
    total = 0
    try:
        for directory in archive.parent.iterdir():
            if not directory.name.startswith(prefix):
                continue
            try:
                if directory.stat().st_mtime < started_at:
                    continue
                for path in directory.iterdir():
                    if path.is_file() and path.name.startswith(archive.name):
                        total += path.stat().st_size
            except OSError:
                continue
    except OSError:
        pass
    return total


def _existing_archive_artifact(archive: Path) -> Path | None:
    """Detect archive and volume collisions, including case aliases and broken links."""
    return min(_archive_artifacts(archive), key=lambda path: path.name.casefold(), default=None)


def _same_file_identity(path: Path, original: os.stat_result) -> bool:
    """Only remove a published file while its native identity still matches our staged file."""
    try:
        current = path.lstat()
    except FileNotFoundError:
        return False
    return bool(original.st_ino and current.st_ino == original.st_ino and current.st_dev == original.st_dev)


def _publish_archive_part(staged: Path, destination: Path) -> None:
    """Publish without replacing a concurrent creator on the same filesystem."""
    existing = next(
        (
            candidate
            for candidate in destination.parent.iterdir()
            if candidate.name.casefold() == destination.name.casefold()
        ),
        None,
    )
    if existing is not None:
        msg = f"Output archive already exists: {existing}"
        raise FileExistsError(msg)
    if os.name == "nt":
        # Windows rename fails rather than replacing a destination created after the scan.
        staged.rename(destination)
    else:
        # POSIX rename would overwrite a concurrent creator; hard links cannot.
        os.link(staged, destination)


def _run_7zip_to_stage(
    *,
    executable: Path,
    staged_archive: Path,
    inputs: Sequence[str | Path],
    exclusions: Sequence[str],
    max_part_size_bytes: int | None,
    zip_format: bool,
    show_progress: bool,
    input_directory: Path | None,
) -> None:
    volume_switch = [] if max_part_size_bytes is None else [f"-v{max_part_size_bytes}b"]
    command = [
        str(executable),
        "a",
        *(["-tzip"] if zip_format else []),
        "-mx=5",
        "-mmt=on" if zip_format else "-mmt=1",
        *(["-bsp1"] if zip_format and show_progress else []),
        *volume_switch,
        str(staged_archive.absolute()),
        *(str(value) for value in inputs),
        *exclusions,
    ]
    result = subprocess.run(command, cwd=input_directory, capture_output=not zip_format, text=True, check=False)  # noqa: S603 - Pass archive inputs as separate 7-Zip arguments.
    if result.returncode != 0:
        diagnostic = (result.stderr or "").strip() or (result.stdout or "").strip() or "see console output"
        msg = f"7z exit code {result.returncode}: {diagnostic}"
        raise RuntimeError(msg)


def _staged_archive_outputs(
    staged_archive: Path, *, split: bool, destination: Path, max_part_size_bytes: int | None = None
) -> tuple[Path, ...]:
    prefix = f"{staged_archive.name}."
    if split:
        candidates = [
            path for path in staged_archive.parent.iterdir() if path.name.casefold().startswith(prefix.casefold())
        ]
        if os.path.lexists(staged_archive) or any(
            not path.name.startswith(prefix)
            or not path.name[len(prefix) :].isascii()
            or not path.name[len(prefix) :].isdigit()
            for path in candidates
        ):
            msg = f"7-Zip produced ambiguous volume names: {destination}"
            raise RuntimeError(msg)
        outputs = tuple(sorted(candidates, key=lambda path: int(path.name[len(prefix) :])))
        if any(path.name != f"{prefix}{number:03d}" for number, path in enumerate(outputs, start=1)):
            msg = f"7-Zip produced incomplete or non-sequential volume names: {destination}"
            raise RuntimeError(msg)
    else:
        outputs = (staged_archive,)
    if not outputs:
        msg = f"7-Zip did not create a non-empty archive: {destination}"
        raise RuntimeError(msg)
    for output in outputs:
        if not os.path.lexists(output):
            msg = f"7-Zip did not create a non-empty archive: {destination}"
            raise RuntimeError(msg)
        info = output.lstat()
        if not stat.S_ISREG(info.st_mode) or not info.st_size or not info.st_ino:
            msg = f"7-Zip did not create a non-empty regular archive with stable identity: {destination}"
            raise RuntimeError(msg)
        if max_part_size_bytes is not None and info.st_size > max_part_size_bytes:
            msg = f"Archive volume exceeds the size limit: {output}"
            raise RuntimeError(msg)
    return outputs


def _verify_7zip_members(executable: Path, archive: Path, expected: set[str]) -> None:
    """Compare the staged archive's technical listing to the source inventory."""
    result = subprocess.run(  # noqa: S603 - List the staged archive with the selected 7-Zip executable.
        [str(executable), "l", "-spd", "-slt", "-ba", "-sccUTF-8", str(archive.absolute())],
        capture_output=True,
        encoding="utf-8",
        check=False,
    )
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip()
        msg = f"Could not list staged 7-Zip archive (exit code {result.returncode}): {detail}"
        raise RuntimeError(msg)
    members = [
        line.removeprefix("Path = ").replace(os.sep, "/")
        for line in result.stdout.split("\n")
        if line.startswith("Path = ")
    ]
    actual = set(members)
    if actual != expected or len(actual) != len(members):
        missing = min(expected - actual, default=None)
        unexpected = min(actual - expected, default=None)
        msg = (
            f"Staged 7-Zip members do not match the source selection (expected {len(expected)}, "
            f"listed {len(members)}, first missing {missing!r}, first unexpected {unexpected!r})"
        )
        raise RuntimeError(msg)


def _validated_volume_limit(max_part_size_gib: int | None, max_part_size_bytes: int | None) -> int | None:
    if max_part_size_gib is not None and max_part_size_gib < 1:
        msg = f"Maximum archive part size must be at least 1 GiB, got {max_part_size_gib}."
        raise ValueError(msg)

    if max_part_size_gib is not None:
        if max_part_size_bytes is not None:
            msg = "Specify only one archive part size."
            raise ValueError(msg)
        max_part_size_bytes = max_part_size_gib * 1024**3
    if max_part_size_bytes is not None and max_part_size_bytes < 1:
        msg = "Maximum archive part size must be positive."
        raise ValueError(msg)
    return max_part_size_bytes


def _rollback_archive_parts(published: Sequence[tuple[Path, os.stat_result]], exc: BaseException) -> None:
    for destination, identity in reversed(published):
        try:
            if _same_file_identity(destination, identity):
                destination.unlink()
        except OSError as rollback_error:
            exc.add_note(f"Could not roll back archive part {destination}: {rollback_error}")


def _archive_artifacts(archive: Path) -> list[Path]:
    base = archive.name.casefold()
    prefix = f"{base}."
    result: list[Path] = []
    for path in archive.parent.iterdir():
        name = path.name.casefold()
        if name == base or (name.startswith(prefix) and name[len(prefix) :].isdigit()):
            result.append(path)
    return result


def _publish_archive_set(
    stages: Sequence[Path],
    output_archive: Path,
    *,
    zip_format: bool,
    published: list[tuple[Path, os.stat_result]],
) -> None:
    for stage in stages:
        destination = output_archive if zip_format and len(stages) == 1 else output_archive.parent / stage.name
        stage_identity = stage.lstat()
        # Register before publication so an interrupt immediately after rename/link is covered.
        published.append((destination, stage_identity))
        _publish_archive_part(stage, destination)
    expected = {path.name for path, _identity in published}
    if {path.name for path in _archive_artifacts(output_archive)} != expected or any(
        not _same_file_identity(path, identity) for path, identity in published
    ):
        msg = f"Archive output set changed during publication: {output_archive}"
        raise FileExistsError(msg)


def create_7zip_archive(
    *,
    executable: Path,
    output_archive: Path,
    inputs: Sequence[str | Path],
    exclusions: Sequence[str] = (),
    max_part_size_gib: int | None = None,
    max_part_size_bytes: int | None = None,
    show_progress: bool = False,
    expected_members: set[str] | None = None,
    input_directory: Path | None = None,
) -> tuple[Path, ...]:
    """Create complete archive/volumes in owned staging and publish without overwrite.

    Each output part is independently no-clobber published. A failure rolls back
    only parts with the same filesystem identity as this invocation's staging.
    A machine/process crash during multi-volume publication may leave a partial
    set requiring operator inspection; publishing several files is not atomic.
    A .zip destination preserves ZIP format, automatic threading, streamed
    diagnostics and the original single-volume .zip naming convention. Supply
    at most one volume-size option. If supplied, the expected member paths
    use forward slashes and are checked before any output is published.
    Relative inputs use the optional input directory as their base.
    """
    max_part_size_bytes = _validated_volume_limit(max_part_size_gib, max_part_size_bytes)
    zip_format = output_archive.suffix.casefold() == ".zip"
    if input_directory is not None and executable.parent != Path():
        executable = executable.absolute()

    if existing := _existing_archive_artifact(output_archive):
        msg = f"Output archive already exists: {existing}"
        raise FileExistsError(msg)

    lock_path = output_archive.with_name(f".{output_archive.name.casefold()}.writing")
    try:
        lock = lock_path.open("x+b")
    except FileExistsError as exc:
        msg = f"Archive publication already in progress or lock requires inspection: {lock_path}"
        raise FileExistsError(msg) from exc

    lock_identity = os.fstat(lock.fileno())
    published: list[tuple[Path, os.stat_result]] = []
    try:
        with (
            lock,
            _archive_staging_directory(output_archive) as temp_directory,
        ):
            staged_archive = Path(temp_directory) / output_archive.name
            _run_7zip_to_stage(
                executable=executable,
                staged_archive=staged_archive,
                inputs=inputs,
                exclusions=exclusions,
                max_part_size_bytes=max_part_size_bytes,
                zip_format=zip_format,
                show_progress=show_progress,
                input_directory=input_directory,
            )
            stages = _staged_archive_outputs(
                staged_archive,
                split=max_part_size_bytes is not None,
                destination=output_archive,
                max_part_size_bytes=max_part_size_bytes,
            )
            if expected_members is not None:
                _verify_7zip_members(executable, stages[0], expected_members)

            if existing := _existing_archive_artifact(output_archive):
                msg = f"Output archive already exists: {existing}"
                raise FileExistsError(msg)

            _publish_archive_set(stages, output_archive, zip_format=zip_format, published=published)
            return tuple(path for path, _identity in published)
    except BaseException as exc:
        _rollback_archive_parts(published, exc)
        raise
    finally:
        if _same_file_identity(lock_path, lock_identity):
            lock_path.unlink()


def extract_archive(*, archive_path: Path, output_directory: Path, executable: Path | None) -> None:
    """Extract an archive with 7-Zip when available, otherwise use ``shutil`` formats."""
    if executable is None:
        shutil.unpack_archive(filename=str(archive_path), extract_dir=str(output_directory))
        return
    result = subprocess.run(  # noqa: S603 - Extract using the selected 7-Zip executable.
        [str(executable), "x", "-y", f"-o{output_directory}", str(archive_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        diagnostic = result.stderr.strip() or result.stdout.strip()
        msg = f"7z exit code {result.returncode}: {diagnostic}"
        raise RuntimeError(msg)


@dataclass(frozen=True, slots=True)
class FolderCompressionJob:
    """Picklable specification for one folder-to-7z operation."""

    folder: Path
    executable: Path
    excluded_folders: tuple[str, ...] = ()
    excluded_extensions: tuple[str, ...] = ()
    max_part_size_gib: int | None = None
    excluded_relative_paths: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class FolderCompressionResult:
    """Outcome returned to the controlling process for reporting."""

    folder: Path
    archive: Path
    status: Literal["SUCCESS", "SKIPPED", "ERROR"]
    message: str = ""


def _folder_members(folder: Path, exclusions: Sequence[str]) -> set[str]:
    """Inventory the paths matched by the folder wrapper's 7-Zip selection."""
    flags = re.IGNORECASE if os.name == "nt" else 0
    selectors: list[tuple[re.Pattern[str], bool, bool]] = []
    for exclusion in exclusions:
        switch, pattern = exclusion.split("!", 1)
        # 7-Zip supports * and ? wildcards, and treats brackets literally.
        normalized = Path(pattern).as_posix()
        wildcard = re.escape(normalized).replace(r"\*", "[^/]*").replace(r"\?", "[^/]")
        selectors.append(
            (re.compile(wildcard, flags), switch == "-xr" and "/" not in normalized, pattern.endswith(("/", os.sep)))
        )

    expected: set[str] = set()
    pending = [folder]
    while pending:
        directory = pending.pop()
        with os.scandir(directory) as entries:
            for entry in entries:
                path = directory / entry.name
                relative = path.relative_to(folder).as_posix()
                is_directory = entry.is_dir(follow_symlinks=False)
                if any(
                    (is_directory or not directories_only) and pattern.fullmatch(entry.name if recursive else relative)
                    for pattern, recursive, directories_only in selectors
                ):
                    continue
                if "\r" in entry.name or "\n" in entry.name:
                    msg = f"Cannot verify a 7-Zip member name containing a line break: {str(path)!r}"
                    raise ValueError(msg)
                expected.add(relative)
                if is_directory:
                    pending.append(path)
    return expected


def compress_folder_7zip(job: FolderCompressionJob) -> FolderCompressionResult:
    """Compress one directory, retaining its original on failure.

    Dotted folder names keep their entire name before .7z; inputs are never
    deleted, and existing archive/volume destinations are not overwritten.
    All selected members must be present in staging before publication.
    """
    archive = archive_path_for_folder(job.folder)
    if existing := _existing_archive_artifact(archive):
        return FolderCompressionResult(job.folder, existing, "SKIPPED", "Output archive already exists")

    exclusions = [f"-xr!{folder}" for folder in job.excluded_folders]
    exclusions.extend(f"-x!{path}" for path in job.excluded_relative_paths)
    for extension in job.excluded_extensions:
        normalized = extension if extension.startswith(".") else f".{extension}"
        exclusions.append(f"-xr!*{normalized}")

    try:
        outputs = create_7zip_archive(
            executable=job.executable,
            output_archive=archive,
            inputs=["*"],
            exclusions=exclusions,
            max_part_size_gib=job.max_part_size_gib,
            expected_members=_folder_members(job.folder, exclusions),
            input_directory=job.folder,
        )
    except (OSError, RuntimeError, ValueError) as exc:
        return FolderCompressionResult(job.folder, archive, "ERROR", str(exc))
    message = "" if len(outputs) == 1 else f"Created {len(outputs)} parts"
    return FolderCompressionResult(job.folder, outputs[0], "SUCCESS", message)
