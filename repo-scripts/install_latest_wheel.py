"""Install GIS dependencies or the newest locally built ryan-tools wheel."""

from __future__ import annotations

import argparse
import subprocess
import sys
import sysconfig
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path

from vendor_pytuflow_wheel import SOURCE_COMMIT, WHEEL_NAME, WHEEL_PATH, verify_wheel

GIS_WHEEL_INDEX: str = "https://gisidx.github.io/gwi"
RYAN_UPGRADE_TARGETS = (
    "ryan-core",
    "ryan-crossings",
    "ryan-culverts",
    "ryan-hydrology",
    "ryan-spatial",
    "ryan-tuflow",
    "run-hy8",
)
# The GIS index does not expose these published CPython 3.15 wheels.
H5PY_WHEEL_RELEASE = "https://github.com/cgohlke/geospatial-wheels/releases/download/v2026.11.14"
H5PY_WHEEL_SHA256 = {
    ("cp315", "win32"): "437644b48d401acd096539d0721c7153fd3e2d67b8d8c997ec181b9342bff8e4",
    ("cp315", "win_amd64"): "7e5d4d8c61e56d6ccd0ef64fcf7f412365e93c73c90ae82d4a0ce3db31a01beb",
    ("cp315", "win_arm64"): "829761c998514be57aff954b5f8c97ba37a7bfac9c29ed7d0a68884bb4fe7ce7",
    ("cp315t", "win32"): "f2e08343a1f58b74b26138789a8261800ce7a781a615ed7c2914613267080150",
    ("cp315t", "win_amd64"): "8fff86d8cf6d892f9d2eed9b95a5b591e1e95b6cc1bccfd68d2493f1bb8bced9",
    ("cp315t", "win_arm64"): "152e56e3f103e1daf4a7270a2514e130180fe4a529650ab287cec7a81b8cf06f",
}
WHEEL_PATTERN: str = "ryan_tools-*.whl"
# Install the current upstream bridge when the wheel-based developer path is used.
QGIS_MCP_ARCHIVE: str = "https://github.com/nkarasiak/qgis-mcp/archive/refs/heads/main.zip"
PYTUFLOW_REQUIREMENT_FILE = Path(__file__).absolute().with_name("pytuflow-requirement.txt")
# Requirements files are installed from the repository root; command-list installers
# resolve the same wheel independently of the caller's working directory.
ACCEPTED_PYTUFLOW_REQUIREMENT = (Path("repo-scripts") / "wheels" / "pytuflow" / SOURCE_COMMIT / WHEEL_NAME).as_posix()


def _pytuflow_requirement() -> str:
    """Verify the single accepted local PyTUFLOW wheel before creating pip commands."""
    requirement = PYTUFLOW_REQUIREMENT_FILE.read_text(encoding="utf-8").strip()
    if requirement != ACCEPTED_PYTUFLOW_REQUIREMENT:
        message = f"Invalid PyTUFLOW source requirement in {PYTUFLOW_REQUIREMENT_FILE}"
        raise ValueError(message)
    verify_wheel()
    return str(WHEEL_PATH)


def _latest_wheel(dist_dir: Path) -> Path:
    """Return the most recently modified ryan-tools wheel."""
    wheels: list[Path] = list(dist_dir.glob(WHEEL_PATTERN))
    if not wheels:
        msg = f"No {WHEEL_PATTERN} wheel found in {dist_dir}"
        raise FileNotFoundError(msg)
    return max(wheels, key=lambda path: (path.stat().st_mtime_ns, path.name))


def _pip_install_command(*, disable_bytecode: bool = False) -> list[str]:
    """Use the selected interpreter and preserve the installer's bytecode policy."""
    return [
        sys.executable,
        *(["-B"] if disable_bytecode else []),
        "-m",
        "pip",
        "install",
        "--upgrade",
        *(["--no-compile"] if disable_bytecode else []),
    ]


def python315_h5py_options() -> list[str]:
    """Offer the matching published wheel as an additional pip candidate."""
    if sys.platform != "win32" or sys.version_info[:2] != (3, 15) or sys.implementation.name != "cpython":
        return []
    platform_tag = sysconfig.get_platform().replace("-", "_")
    abi = "cp315t" if sysconfig.get_config_var("Py_GIL_DISABLED") else "cp315"
    digest = H5PY_WHEEL_SHA256.get((abi, platform_tag))
    if digest is None:
        return []
    filename = f"h5py-3.16.0-cp315-{abi}-{platform_tag}.whl"
    return [f"--find-links={H5PY_WHEEL_RELEASE}/{filename}#sha256={digest}"]


def _gis_dependency_command(*, disable_bytecode: bool = False) -> list[str]:
    """Build the binary-only GIS dependency installation command."""
    h5py_options = python315_h5py_options()
    return [
        *_pip_install_command(disable_bytecode=disable_bytecode),
        "--extra-index-url",
        GIS_WHEEL_INDEX,
        "--only-binary=:all:",
        "fiona",
        "rasterio",
        "gdal",
        *h5py_options,
        *(["h5py"] if h5py_options else []),
    ]


def normal_install_commands(
    package: str,
    *,
    qgis_mcp_source: str | None = None,
    skip_qgis_mcp: bool = False,
    disable_bytecode: bool = False,
) -> list[list[str]]:
    """Build the shared PyPI/local-wheel install with full dependency resolution."""
    pip = _pip_install_command(disable_bytecode=disable_bytecode)
    pinned_parser = _pytuflow_requirement()
    commands: list[list[str]] = [_gis_dependency_command(disable_bytecode=disable_bytecode)]
    if not skip_qgis_mcp:
        source: str = qgis_mcp_source or QGIS_MCP_ARCHIVE
        commands.append([*pip, source])
    # --upgrade can retain an incompatible official build with the same version
    # even when an explicit remote archive is supplied. Replace only the parser;
    # do not force-reinstall its GIS dependencies. The final joint installation
    # still resolves every dependency before capability verification.
    commands.append([*pip, "--force-reinstall", "--no-deps", pinned_parser])
    # Keep the package installation last: the retired-distribution migration
    # validates and reinstalls this command after removing its old file owner.
    # Explicit targets refresh the Ryan packages without eagerly upgrading the rest of the environment.
    commands.append(
        [
            *pip,
            "--prefer-binary",
            "--extra-index-url",
            GIS_WHEEL_INDEX,
            "--only-binary=fiona",
            "--only-binary=rasterio",
            "--only-binary=gdal",
            "--only-binary=lazrs",
            "--only-binary=h5py",
            *python315_h5py_options(),
            *RYAN_UPGRADE_TARGETS,
            package,
            f"{pinned_parser}[mesh]",
        ]
    )
    return commands


def installation_verification_commands(*, disable_bytecode: bool = False) -> list[list[str]]:
    """Check installed dependency consistency and the public PyTUFLOW API."""
    python = [sys.executable, *(["-B"] if disable_bytecode else [])]
    return [
        [*python, "-m", "pip", "check"],
        [*python, str(Path(__file__).absolute().with_name("vendor_pytuflow_wheel.py")), "--installed"],
        [
            *python,
            "-c",
            (
                "from ryan_library.functions.tuflow.pytuflow_compatibility "
                "import require_validation_api; print(require_validation_api().diagnostic.message); "
                "import pyvista, vtk; print('PyVista', pyvista.__version__, 'VTK', vtk.vtkVersion.GetVTKVersion())"
            ),
        ],
    ]


def _pip_commands(
    wheel: Path, force_reinstall: bool, *, qgis_mcp_source: str | None = None, skip_qgis_mcp: bool = False
) -> list[list[str]]:
    """Keep wheel-only recovery separate from the shared normal installation."""
    if force_reinstall:
        # Recovery mode deliberately never changes dependencies or certifies the parser.
        return [[*_pip_install_command(), "--force-reinstall", "--no-deps", str(wheel)]]
    return normal_install_commands(f"{wheel}[mcp]", qgis_mcp_source=qgis_mcp_source, skip_qgis_mcp=skip_qgis_mcp)


def migration_commands(commands: list[list[str]], *, verification_command: list[str]) -> list[list[str]]:
    """Automatically replace the retired distribution after validating its replacement."""
    try:
        distribution("ryan_functions")
    except PackageNotFoundError:
        return commands
    print("Migrating the legacy ryan_functions distribution to ryan-tools.")
    uninstall = [sys.executable, "-m", "pip", "uninstall", "--yes", "ryan_functions"]
    replacement = list(commands[-1])
    # Removing the old owner can remove files shared with an existing new-name install.
    if "--force-reinstall" not in replacement:
        replacement.append("--force-reinstall")
    return [verification_command, *commands[:-1], uninstall, replacement]


def _migration_commands(wheel: Path, commands: list[list[str]]) -> list[list[str]]:
    """Validate the local wheel before the one-time distribution-name migration."""
    verify = [sys.executable, str(Path(__file__).absolute().with_name("verify_wheel.py")), str(wheel)]
    return migration_commands(commands, verification_command=verify)


def main(argv: list[str] | None = None) -> int:
    """Install the latest wheel and return the first failing pip exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dependencies-only",
        action="store_true",
        help="Install or upgrade Fiona, Rasterio and GDAL without requiring a local wheel",
    )
    parser.add_argument(
        "--force-reinstall",
        action="store_true",
        help="Reinstall the wheel without resolving or changing dependencies",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the selected wheel and pip commands without running them",
    )
    parser.add_argument(
        "--qgis-mcp-source",
        help="Override the current upstream QGIS MCP archive with an approved local source directory or URL",
    )
    parser.add_argument(
        "--skip-qgis-mcp",
        action="store_true",
        help="Skip the separately installed QGIS MCP bridge (use for offline/headless machines)",
    )
    args: argparse.Namespace = parser.parse_args(argv)

    if args.dependencies_only and args.force_reinstall:
        parser.error("--dependencies-only cannot be combined with --force-reinstall")

    print(f"Using Python: {sys.executable}")
    if args.dependencies_only:
        commands: list[list[str]] = [_gis_dependency_command()]
    else:
        project_root: Path = Path(__file__).absolute().parents[1]
        try:
            wheel: Path = _latest_wheel(dist_dir=project_root / "dist")
            commands = _pip_commands(
                wheel=wheel,
                force_reinstall=args.force_reinstall,
                qgis_mcp_source=args.qgis_mcp_source,
                skip_qgis_mcp=args.skip_qgis_mcp,
            )
        except (OSError, ValueError) as error:
            print(f"ERROR: {error}", file=sys.stderr)
            return 1
        print(f"Installing:   {wheel}")
        commands = _migration_commands(wheel, commands)
        if args.force_reinstall:
            print("NOTE: --force-reinstall uses --no-deps and does not update or validate PyTUFLOW or QGIS MCP.")
        else:
            commands.extend(installation_verification_commands())

    for command in commands:
        print(f"Command:      {subprocess.list2cmdline(command)}")
        if args.dry_run:
            continue
        # Execute the generated installer and verification argument lists.
        result: subprocess.CompletedProcess[bytes] = subprocess.run(command, check=False)  # noqa: S603
        if result.returncode != 0:
            print(f"ERROR: Installer command exited with status {result.returncode}", file=sys.stderr)
            return result.returncode

    if args.dry_run:
        print("Dry run completed: no packages or validation capabilities were checked.")
    elif args.dependencies_only or args.force_reinstall:
        print("Requested recovery installation completed; full PyTUFLOW compatibility was not verified.")
    else:
        print("Installation completed; pip check and public PyTUFLOW capabilities verified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
