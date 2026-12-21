"""Dependency diagnostics shared by the RORB consumers."""

from importlib import import_module
from importlib.metadata import PackageNotFoundError, version


class PyRorbCompatibilityError(ImportError):
    """The installed PyRORB cannot supply a required public API."""


def pyrorb_upgrade_error(capability: str) -> PyRorbCompatibilityError:
    """Describe how to install a PyRORB release that provides the required API."""
    try:
        installed = f"installed version: {version('pyrorb')}"
    except PackageNotFoundError:
        installed = "distribution not installed"
    msg = (
        f"Upgrade PyRORB to use {capability} ({installed}). "
        "Run `python -m pip install --upgrade pyrorb` in the Python environment running Ryan Tools."
    )
    return PyRorbCompatibilityError(msg)


def require_result_readers() -> None:
    """Check the reader and association APIs before starting a RORB results workflow."""
    import_module(".readers", __package__)
    import_module(".associations", __package__)
