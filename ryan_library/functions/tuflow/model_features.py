"""Conservative, read-only advisory for SGS and Quadtree TCF settings.

This is not TUFLOW's effective-input parser. Conditional commands, unresolved
includes, and calculated SGS sampling are explicitly reported as unknown or
solver-determined. The solver's TLF remains authoritative.
"""

from dataclasses import dataclass
from pathlib import Path

_UNKNOWN = "UNKNOWN"
_MAX_INCLUDE_DEPTH = 16
_MAX_FILE_BYTES = 4_000_000
_MAX_FILE_VISITS = 128
_MAX_TOTAL_BYTES = 16_000_000


@dataclass(frozen=True, slots=True)
class ModelFeatures:
    """Advisory settings from the TCF and its plain Read File includes."""

    sgs: str
    target_distance: str
    quadtree: str


@dataclass(slots=True)
class _Values:
    remaining_visits: int
    remaining_bytes: int
    sgs: str | None = None
    distance: str | None = None
    frequency: str | None = None
    quadtree: str | None = None

    def unreadable(self) -> None:
        """An unknown include may override any previously declared setting."""
        self.sgs = _UNKNOWN
        self.distance = _UNKNOWN
        self.frequency = _UNKNOWN
        self.quadtree = _UNKNOWN


def _literal(value: str) -> bool:
    return bool(value) and not any(marker in value for marker in ('"', "<", ">", "|", "~", "%", "\x00"))


def _apply_option(key: str, value: str, values: _Values, *, conditional: bool) -> None:
    declared = value if not conditional and _literal(value) else _UNKNOWN
    if key == "sgs":
        values.sgs = declared.upper() if declared.casefold() in {"on", "off"} else _UNKNOWN
    elif key == "sgs sample target distance":
        values.distance = declared
    elif key == "sgs sample frequency":
        values.frequency = declared
    elif key == "quadtree control file":
        values.quadtree = declared


def _read_include(path: Path, value: str, values: _Values, *, stack: frozenset[Path], conditional: bool) -> None:
    if not _literal(value):
        values.unreadable()
        return
    included = Path(value.replace("\\", "/"))
    _visit(path.parent / included, values, stack=stack, conditional=conditional)


def _unquote(value: str) -> str:
    value = value.strip()
    if value.startswith('"') and value.endswith('"'):
        return value[1:-1]
    return value


def _scan(path: Path, content: str, values: _Values, *, stack: frozenset[Path], conditional: bool) -> None:
    """Scan only the four advisory declarations and direct Read File commands."""
    depth = 0
    for raw in content.splitlines():
        statement = raw.partition("!")[0].partition("#")[0].strip()
        lhs, separator, rhs = statement.partition("==")
        key = " ".join(lhs.casefold().split())
        value = _unquote(rhs)
        if key == "if" or key.startswith("if "):
            depth += 1
        elif key in {"end if", "endif"}:
            if depth == 0:
                values.unreadable()
                return
            depth -= 1
        elif key == "else" or key.startswith("else if"):
            if depth == 0:
                values.unreadable()
                return
        elif separator:
            if key == "read file":
                _read_include(path, value, values, stack=stack, conditional=conditional or depth > 0)
            else:
                _apply_option(key, value, values, conditional=conditional or depth > 0)
    if depth:
        values.unreadable()


def _visit(path: Path, values: _Values, *, stack: frozenset[Path], conditional: bool) -> None:
    """Bound total inspection work and detect include cycles by physical file identity."""
    if values.remaining_visits <= 0 or values.remaining_bytes <= 0:
        values.unreadable()
        return
    values.remaining_visits -= 1
    try:
        # Follow aliases only for cycle detection; retain the including path for relative reads.
        identity = path.resolve(strict=True)
        if identity in stack or len(stack) >= _MAX_INCLUDE_DEPTH or not path.is_file():
            values.unreadable()
            return
        read_limit = min(_MAX_FILE_BYTES + 1, values.remaining_bytes)
        with path.open("rb") as source:
            raw = source.read(read_limit)
        values.remaining_bytes -= len(raw)
        if len(raw) == read_limit:
            values.unreadable()
            return
        content = raw.decode("utf-8-sig")
    except (OSError, RuntimeError, ValueError):
        values.unreadable()
        return
    _scan(path, content, values, stack=stack | {identity}, conditional=conditional)


def _target_description(values: _Values) -> str:
    if values.sgs == "OFF":
        return "N/A (SGS OFF)"
    if values.frequency == _UNKNOWN:
        return "UNKNOWN (conditional or unavailable)"
    if values.frequency is not None:
        return f"not applicable (SGS frequency {values.frequency} takes precedence)"
    if values.distance == _UNKNOWN:
        return "UNKNOWN (conditional or unavailable)"
    if values.distance is not None:
        return f"{values.distance} (model distance units; explicit)"
    return "automatic / not specified (check solver TLF)"


def _quadtree_description(value: str | None) -> str:
    if value == _UNKNOWN:
        return "UNKNOWN (conditional or unavailable)"
    if value is None:
        return "OFF (no QCF declared)"
    if value.casefold() == "single level":
        return "ON (Single Level)"
    return "ON (QCF declared)"


def inspect_model_features(tcf: Path) -> ModelFeatures:
    """Return non-blocking TCF declarations, never guessed solver-resolved settings.

    Reads only the TCF and its ordinary Read File includes; no model data,
    raster sampling, TUFLOW launch or filesystem mutation occurs. QCF contents
    and existence are not checked: the advisory reports the declaration only.
    """
    values = _Values(_MAX_FILE_VISITS, _MAX_TOTAL_BYTES)
    _visit(tcf.absolute(), values, stack=frozenset(), conditional=False)
    sgs = "UNKNOWN (conditional, unavailable or not declared)"
    if values.sgs == "ON" or values.sgs == "OFF":
        sgs = values.sgs
    return ModelFeatures(sgs, _target_description(values), _quadtree_description(values.quadtree))
