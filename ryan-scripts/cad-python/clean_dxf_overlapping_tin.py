"""Remove a complete lower skin from overlapping triangular DXF polyface meshes.

Python 3.11-3.14, ezdxf and Shapely >= 2 are required; no QGIS or ryan-tools install
is needed. Only model-space triangular POLYLINE polyfaces are eligible. Other
entities, layers and vertex elevations are preserved. Binary DXFs are refused.

    python clean_dxf_overlapping_tin.py --input bund.dxf --dry-run
    python clean_dxf_overlapping_tin.py --input bund.dxf --write --no-pause

Preview is read-only on every supported platform. On Windows, --write creates
a NEW output directory containing a cleaned DXF, removed_faces.csv and
report.json. Existing outputs are refused; source files are never written.
This is a terrain upper-surface operation: inspect the preview before use on
closed solids, bridges or other intentionally stacked geometry. No smoothing,
retriangulation, raster generation or partial-overlap repair is performed.
"""

from __future__ import annotations

from pathlib import Path

SCRIPT_VERSION = "2026-11-30.1"

# Relative paths use the process working directory; no chdir is performed.
INPUT_DXF: Path | None = None
# None creates <input stem>_cleaned beside the input, only with WRITE=True.
OUTPUT_DIRECTORY: Path | None = None
# Empty selects all model-space polyfaces; otherwise use DXF entity handles.
MESH_HANDLES: list[str] = []
WRITE = False  # Removes lower faces from a NEW COPY; never overwrites files.
Z_TOLERANCE = 1e-6  # Drawing elevation units; allows floating-point noise only.
AREA_TOLERANCE = 1e-7  # Square drawing units; maximum footprint discrepancy.
MAX_OVERLAP_PAIRS = 1_000_000  # Refuse a mesh exceeding this analysis limit.
CONSOLE_LOG_LEVEL = "SUCCESS"  # SUCCESS, INFO, WARNING or ERROR.
PAUSE = False

import argparse
import csv
import hashlib
import io
import json
import logging
import math
import os
import sys
import tempfile
import time
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import NoReturn, TypeAlias, cast

from ezdxf.document import Drawing
from ezdxf.entities.polyline import Polyface
from ezdxf.filemanagement import dxf_stream_info, read
from ezdxf.lldxf.const import DXFError
from ezdxf.math import Vec3
from shapely import get_coordinates, union_all
from shapely.errors import GEOSException
from shapely.geometry import Polygon
from shapely.strtree import STRtree

Point3: TypeAlias = tuple[float, float, float]
Triangle: TypeAlias = tuple[Point3, Point3, Point3]
Pair: TypeAlias = tuple[bytes, bytes]

LOG = logging.getLogger("dxf_tin_cleanup")


@dataclass(frozen=True)
class Face:
    """One triangular face with its original signed polyface indices."""

    handle: str
    indices: tuple[int, ...]
    points: Triangle

    @property
    def determinant(self) -> float:
        a, b, c = self.points
        return (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])

    @property
    def polygon(self) -> Polygon:
        return Polygon([(p[0], p[1]) for p in self.points])

    def elevation(self, x: float, y: float) -> float:
        """Evaluate the existing triangle plane without moving vertices."""
        a, b, c = self.points
        u = ((x - a[0]) * (c[1] - a[1]) - (y - a[1]) * (c[0] - a[0])) / self.determinant
        v = ((b[0] - a[0]) * (y - a[1]) - (b[1] - a[1]) * (x - a[0])) / self.determinant
        return a[2] + u * (b[2] - a[2]) + v * (c[2] - a[2])


@dataclass
class Mesh:
    """Model-space polyface geometry and original coordinate-vertex handles."""

    handle: str
    layer: str
    vertices: list[str]
    faces: list[Face]
    unsupported: bool = False
    face_count: int = 0


@dataclass
class Edit:
    """A validated complete-skin removal and its audit measurements."""

    mesh: Mesh
    removed: list[Face]
    kept: list[Face]
    footprint_difference: float
    maximum_gap: float


def fail(message: str) -> NoReturn:
    """Raise a concise processing error."""
    raise ValueError(message)


def read_meshes(document: Drawing) -> list[Mesh]:
    """Read only model-space POLYLINE polyfaces; leave blocks and other entities alone."""
    meshes: list[Mesh] = []
    for entity in document.modelspace():
        if not isinstance(entity, Polyface):
            continue
        vertices, proxies = entity.indexed_faces()
        mesh = Mesh(
            str(entity.dxf.handle).upper(), str(entity.dxf.layer), [str(v.dxf.handle).upper() for v in vertices], []
        )
        for proxy in proxies:
            mesh.face_count += 1
            record = proxy.face_record
            indices = tuple(cast(int, record.dxf.get(f"vtx{i}", 0)) for i in range(4))
            if any(not index or abs(index) > len(vertices) for index in indices[:3]) or (
                abs(indices[3]) > len(vertices)
            ):
                mesh.unsupported = True
                continue
            locations = [cast(Vec3, v.dxf.location) for v in proxy]
            if len(locations) == 4 and locations[-1] == locations[0]:
                locations.pop()
            if len(locations) != 3:
                mesh.unsupported = True
                continue
            points = cast(Triangle, tuple((float(v.x), float(v.y), float(v.z)) for v in locations))
            face = Face(str(record.dxf.handle).upper(), indices, points)
            if (
                not all(math.isfinite(n) for p in points for n in p)
                or not math.isfinite(face.determinant)
                or face.determinant == 0
            ):
                mesh.unsupported = True
            mesh.faces.append(face)
        meshes.append(mesh)
    return meshes


def skin_order(  # noqa: C901 - Keep coverage, ordering and bounded overlap analysis together.
    positive: list[Face], negative: list[Face], tolerance: float, pair_limit: int
) -> tuple[bool, float, str]:
    """Compare affine planes at every overlap polygon corner, independent of winding."""
    polygons = [face.polygon for face in negative]
    tree = STRtree(polygons)
    low, high = math.inf, -math.inf
    pairs = 0
    covered_negative: set[int] = set()
    for face in positive:
        polygon = face.polygon
        covered = False
        for index in tree.query(polygon, predicate="intersects"):
            pairs += 1
            if pairs > pair_limit:
                return False, 0.0, "Overlap-pair limit exceeded; mesh unchanged"
            overlap = polygon.intersection(polygons[int(index)])
            if overlap.area == 0:
                continue
            covered = True
            covered_negative.add(int(index))
            other = negative[int(index)]
            for x, y in get_coordinates(overlap):
                gap = face.elevation(float(x), float(y)) - other.elevation(float(x), float(y))
                if not math.isfinite(gap):
                    return False, 0.0, "Non-finite elevation comparison; mesh unchanged"
                low, high = min(low, gap), max(high, gap)
            if low < -tolerance and high > tolerance:
                return False, 0.0, "Surfaces cross or have inconsistent ordering; mesh unchanged"
        if not covered:
            return False, 0.0, "A face has no positive-area counterpart; mesh unchanged"
    if len(covered_negative) != len(negative):
        return False, 0.0, "A face has no positive-area counterpart; mesh unchanged"
    if high <= tolerance and low < -tolerance:
        return False, -low, ""
    if low >= -tolerance and high > tolerance:
        return True, high, ""
    return False, 0.0, "No distinct upper/lower surface; mesh unchanged"


def analyse_mesh(mesh: Mesh, z_tolerance: float, area_tolerance: float, pair_limit: int) -> tuple[Edit | None, str]:
    """Remove nothing unless two complete skins share a footprint and never cross."""
    if mesh.unsupported or not mesh.faces:
        return None, "Non-triangular, vertical, degenerate or non-finite face; mesh unchanged"
    positive = [face for face in mesh.faces if face.determinant > 0]
    negative = [face for face in mesh.faces if face.determinant < 0]
    if not positive or not negative:
        return None, "No complete opposite-winding skins; partial overlaps are not repaired"
    unions = [union_all([face.polygon for face in skin]) for skin in (positive, negative)]
    difference = float(unions[0].symmetric_difference(unions[1]).area)
    if not math.isfinite(difference) or difference > area_tolerance:
        return None, "Skin footprints differ; deleting whole faces could create gaps"
    # Each skin must itself be single-valued, without positive-area self-overlap.
    for skin, footprint in zip((positive, negative), unions, strict=True):
        self_overlap = sum(face.polygon.area for face in skin) - footprint.area
        if not math.isfinite(self_overlap) or self_overlap > area_tolerance:
            return None, "A skin overlaps itself; mesh unchanged"
    positive_is_upper, gap, reason = skin_order(positive, negative, z_tolerance, pair_limit)
    if reason:
        return None, reason
    removed, kept = (negative, positive) if positive_is_upper else (positive, negative)
    return Edit(mesh, removed, kept, difference, gap), "Complete lower skin can be removed"


def records(raw: bytes) -> Iterator[list[Pair]]:
    """Yield untouched ASCII DXF records, retaining original line endings and bytes."""
    if raw.startswith(b"AutoCAD Binary DXF"):
        fail("Binary DXF is unsupported; export an ASCII DXF first")
    lines = raw.splitlines(keepends=True)
    if len(lines) % 2:
        fail("Malformed ASCII DXF: unpaired group-code/value lines")
    record: list[Pair] = []
    for i in range(0, len(lines), 2):
        code, value = lines[i], lines[i + 1]
        if int(code.strip()) == 0 and record:
            yield record
            record = []
        record.append((code, value))
    if record:
        yield record


def read_snapshot(raw: bytes) -> Drawing:
    """Analyse the exact bytes that will be rewritten, not a second read of the source."""
    if raw.startswith(b"AutoCAD Binary DXF"):
        fail("Binary DXF is unsupported; export an ASCII DXF first")
    # DXF header codes and code-page names are ASCII even for older drawings.
    # Decode provisionally to detect the declared encoding, then parse those same bytes.
    info = dxf_stream_info(io.StringIO(raw.decode("latin-1"), newline=None))
    return read(io.StringIO(raw.decode(info.encoding, errors="surrogateescape"), newline=None))


def replace_integer(value: bytes, number: int) -> bytes:
    """Keep each edited record's original newline convention."""
    ending = b"\r\n" if value.endswith(b"\r\n") else b"\n" if value.endswith(b"\n") else b""
    return str(number).encode("ascii") + ending


def rewrite(raw: bytes, edits: list[Edit]) -> bytes:  # noqa: C901 - Keep byte-preserving DXF changes in one pass.
    """Delete lower records and orphan vertices; remap retained signed indices."""
    deleted: set[str] = set()
    replacements: dict[str, dict[int, int]] = {}
    for edit in edits:
        used = sorted({abs(i) for face in edit.kept for i in face.indices if i})
        mapping = {old: new for new, old in enumerate(used, 1)}
        deleted.update(face.handle for face in edit.removed)
        deleted.update(handle for i, handle in enumerate(edit.mesh.vertices, 1) if i not in mapping)
        replacements[edit.mesh.handle] = {71: len(used), 72: len(edit.kept)}
        for face in edit.kept:
            replacements[face.handle] = {
                71 + i: (mapping[abs(old)] * (1 if old > 0 else -1)) if old else 0 for i, old in enumerate(face.indices)
            }
    output = bytearray()
    targets = deleted | replacements.keys()
    deleted_handles = {h.encode("ascii") for h in deleted}
    seen_targets: set[str] = set()
    section = b""
    for record in records(raw):
        code0, value0 = record[0]
        entity_type = value0.strip() if int(code0.strip()) == 0 else b""
        if entity_type == b"SECTION":
            section = next((v.strip() for c, v in record[1:] if int(c.strip()) == 2), b"")
        elif entity_type == b"ENDSEC":
            section = b""
        # Restrict rewriting to native POLYLINE/VERTEX records in ENTITIES.
        # Group 5 values outside these records are not entity handles (e.g. $HANDSEED).
        handle = ""
        if section == b"ENTITIES" and entity_type in (b"POLYLINE", b"VERTEX"):
            handle = next((v.strip().decode("ascii").upper() for c, v in record if int(c.strip()) == 5), "")
        if handle in targets:
            if handle in seen_targets:
                fail(f"Duplicate DXF entity handle: {handle}")
            seen_targets.add(handle)
        if handle in deleted:
            continue
        changes = replacements.get(handle, {})
        seen: set[int] = set()
        for code, value in record:
            number = int(code.strip())
            # A retained entity/object must not point at a deleted face or vertex.
            if (
                320 <= number <= 369 or 390 <= number <= 399 or number in (480, 481, 1005)
            ) and value.strip().upper() in deleted_handles:
                fail("Retained DXF record references a removed face or vertex; no output published")
            if number in changes:
                if number in seen:
                    fail(f"Duplicate edited DXF group code in entity {handle}")
                seen.add(number)
                output.extend(code + replace_integer(value, changes[number]))
            else:
                output.extend(code + value)
        # A triangle may omit index 74; omitted zero is already correct.
        if any(n not in seen and v != 0 for n, v in changes.items()):
            fail(f"Missing required DXF group code in entity {handle}")
    if seen_targets != targets:
        fail("Expected mesh records not found in the original ASCII DXF; no output published")
    return bytes(output)


def validate_copy(path: Path, original: list[Mesh], edits: list[Edit], baseline_fixes: list[tuple[int, str]]) -> None:
    """Reopen the staged DXF, audit it and compare every retained triangle by handle."""
    document = read_snapshot(path.read_bytes())
    actual = read_meshes(document)
    audit = document.audit()
    if audit.has_errors or [(int(fix.code), fix.message) for fix in audit.fixes] != baseline_fixes:
        fail("Cleaned DXF fails structural audit; no output published")
    expected = {mesh.handle: mesh for mesh in original}
    changed = {edit.mesh.handle: edit for edit in edits}
    if {mesh.handle for mesh in actual} != set(expected):
        fail("Mesh inventory changed unexpectedly")
    for mesh in actual:
        before = expected[mesh.handle]
        edit = changed.get(mesh.handle)
        faces = edit.kept if edit else before.faces
        if {face.handle: face.points for face in mesh.faces} != {face.handle: face.points for face in faces}:
            fail(f"Retained face geometry changed in mesh {mesh.handle}")
        if edit and {face.handle: tuple(i < 0 for i in face.indices) for face in mesh.faces} != {
            face.handle: tuple(i < 0 for i in face.indices) for face in faces
        }:
            fail(f"Retained edge visibility changed in mesh {mesh.handle}")
        if mesh.face_count != (len(edit.kept) if edit else before.face_count):
            fail(f"Unexpected face count in mesh {mesh.handle}")
        if edit and len(mesh.vertices) != len({abs(i) for face in edit.kept for i in face.indices if i}):
            fail(f"Unused vertices remain in mesh {mesh.handle}")


def write_outputs(
    source: Path,
    destination: Path,
    raw: bytes,
    meshes: list[Mesh],
    edits: list[Edit],
    report: dict[str, object],
    baseline_fixes: list[tuple[int, str]],
) -> None:
    """Validate in a sibling temporary folder, then rename the whole new bundle."""
    if os.name != "nt":
        fail("Writing is currently supported on Windows only; use --dry-run on other systems")
    if os.path.lexists(destination):
        fail(f"Output directory already exists: {destination}")
    if not destination.parent.is_dir():
        fail(f"Output parent directory does not exist: {destination.parent}")
    with tempfile.TemporaryDirectory(prefix=".dxf-cleanup-", dir=destination.parent) as temporary:
        staging = Path(temporary) / "bundle"
        staging.mkdir()
        output = staging / f"{source.stem}_cleaned.dxf"
        cleaned = rewrite(raw, edits)
        output.write_bytes(cleaned)
        validate_copy(output, meshes, edits, baseline_fixes)
        report["output_sha256"] = hashlib.sha256(cleaned).hexdigest()
        report["output_dxf"] = str(destination / output.name)
        with (staging / "removed_faces.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(
                ["mesh_handle", "layer", "face_handle", "x1", "y1", "z1", "x2", "y2", "z2", "x3", "y3", "z3"]
            )
            for edit in edits:
                for face in edit.removed:
                    writer.writerow(
                        [edit.mesh.handle, edit.mesh.layer, face.handle, *(n for p in face.points for n in p)]
                    )
        (staging / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        if source.read_bytes() != raw:
            fail("Input DXF changed during analysis; no output published")
        # On Windows directory rename refuses an existing destination, including a
        # raced-in directory/junction. POSIX needs a separate no-clobber contract.
        staging.rename(destination)


def parser() -> argparse.ArgumentParser:
    """Build the editable-settings-aware standalone CLI."""
    result = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    result.add_argument("--version", action="version", version=SCRIPT_VERSION)
    result.add_argument(
        "--input", type=Path, default=INPUT_DXF, help="ASCII DXF input (required unless INPUT_DXF is edited)"
    )
    result.add_argument("--output-directory", type=Path, default=OUTPUT_DIRECTORY)
    selection = result.add_mutually_exclusive_group()
    selection.add_argument(
        "--mesh-handle", action="append", default=None, help="Repeat to limit eligible model-space meshes"
    )
    selection.add_argument(
        "--all-meshes", action="store_const", const=[], dest="mesh_handle", help="Override MESH_HANDLES to select all"
    )
    mode = result.add_mutually_exclusive_group()
    mode.add_argument("--write", dest="write", action="store_true", help="Create a new output bundle; never overwrite")
    mode.add_argument("--dry-run", "--no-write", dest="write", action="store_false", help="Read-only preview (default)")
    result.set_defaults(write=WRITE)
    result.add_argument("--z-tolerance", type=float, default=Z_TOLERANCE)
    result.add_argument("--area-tolerance", type=float, default=AREA_TOLERANCE)
    result.add_argument("--max-overlap-pairs", type=int, default=MAX_OVERLAP_PAIRS)
    result.add_argument(
        "--console-log-level", choices=("SUCCESS", "INFO", "WARNING", "ERROR"), default=CONSOLE_LOG_LEVEL
    )
    result.add_argument("--pause", action=argparse.BooleanOptionalAction, default=PAUSE)
    return result


def show_identity() -> None:
    """Use the optional offline repository revision check when available."""
    try:
        from ryan_library.functions.wrapper_utils import print_wrapper_banner

        print_wrapper_banner(
            wrapper_file=Path(__file__),
            wrapper_version=SCRIPT_VERSION,
            wrapper_source="cad-python/clean_dxf_overlapping_tin.py",
        )
    except (ImportError, TypeError):
        print(f"Script: {Path(__file__).absolute()} (version {SCRIPT_VERSION})")


def main(argv: Sequence[str] | None = None) -> int:  # noqa: C901 - Own CLI validation, progress and publication.
    """Analyse one drawing and optionally publish a checked new copy."""
    cli = parser()
    args = cli.parse_args(argv)
    if args.input is None:
        cli.error("--input is required unless INPUT_DXF is configured")
    if not all(math.isfinite(v) and v >= 0 for v in (args.z_tolerance, args.area_tolerance)):
        cli.error("Tolerances must be finite and non-negative")
    if args.max_overlap_pairs < 1:
        cli.error("--max-overlap-pairs must be positive")
    logging.addLevelName(25, "SUCCESS")
    logging.basicConfig(
        level=25 if args.console_log_level == "SUCCESS" else args.console_log_level, format="%(message)s"
    )
    show_identity()
    sys.stdout.flush()
    started = time.monotonic()
    try:
        source = cast(Path, args.input).absolute()
        destination = (args.output_directory or source.with_name(f"{source.stem}_cleaned")).absolute()
        raw = source.read_bytes()
        document = read_snapshot(raw)
        meshes = read_meshes(document)
        audit = document.audit()
        if audit.has_errors:
            fail("Input DXF needs structural repairs; repair a separate copy before cleanup")
        baseline_fixes = [(int(fix.code), fix.message) for fix in audit.fixes]
        if baseline_fixes:
            LOG.warning(
                "Input audit reports %s existing fixable issues; preserved in the byte-based copy", len(baseline_fixes)
            )
        selected = {h.upper() for h in (args.mesh_handle if args.mesh_handle is not None else MESH_HANDLES)}
        missing = selected - {mesh.handle for mesh in meshes}
        if missing:
            fail(f"Unknown model-space polyface handles: {', '.join(sorted(missing))}")
        edits: list[Edit] = []
        details: list[dict[str, object]] = []
        for number, mesh in enumerate(meshes, 1):
            if selected and mesh.handle not in selected:
                continue
            edit, reason = analyse_mesh(mesh, args.z_tolerance, args.area_tolerance, args.max_overlap_pairs)
            if edit:
                edits.append(edit)
            removed = len(edit.removed) if edit else 0
            LOG.log(
                25,
                "Mesh %s (%s/%s): %s; remove %s faces [%.1f s]",
                mesh.handle,
                number,
                len(meshes),
                reason,
                removed,
                time.monotonic() - started,
            )
            if edit:
                LOG.log(
                    25,
                    "  Footprint difference %.9g; maximum vertical gap %.9g",
                    edit.footprint_difference,
                    edit.maximum_gap,
                )
            details.append(
                {
                    "handle": mesh.handle,
                    "layer": mesh.layer,
                    "reason": reason,
                    "removed_faces": removed,
                    "retained_faces": mesh.face_count - removed,
                    "footprint_difference": edit.footprint_difference if edit else None,
                    "maximum_vertical_gap": edit.maximum_gap if edit else None,
                }
            )
        report: dict[str, object] = {
            "script_version": SCRIPT_VERSION,
            "input_dxf": str(source),
            "input_sha256": hashlib.sha256(raw).hexdigest(),
            "z_tolerance": args.z_tolerance,
            "area_tolerance": args.area_tolerance,
            "max_overlap_pairs": args.max_overlap_pairs,
            "baseline_audit_fixes": baseline_fixes,
            "meshes": details,
            "removed_faces": sum(len(e.removed) for e in edits),
            "scope": "Model-space triangular polyfaces only; other CAD geometry unchanged. No raster regenerated.",
        }
        if args.write and edits:
            LOG.log(25, "Validating cleaned copy and writing audit bundle...")
            write_outputs(source, destination, raw, meshes, edits, report, baseline_fixes)
            LOG.log(25, "Saved %s", destination)
        else:
            LOG.log(25, "No files written (%s).", "read-only preview" if not args.write else "no eligible lower skins")
        LOG.log(
            25, "Finished: %s faces selected for removal; %.1f s", report["removed_faces"], time.monotonic() - started
        )
        return 0
    except (OSError, ValueError, DXFError, GEOSException) as error:
        LOG.error("Cleanup failed: %s", error)  # noqa: TRY400 - Expected CLI failures need no traceback.
        return 1
    finally:
        if args.pause and sys.stdin.isatty():
            try:
                input("Press Enter to close...")
            except EOFError:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
