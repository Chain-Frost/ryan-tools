"""Rebuild the comparison reference from installed functions and screening metadata."""

import argparse
from collections.abc import Callable, Iterable
from inspect import getdoc
from pathlib import Path

from ...functions.hydrology import event_frequency as freq
from ...functions.hydrology import flavell as f
from ...functions.hydrology import regional_methods as rm
from ...functions.hydrology.arr1987 import catalogue as a
from ...functions.hydrology.arr1987 import equations as eq
from ...functions.hydrology.arr1987 import rainfall
from ...functions.hydrology.regional_comparison import interpolate
from ...functions.hydrology.regional_flow import methods as p
from .regional_batch import compare_catchments, project_rffe_points

MANUAL = Path("docs/methods/regional-reference.md")


def _table(headers: str, rows: Iterable[tuple[object, ...]]) -> str:
    def cells(row: tuple[object, ...]) -> str:
        return "| " + " | ".join(str(v).replace("|", "\\|") for v in row) + " |"

    names = tuple(headers.split())
    return "\n".join([cells(names), cells(("---",) * len(names)), *(cells(row) for row in rows)])


def _events(years: tuple[int, ...]) -> str:
    return ", ".join(map(str, years))


def _api(fn: Callable[..., object]) -> str:
    name = fn.__qualname__
    module = fn.__module__
    return f"### {name}\n\n`{module}.{name}`\n\n```text\n{getdoc(fn)}\n```"


def render() -> str:
    """Generate deterministic Markdown without executing any project calculations."""
    methods = [rm.method_info(key) for key in rm.method_catalogue()]
    parts = [
        "# WA regional flood comparison reference",
        "Generated from installed docstrings, screening limits and equation tables. Edit the Python sources and run `python -m ryan_library.orchestrators.hydrology.regional_manual` from the repository root after reinstalling. Use `--check` to verify.",
        "**Comparison only.** The project engineer decides which methods are relevant. A geographic match and a numerical pass do not establish design suitability. See the [worked batch example and source evidence](https://github.com/phantom-branch/improvement-opportunities/blob/fd5678b9bbadc4e5c1e9a43c934456cfb3e8c473/docs/work/issue-38-regional-equations.md).",
        (
            "**Equation review is ongoing.** Some regional flood equations still require independent "
            "checks against the primary source and worked calculations. Check the equation variant, "
            "coefficients, units and calibration range before relying on a result. "
            "See the [method evidence](https://github.com/Chain-Frost/ryan-hydrology/blob/main/docs/regional-method-evidence.md), "
            "[outstanding equation checks](https://github.com/Chain-Frost/ryan-hydrology/issues/36) and "
            "[ARR1987 frequency review](https://github.com/Chain-Frost/ryan-hydrology/issues/33)."
        ),
        "[Frequency](#frequency) · [Selection](#selection) · [Calculators](#calculators) · [Limits](#limits) · [Coefficients](#coefficients)",
        "## Method matrix",
        _table(
            "ID Region Family ARI-years Basis Requirements",
            (
                (
                    f"[`{m.identifier}`](#{m.identifier.lower()})",
                    m.region,
                    m.family,
                    _events(m.aris),
                    m.basis or "unresolved",
                    m.requirements,
                )
                for m in methods
            ),
        ),
        "## Frequency",
        "Source ARI controls the calculation. Annual exceedance probability controls the chart. Partial series use an independent Poisson assumption. Supply a documented convention for unresolved methods. Preserve native annual AEP directly. Never substitute a nominal event label for an exact probability.",
        _table(
            "ARI-years Partial-AEP-% Annual-AEP-%",
            ((y, f"{freq.aep_from_ari(y, basis='partial'):.6f}", freq.aep_from_ari(y, basis="annual")) for y in p.ARIS),
        ),
        *map(
            _api,
            (
                freq.aep_from_one_in_x,
                freq.one_in_x_from_aep,
                freq.aep_from_ari,
                freq.ari_from_aep,
                freq.aep_1_in_x_from_ari,
                freq.ey_from_aep,
                freq.aep_from_ey,
            ),
        ),
        "## Selection",
        *map(
            _api,
            (
                rm.method_catalogue,
                rm.method_info,
                rm.method_bounds,
                rm.method_requirements,
                rm.map_regions,
                rm.suggest_methods,
                rm.available_methods,
                rm.compare_methods,
                compare_catchments,
                project_rffe_points,
            ),
        ),
        "## Calculators",
        *map(
            _api,
            (
                eq.index_flood,
                rainfall.rainfall_requests,
                eq.rational,
                p.calculate,
                p.Regression.evaluate,
                p.frequency_factor,
                f.leinster,
                f.kimberley,
                f.wheatbelt,
                interpolate,
            ),
        ),
        "## Limits",
        "Apply all relevant rows together. Calibration ranges are observed marginals, not physical cutoffs. A factor table limits interpolation. Optional Pilbara rainfall is screened when supplied. Provisional and proxy limits describe implementation choices. Derived fields use raw shape L²/A, slope product A √S and relief L S. All upper limits are inclusive.",
    ]
    for m in methods:
        parts.extend([f"### {m.identifier}", m.source, m.caution])
        if m.bounds:
            parts.append(
                _table(
                    "Quantity Units Lower Upper Classification ARI-years",
                    (
                        (
                            b.field,
                            b.unit,
                            (">" if b.exclusive_minimum else "≥") + str(b.minimum),
                            b.maximum,
                            b.kind,
                            _events(b.events) if b.events else "all",
                        )
                        for b in m.bounds
                    ),
                )
            )
        else:
            parts.append("No verified regional envelope.")
    parts.extend(
        [
            "## Coefficients",
            "### ARR1987 branches",
            "These extracts use Python power notation (`**`). The index block returns an index and growth factor. The runoff block returns reference years, coefficient and ratio. The column index j follows source ARIs "
            + _events(a.ARIS)
            + ".",
            *("~~~python\n" + src + "\n~~~" for src in eq.equation_sources()),
        ]
    )
    for name, nodes in (
        ("PILBARA (km²)", eq.PILBARA),
        ("KIMBERLEY (km²)", eq.KIMBERLEY),
        ("JARRAH (%)", eq.JARRAH),
        ("C_JARRAH (%)", eq.C_JARRAH),
        ("C_KIMBERLEY (km)", eq.C_KIMBERLEY),
    ):
        parts.extend(["#### " + name, _table("Node " + " ".join(map(str, a.ARIS)), ((x, *v) for x, v in nodes))])
    parts.append("### Flavell regressions and growth")
    for key, regs in p.REGRESSIONS.items():
        parts.extend(
            [
                "#### " + key + " coefficients",
                _table(
                    "ARI Equation c p a b h",
                    ((y, r.equation, r.coefficient, r.x, r.latitude, r.longitude, r.shape) for y, r in regs.items()),
                ),
            ]
        )
    for label, coefficients in (
        *f.LEINSTER.items(),
        ("Kimberley area", f.AREA),
        ("Kimberley slope", f.SLOPE),
        ("Wheatbelt", f.WHEAT),
    ):
        parts.extend(
            [
                "#### " + label + " coefficients",
                _table(
                    "ARI c p r" + (" h" if label == "Wheatbelt" else ""),
                    ((y, *v) for y, v in zip(p.ARIS[: len(coefficients)], coefficients, strict=True)),
                ),
            ]
        )
    for label, areas, factors in [
        *((key, p.AREAS, t) for key, t in p.FACTORS.items()),
        ("Wheatbelt", f.AREAS, f.GROWTH),
    ]:
        parts.extend(
            [
                "#### " + label + " growth",
                _table("Area-km² Q50/Q20 Q100/Q20", zip(areas, factors[50], factors[100], strict=True)),
            ]
        )
    return "\n\n".join(parts) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    if parser.parse_args().check:
        if MANUAL.read_text(encoding="utf-8") != render():
            msg = "Outdated regional reference. Reinstall and regenerate."
            raise SystemExit(msg)
    else:
        MANUAL.write_text(render(), encoding="utf-8", newline="\n")
