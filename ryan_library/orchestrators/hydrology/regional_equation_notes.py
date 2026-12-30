# ruff: noqa: RUF001 -- mathematical notation in literal workbook cells
"""Symbolic reference for existing comparison kernels; never evaluates a design flow."""

from dataclasses import replace

from ...functions.hydrology import flavell as f
from ...functions.hydrology import kimberley_screening as k
from ...functions.hydrology import leinster_screening as g
from ...functions.hydrology import wheatbelt_screening as w
from ...functions.hydrology.arr1987 import catalogue as a
from ...functions.hydrology.arr1987 import equations as eq
from ...functions.hydrology.regional_flow_reporting.presentation import event_label
from ...functions.hydrology.regional_flow_reporting.report import Cell, Sheet

Row = tuple[Cell, ...]
# Document the exact non-event regression constants and branch selection from
# arr1987.equations. Fixed factor tuples are compared against that implementation
# in tests. Shared branches are listed once; the method-ID mapping is explicit.
INDEX = (
    (
        ("SW_JARRAH_LATERITE", "SW_LOW_JARRAH_SAND"),
        "k × A^a × P^b × H^h × 10^(dD)",
        (8.22e-9, 0.73, 2.22, 0.28, 0.0064),
        ("k", "a", "b", "h", "d"),
        2,
        eq.JARRAH,
        "D (%)",
        "linear",
    ),
    (
        ("SW_KARRI_LOAM",),
        "k × A^a × P^b",
        (6.01e-9, 0.87, 2.41),
        ("k", "a", "b"),
        2,
        ((0.0, (1.0, 1.51, 1.94, 2.40, 3.05)),),
        "",
        "constant",
    ),
    (
        ("SW_JARRAH_LOAM", "SW_KARRI_CLEARED"),
        "k × A^a × P^b × 10^(dD)",
        (3.68e-8, 0.68, 2.29, 0.0081),
        ("k", "a", "b", "d"),
        2,
        ((0.0, (1.0, 1.75, 2.55, 3.50, 5.10)),),
        "",
        "constant",
    ),
    (("PILBARA",), "k × A^a × P^b", (0.000673, 0.72, 1.51), ("k", "a", "b"), 5, eq.PILBARA, "A (km²)", "log-log"),
    (
        ("WB_LOAM_CLEARED",),
        "k × A^a × P^b",
        (2.77e-6, 0.52, 2.12),
        ("k", "a", "b"),
        5,
        ((0.0, (0.48, 1.0, 1.84, 3.23, 6.10)),),
        "",
        "constant",
    ),
    (
        ("WB_LOAM_LATERITE", "WB_SAND", "WB_ALBANY_SAND"),
        "k × A^a × 10^(dD)",
        (0.304, 0.60, 0.0052),
        ("k", "a", "d"),
        5,
        ((0.0, (0.50, 1.0, 1.76, 3.05, 5.65)),),
        "",
        "constant",
    ),
    (("KIMBERLEY",), "k × A^a", (9.34, 0.56), ("k", "a"), 2, eq.KIMBERLEY, "A (km²)", "log-log"),
)
RUNOFF = (
    (
        ("SW_JARRAH_LATERITE", "SW_LOW_JARRAH_SAND"),
        "k × 10^(dD) × H^h",
        (0.0312, 0.0043, 0.24),
        ("k", "d", "h"),
        10,
        eq.C_JARRAH,
        "D (%)",
        "linear; C10 = reference; other events held below 50% clearing",
    ),
    (
        ("SW_KARRI_LOAM",),
        "k × A^a",
        (0.0656, 0.22),
        ("k", "a"),
        10,
        ((0.0, (0.79, 0.91, 1.0, 1.08, 1.16)),),
        "",
        "constant",
    ),
    (
        ("SW_JARRAH_LOAM", "SW_KARRI_CLEARED"),
        "k × 10^(dD)",
        (0.215, 0.0073),
        ("k", "d"),
        10,
        ((0.0, (0.57, 0.80, 1.0, 1.20, 1.42)),),
        "",
        "constant",
    ),
    (("PILBARA",), "k × L^l", (0.307, -0.20), ("k", "l"), 2, ((0.0, (1.0, 1.46, 2.21, 3.60, 5.20)),), "", "constant"),
    (
        ("EASTERN_GOLDFIELDS",),
        "k × L^l",
        (0.346, -0.42),
        ("k", "l"),
        10,
        ((0.0, (0.34, 0.70, 1.0, 1.28, 1.62)),),
        "",
        "constant; single calibration catchment",
    ),
    (
        ("WB_LOAM_CLEARED",),
        "k × L^l",
        (0.346, -0.42),
        ("k", "l"),
        10,
        ((0.0, (0.41, 0.65, 1.0, 1.54, 2.20)),),
        "",
        "constant",
    ),
    (
        ("WB_LOAM_LATERITE", "WB_SAND", "WB_ALBANY_SAND"),
        "k × L^l × 10^(dD)",
        (0.106, -0.32, 0.0042),
        ("k", "l", "d"),
        10,
        ((0.0, (0.43, 0.67, 1.0, 1.45, 1.98)),),
        "",
        "constant",
    ),
    (
        ("KIMBERLEY", "MITCHELL_PLATEAU"),
        "k × L^l",
        (0.77, -0.23),
        ("k", "l"),
        10,
        eq.C_KIMBERLEY,
        "L (km)",
        "log-log; secondary factor table, verify Book IV p.19",
    ),
)


def _values(symbols: tuple[str, ...], values: tuple[float, ...]) -> str:
    return "; ".join(f"{symbol} = {value:.10g}" for symbol, value in zip(symbols, values, strict=True))


def _regression_rows(
    method: str,
    equation: str,
    definition: str,
    source: str,
    aris: tuple[int, ...],
    constants: tuple[tuple[float, ...], ...],
    symbols: tuple[str, ...],
) -> list[Row]:
    rows: list[Row] = [(method, "Q(T)", definition, None, "m³/s", equation, source)]
    rows.extend(
        (method, ", ".join(symbols), event_label(ari), _values(symbols, values), "source units", "", source)
        for ari, values in zip(aris, constants, strict=True)
    )
    return rows


def _flavell_rows() -> list[Row]:
    rows: list[Row] = []
    for method, predictor, source in (
        (g.SLOPE, "X = A × √Se", "F12 eqs. 32–37"),
        (g.NO_SLOPE, "X = A; documented absence of slope required", "F12 eqs. 38–43"),
    ):
        rows.extend(
            _regression_rows(
                method,
                "Q(T) = k × X^a × F^b",
                predictor + "; z = L²/A; F = max(z, 1/z); k, a, b are event regression constants. No rainfall driver.",
                source,
                g.ARIS,
                f.LEINSTER[method],
                ("k", "a", "b"),
            )
        )
    for method, predictor, source, constants in (
        (k.AREA, "X = A", "F12 eqs. 14–19", f.AREA),
        (k.SLOPE, "X = A × √Se", "F12 eqs. 20–25", f.SLOPE),
    ):
        rows.extend(
            _regression_rows(
                method,
                "Q(T) = k × X^a × R24(T)^b",
                predictor
                + "; R24(T) = same-event historical centroid 24 h depth (mm). If b=0 omit rainfall entirely. Provisional geometry screens.",
                source,
                k.ARIS,
                constants,
                ("k", "a", "b"),
            )
        )
    rows.append(
        (
            k.MAXIMUM,
            "Qmax(T)",
            f"Both eligible components required: {k.AREA} and {k.SLOPE}; provisional screens, comparison only.",
            None,
            "m³/s",
            "Qmax(T) = max(Qarea(T), Qslope(T))",
            "F12 eqs. 14–25",
        )
    )
    rows.extend(
        _regression_rows(
            w.METHOD,
            "Q(T) = k × A^a × R12(T)^b × z^h",
            "z = L²/A; R12(T) = historical centroid 12 h depth (mm); if h=0 shape term is unity. Through 1 in 20 years.",
            "F12 eqs. 26–29",
            w.ARIS[:4],
            f.WHEAT,
            ("k", "a", "b", "h"),
        )
    )
    rows.append(
        (
            w.METHOD,
            "G(T,A)",
            "Rare-event factor from Table 7; use 20-year depth for the anchor. Additional 50-year 12/24 h rain screens. Off-node semi-log or log-log must be explicitly selected.",
            None,
            "dimensionless",
            "Q(T) = Q(20) × G(T,A)",
            "F12 eqs. 30–31, Table 7",
        )
    )
    for ari, factors in f.GROWTH.items():
        for area, factor in zip(f.AREAS, factors, strict=True):
            rows.append(
                (
                    w.METHOD,
                    "G",
                    f"{event_label(ari)}; area node A = {area:g} km²",
                    factor,
                    "dimensionless",
                    "",
                    "F12 Table 7",
                )
            )
    return rows


def _arr_rows() -> list[Row]:
    rows: list[Row] = [
        (
            "ARR1987 shared",
            "H, P, D",
            "H = length × slope (m); P = historical mean annual rainfall (mm/year); D = cleared percentage (0–100). A, L, Se as above.",
            None,
            "",
            "H = L × Se",
            "A87",
        ),
        (
            "ARR1987 PRM",
            "Q(T)",
            "K = conversion constant; Cref = reference runoff coefficient; Fc = event coefficient ratio; I(tc,T) = exact historical centroid intensity (mm/h) at duration tc (h). No modern IFD substitution or cap.",
            0.278,
            "m³/s",
            "Q(T) = K × A × C(T) × I(tc,T); C(T) = Cref × Fc(T)",
            "A87 eq. 1.1",
        ),
        (
            "ARR1987 IFM",
            "Q(T)",
            "Qref = index discharge (m³/s); Fq = event ratio relative to the reference event. Historical MAR screened even where absent from regression. No event IFD.",
            None,
            "m³/s",
            "Q(T) = Qref × Fq(T)",
            "A87 §1.4.7",
        ),
    ]
    for region, coefficient, exponent in (
        ("South west", 2.31, 0.54),
        ("Wheatbelt and arid interior", 0.76, 0.38),
        ("Pilbara and Kimberley", 0.56, 0.38),
    ):
        rows.append(
            (
                "ARR1987 PRM",
                "tc",
                region + "; exact duration in hours, not rounded to standard IFD durations.",
                _values(("u", "v"), (coefficient, exponent)),
                "h",
                "tc = u × A^v",
                "A87 pp. 16–19",
            )
        )
    for family, groups, symbol in (("IFM", INDEX, "Fq"), ("PRM", RUNOFF, "Fc")):
        for keys, expression, constants, names, ref, nodes, driver, interpolation in groups:
            ids = tuple(f"ARR1987_{key}_{family}" for key in keys)
            section = ids[0]
            reference = "A87 " + a.METHODS[section].source_locator
            target = "Qref" if family == "IFM" else "Cref"
            rows.append(
                (
                    section,
                    target,
                    "Shared by "
                    + ", ".join(ids)
                    + f". Reference event: {event_label(ref)}. k = fitted scale; a, b, h, l = powers; d = clearing coefficient.",
                    _values(names, constants),
                    "m³/s" if family == "IFM" else "dimensionless",
                    target + " = " + expression,
                    reference,
                )
            )
            for node, factors in nodes:
                for ari, factor in zip(a.ARIS, factors, strict=True):
                    context = event_label(ari) + (f"; {driver} node = {node:g}" if driver else "")
                    rows.append((section, symbol, context, factor, "dimensionless", interpolation, reference))
    return rows


def detailed_method_notes(original: Sheet) -> Sheet:
    """Replace obsolete held-only placeholders with auditable symbolic reference."""
    retained = tuple(row for row in original.rows if row[0] not in ("Held methods", "Screening ranges"))
    rows: list[Row] = [
        (
            "Comparison methods",
            "Q(T)",
            "Q(T) = peak discharge for original event T; these are the implemented comparison equations, not accepted design methods. See Flow Results and Method Applicability for actual status, requirements and limits.",
            None,
            "m³/s",
            "",
            "F12 / A87",
        ),
        (
            "Shared symbols",
            "k, a, b, h, l, d",
            "k = fitted scale in source units; a, b, h, l are fitted powers; d is clearing coefficient. Values are listed per event or shared branch. Exponents are dimensionless.",
            None,
            "",
            "",
            "F12 / A87",
        ),
        (
            "Factor interpolation",
            "x, f, t",
            "x = lookup quantity; xlo/xhi are bounding nodes; flo/fhi are corresponding factors; t = interpolation weight. Exact nodes return stored factors; outside nodes is unavailable.",
            None,
            "dimensionless",
            "Linear: t = (x−xlo)/(xhi−xlo); log position: t = ln(x/xlo)/ln(xhi/xlo)",
            "CODE / F12 / A87",
        ),
        (
            "Factor interpolation",
            "f(x)",
            "Linear or semi-log interpolates factors directly; log-log interpolates logarithms of factors.",
            None,
            "dimensionless",
            "f = flo + t × (fhi−flo); log-log: f = flo × (fhi/flo)^t",
            "CODE / F12 / A87",
        ),
    ]
    rows.extend(_flavell_rows())
    rows.extend(_arr_rows())
    return replace(
        original,
        note="Symbolic reference and source constants for implemented comparison methods. Values are not adopted design flows. See Method Applicability for limits and References for publication evidence.",
        rows=(*retained, *rows),
    )
