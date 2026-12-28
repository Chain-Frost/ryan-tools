# ruff: noqa: RUF001 -- intentional mathematical glyphs and citation typography
"""Reader-facing views of validated frozen records; never evaluate hydrology equations."""

from dataclasses import replace

from ..regional_flow.methods import AREAS, FACTORS, REGRESSIONS, Method
from .report import AEPS, ARIS, METHODS, STATUS_LABELS, Cell, Report, Sheet

ORDER = (
    "Regional Flow Summary",
    "Review",
    "Optional RFFP Max",
    "Catchments",
    "Flavell 2000",
    "Flavell 2006",
    "Method notes",
    "Method inventory",
    "Held screening",
    "References",
    "Flavell Summary",
    "RFFE Summary",
    "Flows",
    "Calculation Trace",
    "RFFE Requests",
    "Provenance",
    "data-dictionary",
)
EVENT_NOTE = (
    "Flavell/RFFP use source ARI; RFFE uses reciprocal reported annual AEP. "
    "Matching labels are not identical probabilities; no flow conversion or interpolation."
)
DETAIL_COLUMNS = (
    "catchment_id",
    "section",
    "event",
    "symbol",
    "description",
    "recorded_value",
    "unit",
    "equation",
    "reference_id",
    "source_trace_record",
    "json_pointer",
)
NEW_COLUMNS = {
    "section": ("Calculation documentation section", "text"),
    "event": ("Reader event label: source ARI or reciprocal annual AEP; no probability equivalence", "text"),
    "symbol": ("Symbol used in the documented equation", "text"),
    "description": ("Definition or explanation", "text"),
    "recorded_value": (
        "Captured value, published constant or screening threshold as identified by the section",
        "mixed",
    ),
    "unit": ("Units of the quantity or documented equation", "text"),
    "equation": ("Symbolic equation or interpretation; literal text, not an Excel formula", "text"),
    "reference_id": ("Citation ID in References", "text"),
    "rffe_flow_m3s": ("Imported RFFE peak flow; blank means unavailable", "number"),
    "citation": ("Publication or guidance title and year", "text"),
    "location": ("Source page, equation, table or section", "text"),
    "evidence_status": ("Scope of source use and evidence limitation", "text"),
    "source_link": ("Plain-text source URL, where known", "text"),
}


def event_label(ari: int) -> str:
    return f"1 in {ari} years"


def records(sheet: Sheet) -> list[dict[str, Cell]]:
    return [dict(zip(sheet.columns, row, strict=True)) for row in sheet.rows]


def summary(sheets: dict[str, Sheet]) -> Sheet:
    flows = records(sheets["Flows"])
    by_key = {
        (r["catchment_id"], r["method"], r["source_ari_years"] if r["method"] != METHODS[2] else r["aep_percent"]): r
        for r in flows
    }
    comparison = sheets.get("Optional RFFP Max")
    maxima = (
        {(r["catchment_id"], r["source_ari_years"]): r for r in records(comparison)} if comparison is not None else {}
    )
    rows: list[tuple[Cell, ...]] = []
    for catchment in records(sheets["Catchments"]):
        cid = catchment["catchment_id"]
        region = catchment["region"]
        for ari, aep in zip(ARIS, AEPS, strict=True):
            selected = [by_key[cid, method, aep if method == METHODS[2] else ari] for method in METHODS]
            status = [
                f"{name}: {STATUS_LABELS.get(str(r['status']), str(r['status']))}"
                for name, r in zip(("2000", "2006", "RFFE"), selected, strict=True)
                if r["flow_m3s"] is None or r["status"] == "EXTRAPOLATED_REVIEW"
            ]
            if any(r["warnings"] for r in selected):
                status.append("See warnings")
            optional: tuple[Cell, ...] = ()
            if comparison is not None:
                maximum = maxima[cid, ari]
                optional = (maximum["combined_flow_m3s"],)
                if maximum["combined_flow_m3s"] is None:
                    status.append("RFFP unavailable")
                else:
                    status.append("RFFP diagnostic only")
            region_label = region.replace("_", " ").capitalize() if isinstance(region, str) else region
            rows.append(
                (
                    cid,
                    event_label(ari),
                    *(r["flow_m3s"] for r in selected),
                    *optional,
                    region_label,
                    "; ".join(status) or "Review required",
                )
            )
    cols = (
        "catchment_id",
        "event",
        "flow_2000_m3s",
        "flow_2006_m3s",
        "rffe_flow_m3s",
        *(("combined_flow_m3s",) if comparison is not None else ()),
        "region_label",
        "summary_review",
    )
    return Sheet(
        "Regional Flow Summary",
        "Peak discharge (m³/s). Review only. Blank = unavailable, not zero. " + EVENT_NOTE,
        cols,
        tuple(rows),
    )


def detail(sheets: dict[str, Sheet], method: Method) -> Sheet | None:  # noqa: C901 - preserve the reviewed equation order
    first = method == METHODS[0]
    name = "Flavell 2000" if first else "Flavell 2006"
    table = 3 if first else 4
    flows = [r for r in records(sheets["Flows"]) if r["method"] == method]
    active = {r["catchment_id"] for r in flows if r["flow_m3s"] is not None}
    if not active:
        return None
    traces = {
        (r["catchment_id"], r["json_pointer"]): (r["value"], r["source_trace_record"])
        for r in records(sheets["Calculation Trace"])
        if r["method"] == method
    }
    rows: list[tuple[Cell, ...]] = []

    def add(
        section: str,
        symbol: str,
        description: str,
        value: Cell = None,
        unit: str = "",
        equation: str = "",
        ref: str = "F12",
        event: str = "",
        cid: Cell = None,
        pointer: str = "",
        trace_record: Cell = None,
    ) -> None:
        rows.append((cid, section, event, symbol, description, value, unit, equation, ref, trace_record, pointer))

    # Symbolic equations and source constants once per applicable method, not once per catchment.
    add(
        "Equations",
        "X",
        "Area–slope term: A = area (km²); Se = equal-area slope (m/km)",
        unit="km² √(m/km)",
        equation="X = A × √Se",
    )
    add("Equations", "LAT", "Positive south latitude; φ = signed centroid latitude", unit="°S", equation="LAT = −φ")
    if first:
        add("Equations", "z", "Raw shape ratio; L = mainstream length (km)", unit="–", equation="z = L² / A")
        add("Equations", "F", "Effective dimensionless shape factor", unit="–", equation="F = max(z, 1/z)")
    add(
        "Equations",
        "Q(T)",
        "Peak flow at source ARI T; k coefficient, a/b/c exponents, LONG = east longitude (°E)"
        + ("; d = shape exponent" if first else ""),
        unit="m³/s",
        equation="Q(T) = k × X^a × LAT^b × LONG^c" + (" × F^d" if first else ""),
        ref="F12 eqs. 1–4, p. 5" if first else "F12 eqs. 8–11, p. 7",
    )
    if first:
        add(
            "Equations",
            "Qalt",
            "Qref = 1 in 10 years flow; u, v, m, n are equation coefficients/exponents",
            unit="m³/s",
            equation="Qalt = Qref × (u × A^v)/(m × A^n)",
            ref="F12 eq. 5, p. 6",
        )
        add(
            "Equations",
            "Qbase",
            "Select larger of direct and alternate 1 in 20 years flows",
            unit="m³/s",
            equation="Qbase = max(Qdirect, Qalt)",
            ref="F12 eqs. 4–5",
        )
    else:
        add(
            "Equations", "Qbase", "Direct 1 in 20 years flow", unit="m³/s", equation="Qbase = Qdirect", ref="F12 eq. 11"
        )
    add(
        "Equations",
        "w",
        "Alo/Ahi = bounding area nodes; w = 0 at exact node; no extrapolation",
        unit="–",
        equation="w = ln(A/Alo) / ln(Ahi/Alo)",
        ref=f"F12 Table {table}; implementation log-log rule",
    )
    add(
        "Equations",
        "G(T)",
        "Glo/Ghi = growth factors at bounding areas for event T",
        unit="–",
        equation="G(T) = Glo × (Ghi/Glo)^w",
        ref=f"F12 Table {table}",
    )
    add(
        "Equations",
        "Q(T)",
        "Rare-event peak; Qbase = 1 in 20 years flow",
        unit="m³/s",
        equation="Q(T) = Qbase × G(T)",
        ref=f"F12 Table {table}" if first else "F12 eqs. 12–13, Table 4, p. 7",
    )

    for ari, reg in REGRESSIONS[method].items():
        for symbol, label, value in (
            ("k", "Coefficient (source numerical units)", reg.coefficient),
            ("a", "Area–slope exponent", reg.x),
            ("b", "Latitude exponent", reg.latitude),
            ("c", "Longitude exponent", reg.longitude),
            ("d", "Shape exponent", reg.shape),
        ):
            if symbol == "d" and not first:
                continue
            add("Regression constants", symbol, label, value, ref=f"F12 eq. {reg.equation}", event=event_label(ari))
    for area, f50, f100 in zip(AREAS, FACTORS[method][50], FACTORS[method][100], strict=True):
        for ari, factor in ((50, f50), (100, f100)):
            add(
                "Published factor nodes",
                "G(T)",
                f"At A = {area:g} km²",
                factor,
                "–",
                ref=f"F12 Table {table}",
                event=event_label(ari),
            )

    def captured(
        cid: Cell,
        section: str,
        symbol: str,
        description: str,
        pointer: str,
        unit: str = "",
        event: str = "",
        ref: str = "F12",
    ) -> None:
        value, record = traces.get((cid, pointer), (None, None))
        add(
            section,
            symbol,
            description,
            value,
            unit,
            ref=ref,
            event=event,
            cid=cid,
            pointer=pointer if record is not None else "",
            trace_record=record,
        )

    # Preserve catchment source order and identify every value by its actual trace pointer.
    for catchment in records(sheets["Catchments"]):
        cid = catchment["catchment_id"]
        if cid not in active:
            continue
        fields = (
            ("A", "Catchment area", "area_km2", "km²"),
            ("Se", "Equal-area mainstream slope", "eas_m_per_km", "m/km"),
            ("L", "Mainstream length" if first else "Supplementary mainstream length", "mainstream_length_km", "km"),
            ("φ", "Signed centroid latitude", "latitude_signed_deg", "°"),
            ("LAT", "South latitude", "latitude_south_deg", "°S"),
            ("LONG", "East longitude", "longitude_east_deg", "°E"),
            ("X", "Area–slope term", "area_sqrt_slope", "km² √(m/km)"),
            *(
                (("z", "Raw shape", "shape_raw", "–"), ("F", "Effective shape", "shape_effective", "–"))
                if first
                else ()
            ),
        )
        for symbol, label, field, unit in fields:
            captured(cid, "Recorded parameters", symbol, label, "/intermediate/" + field, unit)
        for ari, reg in REGRESSIONS[method].items():
            for symbol, label, field in (
                ("k", "Recorded coefficient", "coefficient"),
                ("a", "Recorded area–slope exponent", "x_exponent"),
                ("b", "Recorded latitude exponent", "lat_exponent"),
                ("c", "Recorded longitude exponent", "lon_exponent"),
                ("d", "Recorded shape exponent", "shape_exponent"),
                ("Qdirect", "Direct regression result", "flow_m3s"),
            ):
                if symbol == "d" and not first:
                    continue
                captured(
                    cid,
                    "Recorded regression",
                    symbol,
                    label,
                    f"/intermediate/eq_{reg.equation}/{field}",
                    "m³/s" if field == "flow_m3s" else "",
                    event_label(ari),
                    f"F12 eq. {reg.equation}",
                )
        if first:
            for symbol, label, field in (
                ("u", "Numerator coefficient", "numerator_k"),
                ("v", "Numerator exponent", "numerator_exponent"),
                ("m", "Denominator coefficient", "denominator_k"),
                ("n", "Denominator exponent", "denominator_exponent"),
                ("Qref", "1 in 10 years flow", "q10_m3s"),
                ("ratio", "Area-dependent ratio", "area_ratio"),
                ("Qalt", "Alternative 1 in 20 years flow", "flow_m3s"),
            ):
                captured(
                    cid,
                    "Recorded alternative base",
                    symbol,
                    label,
                    "/intermediate/eq_5/" + field,
                    "m³/s" if symbol in {"Qref", "Qalt"} else "",
                    event_label(20),
                    "F12 eq. 5",
                )
            captured(
                cid,
                "Recorded alternative base",
                "Equation ID",
                "Selected equation number (4 or 5)",
                "/intermediate/q20_selected_equation",
                event=event_label(20),
                ref="F12 eqs. 4–5",
            )
        for ari in (50, 100):
            for symbol, label, field, unit in (
                ("Alo", "Lower area", "area_lo", "km²"),
                ("Ahi", "Upper area", "area_hi", "km²"),
                ("Glo", "Lower factor", "factor_lo", "–"),
                ("Ghi", "Upper factor", "factor_hi", "–"),
                ("w", "Interpolation weight", "weight", "–"),
                ("G", "Adopted factor", "factor", "–"),
                ("Qbase", "Base flow", "q20_m3s", "m³/s"),
            ):
                captured(
                    cid,
                    "Recorded interpolation",
                    symbol,
                    label,
                    f"/intermediate/q{ari}_factor/{field}",
                    unit,
                    event_label(ari),
                    f"F12 Table {table}",
                )
        for r in flows:
            if r["catchment_id"] == cid:
                ari = int(float(str(r["source_ari_years"])))
                pointer = f"/flows_m3s_by_ari/{ari}"
                _, trace_record = traces.get((cid, pointer), (None, None))
                add(
                    "Recorded peak discharges",
                    "Q(T)",
                    str(r["status"]) + (f": {r['reason']}" if r["reason"] else ""),
                    r["flow_m3s"],
                    "m³/s",
                    ref=f"Flows CSV record {r['source_csv_record']}",
                    event=event_label(ari),
                    cid=cid,
                    pointer=pointer if trace_record is not None else "",
                    trace_record=trace_record,
                )
    return Sheet(
        name,
        "Captured values and symbolic equations for catchments with results. "
        "Published constants document the implementation, not design acceptance. Blank = unavailable; "
        "full statuses and inputs in Flows and Calculation Trace.",
        DETAIL_COLUMNS,
        tuple(rows),
    )


def method_notes(has_comparison: bool) -> Sheet:
    rows: list[tuple[Cell, ...]] = [
        ("Events", "T", EVENT_NOTE, None, "yr", "", "F12 / RFFE"),
        ("Geometry", "A", "Ac = mapped area (m²); Uarea = m²/km²", 1_000_000, "m²/km²", "A = Ac / Uarea", "EAS"),
        ("Geometry", "L", "Lm = mainstream length (m); Ulength = m/km", 1000, "m/km", "L = Lm / Ulength", "EAS"),
        (
            "Geometry",
            "Se",
            "x = outlet-first chainage; z = elevation; z₀ = outlet elevation; S in m/m",
            1000,
            "m/km",
            "S = 2 × ∫(z−z₀) dx / Lm²; Se = S × Uslope",
            "EAS",
        ),
        (
            "Rainfall",
            "D",
            "I = intensity (mm/h); t = duration (h); use original rainfall basis",
            None,
            "mm",
            "D = I × t",
            "BOM87 / BOM16",
        ),
        (
            "Rainfall",
            "MAR",
            "Mean annual rainfall; optional Pilbara screening, not a regression driver; 2000 proxy for 2006",
            None,
            "mm/year",
            "",
            "MAR / CODE",
        ),
        (
            "Rainfall",
            "D",
            (
                "Historical 12 h and 24 h 50-year ARI depths; optional 2000 proxy for 2006. "
                "Supplied out-of-range MAR or depths can hold results."
            ),
            None,
            "mm",
            "",
            "F12 / BOM87 / CODE",
        ),
        (
            "RFFE",
            "Q(p)",
            "Imported external result; no local estimator, coefficients or provider validation. p is annual probability.",
            None,
            "m³/s",
            "Q(p) = Qindex × G(p) (arid index model context; not evaluated here)",
            "ARR4 / RFFE",
        ),
        ("RFFE", "Q", "Reported uncertainty bounds, if provided", None, "m³/s", "Qlower ≤ Q ≤ Qupper", "RFFE"),
        (
            "Held methods",
            "–",
            "Other regional methods or legacy ARR1987 are not calculated by this exporter. See Method inventory / Held screening when supplied.",
            None,
            "",
            "",
            "F12 / A87",
        ),
        (
            "Held methods",
            "Q(T)",
            "Leinster with slope; X = A√Se; F = max(L²/A, A/L²); source-specific k, a, b not adopted",
            None,
            "m³/s",
            "Q(T) = k × X^a × F^b",
            "F12 eqs. 32–37",
        ),
        (
            "Held methods",
            "Q(T)",
            "Leinster without slope; A = area, F = effective shape; source-specific coefficients not adopted",
            None,
            "m³/s",
            "Q(T) = k × A^a × F^b",
            "F12 eqs. 38–43",
        ),
        (
            "Held methods",
            "Q(T)",
            "Kimberley: event-specific regressions, area and historical event-matched 24 h rain; alternate slope branch",
            None,
            "m³/s",
            "",
            "F12 eqs. 14–25",
        ),
        (
            "Held methods",
            "Q(T)",
            "Wheatbelt: event-specific regressions / growth factors; area, historical 12 h rain and shape as applicable",
            None,
            "m³/s",
            "",
            "F12 eqs. 26–31",
        ),
        (
            "Held methods",
            "Q(T)",
            "ARR1987 PRM context; A km², I mm/h at critical duration tc, Cref runoff coefficient, Fc frequency factor; no regional factors adopted",
            0.278,
            "m³/s",
            "Q(T) = K × A × C(T) × I(tc,T); C(T) = Cref × Fc(T)",
            "A87 / MR-PRM",
        ),
        (
            "Held methods",
            "Q(T)",
            "ARR1987 IFM context; Qref index flow, Fq frequency ratio; no regional factors adopted",
            None,
            "m³/s",
            "Q(T) = Qref × Fq(T)",
            "A87 / MR-IFM",
        ),
    ]
    if has_comparison:
        rows.append(
            (
                "Comparison",
                "Qmax(T)",
                "Diagnostic only; copied from eligible child flows at same source ARI",
                None,
                "m³/s",
                "Qmax(T) = max(Q₂₀₀₀(T), Q₂₀₀₆(T))",
                "WKB",
            )
        )
    for symbol, label, lo, hi, unit, scope in (
        ("A", "Catchment area", 52.5, 7983, "km²", "Both methods"),
        ("Se", "Equal-area slope", 0.84, 10.1, "m/km", "Both methods"),
        ("LAT", "South latitude", 21.13, 23.74, "°S", "Both methods"),
        ("LONG", "East longitude", 116.61, 119.81, "°E", "Both methods"),
        ("X", "Area–slope term", 166.7, 10971.2, "km² √(m/km)", "Both methods"),
        ("L", "Mainstream length", 25.1, 375, "km", "2000 only"),
        ("z", "Raw shape ratio", 2.10, 6.89, "–", "2000 only"),
        ("MAR", "Mean annual rainfall", 200, 350, "mm", "Supplementary"),
        ("D12", "12 h / 1 in 50 years depth", 138, 234, "mm", "Supplementary"),
        ("D24", "24 h / 1 in 50 years depth", 168.9, 279.3, "mm", "Supplementary"),
    ):
        for bound, value in (("minimum", lo), ("maximum", hi)):
            rows.append(("Screening ranges", symbol, f"{label}: {bound}; {scope}", value, unit, "", "F12 / CODE"))
    return Sheet(
        "Method notes",
        "Source equations and context, not new calculations. 2000 sample bounds are a conservative "
        "screening proxy for 2006, not independent 2006 or design limits. Table nodes are separate. "
        "Supplied out-of-range supplementary rainfall can trigger a hold; missing rainfall is not a regression blocker.",
        ("section", "symbol", "description", "recorded_value", "unit", "equation", "reference_id"),
        tuple(rows),
    )


def references(has_comparison: bool) -> Sheet:
    rows: list[tuple[Cell, ...]] = [
        (
            "F12",
            "Flavell, D. (2012). Design flood estimation in Western Australia. AJWR 16(1), 1–20.",
            "§4 pp. 5–7, eqs. 1–5, 8–13, Tables 3–4; §§5–7 other regions",
            "Producer cites supplied proof DOI 10.7158/W11-865.2012.16.1; final edition review outstanding.",
            "https://doi.org/10.7158/13241583.2012.11465400",
        ),
        (
            "ARR4",
            "Ball et al. (eds.) (2019). Australian Rainfall and Runoff, Book 3 v4.2.",
            "Ch. 3, §§3.5–3.7, 3.12–3.14",
            "RFFE methodology context; external results imported only.",
            "https://www.arr-software.org/pdfs/ARR_190514_Book3_V4.2.pdf",
        ),
        (
            "RFFE",
            "ARR Regional Flood Frequency Estimation Model — About the technique.",
            "Provider model",
            "Provider guidance; actual service run and calibration not verified by exporter.",
            "https://rffe.arr-software.org/about.html",
        ),
        (
            "EAS",
            "Ladson, T. (2017). On the calculation of equal area slope.",
            "Outlet-referenced integrated profile",
            "Geometry reference; exporter does not derive geometry.",
            "https://tonyladson.wordpress.com/2017/03/04/on-the-calculation-of-equal-area-slope/",
        ),
        (
            "GRASS",
            "GRASS GIS 8.5: r.watershed manual.",
            "Drainage direction and accumulation",
            "Supporting GIS workflow guidance; not run by exporter.",
            "https://grass.osgeo.org/grass-stable/manuals/r.watershed.html",
        ),
        (
            "A87",
            "Institution of Engineers, Australia (1987). Australian Rainfall and Runoff, Vol. 1, D.H. Pilgrim (ed.).",
            "Book IV §§1.3.2, 1.4.7 pp. 15–20; Vol. 2 rainfall charts",
            "Historical method context; held; printing not confirmed.",
            "https://www.bom.gov.au/water/designRainfalls/arr87.shtml",
        ),
        (
            "MR-PRM",
            "Main Roads WA (2019). Probabilistic Rational Method, v2A.",
            "§§4.1–4.2, eq. 4.1",
            "Legacy method guidance, no numerical result.",
            "https://www.mainroads.wa.gov.au/technical-commercial/technical-library/road-traffic-engineering/drainage-waterways/design-flows/probabilistic-rational-method/",
        ),
        (
            "MR-IFM",
            "Main Roads WA (2019). Index Method / Streamflow Based Methods, v2A.",
            "§§5.1–5.2; Tables 2.1–2.2",
            "Legacy index method guidance, held.",
            "https://www.mainroads.wa.gov.au/technical-commercial/technical-library/road-traffic-engineering/drainage-waterways/design-flows/index-method/",
        ),
        (
            "BOM87",
            "Bureau of Meteorology. ARR87 design rainfall IFD documentation.",
            "Historical source ARI, duration and intensity",
            "Historical rainfall qualification; actual source in Catchments.",
            "https://www.bom.gov.au/water/designRainfalls/ifd-arr87/",
        ),
        (
            "BOM16",
            "Bureau of Meteorology. 2016 IFD design rainfalls.",
            "2016 IFD system",
            "Contemporary basis; not a substitute for legacy ARR87.",
            "https://www.bom.gov.au/water/designRainfalls/revised-ifd/?year=2016",
        ),
        (
            "MAR",
            "Bureau of Meteorology. Rainfall averages (AGCD).",
            "Mean annual rainfall metadata",
            "Supplementary source context.",
            "https://www.bom.gov.au/climate/maps/averages/rainfall/about.shtml",
        ),
        (
            "DY14",
            "Davies & Yip (2014). Pilbara Regional Flood Frequency Analysis.",
            "pp. 182–189",
            "Separate supporting research; not evaluated.",
            "https://www.jdahydro.com.au/images/publications/2014_Pilbara_Region_Flood_Frequency_Analysis.pdf",
        ),
        (
            "CODE",
            "Regional Methods Automation — regional_flow/methods.py",
            "Producer regressions, screening and factor tables",
            "Implementation documentation; actual source run identity and hashes in Provenance.",
            "https://github.com/phantom-branch/improvement-opportunities/pull/29",
        ),
        (
            "F11",
            "David Flavell Pty Ltd (2011). Design Flood Estimation in Western Australia.",
            "Cited by F12",
            "Bibliographic lead; not obtained; no values adopted.",
            None,
        ),
        (
            "TR50",
            "Flavell, Martin & Belstead (1987). Flood estimation procedures for Western Australia, Main Roads TR50T.",
            "ARR87 bibliography p. 23",
            "Bibliographic lead; not obtained; no values adopted.",
            None,
        ),
    ]
    if has_comparison:
        rows.insert(
            3,
            (
                "WKB",
                "Chain-Frost. Regional Method Flow v2.xlsx.",
                "RFFP2006 Pilbara!Q14, Q15:V16, Q18:V18",
                "Diagnostic maximum convention only; reviewed revision 6cb86e7c; source hash in Provenance.",
                "https://github.com/Chain-Frost/excel-resources/blob/6cb86e7c4bece209099891ab7004d074bd02598b/workbooks/Regional%20Method%20Flow%20v2.xlsx",
            ),
        )
    return Sheet(
        "References",
        "Source register: primary research, supporting guidance and unreviewed leads. "
        "Links are literal text. No new source review or design acceptance implied.",
        ("reference_id", "citation", "location", "evidence_status", "source_link"),
        tuple(rows),
    )


def design_report(report: Report) -> Report:
    """Augment the report only after source validation; leave source sheets and data intact."""
    sheets = {s.name: s for s in report.sheets}
    if "Regional Flow Summary" in sheets:
        return report
    sheets["Regional Flow Summary"] = summary(sheets)
    methods: tuple[Method, ...] = ("FLAVELL_PILBARA_2000", "FLAVELL_PILBARA_2006")
    for method in methods:
        result = detail(sheets, method)
        if result is not None:
            sheets[result.name] = result
    comparison = "Optional RFFP Max" in sheets
    sheets["Method notes"] = method_notes(comparison)
    sheets["References"] = references(comparison)
    review = sheets["Review"]
    sheets["Review"] = replace(
        review,
        rows=tuple(
            (
                key,
                "Regional Flow Summary compares available peak flows. Catchments records supplied attributes; "
                "method sheets explain captured calculations; References lists sources."
                if key == "Start here"
                else value,
            )
            for key, value in review.rows
        ),
    )
    for name in ("Flavell Summary", "RFFE Summary"):
        sheets[name] = replace(
            sheets[name],
            note="Legacy audit view. Peak flow (m³/s); blank = unavailable. "
            + EVENT_NOTE
            + " Expand + for original event/status keys.",
        )
    ordered = (
        *[sheets[name] for name in ORDER if name in sheets],
        *[sheet for name, sheet in sheets.items() if name not in ORDER],
    )
    return replace(report, sheets=ordered)
