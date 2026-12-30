# WA regional flood comparison reference

Generated from installed docstrings, screening limits and equation tables. Edit the Python sources and run `python -m ryan_library.orchestrators.hydrology.regional_manual` from the repository root after reinstalling. Use `--check` to verify.

**Comparison only.** The project engineer decides which methods are relevant. A geographic match and a numerical pass do not establish design suitability. See the [worked batch example and source evidence](https://github.com/phantom-branch/improvement-opportunities/blob/fd5678b9bbadc4e5c1e9a43c934456cfb3e8c473/docs/work/issue-38-regional-equations.md).

**Equation review is ongoing.** Some regional flood equations still require independent checks against the primary source and worked calculations. Check the equation variant, coefficients, units and calibration range before relying on a result. See the [method evidence](https://github.com/Chain-Frost/ryan-hydrology/blob/main/docs/regional-method-evidence.md), [outstanding equation checks](https://github.com/Chain-Frost/ryan-hydrology/issues/36) and [ARR1987 frequency review](https://github.com/Chain-Frost/ryan-hydrology/issues/33).

[Frequency](#frequency) · [Selection](#selection) · [Calculators](#calculators) · [Limits](#limits) · [Coefficients](#coefficients)

## Method matrix

| ID | Region | Family | ARI-years | Basis | Requirements |
| --- | --- | --- | --- | --- | --- |
| [`ARR1987_SW_JARRAH_LATERITE_PRM`](#arr1987_sw_jarrah_laterite_prm) | south_west | PRM | 2, 5, 10, 20, 50 | unresolved | jarrah_laterite, reviewed area, mainstream length, equal-area slope and historical MAR, clearing, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_SW_JARRAH_LATERITE_IFM`](#arr1987_sw_jarrah_laterite_ifm) | south_west | IFM | 2, 5, 10, 20, 50 | unresolved | jarrah_laterite, reviewed area, mainstream length, equal-area slope and historical MAR, clearing |
| [`ARR1987_SW_JARRAH_LOAM_PRM`](#arr1987_sw_jarrah_loam_prm) | south_west | PRM | 2, 5, 10, 20, 50 | unresolved | jarrah_loam, reviewed area, mainstream length, equal-area slope and historical MAR, clearing, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_SW_JARRAH_LOAM_IFM`](#arr1987_sw_jarrah_loam_ifm) | south_west | IFM | 2, 5, 10, 20, 50 | unresolved | jarrah_loam, reviewed area, mainstream length, equal-area slope and historical MAR, clearing |
| [`ARR1987_SW_LOW_JARRAH_SAND_PRM`](#arr1987_sw_low_jarrah_sand_prm) | south_west | PRM | 2, 5, 10, 20, 50 | unresolved | low_jarrah_sand, reviewed area, mainstream length, equal-area slope and historical MAR, clearing, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_SW_LOW_JARRAH_SAND_IFM`](#arr1987_sw_low_jarrah_sand_ifm) | south_west | IFM | 2, 5, 10, 20, 50 | unresolved | low_jarrah_sand, reviewed area, mainstream length, equal-area slope and historical MAR, clearing |
| [`ARR1987_SW_KARRI_LOAM_PRM`](#arr1987_sw_karri_loam_prm) | south_west | PRM | 2, 5, 10, 20, 50 | unresolved | karri_loam, reviewed area, mainstream length, equal-area slope and historical MAR, clearing, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_SW_KARRI_LOAM_IFM`](#arr1987_sw_karri_loam_ifm) | south_west | IFM | 2, 5, 10, 20, 50 | unresolved | karri_loam, reviewed area, mainstream length, equal-area slope and historical MAR, clearing |
| [`ARR1987_SW_KARRI_CLEARED_PRM`](#arr1987_sw_karri_cleared_prm) | south_west | PRM | 2, 5, 10, 20, 50 | unresolved | karri_loam, reviewed area, mainstream length, equal-area slope and historical MAR, clearing, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_SW_KARRI_CLEARED_IFM`](#arr1987_sw_karri_cleared_ifm) | south_west | IFM | 2, 5, 10, 20, 50 | unresolved | karri_loam, reviewed area, mainstream length, equal-area slope and historical MAR, clearing |
| [`ARR1987_WB_LOAM_CLEARED_PRM`](#arr1987_wb_loam_cleared_prm) | wheatbelt | PRM | 2, 5, 10, 20, 50 | unresolved | loam, reviewed area, mainstream length, equal-area slope and historical MAR, clearing, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_WB_LOAM_CLEARED_IFM`](#arr1987_wb_loam_cleared_ifm) | wheatbelt | IFM | 2, 5, 10, 20, 50 | unresolved | loam, reviewed area, mainstream length, equal-area slope and historical MAR, clearing |
| [`ARR1987_WB_LOAM_LATERITE_PRM`](#arr1987_wb_loam_laterite_prm) | wheatbelt | PRM | 2, 5, 10, 20, 50 | unresolved | loam_or_laterite, reviewed area, mainstream length, equal-area slope and historical MAR, clearing, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_WB_LOAM_LATERITE_IFM`](#arr1987_wb_loam_laterite_ifm) | wheatbelt | IFM | 2, 5, 10, 20, 50 | unresolved | loam_or_laterite, reviewed area, mainstream length, equal-area slope and historical MAR, clearing |
| [`ARR1987_WB_SAND_PRM`](#arr1987_wb_sand_prm) | wheatbelt | PRM | 2, 5, 10, 20, 50 | unresolved | sand, reviewed area, mainstream length, equal-area slope and historical MAR, clearing, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_WB_SAND_IFM`](#arr1987_wb_sand_ifm) | wheatbelt | IFM | 2, 5, 10, 20, 50 | unresolved | sand, reviewed area, mainstream length, equal-area slope and historical MAR, clearing |
| [`ARR1987_WB_ALBANY_SAND_PRM`](#arr1987_wb_albany_sand_prm) | wheatbelt | PRM | 2, 5, 10, 20, 50 | unresolved | albany_sand, reviewed area, mainstream length, equal-area slope and historical MAR, clearing, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_WB_ALBANY_SAND_IFM`](#arr1987_wb_albany_sand_ifm) | wheatbelt | IFM | 2, 5, 10, 20, 50 | unresolved | albany_sand, reviewed area, mainstream length, equal-area slope and historical MAR, clearing |
| [`ARR1987_PILBARA_PRM`](#arr1987_pilbara_prm) | pilbara | PRM | 2, 5, 10, 20, 50 | unresolved | loam, reviewed area, mainstream length, equal-area slope and historical MAR, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_PILBARA_IFM`](#arr1987_pilbara_ifm) | pilbara | IFM | 2, 5, 10, 20, 50 | unresolved | loam, reviewed area, mainstream length, equal-area slope and historical MAR |
| [`ARR1987_KIMBERLEY_PRM`](#arr1987_kimberley_prm) | kimberley | PRM | 2, 5, 10, 20, 50 | unresolved | mixed_sand_loam_rock, reviewed area, mainstream length, equal-area slope and historical MAR, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_KIMBERLEY_IFM`](#arr1987_kimberley_ifm) | kimberley | IFM | 2, 5, 10, 20, 50 | unresolved | mixed_sand_loam_rock, reviewed area, mainstream length, equal-area slope and historical MAR |
| [`ARR1987_MITCHELL_PLATEAU_PRM`](#arr1987_mitchell_plateau_prm) | kimberley | PRM | 2, 5, 10, 20, 50 | unresolved | mitchell_plateau, reviewed area, mainstream length, equal-area slope and historical MAR, historical point IFD (ARR1987 centroid curves) |
| [`ARR1987_EASTERN_GOLDFIELDS_PRM`](#arr1987_eastern_goldfields_prm) | arid_interior | PRM | 2, 5, 10, 20, 50 | unresolved | eastern_goldfields, reviewed area, mainstream length, equal-area slope and historical MAR, historical point IFD (ARR1987 centroid curves) |
| [`FLAVELL_PILBARA_2000`](#flavell_pilbara_2000) | flavell_pilbara | Flavell | 2, 5, 10, 20, 50, 100 | partial | typical Pilbara, reviewed profile and centroid, area and equal-area slope, mainstream length |
| [`FLAVELL_PILBARA_2006`](#flavell_pilbara_2006) | flavell_pilbara | Flavell | 2, 5, 10, 20, 50, 100 | partial | typical Pilbara, reviewed profile and centroid, area and equal-area slope |
| [`GF-L12-S`](#gf-l12-s) | leinster | Flavell | 2, 5, 10, 20, 50, 100 | partial | representative incised channel, area, mainstream length and equal-area slope evidence |
| [`GF-L12-N`](#gf-l12-n) | leinster | Flavell | 2, 5, 10, 20, 50, 100 | partial | representative incised channel, area, mainstream length and documented absence of slope |
| [`FLAVELL_KIMBERLEY_AREA`](#flavell_kimberley_area) | flavell_kimberley | Flavell | 2, 5, 10, 20, 50, 100 | partial | rugged inland, geometry, centroid, equal-area slope and historical point R24 |
| [`FLAVELL_KIMBERLEY_AREA_SLOPE`](#flavell_kimberley_area_slope) | flavell_kimberley | Flavell | 2, 5, 10, 20, 50, 100 | partial | rugged inland, geometry, centroid, equal-area slope and historical point R24 for ARI ≥10 only |
| [`FLAVELL_KIMBERLEY_MAX`](#flavell_kimberley_max) | flavell_kimberley | Flavell | 2, 5, 10, 20, 50, 100 | partial | rugged inland, geometry, centroid, equal-area slope and historical point R24 |
| [`FLAVELL_WHEATBELT_2012`](#flavell_wheatbelt_2012) | flavell_wheatbelt | Flavell | 2, 5, 10, 20, 50, 100 | partial | cleared agricultural loam, comparable history and storage, reviewed geometry, historical R12 and 50-year R12/R24 |

## Frequency

Source ARI controls the calculation. Annual exceedance probability controls the chart. Partial series use an independent Poisson assumption. Supply a documented convention for unresolved methods. Preserve native annual AEP directly. Never substitute a nominal event label for an exact probability.

| ARI-years | Partial-AEP-% | Annual-AEP-% |
| --- | --- | --- |
| 2 | 39.346934 | 50.0 |
| 5 | 18.126925 | 20.0 |
| 10 | 9.516258 | 10.0 |
| 20 | 4.877058 | 5.0 |
| 50 | 1.980133 | 2.0 |
| 100 | 0.995017 | 1.0 |

### aep_from_one_in_x

`ryan_hydrology.functions.hydrology.event_frequency.aep_from_one_in_x`

```text
Convert an annual 1 in X denominator to AEP percent.

Parameters
----------
x : float
    Finite denominator of at least one, including fractional values.

Returns
-------
float
    Annual exceedance probability in percent, given by 100 / X.

Raises
------
ValueError
    Invalid denominator.

Examples
--------
>>> aep_from_one_in_x(2)
50.0
```

### one_in_x_from_aep

`ryan_hydrology.functions.hydrology.event_frequency.one_in_x_from_aep`

```text
Convert AEP percent to the denominator of annual 1 in X.

Parameters
----------
aep_percent : float
    Annual probability in percent, greater than zero and at most 100.

Returns
-------
float
    Dimensionless denominator, given by 100 divided by AEP in percent.

Raises
------
ValueError
    Invalid probability or nonfinite denominator.

Examples
--------
>>> one_in_x_from_aep(0.5)
200.0
```

### aep_from_ari

`ryan_hydrology.functions.hydrology.event_frequency.aep_from_ari`

```text
Map a source interval to the common annual probability axis.

Parameters
----------
ari_years : float
    Positive mean interval in years. Annual return periods must be at least one.
basis : {'partial', 'annual'}
    Partial series assume independent Poisson exceedances at EY = 1/T.
    Annual maxima use the reciprocal probability definition.

Returns
-------
float
    AEP in percent. Preserve the original interval alongside this value.

Raises
------
ValueError
    Invalid interval or unknown basis. Never infer the basis from T alone.

Examples
--------
>>> round(aep_from_ari(2, basis="partial"), 4)
39.3469
>>> aep_from_ari(2, basis="annual")
50.0
```

### ari_from_aep

`ryan_hydrology.functions.hydrology.event_frequency.ari_from_aep`

```text
Return the interval in years for the specified sampling convention.

Parameters
----------
aep_percent : float
    Annual probability in percent. The annual basis accepts (0, 100]
    and the partial basis requires (0, 100).
basis : {'partial', 'annual'}
    Select reciprocal Poisson rate or reciprocal annual probability.

Returns
-------
float
    Interval in years under the selected sampling convention. The
    annual result equals the annual '1 in X' denominator.

Raises
------
ValueError
    Unknown convention, nonfinite interval or invalid probability.

Examples
--------
>>> round(ari_from_aep(50, basis="partial"), 4)
1.4427
```

### aep_1_in_x_from_ari

`ryan_hydrology.functions.hydrology.event_frequency.aep_1_in_x_from_ari`

```text
Return X in annual '1 in X' notation, using the source ARI convention.

Parameters
----------
ari_years : float
    Source interval in years.
basis : {'partial', 'annual'}
    Sampling convention as for aep_from_ari.

Returns
-------
float
    Dimensionless reciprocal of the annual probability fraction.

Raises
------
ValueError
    If the interval, sampling convention or converted probability is invalid.

Examples
--------
>>> round(aep_1_in_x_from_ari(2, basis="partial"), 4)
2.5415
```

### ey_from_aep

`ryan_hydrology.functions.hydrology.event_frequency.ey_from_aep`

```text
Recover Poisson exceedances per year from 0 < AEP (%) < 100.

Parameters
----------
aep_percent : float
    Annual probability in percent, e.g. 20 for 20%.

Returns
-------
float
    -ln(1 - AEP/100). A certain event has no finite Poisson rate.

Raises
------
ValueError
    If the probability is outside (0, 100) percent or too small to
    produce a positive representable rate.

Examples
--------
>>> round(ey_from_aep(20), 4)
0.2231
```

### aep_from_ey

`ryan_hydrology.functions.hydrology.event_frequency.aep_from_ey`

```text
Convert an expected annual count to annual exceedance probability.

Parameters
----------
ey : float
    Positive expected count per year. Fractional counts are valid.

Returns
-------
float
    Probability of one or more exceedances in a year, in percent. For
    Poisson counts it is 100 (1 - exp(-EY)). Very frequent events can
    round to 100%.

Raises
------
ValueError
    Invalid exceedance rate.

Examples
--------
>>> round(aep_from_ey(0.5), 4)
39.3469
```

## Selection

### method_catalogue

`ryan_hydrology.functions.hydrology.regional_methods.method_catalogue`

```text
List implemented regional flood comparison method identifiers.

Returns
-------
tuple of str
    ARR 1987 IDs with an available source, followed by Flavell method IDs
    in catalogue order. The list is independent of catchment and event.
```

### method_info

`ryan_hydrology.functions.hydrology.method_reference.method_info`

```text
Look up one implemented ID without site data.

Parameters
----------
method : str
    Exact identifier from method_catalogue().

Returns
-------
MethodInfo
    Source, original events, physical requirements, bounds and caveats.
    A missing basis requires explicit evidence before plotting.

Raises
------
ValueError
    Unknown or unavailable equation.

Examples
--------
>>> method_info("ARR1987_PILBARA_IFM").aris
(2, 5, 10, 20, 50)
```

### method_bounds

`ryan_hydrology.functions.hydrology.method_reference.method_bounds`

```text
Return numerical screens. Empty events means every supported ARI. Empty bounds mean no verified envelope.
```

### method_requirements

`ryan_hydrology.functions.hydrology.method_reference.method_requirements`

```text
Return physical and input evidence required for one calculation ID.
```

### map_regions

`ryan_hydrology.functions.hydrology.regional_methods.map_regions`

```text
Measure whole-catchment coverage and shortest polygon separation.

Parameters
----------
catchment : Polygon
    Valid nonempty polygon or multipolygon in the declared CRS.
boundaries : mapping of str to Polygon
    Valid nonempty dissolved boundary polygons keyed by catalogue region.
source : str
    Boundary map identifier and edition for the evidence record.
crs : str
    Common local projected CRS with metre units on both horizontal axes.

Returns
-------
tuple of Region
    One record per boundary in mapping order with full coverage, polygon
    separation in kilometres and boundary source and CRS metadata.

Raises
------
ValueError
    If geometry, region identity or source is invalid, or the CRS
    is not projected with metre units on both horizontal axes.
pyproj.exceptions.CRSError
    If the CRS declaration cannot be parsed.

Notes
-----
Supply coordinates already in the common CRS. A partial overlap has zero
separation and follows the fringe policy because coverage is incomplete.
```

### suggest_methods

`ryan_hydrology.functions.hydrology.regional_methods.suggest_methods`

```text
List method candidates from regional evidence.

Parameters
----------
regions : sequence of Region
    One record per dissolved region, including source, coverage and
    shortest polygon separation in kilometres.
nearby_km : float
    Finite nonnegative maximum separation in kilometres. A partial overlap
    can qualify as nearby even when the radius is zero.

Returns
-------
tuple of Suggestion
    Methods with available sources, ordered by full coverage first, then
    ascending distance and region name. Method order within each region
    follows the source catalogue.

Raises
------
ValueError
    If the radius is invalid, the region list is empty or a region is repeated.

Notes
-----
Geographic coverage alone does not determine the suitability of any method.
```

### available_methods

`ryan_hydrology.functions.hydrology.regional_methods.available_methods`

```text
Preflight regional comparison evidence for one source recurrence interval.

Parameters
----------
site : Inputs
    A single catchment with consistent ID, geometry and method-specific evidence.
regions : sequence of Region
    One record per dissolved region with coverage, source and separation.
ari : int
    Original source recurrence interval in years, from 2, 5, 10, 20,
    50 or 100. Particular methods have narrower limits.
nearby_km : float
    Finite nonnegative geographic search radius in kilometres.

Returns
-------
tuple of str
    Candidate IDs surviving a preliminary review. Methods with missing
    or incompatible branch evidence are omitted.

Raises
------
ValueError
    If the source interval, site identity, shared geometry or region data
    are inconsistent or invalid.

Notes
-----
Preflight does not run discharge equations or read raw rainfall receipts.
Calculations can still be blocked by numerical limits or provenance checks.
```

### compare_methods

`ryan_hydrology.functions.hydrology.regional_methods.compare_methods`

```text
Preflight or calculate regional flood comparisons for one catchment and event.

Parameters
----------
site : Inputs
    Catchment with consistent identity and shared geometry. Method-specific
    reviews and rainfall evidence determine which calculations can proceed.
regions : sequence of Region
    One record per dissolved region with coverage, source and separation.
ari : int
    Original source recurrence interval in years, from 2, 5, 10, 20,
    50 or 100. Particular methods have narrower limits.
nearby_km : float
    Finite nonnegative geographic search radius in kilometres.
mode : {'suggest', 'applicable', 'nearby', 'both'} or None
    Run input preflight for both geographic groups, calculate only fully
    covered methods, calculate only fringe methods, or calculate both groups,
    respectively. None selects 'suggest' unless explicit IDs are supplied,
    in which case it selects 'both'.
methods : sequence of str or None
    Explicit catalogue IDs in the required output order, or None for all
    candidates in the selected geographic scope.

Returns
-------
tuple of Outcome
    Method suggestions, blocked outcomes with reasons, or comparisons
    with discharge in cubic metres per second and calculation provenance.

Raises
------
ValueError
    If catchment identity, shared geometry, selection, geography or
    original source event is invalid.

Notes
-----
Fringe eligibility relaxes only the geographic test. Source records,
method applicability and numerical inputs still govern the result.
Discharges are retained as comparison values.
```

### compare_catchments

`ryan_library.orchestrators.hydrology.regional_batch.compare_catchments`

```text
Compare catchments using one method selection across all sites.

Parameters
----------
sites : iterable of BatchSite
    Unique IDs, reviewed inputs and geographic evidence. Provide one
    historical Kimberley rainfall receipt per required event.
aris : sequence of int
    Distinct original ARIs in years. Unsupported method events fail locally.
nearby_km : float
    Maximum edge distance in km. Zero includes boundary crossings.
methods : sequence of str, optional
    IDs in desired order, shared by every catchment.
mode : {'suggest', 'applicable', 'nearby', 'both'}, optional
    Defaults to suggestion unless explicit methods are given.
output : Path, optional
    New CSV or XLSX. Excel requires the reporting and hydrology extras.
basis : mapping, optional
    Excel only. Map method IDs to 'annual' or 'partial' using project
    evidence. Unresolved ARIs stay in Results with a blank AEP.
external : sequence of AnnualPoint
    Excel only. Supply native annual percentages, m³/s and source.

Returns
-------
list of BatchRow
    One regional result or error per attempted site, event and method.
    External points are chart inputs and do not change the returned rows.

Raises
------
ValueError
    Invalid shared options or ambiguous chart inputs.
OSError
    Output publication failed.

Notes
-----
Inspect row.error before using flow_m3s. Never replace failures with zero.
Each chart covers one catchment. Markers show computed or supplied events
without interpolation, ranking or selection of a design discharge.

Examples
--------
compare_catchments(sites, [2, 5, 20], mode="both", nearby_km=5,
                   output=Path("comparison.xlsx"))
```

### project_rffe_points

`ryan_library.orchestrators.hydrology.regional_batch.project_rffe_points`

```text
Load reviewed RFFE estimates from a completed regional project for comparison.

Parameters
----------
project : Path
    Output directory returned by regional_hydrology_workflow.run_project.

Returns
-------
tuple of AnnualPoint
    Imported peaks in m³/s on their original annual percent axis. The
    reference identifies the sealed source row, including interval limits.
    Missing and held events remain in the project and produce no chart point.

Raises
------
ValueError
    Inconsistent evidence or mismatch between common and native records.
OSError
    Required project files cannot be read.
```

## Calculators

### index_flood

`ryan_hydrology.functions.hydrology.arr1987.equations.index_flood`

```text
Estimate a WA ARR1987 index flood at the nominated source ARI.

Parameters
----------
review : arr1987.screening.Review
    Reviewed region, soil, vegetation, area A (km²), mainstream length L (km),
    equal-area slope S (m/km), historical chart MAR P (mm/year) and clearing
    D (%) where applicable. Use L S in metres.
method : str
    Book IV IFM branch identifier. The catalogue describes its physical
    criteria and calibration sample bounds.
ari : int
    Original source recurrence interval in years, one of 2, 5, 10, 20 or 50.
fringe_reference : str, optional
    Boundary evidence for an adjacent comparison. All other checks remain.

Returns
-------
Comparison
    Peak discharge in m³/s with the original ARI, reference index and event
    factor, effective inputs, supporting references and warnings.
    Use for comparison at the source event only.

Raises
------
ValueError
    Unsupported event, inconsistent evidence or failed screening.

Notes
-----
Multiply the regional index by a dimensionless event factor. The
5-year peak anchors Pilbara, Wheatbelt and Albany. The 2-year peak anchors
the other implemented branches. Interpolate clearing linearly and area in log-log
space (MRWA Tables 2.1-2.2). P is screened even when absent from the
regression. No event IFD is used.
Review the catalogue bounds and independent applicability evidence before
use. The event axis is discrete and retains its original ARI convention.

References
----------
Australian Rainfall and Runoff (1987), Vol. 1, Book IV, §1.4.7
(supplied excerpt, printing unconfirmed). Main Roads Western Australia,
Streamflow Based Methods, Tables 2.1 and 2.2.

Examples
--------
A synthetic Pilbara loam site at the 100 km² table knot has a 20-year
factor of 3.20.

>>> from ryan_hydrology.functions.hydrology.arr1987.screening import Quantity
>>> quantities = {
...     "area_km2": Quantity(100, "km²"),
...     "mainstream_length_km": Quantity(20, "km"),
...     "eas_m_per_km": Quantity(3, "m/km"),
...     "mar_mm": Quantity(300, "mm/year"),
... }
>>> review = Review(
...     "SYNTHETIC", ("pilbara",), "confirmed", "example map", "loam",
...     "confirmed", "example soil", "example geometry",
...     "equal_area_mainstream", "example profile", quantities,
...     "ARR1987_chart", "example chart", "", "", "",
... )
>>> result = index_flood(review, "ARR1987_PILBARA_IFM", 20)
>>> round(result.flow_m3s, 1)
326.3
```

### rainfall_requests

`ryan_hydrology.functions.hydrology.arr1987.rainfall.rainfall_requests`

```text
Build the exact historical centroid requests before acquiring intensity.

Parameters
----------
review : arr1987.screening.Review
    Reviewed region, soil, vegetation, area A (km²), mainstream length L (km),
    equal-area slope S (m/km), historical chart MAR P (mm/year) and clearing
    D (%) where applicable. Use L S in metres.
method_id : str
    Book IV branch ID. method_info gives its equation and physical criteria.
fringe_reference : str, optional
    Boundary evidence for an adjacent comparison. All other checks remain.

Returns
-------
tuple of ARR87ContinuousEvent
    One request per supported source ARI for PRM. Empty for IFM.

Raises
------
ValueError
    Unsupported event, inconsistent evidence or failed screening.

Notes
-----
Book IV pp.16-19. Duration (h) is 2.31 A^0.54 in the south west,
0.76 A^0.38 in the Wheatbelt and arid interior, and 0.56 A^0.38 in
Pilbara and Kimberley. Do not round to a standard duration. Preflight
cannot verify archived curve bytes.

Examples
--------
>>> from ryan_hydrology.functions.hydrology.arr1987.catalogue import METHODS
>>> from ryan_hydrology.functions.hydrology.arr1987.screening import Quantity, Review
>>> from ryan_hydrology.functions.hydrology.arr1987.rainfall import rainfall_requests
>>> method = METHODS["ARR1987_PILBARA_PRM"]
>>> review = Review(
...     "trial", ("pilbara",), "confirmed", "region review",
...     method.physical_class, "confirmed", "physical review",
...     "geometry review", "equal_area_mainstream", "slope review",
...     {"area_km2": Quantity(100, "km²"), "mainstream_length_km": Quantity(20, "km"),
...      "eas_m_per_km": Quantity(3, "m/km"), "mar_mm": Quantity(300, "mm/year")},
...     "ARR1987_chart", "historical MAR review", "ARR1987",
...     "archived curve review", "input_checks_passed_not_engineering_approved"
... )
>>> requests = rainfall_requests(review, method.identifier)
>>> round(requests[0].duration_hours, 3), [event.ari_year for event in requests]
(3.222, [2, 5, 10, 20, 50])
```

### rational

`ryan_hydrology.functions.hydrology.arr1987.equations.rational`

```text
Calculate a historical WA Probabilistic Rational Method comparison.

Parameters
----------
review : arr1987.screening.Review
    Reviewed region, soil, vegetation, area A (km²), mainstream length L (km),
    equal-area slope S (m/km), historical chart MAR P (mm/year) and clearing
    D (%) where applicable. Use L S in metres.
method : str
    Book IV PRM branch identifier. The catalogue describes its physical
    criteria and calibration sample bounds.
ari : int
    Original source recurrence interval in years, one of 2, 5, 10, 20 or 50.
rainfall : ARR87ContinuousResult
    Qualified ARR1987 centroid curves with the exact method, catchment,
    ARI and continuous duration required by `rainfall_requests`.
centroid : Location
    Exact request point, including datum.
raw_path : Path
    Archived provider response for receipt verification.
fringe_reference : str, optional
    Boundary evidence for an adjacent comparison. All other checks remain.

Returns
-------
Comparison
    Peak discharge in m³/s with the original ARI, runoff coefficients,
    event factor, duration in hours, intensity in mm/h, and rainfall
    and catchment provenance. Use for comparison at the source event only.

Raises
------
ValueError
    Unsupported event, inconsistent evidence or failed screening.
OSError
    Archived rainfall evidence cannot be read.

Notes
-----
Book IV equation 1.1 gives Q = 0.278 A C I. Multiply the dimensionless
reference runoff coefficient by its event ratio. Pilbara uses the 2-year
reference and the other branches use the 10-year reference.
Clearing ratios interpolate linearly, length ratios log-log. Unverified
Jarrah ratios are blocked. Eastern Goldfields has one calibration site.
Use the exact `rainfall_requests` duration and historical point intensity
in mm/h. The equation uses the unadjusted point intensity and uncapped
event coefficient. The event axis retains the original ARI convention.
Review catalogue bounds and independent applicability evidence before use.

References
----------
Australian Rainfall and Runoff (1987), Vol. 1, Book IV, §1.4.7 and
equation 1.1 (supplied excerpt, printing unconfirmed). The Kimberley
and Mitchell Plateau coefficient ratios use a secondary calculation
sheet from the Thunderbird surface hydrology study. Verify them against
Book IV p. 19.

Examples
--------
For the 2-year Pilbara branch at L = 20 km, A = 100 km² and a
hypothetical verified intensity of 12 mm/h, the reference coefficient
is also the event coefficient. Applying equation 1.1 gives m³/s.

>>> coefficient = 0.307 * 20**-0.20
>>> round(0.278 * 100 * coefficient * 12, 3)
56.255
```

### calculate

`ryan_hydrology.functions.hydrology.regional_flow.methods.calculate`

```text
Evaluate a complete Pilbara RFFP source series for one catchment.

Parameters
----------
c : Catchment
    Reviewed full area A (km²), equal-area mainstream slope S (m/km),
    EPSG:4326 centroid in signed degrees and, for 2000, length L (km).
method : Method
    FLAVELL_PILBARA_2000 or FLAVELL_PILBARA_2006.
allow_extrapolation : bool, optional
    Permit flagged review beyond the sample only. Batch defaults to False.
fringe_reference : str, optional
    Boundary evidence for an adjacent comparison. All other checks remain.

Returns
-------
MethodRun
    Source ARI to flow (m³/s), trace and warnings. Inspect status, reason
    and blocked for catchment and event failures before accessing flows.

Notes
-----
Flavell (2012) §4. Q = c X^p LAT^a LONG^b F^h. Use X = A √S,
positive degrees south and east, F = max(L²/A, A/L²) for 2000 and
unity for 2006. The 2000 Q20 is the larger of the direct estimate and
Q10 (13.21/8.74) A^0.01. Multiply Q20 by Table 3 or 4 for rare events.
Rainfall supplies optional domain checks only. See method_bounds(method)
for sample and proxy limits. No factor extrapolation or design adoption.

Examples
--------
At A=1000 km², S=2 m/km and L=50 km, the effective shape is 2.5.
Table 3 gives Q50/Q20 = 1.88 at this area.

>>> from ryan_hydrology.functions.hydrology.regional_flow.methods import Catchment, METHODS, calculate
>>> c = Catchment({
...     "area_km2": "1000", "mainstream_length_km": "50", "eas_m_per_km": "2",
...     "coordinate_crs": "EPSG:4326", "centroid_lat_deg": "-22.5",
...     "centroid_lon_deg": "118.5", "region": "pilbara_typical",
...     "region_evidence": "region review", "geometry_source": "geometry review",
...     "slope_source": "slope review", "slope_method": "equal_area_mainstream"
... })
>>> run = calculate(c, METHODS[0])
>>> run.trace["shape_effective"], round(run.flows[50] / run.flows[20], 2)
(2.5, 1.88)
```

### Regression.evaluate

`ryan_hydrology.functions.hydrology.regional_flow.methods.Regression.evaluate`

```text
Evaluate one Pilbara power-law coefficient row.

Parameters
----------
x : float
    Area in km² times square root of slope in m/km.
lat, lon : float
    Positive degrees south and east.
shape : float
    Effective dimensionless shape.

Returns
-------
float
    Peak discharge in m³/s.

Notes
-----
Q = coefficient * x^p * lat^a * lon^b * shape^h.
Use calculate for screening and growth factors.

Examples
--------
REGRESSIONS[METHODS[0]][2].evaluate(1000 * 2**0.5, 22.5, 118.5, 2.5)
```

### frequency_factor

`ryan_hydrology.functions.hydrology.regional_flow.methods.frequency_factor`

```text
Read or interpolate a Pilbara Q50/Q20 or Q100/Q20 ratio.

Parameters
----------
method : Method
    Pilbara 2000 (Table 3) or 2006 (Table 4).
ari : int
    50 or 100 source years.
area_km2 : float
    Full area in km² within the published table bounds [0.1, 100000].

Returns
-------
tuple of float and dict
    Dimensionless factor and its interpolation trace, with lower and
    upper node areas in km², node factors and dimensionless log weight.

Raises
------
InputError
    Area outside the factor table.
KeyError
    Unknown method or event.

Notes
-----
Exact nodes have zero weight. Between nodes use geometric interpolation
in log area. Table coverage alone does not establish calibration.

Examples
--------
>>> from ryan_hydrology.functions.hydrology.regional_flow.methods import METHODS, frequency_factor
>>> frequency_factor(METHODS[0], 50, 1000)[0]
1.88
```

### leinster

`ryan_hydrology.functions.hydrology.flavell.leinster`

```text
Estimate a Leinster flood using the nominated Flavell regression.

Parameters
----------
review : leinster_screening.Review
    Representative incised channel, area A (km²), length L (km) and
    reviewed equal-area slope S (m/km) or a documented reason for absence.
method : str
    GF-L12-S with slope or GF-L12-N without slope. No automatic fallback.
ari : int
    Original recurrence interval in years. See method_info(method).aris.
fringe_reference : str, optional
    Boundary evidence for an adjacent comparison. All other checks remain.

Returns
-------
Comparison
    Peak discharge in m³/s, source event, numerical trace, references and
    warnings. Comparison only. No automatic adoption or frequency conversion.

Raises
------
ValueError
    Unsupported event, inconsistent evidence or failed screening.

Notes
-----
Flavell (2012) §7, Table 11 and eqs 32-43. Q = c X^p F^r where
F = max(L²/A, A/L²) and X = A √S with slope or A otherwise.
Screen raw shape before applying the exponent. No rainfall input.
Inspect method_bounds(method) before use. Calibration ranges describe the
sample and do not establish suitability. No event extrapolation.

Examples
--------
At A=4 km², L=4 km and S=9 m/km, the slope predictor is 12 and the
effective shape is 4. The slope branch uses equation 34 for 10 years.

>>> from ryan_hydrology.functions.hydrology import leinster_screening as g
>>> from ryan_hydrology.functions.hydrology.flavell import leinster
>>> review = g.Review(
...     "trial", 4, 4, "geometry review", "leinster",
...     "representative_incised_channel", "physical review", 9,
...     "equal_area_mainstream", "slope review"
... )
>>> comparison = leinster(review, g.SLOPE, 10)
>>> round(comparison.flow_m3s, 3)
4.479
```

### kimberley

`ryan_hydrology.functions.hydrology.flavell.kimberley`

```text
Evaluate one rugged inland Kimberley comparison or its paired maximum.

Parameters
----------
review : kimberley_screening.Review
    Area A (km²), length (km), equal-area slope S (m/km), signed centroid
    degrees, physical evidence and matching historical 24-hour depth R (mm).
method : str
    AREA, SLOPE or MAXIMUM constant from kimberley_screening.
ari : int
    Original recurrence interval in years. See method_info(method).aris.
fringe_reference : str, optional
    Boundary evidence for an adjacent comparison. All other checks remain.

Returns
-------
Comparison
    Peak discharge in m³/s, source event, numerical trace, references and
    warnings. Comparison only. No automatic adoption or frequency conversion.

Raises
------
ValueError
    Unsupported event, inconsistent evidence or failed screening.

Notes
-----
Flavell (2012) eqs 14-25. Q = c X^p R^r with X=A or A √S.
The slope branch omits R at 2 and 5 years. Otherwise require same-event
historical centroid rainfall. The maximum retains both components for
inspection. Proposed geometry screens still require confirmation.
Inspect method_bounds(method) before use. Calibration ranges describe the
sample and do not establish suitability. No event extrapolation.

Examples
--------
For A=1000 and S=4, the slope predictor is 2000.
kimberley(review, k.SLOPE, 5) uses that predictor without rainfall.
```

### wheatbelt

`ryan_hydrology.functions.hydrology.flavell.wheatbelt`

```text
Calculate the Flavell cleared agricultural Wheatbelt comparison.

Parameters
----------
review : wheatbelt_screening.Review
    Reviewed loam, land use, storage, area A (km²), length L (km), equal-area
    slope (m/km), centroid and ARR1987 point receipts for required depths.
ari : int
    Original recurrence interval in years. See method_info(method).aris.
growth : {'semi-log', 'log-log'}, optional
    Required between Table 7 nodes for rare events. Omit for direct events.
fringe_reference : str, optional
    Boundary evidence for an adjacent comparison. All other checks remain.

Returns
-------
Comparison
    Peak discharge in m³/s, source event, numerical trace, references and
    warnings. Comparison only. No automatic adoption or frequency conversion.

Raises
------
ValueError
    Unsupported event, inconsistent evidence or failed screening.

Notes
-----
Flavell (2012) eqs 26-31. Q = c A^p R^r (L²/A)^h. R is event
12-hour depth in mm through 20 years. Multiply Q20 by the area factor
for 50 and 100 years. Semi-log interpolates factor against log area.
Log-log interpolates log factor against log area. Neither convention is
qualified. The 50-year 12/24-hour depths also screen the sample.
Use w.METHOD for method lookup.
Inspect method_bounds(method) before use. Calibration ranges describe the
sample and do not establish suitability. No event extrapolation.

Examples
--------
At A=100 km², wheatbelt(review, 50) returns 1.64 * Q20.
At 150 km² compare both growth choices explicitly.
```

### interpolate

`ryan_hydrology.functions.hydrology.regional_comparison.interpolate`

```text
Interpolate a factor within verified source knots.

Parameters
----------
nodes : tuple of tuple of float
    Ordered pairs of finite axis values and positive finite dimensionless
    factors. Axis values must increase strictly and be positive for log modes.
x : float
    Finite interpolation position in the same units as the knot axis.
mode : {'linear', 'semi-log', 'log-log'}
    Use linear axes, a logarithmic input axis, or logarithmic input and
    factor axes, respectively.
axis_unit : str or None
    Input-axis unit to carry into the trace.

Returns
-------
Factor
    Factor value and its bracketing knots, interpolation weight and mode.
    Exact knot matches return the source factor and a zero weight.

Raises
------
ValueError
    If knots, position or mode are invalid, or the position requires extrapolation.
```

## Limits

Apply all relevant rows together. Calibration ranges are observed marginals, not physical cutoffs. A factor table limits interpolation. Optional Pilbara rainfall is screened when supplied. Provisional and proxy limits describe implementation choices. Derived fields use raw shape L²/A, slope product A √S and relief L S. All upper limits are inclusive.

### ARR1987_SW_JARRAH_LATERITE_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) pp.16-17 eqs 1.14-1.15

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.725 | 544 | calibration range | all |
| mainstream_length_km | km | ≥0.7 | 47 | calibration range | all |
| eas_m_per_km | m/km | ≥2.3 | 48.9 | calibration range | all |
| mar_mm | mm/year | ≥730 | 1300 | calibration range | all |
| clearing_percent | % | ≥0 | 65 | calibration range | all |
| length_times_eas_m | m | ≥34.2 | 296 | calibration range | all |
| clearing_percent | % | ≥50.0 | 100.0 | verified factor table | 2, 5, 20, 50 |

### ARR1987_SW_JARRAH_LATERITE_IFM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) pp.16-17 eq 1.16

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.725 | 688 | calibration range | all |
| mainstream_length_km | km | ≥0.7 | 53 | calibration range | all |
| eas_m_per_km | m/km | ≥2.3 | 48.9 | calibration range | all |
| mar_mm | mm/year | ≥730 | 1300 | calibration range | all |
| clearing_percent | % | ≥0 | 65 | calibration range | all |
| length_times_eas_m | m | ≥34.2 | 296 | calibration range | all |
| clearing_percent | % | ≥0.0 | 100.0 | verified factor table | all |

### ARR1987_SW_JARRAH_LOAM_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.17 eqs 1.17-1.18

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.818 | 458 | calibration range | all |
| mainstream_length_km | km | ≥0.57 | 59.4 | calibration range | all |
| eas_m_per_km | m/km | ≥0.96 | 74.3 | calibration range | all |
| mar_mm | mm/year | ≥650 | 1200 | calibration range | all |
| clearing_percent | % | ≥0 | 100 | calibration range | all |

### ARR1987_SW_JARRAH_LOAM_IFM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.17 eq 1.19

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.818 | 4030 | calibration range | all |
| mainstream_length_km | km | ≥1.57 | 237 | calibration range | all |
| eas_m_per_km | m/km | ≥0.96 | 74.3 | calibration range | all |
| mar_mm | mm/year | ≥650 | 1275 | calibration range | all |
| clearing_percent | % | ≥0 | 100 | calibration range | all |

### ARR1987_SW_LOW_JARRAH_SAND_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.17 iii; eqs 1.14-1.15

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥18.9 | 1850 | calibration range | all |
| mainstream_length_km | km | ≥6.4 | 107 | calibration range | all |
| eas_m_per_km | m/km | ≥1.65 | 10.5 | calibration range | all |
| mar_mm | mm/year | ≥815 | 1100 | calibration range | all |
| clearing_percent | % | ≥30 | 65 | calibration range | all |
| length_times_eas_m | m | ≥56.7 | 258 | calibration range | all |
| clearing_percent | % | ≥50.0 | 100.0 | verified factor table | 2, 5, 20, 50 |

### ARR1987_SW_LOW_JARRAH_SAND_IFM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.17 iii; eq 1.16

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥18.9 | 1850 | calibration range | all |
| mainstream_length_km | km | ≥6.4 | 107 | calibration range | all |
| eas_m_per_km | m/km | ≥1.65 | 10.5 | calibration range | all |
| mar_mm | mm/year | ≥815 | 1100 | calibration range | all |
| clearing_percent | % | ≥30 | 65 | calibration range | all |
| length_times_eas_m | m | ≥56.7 | 258 | calibration range | all |
| clearing_percent | % | ≥0.0 | 100.0 | verified factor table | all |

### ARR1987_SW_KARRI_LOAM_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.17 iv; eqs 1.20-1.21

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥2.08 | 906 | calibration range | all |
| mainstream_length_km | km | ≥3.17 | 47.6 | calibration range | all |
| eas_m_per_km | m/km | ≥2.44 | 20 | calibration range | all |
| mar_mm | mm/year | ≥1070 | 1410 | calibration range | all |
| clearing_percent | % | ≥0 | 15 | calibration range | all |

### ARR1987_SW_KARRI_LOAM_IFM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.17 iv; eq 1.22

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥2.08 | 906 | calibration range | all |
| mainstream_length_km | km | ≥3.17 | 47.6 | calibration range | all |
| eas_m_per_km | m/km | ≥2.44 | 20 | calibration range | all |
| mar_mm | mm/year | ≥1070 | 1410 | calibration range | all |
| clearing_percent | % | ≥0 | 15 | calibration range | all |

### ARR1987_SW_KARRI_CLEARED_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.17 iv; eqs 1.17-1.18

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.818 | 458 | calibration range | all |
| mainstream_length_km | km | ≥0.57 | 59.4 | calibration range | all |
| eas_m_per_km | m/km | ≥0.96 | 74.3 | calibration range | all |
| mar_mm | mm/year | ≥650 | 1200 | calibration range | all |
| clearing_percent | % | ≥0 | 100 | calibration range | all |
| clearing_percent | % | >15 | 100 | physical restriction | all |

### ARR1987_SW_KARRI_CLEARED_IFM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.17 iv; eq 1.19

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.818 | 4030 | calibration range | all |
| mainstream_length_km | km | ≥1.57 | 237 | calibration range | all |
| eas_m_per_km | m/km | ≥0.96 | 74.3 | calibration range | all |
| mar_mm | mm/year | ≥650 | 1275 | calibration range | all |
| clearing_percent | % | ≥0 | 100 | calibration range | all |
| clearing_percent | % | >15 | 100 | physical restriction | all |

### ARR1987_WB_LOAM_CLEARED_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.18 eqs 1.23-1.24

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.034 | 20500 | calibration range | all |
| mainstream_length_km | km | ≥0.492 | 440 | calibration range | all |
| eas_m_per_km | m/km | ≥0.65 | 40.3 | calibration range | all |
| mar_mm | mm/year | ≥300 | 600 | calibration range | all |
| clearing_percent | % | ≥75 | 100 | calibration range | all |

### ARR1987_WB_LOAM_CLEARED_IFM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.18 eq 1.25

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.034 | 20500 | calibration range | all |
| mainstream_length_km | km | ≥0.492 | 440 | calibration range | all |
| eas_m_per_km | m/km | ≥0.65 | 40.3 | calibration range | all |
| mar_mm | mm/year | ≥300 | 600 | calibration range | all |
| clearing_percent | % | ≥75 | 100 | calibration range | all |

### ARR1987_WB_LOAM_LATERITE_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.18 eqs 1.26-1.27

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.034 | 20500 | calibration range | all |
| mainstream_length_km | km | ≥0.492 | 440 | calibration range | all |
| eas_m_per_km | m/km | ≥0.65 | 83.4 | calibration range | all |
| mar_mm | mm/year | ≥300 | 680 | calibration range | all |
| clearing_percent | % | ≥0 | 100 | calibration range | all |

### ARR1987_WB_LOAM_LATERITE_IFM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.18 eq 1.28

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.034 | 20500 | calibration range | all |
| mainstream_length_km | km | ≥0.492 | 440 | calibration range | all |
| eas_m_per_km | m/km | ≥0.65 | 83.4 | calibration range | all |
| mar_mm | mm/year | ≥300 | 680 | calibration range | all |
| clearing_percent | % | ≥0 | 100 | calibration range | all |

### ARR1987_WB_SAND_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.18 iii; eqs 1.26-1.27

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.034 | 20500 | calibration range | all |
| mainstream_length_km | km | ≥0.492 | 440 | calibration range | all |
| eas_m_per_km | m/km | ≥0.65 | 83.4 | calibration range | all |
| mar_mm | mm/year | ≥300 | 680 | calibration range | all |
| clearing_percent | % | ≥0 | 100 | calibration range | all |

### ARR1987_WB_SAND_IFM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.18 iii; eq 1.28

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.034 | 20500 | calibration range | all |
| mainstream_length_km | km | ≥0.492 | 440 | calibration range | all |
| eas_m_per_km | m/km | ≥0.65 | 83.4 | calibration range | all |
| mar_mm | mm/year | ≥300 | 680 | calibration range | all |
| clearing_percent | % | ≥0 | 100 | calibration range | all |

### ARR1987_WB_ALBANY_SAND_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.18 iv; eqs 1.26-1.27

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥7.33 | 2860 | calibration range | all |
| mainstream_length_km | km | ≥3.6 | 109 | calibration range | all |
| eas_m_per_km | m/km | ≥1.92 | 28.3 | calibration range | all |
| mar_mm | mm/year | ≥620 | 900 | calibration range | all |
| clearing_percent | % | ≥0 | 100 | calibration range | all |

### ARR1987_WB_ALBANY_SAND_IFM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.18 iv; eq 1.28

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥7.33 | 2860 | calibration range | all |
| mainstream_length_km | km | ≥3.6 | 109 | calibration range | all |
| eas_m_per_km | m/km | ≥1.92 | 28.3 | calibration range | all |
| mar_mm | mm/year | ≥620 | 900 | calibration range | all |
| clearing_percent | % | ≥0 | 100 | calibration range | all |

### ARR1987_PILBARA_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) pp.18-19 eqs 1.29-1.30

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥40.5 | 7980 | calibration range | all |
| mainstream_length_km | km | ≥10 | 194 | calibration range | all |
| eas_m_per_km | m/km | ≥1.43 | 3.77 | calibration range | all |
| mar_mm | mm/year | ≥230 | 400 | calibration range | all |

### ARR1987_PILBARA_IFM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.19 eq 1.31

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥40.5 | 49600 | calibration range | all |
| mainstream_length_km | km | ≥10 | 498 | calibration range | all |
| eas_m_per_km | m/km | ≥0.88 | 3.77 | calibration range | all |
| mar_mm | mm/year | ≥230 | 400 | calibration range | all |
| area_km2 | km² | ≥1 | 10000 | factor table | all |

### ARR1987_KIMBERLEY_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.19 eqs 1.32-1.33

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥29.6 | 44900 | calibration range | all |
| mainstream_length_km | km | ≥11.9 | 410 | calibration range | all |
| eas_m_per_km | m/km | ≥0.98 | 4.3 | calibration range | all |
| mar_mm | mm/year | ≥450 | 850 | calibration range | all |
| mainstream_length_km | km | ≥1 | 250 | factor table | all |

### ARR1987_KIMBERLEY_IFM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.19 eq 1.34

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥29.6 | 44900 | calibration range | all |
| mainstream_length_km | km | ≥11.9 | 410 | calibration range | all |
| eas_m_per_km | m/km | ≥0.98 | 4.3 | calibration range | all |
| mar_mm | mm/year | ≥450 | 850 | calibration range | all |
| area_km2 | km² | ≥1 | 10000 | factor table | all |

### ARR1987_MITCHELL_PLATEAU_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) p.19 ii; eqs 1.32-1.33

Original printing, source rights, independent applicability/validation and engineering acceptance pending.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥67.7 | 1730 | calibration range | all |
| mainstream_length_km | km | ≥16.1 | 113 | calibration range | all |
| eas_m_per_km | m/km | ≥1.85 | 10.3 | calibration range | all |
| mar_mm | mm/year | ≥1050 | 1420 | calibration range | all |
| mainstream_length_km | km | ≥1.0 | 250.0 | factor table | all |

### ARR1987_EASTERN_GOLDFIELDS_PRM

ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed) pp.19-20; eqs 1.23-1.24, Arid factor row

Single calibration catchment; no verified applicability envelope, historical rainfall and independent engineering acceptance outstanding.

No verified regional envelope.

### FLAVELL_PILBARA_2000

Flavell (2012), doi:10.7158/W11-865.2012.16.1 eqs 1-7, Table 3

Comparison only. Independent validation outstanding.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥52.5 | 7983.0 | calibration range | all |
| eas_m_per_km | m/km | ≥0.84 | 10.1 | calibration range | all |
| latitude_south_deg | degree | ≥21.13 | 23.74 | calibration range | all |
| longitude_east_deg | degree | ≥116.61 | 119.81 | calibration range | all |
| area_sqrt_slope | km² √(m/km) | ≥166.7 | 10971.2 | calibration range | all |
| mainstream_length_km | km | ≥25.1 | 375.0 | calibration range | all |
| shape_raw | dimensionless | ≥2.1 | 6.89 | calibration range | all |
| mar_mm | mm/year | ≥200.0 | 350.0 | optional screening | all |
| rain_12h_50ari_mm | mm | ≥138.0 | 234.0 | optional screening | all |
| rain_24h_50ari_mm | mm | ≥168.9 | 279.3 | optional screening | all |
| area_km2 | km² | ≥0.1 | 100000.0 | factor table | 50, 100 |

### FLAVELL_PILBARA_2006

Flavell (2012), doi:10.7158/W11-865.2012.16.1 eqs 8-13, Table 4

Conservative 2000 proxy. Independent 2006 limits unverified.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥52.5 | 7983.0 | proxy range | all |
| eas_m_per_km | m/km | ≥0.84 | 10.1 | proxy range | all |
| latitude_south_deg | degree | ≥21.13 | 23.74 | proxy range | all |
| longitude_east_deg | degree | ≥116.61 | 119.81 | proxy range | all |
| area_sqrt_slope | km² √(m/km) | ≥166.7 | 10971.2 | proxy range | all |
| mar_mm | mm/year | ≥200.0 | 350.0 | optional screening | all |
| rain_12h_50ari_mm | mm | ≥138.0 | 234.0 | optional screening | all |
| rain_24h_50ari_mm | mm | ≥168.9 | 279.3 | optional screening | all |
| area_km2 | km² | ≥0.1 | 100000.0 | factor table | 50, 100 |

### GF-L12-S

Flavell (2012), doi:10.7158/W11-865.2012.16.1 §7 Table 11, eqs 32-37

Comparison only. Independent validation outstanding.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.261 | 27.8 | calibration range | all |
| mainstream_length_km | km | ≥0.93 | 12.24 | calibration range | all |
| shape | dimensionless | ≥2.09 | 5.39 | calibration range | all |
| eas_m_per_km | m/km | ≥3.97 | 17.49 | calibration range | all |
| area_sqrt_eas | km² √(m/km) | ≥0.94 | 55.39 | calibration range | all |

### GF-L12-N

Flavell (2012), doi:10.7158/W11-865.2012.16.1 §7 Table 11, eqs 38-43

Comparison only. Independent validation outstanding.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.261 | 27.8 | calibration range | all |
| mainstream_length_km | km | ≥0.93 | 12.24 | calibration range | all |
| shape | dimensionless | ≥2.09 | 5.39 | calibration range | all |

### FLAVELL_KIMBERLEY_AREA

Flavell (2012), doi:10.7158/W11-865.2012.16.1 eqs 14-19

No accepted calibration envelope or joint-support policy is registered.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥66.5 | 18855 | provisional screening | all |
| mainstream_length_km | km | ≥16.81 | 222.4 | provisional screening | all |
| eas_m_per_km | m/km | ≥1.08 | 11.05 | provisional screening | all |
| latitude_deg | degree | ≥-18.18 | -14.5419 | provisional screening | all |
| longitude_deg | degree | ≥125.04 | 129.535 | provisional screening | all |
| area_sqrt_eas | km² √(m/km) | ≥185.6849 | 19567 | provisional screening | all |
| shape_l2_over_a | dimensionless | ≥2.624 | 8.63 | provisional screening | all |

### FLAVELL_KIMBERLEY_AREA_SLOPE

Flavell (2012), doi:10.7158/W11-865.2012.16.1 eqs 20-25

No accepted calibration envelope or joint-support policy is registered.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥66.5 | 18855 | provisional screening | all |
| mainstream_length_km | km | ≥16.81 | 222.4 | provisional screening | all |
| eas_m_per_km | m/km | ≥1.08 | 11.05 | provisional screening | all |
| latitude_deg | degree | ≥-18.18 | -14.5419 | provisional screening | all |
| longitude_deg | degree | ≥125.04 | 129.535 | provisional screening | all |
| area_sqrt_eas | km² √(m/km) | ≥185.6849 | 19567 | provisional screening | all |
| shape_l2_over_a | dimensionless | ≥2.624 | 8.63 | provisional screening | all |

### FLAVELL_KIMBERLEY_MAX

Flavell (2012), doi:10.7158/W11-865.2012.16.1 eqs 14-25, paired maximum

No accepted calibration envelope or joint-support policy is registered.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥66.5 | 18855 | provisional screening | all |
| mainstream_length_km | km | ≥16.81 | 222.4 | provisional screening | all |
| eas_m_per_km | m/km | ≥1.08 | 11.05 | provisional screening | all |
| latitude_deg | degree | ≥-18.18 | -14.5419 | provisional screening | all |
| longitude_deg | degree | ≥125.04 | 129.535 | provisional screening | all |
| area_sqrt_eas | km² √(m/km) | ≥185.6849 | 19567 | provisional screening | all |
| shape_l2_over_a | dimensionless | ≥2.624 | 8.63 | provisional screening | all |

### FLAVELL_WHEATBELT_2012

Flavell (2012), doi:10.7158/W11-865.2012.16.1 eqs 26-31, Table 7

Off-node Table 7 interpolation is a sensitivity choice.

| Quantity | Units | Lower | Upper | Classification | ARI-years |
| --- | --- | --- | --- | --- | --- |
| area_km2 | km² | ≥0.13 | 6840 | calibration range | all |
| mainstream_length_km | km | ≥0.495 | 234 | calibration range | all |
| eas_m_per_km | m/km | ≥0.83 | 40.33 | calibration range | all |
| latitude_deg | degree | ≥-33.9 | -28.34 | calibration range | all |
| longitude_deg | degree | ≥114.62 | 119.16 | calibration range | all |
| shape_l2_over_a | dimensionless | ≥1.43 | 8.01 | calibration range | all |
| area_sqrt_eas | km² √(m/km) | ≥0.83 | 6506 | calibration range | all |
| rain_720min_50ari_mm | mm | ≥72.2 | 85.7 | calibration range | all |
| rain_1440min_50ari_mm | mm | ≥89.8 | 108.8 | calibration range | all |
| clearing_min_percent | % | ≥75 | 100 | physical restriction | all |
| area_km2 | km² | ≥0.1 | 10000.0 | verified factor table | 50, 100 |

## Coefficients

### ARR1987 branches

These extracts use Python power notation (`**`). The index block returns an index and growth factor. The runoff block returns reference years, coefficient and ratio. The column index j follows source ARIs 2, 5, 10, 20, 50.

~~~python
def _index_factors(method: str, d: dict[str, float], ari: int) -> tuple[int, float, Factor]:
    a, p = d["area_km2"], d["mar_mm"]
    j = ARIS.index(ari)
    ref = 2
    match METHODS[method].physical_class:
        case "jarrah_laterite" | "low_jarrah_sand":
            cl = d["clearing_percent"]
            index = 8.22e-9 * a**0.73 * p**2.22 * d["length_times_eas_m"] ** 0.28 * 10 ** (0.0064 * cl)
            factor = _lookup(JARRAH, cl, j, "linear", axis_unit="%")
        case "karri_loam" if method == "ARR1987_SW_KARRI_LOAM_IFM":
            index = 6.01e-9 * a**0.87 * p**2.41
            factor = _fixed((1.0, 1.51, 1.94, 2.40, 3.05)[j])
        case "karri_loam" | "jarrah_loam":
            index = 3.68e-8 * a**0.68 * p**2.29 * 10 ** (0.0081 * d["clearing_percent"])
            factor = _fixed((1.0, 1.75, 2.55, 3.50, 5.10)[j])
        case "loam" if method == "ARR1987_PILBARA_IFM":
            ref = 5
            index = 0.000673 * a**0.72 * p**1.51
            factor = _lookup(PILBARA, a, j, axis_unit="km²")
        case "loam" if method == "ARR1987_WB_LOAM_CLEARED_IFM":
            ref = 5
            index = 2.77e-6 * a**0.52 * p**2.12
            factor = _fixed((0.48, 1.0, 1.84, 3.23, 6.10)[j])
        case "loam_or_laterite" | "sand" | "albany_sand":
            ref = 5
            index = 0.304 * a**0.60 * 10 ** (0.0052 * d["clearing_percent"])
            factor = _fixed((0.50, 1.0, 1.76, 3.05, 5.65)[j])
        case "mixed_sand_loam_rock":
            index = 9.34 * a**0.56
            factor = _lookup(KIMBERLEY, a, j, axis_unit="km²")
        case _:
            msg = "Unsupported index equation"
            raise ValueError(msg)
    return ref, index, factor
~~~

~~~python
def _runoff(method: str, d: dict[str, float], j: int) -> tuple[int, float, Factor]:  # noqa: C901 - retain the benchmarked validation and calculation order
    length = d["mainstream_length_km"]
    match METHODS[method].physical_class:
        case "jarrah_laterite" | "low_jarrah_sand":
            cl = d["clearing_percent"]
            c = 0.0312 * 10 ** (0.0043 * cl) * d["length_times_eas_m"] ** 0.24
            if j == 2:
                return 10, c, _fixed(1.0)
            if cl < C_JARRAH[0][0]:
                msg = "Unverified zero-clearing C ratio row"
                raise ValueError(msg)
            return 10, c, _lookup(C_JARRAH, cl, j, "linear", axis_unit="%")
        case "karri_loam" if method == "ARR1987_SW_KARRI_LOAM_PRM":
            return 10, 0.0656 * d["area_km2"] ** 0.22, _fixed((0.79, 0.91, 1.0, 1.08, 1.16)[j])
        case "karri_loam" | "jarrah_loam":
            return 10, 0.215 * 10 ** (0.0073 * d["clearing_percent"]), _fixed((0.57, 0.80, 1.0, 1.20, 1.42)[j])
        case "loam" if method == "ARR1987_PILBARA_PRM":
            return 2, 0.307 * length**-0.20, _fixed((1.0, 1.46, 2.21, 3.60, 5.20)[j])
        case "eastern_goldfields":
            return 10, 0.346 * length**-0.42, _fixed((0.34, 0.70, 1.0, 1.28, 1.62)[j])
        case "loam" if method == "ARR1987_WB_LOAM_CLEARED_PRM":
            return 10, 0.346 * length**-0.42, _fixed((0.41, 0.65, 1.0, 1.54, 2.20)[j])
        case "loam_or_laterite" | "sand" | "albany_sand":
            return (
                10,
                0.106 * length**-0.32 * 10 ** (0.0042 * d["clearing_percent"]),
                _fixed((0.43, 0.67, 1.0, 1.45, 1.98)[j]),
            )
        case "mixed_sand_loam_rock" | "mitchell_plateau":
            return 10, 0.77 * length**-0.23, _lookup(C_KIMBERLEY, length, j, axis_unit="km")
        case _:
            msg = "Unsupported runoff equation"
            raise ValueError(msg)
~~~

#### PILBARA (km²)

| Node | 2 | 5 | 10 | 20 | 50 |
| --- | --- | --- | --- | --- | --- |
| 1.0 | 0.55 | 1.0 | 1.58 | 2.4 | 3.9 |
| 10.0 | 0.52 | 1.0 | 1.7 | 2.77 | 4.9 |
| 100.0 | 0.5 | 1.0 | 1.81 | 3.2 | 6.3 |
| 1000.0 | 0.48 | 1.0 | 1.94 | 3.7 | 7.9 |
| 10000.0 | 0.46 | 1.0 | 2.08 | 4.25 | 9.9 |

#### KIMBERLEY (km²)

| Node | 2 | 5 | 10 | 20 | 50 |
| --- | --- | --- | --- | --- | --- |
| 1.0 | 1.0 | 1.37 | 1.63 | 1.9 | 2.25 |
| 10.0 | 1.0 | 1.47 | 1.87 | 2.31 | 2.95 |
| 100.0 | 1.0 | 1.58 | 2.15 | 2.85 | 3.88 |
| 1000.0 | 1.0 | 1.69 | 2.47 | 3.5 | 5.2 |
| 10000.0 | 1.0 | 1.81 | 2.84 | 4.27 | 6.85 |

#### JARRAH (%)

| Node | 2 | 5 | 10 | 20 | 50 |
| --- | --- | --- | --- | --- | --- |
| 0.0 | 1.0 | 1.6 | 2.2 | 3.0 | 4.25 |
| 50.0 | 1.0 | 1.45 | 1.85 | 2.3 | 3.0 |
| 100.0 | 1.0 | 1.28 | 1.5 | 1.75 | 2.05 |

#### C_JARRAH (%)

| Node | 2 | 5 | 10 | 20 | 50 |
| --- | --- | --- | --- | --- | --- |
| 50.0 | 0.75 | 0.88 | 1.0 | 1.13 | 1.27 |
| 100.0 | 0.81 | 0.91 | 1.0 | 1.1 | 1.21 |

#### C_KIMBERLEY (km)

| Node | 2 | 5 | 10 | 20 | 50 |
| --- | --- | --- | --- | --- | --- |
| 1.0 | 0.85 | 0.92 | 1.0 | 1.09 | 1.2 |
| 10.0 | 0.72 | 0.86 | 1.0 | 1.14 | 1.31 |
| 100.0 | 0.61 | 0.8 | 1.0 | 1.22 | 1.48 |
| 250.0 | 0.57 | 0.78 | 1.0 | 1.25 | 1.63 |

### Flavell regressions and growth

#### FLAVELL_PILBARA_2000 coefficients

| ARI | Equation | c | p | a | b | h |
| --- | --- | --- | --- | --- | --- | --- |
| 2 | 1 | 1.72e-64 | 0.8 | -12.17 | 38.77 | -1.05 |
| 5 | 2 | 7.47e-46 | 0.81 | -14.62 | 31.4 | -0.68 |
| 10 | 3 | 2.36e-34 | 0.81 | -15.24 | 26.28 | -0.39 |
| 20 | 4 | 1.98e-23 | 0.79 | -15.08 | 20.91 | 0.0 |

#### FLAVELL_PILBARA_2006 coefficients

| ARI | Equation | c | p | a | b | h |
| --- | --- | --- | --- | --- | --- | --- |
| 2 | 8 | 1.91e-59 | 0.77 | -14.97 | 37.95 | 0.0 |
| 5 | 9 | 2.73e-39 | 0.81 | -16.71 | 29.42 | 0.0 |
| 10 | 10 | 9.38e-28 | 0.82 | -16.31 | 23.67 | 0.0 |
| 20 | 11 | 9.38e-19 | 0.83 | -14.76 | 18.4 | 0.0 |

#### GF-L12-S coefficients

| ARI | c | p | r |
| --- | --- | --- | --- |
| 2 | 0.16 | 0.82 | -0.35 |
| 5 | 0.48 | 0.84 | -0.33 |
| 10 | 0.89 | 0.84 | -0.34 |
| 20 | 1.45 | 0.85 | -0.33 |
| 50 | 2.44 | 0.82 | -0.36 |
| 100 | 3.28 | 0.83 | -0.35 |

#### GF-L12-N coefficients

| ARI | c | p | r |
| --- | --- | --- | --- |
| 2 | 0.38 | 0.7 | -0.29 |
| 5 | 0.86 | 0.72 | -0.27 |
| 10 | 2.15 | 0.72 | -0.28 |
| 20 | 3.53 | 0.73 | -0.27 |
| 50 | 5.78 | 0.71 | -0.3 |
| 100 | 7.87 | 0.72 | -0.29 |

#### Kimberley area coefficients

| ARI | c | p | r |
| --- | --- | --- | --- |
| 2 | 0.79 | 0.472 | 0.775 |
| 5 | 0.4 | 0.506 | 0.902 |
| 10 | 0.24 | 0.528 | 1.0 |
| 20 | 0.13 | 0.549 | 1.1 |
| 50 | 0.06 | 0.577 | 1.235 |
| 100 | 0.03 | 0.599 | 1.337 |

#### Kimberley slope coefficients

| ARI | c | p | r |
| --- | --- | --- | --- |
| 2 | 16.1 | 0.507 | 0.0 |
| 5 | 16.2 | 0.572 | 0.0 |
| 10 | 0.82 | 0.616 | 0.575 |
| 20 | 0.52 | 0.639 | 0.658 |
| 50 | 0.26 | 0.67 | 0.775 |
| 100 | 0.15 | 0.694 | 0.87 |

#### Wheatbelt coefficients

| ARI | c | p | r | h |
| --- | --- | --- | --- | --- |
| 2 | 0.00453 | 0.67 | 1.2 | 0.0 |
| 5 | 0.00439 | 0.64 | 1.32 | 0.0 |
| 10 | 0.00199 | 0.67 | 1.7 | -0.48 |
| 20 | 0.000238 | 0.65 | 2.28 | -0.56 |

#### FLAVELL_PILBARA_2000 growth

| Area-km² | Q50/Q20 | Q100/Q20 |
| --- | --- | --- |
| 0.1 | 1.66 | 2.44 |
| 1.0 | 1.72 | 2.61 |
| 10.0 | 1.78 | 2.75 |
| 100.0 | 1.83 | 2.87 |
| 1000.0 | 1.88 | 3.03 |
| 10000.0 | 1.93 | 3.2 |
| 100000.0 | 2.0 | 3.42 |

#### FLAVELL_PILBARA_2006 growth

| Area-km² | Q50/Q20 | Q100/Q20 |
| --- | --- | --- |
| 0.1 | 1.69 | 2.54 |
| 1.0 | 1.7 | 2.58 |
| 10.0 | 1.72 | 2.62 |
| 100.0 | 1.73 | 2.65 |
| 1000.0 | 1.74 | 2.69 |
| 10000.0 | 1.75 | 2.73 |
| 100000.0 | 1.77 | 2.76 |

#### Wheatbelt growth

| Area-km² | Q50/Q20 | Q100/Q20 |
| --- | --- | --- |
| 0.1 | 2.05 | 3.6 |
| 1.0 | 1.91 | 3.23 |
| 10.0 | 1.77 | 2.87 |
| 100.0 | 1.64 | 2.5 |
| 1000.0 | 1.5 | 2.13 |
| 10000.0 | 1.36 | 1.77 |
