# Outlet rock-protection lookup data

These CSV files transcribe the Excel tables used by `260709_Skyway Options.xlsx`:

- `agrd05b_figure_3_17.csv` comes from the `Working` sheet table `AGRD05B_Fig3.17` (`K3:P45`). The source figure is
  **Figure 3.17: Minimum rock size and length of apron for a multi-pipe outlet** in *AGRD 05B (2023)*. The figure is
  attributed to Catchments and Creeks (2011).
- `rock_classes.csv` comes from the `Working` sheet table `Rock_Class` (`S4:V12`).

For a multi-pipe outlet, `culvert_diameter_m` is the diameter of one pipe, not the combined outlet width. For example,
use `1.2 m` for an outlet comprising two 1200 mm pipes. The figure describes the apron length as a minimum recommended
length and notes that it does not account for outlet jetting effects.

## Scope limitation

The CSV and `multi_pipe_outlet_rock_protection()` implement only the multi-pipe outlet figure used by the workbook. AGRD
05B (2023) contains a separate, curved design chart for a single pipe in a bank. That single-pipe chart has not been
digitised here and must not be evaluated using the multi-pipe lookup.

Velocity bands preserve the workbook formula's boundary convention: the lower bound is exclusive and the upper bound
is inclusive. For example, a velocity of exactly `1.3 m/s` remains in the band ending at `1.3 m/s`.

The source workbook has an apparent typo in `Working!K15`: it records diameter `1.5 m`, although the row continues the
`1.2 m` sequence from rows 10–14 and duplicates the `1.5 m`, `4.5 < v <= 4.9 m/s` band at row 21. The CSV corrects
`Working!K15` to `1.2 m`, completing the otherwise regular `1.2 m` sequence.

## Review the selected band

Use `review_multi_pipe_outlet(1.2, 4.9, pipe_count=2)` from
`ryan_library.functions.rock_protection` to retain the per-pipe diameter,
velocity, controlling interval, source and selected class. At this speed the
corrected row controls. Use the existing lookup for the result alone when
the multi-pipe configuration has already been confirmed.

The separate `review_mrwa_rock_slope_protection` function in
`ryan_library.functions.floodway.mrwa_protection` reports the legacy MRWA
2006 Table 5.1 batter-velocity interval. A shared edge selects the higher
class there. Exactly 6.4 m/s remains tabulated. Higher speeds return a
special-design status without a tabulated thickness. Retain the zone and
governing event from the floodway assessment with the result.

## Evidence for a design review

[Austroads AGRD05B-23, edition 1.2](https://austroads.gov.au/publications/road-design/agrd05b)
is the publication cited by the workbook. The bundled lookup is a secondary transcription.
The K15 correction is an interpretation of the worksheet. Confirm the velocity breaks,
apron lengths and corrected row against a permitted copy of the printed figure before
claiming independent source agreement. The rock class schedule is a separate workbook choice.

The [outlet checks](../../../tests/test_rock_protection.py) distinguish three claims.

| Evidence | Check | Interpretation |
| --- | --- | --- |
| V1 | `test_multi_pipe_outlet_rock_class_matches_workbook_examples` | Four retained workbook results check compatibility. |
| V1 | `test_transcribed_outlet_transitions` | Check all 42 intervals at the upper edge and just inside both ends, including the corrected interval. Reject the next representable speed above each diameter's ceiling. |
| V2 arithmetic only | `test_declared_units_preserve_band_and_provenance` | 900 mm / 1000 = 0.9 m and 10.44 km/h / 3.6 = 2.9 m/s. At this inclusive upper edge the nominal size is 200 mm. |

The review API requires the pipe count. It offers no interpolation or extrapolation override.
For sizing, select the first class whose rounded size meets the nominal threshold.
For example, a 500 mm requirement selects the 500 mm rounded class with 550 mm actual
size. A 600 mm requirement advances to 700 mm. Compare class and table nodes exactly.
An epsilon could move an observation into a different band. The adjacent-float tests
check implementation boundaries and imply no such precision for field measurements.

### Differences from a later published table

A comparison with [Catchments and Creeks, Use of Rock in Waterway Engineering,
version 7 (February 2024), pp. 43–46](https://catchmentsandcreeks.com.au/wp-content/uploads/2024/04/Use-of-Rock-in-Waterway-Engineering-print.pdf#page=45)
found differences that can change a selection. This is a separate publication.
Its discussion on page 43 anticipates differences between graphs and tables.

Compare the first 12 velocity rows in Tables 3.2–3.5 for pipe diameters 0.9,
1.2, 1.5, 1.8, 2.1 and 2.4 m. Use two pipes and compare nominal size in mm
before class selection and minimum length in pipe diameters. The 2.4 m case
at 4.75 m/s is outside the workbook. Of the 71 comparable nodes, 61 agree
exactly on both quantities. Seven differ on length alone, two on size alone
and one on both. At 4.5 m/s the workbook selects 500 mm for diameters 0.9,
1.2 and 1.5 m while the later table gives 600 mm. At 2.4 m diameter and
1 m/s the workbook gives three diameters and the later table gives four.

Treat this as a discrepancy record. Confirm the governing reference,
installation and jetting conditions before adopting a size or length.
[Source review #631](https://github.com/Chain-Frost/ryan-tools/issues/631)
lists the affected nodes and required checks.
