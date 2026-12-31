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

See the [Austroads drainage sources](../../../docs/ENGINEERING_CALCULATION_STANDARD.md#austroads-drainage-sources)
for the hydrology, outfall and tailwater checks that precede outlet sizing.

[Austroads AGRD05B-23, edition 1.2](https://austroads.gov.au/publications/road-design/agrd05b)
is the publication cited by the workbook. The bundled lookup is a secondary transcription.
The K15 correction and rock class schedule remain workbook decisions.

### Direct check of Part 5B Figure 3.17

Use §3.13, printed pp. 96–99. Figure 3.17 is on printed p. 99 (PDF page 109).
The example in §3.15.2 uses Figure 3.15 for a single pipe. Its tailwater adjustment
does not verify the multi-pipe calculation.

We compared the 72 probes defined below against the original multi-pipe chart and
the public review API. Of 71 comparable points, all 71 agree on the minimum length
and 68 agree on nominal size. At 4.50 m/s for 0.9, 1.2 and 1.5 m pipes the chart
indicates **600 mm** and the CSV returns **500 mm**. Both adjacent bands give 5D.
At 2.4 m and 4.75 m/s the probe is above the last plotted size band and the API
refuses it. The eight length differences below concern the separate published
tables. They are absent in this comparison with the Austroads chart.

The chart covers 36 of the 42 upper edges. Its horizontal axis ends at 2500 mm,
leaving all six 2.7 m entries outside the figure. The 1.2 m probe at 4.75 m/s
supports the result of the K15 interpretation. It cannot establish the intended
worksheet cell or the exact endpoints. See [#631](https://github.com/Chain-Frost/ryan-tools/issues/631)
for the reading method, uncertainty and pending design decision. Do not treat the
digitised bands as exact published limits.

Review the receiving channel and jet exposure independently. Section 3.13 relates
doubling the multi-pipe length to the objective of minimising downstream scour.
It also addresses apron width and depth, restricted channel width and alternative
energy dissipation. The lookup does not evaluate those conditions. In particular,
the returned thickness comes from the project class schedule and requires a
separate check against the adopted rock and grading.

### Workbook regression checks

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

### Differences from published tables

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

### What changes at the disputed points?

[Catchments and Creeks, Rock Sizing for Multi-Pipe & Culvert Outlets,
version 3 (August 2017), Tables 2–5, pp. 4–5](https://catchmentsandcreeks.com.au/docs/Rock-Sizing-For-Culvert-Outlets.pdf#page=4)
gives the same size and length as the 2024 tables at all 72 sampled points.
Both are from the same publisher. The same table values were available before the 2023 guide.
Neither comparison verifies the original figure or the workbook formulas.

- **Size.** For 0.9, 1.2 and 1.5 m pipes the workbook transcription includes
  exactly 4.5 m/s in the 500 mm band. Moving just above that edge changes
  the nominal size to 600 mm. Under the bundled class schedule this changes
  1/4 Tonne to 1/2 Tonne, actual d50 from 550 to 700 mm and thickness from
  1.00 to 1.25 m. Length remains five diameters. This is a sensitivity
  check, not a recommendation to increase the input velocity.
- **Length.** For all eight disputed lengths the 2017 graph agrees with
  the CSV, while the tables in that same fact sheet differ.
  The 0.9 m case at 4.5 m/s lies on a size boundary, but both bands give
  5D. The other seven are inside bands. Changing the equality rule
  cannot resolve these differences. At 2.4 m and 1 m/s compare
  3 × 2.4 = 7.2 m versus 4 × 2.4 = 9.6 m before any site adjustments.
- **Extent.** Figure 1 on p. 2 of the 2017 fact sheet ends at 2500 mm.
  All six 2.7 m bands lack coverage in that graph and the sampled tables.
  The packaged 2.7 m and 2.4 m bands are identical. Do not infer an
  extrapolation rule from this coincidence.

The 2017 graph places the 500/600 mm transition for the three smaller
sampled diameters near 4.45 m/s. A visual reading cannot establish the
exact decimal boundary or the equality rule. See [#631](https://github.com/Chain-Frost/ryan-tools/issues/631) for the
reading method. Check rock shape and grading separately. The lookup has no
rounded-rock adjustment and does not model tailwater or jetting. The
fact sheet discusses rock shape on p. 1 and jetting in the notes to
Tables 4–5. Resolve those conditions before using a minimum length.

### Why the three size differences occur

The [Australian Water School review, slides 49 and 55–56](https://awschool.com.au/content/uploads/AWS-Riprap-Sizing.pdf#page=49)
traces the origin of the outlet charts. The following check reconstructs a published comparator.
It does not replace the workbook lookup or establish an Austroads correction.

Use G.M. Witheridge, [Background to Rock Sizing and Rock Roughness Equations, October 2023,
version 1](https://catchmentsandcreeks.com.au/wp-content/uploads/2023/10/Background-to-Rock-Sizing-and-Rock-Roughness-Equations-screen.pdf#page=48),
pp. 23, 29, 32, 48–52 and 69. For each printed diameter and velocity, follow these steps.

1. Read the single-pipe size in mm from Tables 1.6.2–3. This check takes that table as input.
2. Evaluate low-turbulence Isbash (Eq. 3.39) for angular rock. With velocity `V` in m/s,
   use `I_mm = 1000 V² / (2 g K² (Sr − 1))`, with `g = 9.81 m/s²`, `K = 1.2` and `Sr = 2.4`.
3. Take the larger of the single-pipe size and `I_mm`, cap at one pipe diameter in mm,
   then round up to a multiple of 100 mm. Compare exactly with Tables 2.3.2–3 before
   applying any project class. This inferred order can yield a rounded size above the
   diameter. For example, a 525 mm cap can round to 600 mm.

At 4.5 m/s the single-pipe inputs for 900, 1200 and 1500 mm pipes are 400, 500 and 500 mm.
Isbash gives 511.96 mm, so all three round to **600 mm**. Solving for 500 mm gives
4.447 m/s. Rounding that break to one decimal and retaining the lower band at equality
would explain the CSV result. The original worksheet derivation remains unverified.

| Reconstruction | Exact size matches through 4.75 m/s |
| --- | ---: |
| Eq. 3.39, K = 1.2 | 168/168 |
| Modified trial on p. 48, K = 1.1 | 134/168 |
| Abbreviated coefficient 0.035 in Eq. 3.40 | 159/168 |

Keep full precision until binning. At 4 m/s the abbreviated equation gives exactly 400 mm
and the full equation gives 404.51 mm. For a 1200 mm pipe the single-pipe input is 400 mm,
so these yield different bins. Compare using exact arithmetic at such boundaries.

Across all 238 sizes the full equation reproduces 222. The 16 exceptions at 5.25–5.75 m/s
fall above every packaged band. A constant multiplier on velocity squared cannot fit all rows.
For a 900 mm pipe at 4.75 m/s, a 600 mm bin requires a multiplier at most 600/4.75² ≈ 26.59.
For a 2400 mm pipe at 5.25 m/s, a 900 mm bin requires more than 800/5.25² ≈ 29.02.
Both single-pipe inputs are below the respective target bins and neither diameter cap explains
the gap. See the [calculation replay](https://github.com/Chain-Frost/ryan-tools/issues/631#issuecomment-8241567993)
and [unresolved source questions](https://github.com/Chain-Frost/ryan-tools/issues/634).

### Why size cannot settle apron length

At 1 m/s, the 1800 and 2400 mm pipes both have a 200 mm tabulated size, yet the minimum
lengths differ (3D and 4D). Tables 1.5.4–5 and 2.3.4–5 agree at all 230 populated cells.
The stepped chart groups lengths by rock size. Its grouping accounts for all eight
disagreements with the tables. The size equation supplies no independent length rule.

Record the chosen source, rock shape, grading, tailwater and downstream exposure. The
p. 52 notes flag jetting above half the pipe diameter. Page 50 discusses submerged outlets
and separately considers doubling length where downstream bed scour must be minimised.
A longer apron alone may leave a downstream bank exposed to the jet. The lookup makes
none of these site decisions. Keep single-outlet, channel and floodway checks separate.
