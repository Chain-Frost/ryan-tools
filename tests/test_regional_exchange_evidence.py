"""Independent arithmetic for two synthetic catchment-to-Pilbara exchanges.

The D8 grid supplies 10 rows by 4 contributing cells at 5 km per side, so
the area is 40 * 25 km². The nominated profile has 11 segments of 5 km.
Its linear rise gives an equal-area slope of 110 m / 55 km = 2 m/km.
The prescribed catchment centroid is 22.5° S, 118.5° E.

Flavell (2012), *Design flood estimation in Western Australia*, §4.1.4,
pp. 5-6, equations 1-7 and Table 3 identify the RFFP2000 inputs and
equations. https://doi.org/10.7158/W11-865.2012.16.1

Flavell's 7 September 2005 procedure reproduces these equations and the
1,000 km² factor in Table 1. See Appendix A of the VDM Consulting
hydrological study on PDF page 71 of the Town of Port Hedland document.
https://www.porthedland.wa.gov.au/documents/238/item-1111-scheme-amendment-52-section-76-request-document#page=71

The decimal calculation used 50 significant digits and the prescribed
numerical units, with latitude as positive degrees south. For equation 3,
A√S = 1000√2 and L²/A = 55²/1000 = 3.025. Substitution gives
Q10 = 2.36e-34 * (1000√2)^0.81 * 22.5^-15.24 * 118.5^26.28 * 3.025^-0.39
= 424.0361907847392 m³/s. Equation 4 gives 570.3091916748256 m³/s from
1.98e-23 * (1000√2)^0.79 * 22.5^-15.08 * 118.5^20.91. Equation 5 gives the
larger Q20 via Q10 * (13.21/8.74) * 1000^0.01. Equation 7 applies the
dimensionless table factor 3.03 directly to Q20 at this area knot.

The second exchange retains the centroid and uses 20 rows by 4 cells at
2.5 km per side, so A = 80 * 6.25 = 500 km². The profile rises 210 m in
21 segments, giving L = 52.5 km and S = 4 m/km. Equations 1-4 use
A√S = 1,000 and, for equations 1-3, L²/A = 5.5125. Equation 4 gives
433.7140816577320 m³/s, greater than equation 5's 407.5902663699109 m³/s.
At 500 km² the Table 3 log-area weight is w = log10(5). The log-log
ratios are 1.83^(1-w) * 1.88^w and 2.87^(1-w) * 3.03^w for equations
6 and 7. VDM Consulting Table 4.2 (PDF p. 57) corroborates the table nodes
and use of log-log interpolation. All targets use 50-digit decimal arithmetic.

Both checks are at source ARIs. Regional suitability, frequency-basis
interpretation, other methods and project use require separate evidence.
"""

import re

import pytest

from examples.engineering.catchment_to_regional_flow import main, run_exchange


def test_pilbara_exchange_matches_independent_arithmetic(capsys: pytest.CaptureFixture[str]) -> None:
    main()

    geometry, review_flows = capsys.readouterr().out.splitlines()
    assert geometry == "1,000 km², mainstream 55 km, equal-area slope 2 m/km"
    flows = re.fullmatch(r"CALCULATED_REVIEW: Q20 ([\d,.]+) m³/s, Q100 ([\d,.]+) m³/s", review_flows)
    assert flows is not None
    q20, q100 = (float(value.replace(",", "")) for value in flows.groups())

    # The CLI rounds each reported flow to 0.001 m³/s.
    assert q20 == pytest.approx(686.7431077394679, rel=0, abs=0.0005)
    assert q100 == pytest.approx(2080.8316164505877, rel=0, abs=0.0005)


def test_pilbara_exchange_selects_direct_q20_and_interpolates_off_knot() -> None:
    area_km2, length_km, slope_m_per_km, result = run_exchange(cell_size_m=2_500, contributing_rows=20)

    assert area_km2 == 500.0
    assert length_km == 52.5
    assert slope_m_per_km == pytest.approx(4.0, rel=0, abs=1e-12)
    assert result.status == "CALCULATED_REVIEW"
    assert result.blocked == {}
    assert result.trace["q20_selected_equation"] == 4
    # Allow for floating point CRS round-trip and power/log evaluation.
    assert result.flows == pytest.approx(
        {
            2: 62.96679840257156,
            5: 139.6533436356410,
            10: 253.4210693061863,
            20: 433.7140816577320,
            50: 808.7928184909260,
            100: 1292.8664463674847,
        },
        rel=1e-11,
        abs=0,
    )
