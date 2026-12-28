# Review temporary floodway CI exclusions

| Field | Value |
| --- | --- |
| Status | Restored and extended |
| Owner | Unassigned |
| Created | 2026-10-16 |
| Updated | 2026-12-21 |
| Next review | On a change to solver support or roadway sweep logic |
| Baseline | main 42a7511; CI changes merged through PR #125 |

## Mixed crossing and automatic lower probe, 2026-12-21

[Ryan Culverts #58](https://github.com/Chain-Frost/ryan-culverts/pull/58) resolves the M1 driving head
at very low flow. [#59](https://github.com/Chain-Frost/ryan-culverts/pull/59) recovers the shallow jump
bracket. [#61](https://github.com/Chain-Frost/ryan-culverts/pull/61) balances the two lowest pipes
directly when the relief box and roadway are dry. Version `26.12.21.4` is the first published wheel containing all three.

The copied floodway wrapper uses the example project, zone B and the 20% AEP event at 3.5 m³/s.
The default lower probe is 3.5e-6 m³/s. The output contains one event and 21 sweep states with no AEP
assigned to the latter. A second regression exercises the automatic lower probe for the 600 mm
floodway below the stage gap. Its overtopping onset is approximately 0.42778422 m³/s.

[Ryan Culverts #50](https://github.com/Chain-Frost/ryan-culverts/issues/50) retains the physical
control question. A successful forward balance does not qualify an inverse capacity. Keep the
unsupported 0.45 m³/s total flow and the unresolved mixed-flow regressions.

## Sweep behaviour and CI restoration, 2026-12-21

The general suite now includes both sweep regressions. The search reuses the overtopping result,
honours an explicit minimum throughout the search, and avoids scanning 128 states for submergence
when the fixed tailwater is at or below the lowest crest. A rating boundary still needs a scan.
The two tests took about 5.3 and 1.3 seconds locally on Linux Python 3.12 with the candidate wheel.
These measurements are separate from the historical hosted times.

Use the sweep bounds to describe the flow range being assessed. The first active point in a bounded
search can be the supplied lower limit. It does not establish the onset below that limit. Sweep
results have no assigned AEP and use the downstream boundary supplied by the base scenario.
A sampled sweep cannot certify every intermediate discharge.

An unresolved solver status or failed probe stops the assessment before a new envelope is written.
Inspect the reported crossing, scenario, discharge, warning codes or original solver exception.
An existing report can still belong to an earlier run. A run with zero sweep points assesses only
the listed scenarios and does not establish the governing interior demand.

For the 600 mm relief pipe at tailwater 9.5 m, the supported test spans 0.4 to 0.4375075625 m³/s.
[Ryan Culverts #55](https://github.com/Chain-Frost/ryan-culverts/pull/55) recovers the balanced upper
case. Ryan Tools now requires ryan-culverts 26.12.21.1 or newer for this support. A requested 0.45 m³/s has no supported allocation across the trial stage gap. The original
8 m³/s sweep encounters unresolved mixed flow during the onset search and now tests explicit refusal.
The 6 to 8 m³/s bounded sweep succeeds and does not probe the mixed-flow range. No tolerance was relaxed.

The focused floodway suite passed 91 tests against the #55 candidate. Native hydraulic qualification
and [control transitions](https://github.com/Chain-Frost/ryan-culverts/issues/50) remain separate.
Near-zero trials can fail at the [tailwater boundary](https://github.com/Chain-Frost/ryan-culverts/issues/56)
or [hydraulic jump](https://github.com/Chain-Frost/ryan-culverts/issues/57).
Do not silently advance past an unsupported discharge.

## Historical scope, October 2026

The user requested temporarily disabling the two slowest floodway sweep tests in hosted CI.
Both remain available in local pytest runs. All other hosted floodway tests remain selected.
The exclusions are the two explicit `--deselect` arguments in `.github/workflows/ci.yml`:

- `tests/floodway/test_sweep.py` — `test_discharge_sweep_detects_overtopping_and_retains_non_aep_interior_states`
- `tests/floodway/test_sweep.py` — `test_discharge_sweep_honours_explicit_minimum_bound`

Their earlier hosted durations were approximately 42 and 37 seconds in run 38757984295.
No hydraulic implementation or expectations were weakened to improve CI time.

## Next action and completion

At the next session on/after 2026-10-22, or earlier if the user requests it, assess safe
test/runtime improvements or restore these two tests by removing the explicit exclusions.
Run the affected sweep tests and verify restored hosted coverage before closing this front.
The review date is a session-driven reminder; it does not schedule an automatic action.

## Delivery

The exclusions are merged and published as part of the completed
[CI/release work](2026-10-15-ci-validation.md). This bounded follow-up record and its
index/register links are local uncommitted documentation; no implementation work is selected.

## Reconciliation, 2026-11-10

Both named exclusions remain in the current checkout of `.github/workflows/ci.yml`. This follow-up is still deferred;
the merged floodway implementation does not restore this coverage. No sweep tests were run or CI settings changed.
Next action remains a separately selected runtime/coverage review; delivery statements above are historical.
