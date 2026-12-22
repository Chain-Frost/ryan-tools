"""Match planned peak rows to explicit launch evidence before summary statistics."""

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from itertools import pairwise
from math import isfinite
from numbers import Real
from pathlib import Path

from pandas import DataFrame

from ..file_verification import hash_file, snapshot_file, snapshot_is_unchanged
from ..tlf_ensemble_inventory import log_finished


@dataclass(frozen=True, order=True)
class PeakKey:
    """One reporting obligation. Run ID includes event, scenario and variant."""

    run: str
    location: str
    quantity: str

    def __post_init__(self) -> None:
        for label in (self.run, self.location, self.quantity):
            if not label or label.strip() != label:
                msg = "Expected nonblank run, location and quantity"
                raise ValueError(msg)


@dataclass(frozen=True)
class Attempt:
    """One launch from a frozen run history, in increasing sequence per run."""

    run: str
    reference: str
    sequence: int
    log: Path
    exit_code: int | None


@dataclass(frozen=True)
class Receipt:
    """Result identified at production time, independently of the current scan."""

    attempt: str
    path: Path
    sha256: str


@dataclass(frozen=True)
class PopulationPlan:
    """Use the complete attempt history and one required row per unique peak key."""

    reference: str
    required: tuple[PeakKey, ...]
    attempts: tuple[Attempt, ...]
    receipts: tuple[Receipt, ...]

    def latest(self) -> dict[str, Attempt]:
        """Reject ambiguous attempt and requirement identities before selecting retries."""
        if not self.reference.strip() or not self.required or len(set(self.required)) != len(self.required):
            msg = "Supply a plan reference and a nonempty unique peak schedule"
            raise ValueError(msg)
        refs: set[str] = set()
        orders: set[tuple[str, int]] = set()
        logs: set[Path] = set()
        selected: dict[str, Attempt] = {}
        for attempt in self.attempts:
            key = (attempt.run, attempt.sequence)
            if (
                not attempt.reference.strip()
                or not attempt.run.strip()
                or attempt.reference in refs
                or type(attempt.sequence) is not int
                or attempt.sequence < 1
                or key in orders
                or attempt.log.absolute() in logs
            ):
                msg = "Ambiguous launch reference, sequence or log path"
                raise ValueError(msg)
            refs.add(attempt.reference)
            orders.add(key)
            logs.add(attempt.log.absolute())
            if attempt.run not in selected or attempt.sequence > selected[attempt.run].sequence:
                selected[attempt.run] = attempt
        return selected


def attempt_problem(attempt: Attempt | None) -> str | None:
    """Return the blocking reason for a selected launch or None for verified completion."""
    if attempt is None:
        return "No attempt"
    if type(attempt.exit_code) is not int or attempt.exit_code != 0:
        return "Failed or unverified exit"
    if attempt.log.name.casefold() != f"{attempt.run}.tlf".casefold():
        return "Log identity mismatch"
    try:
        if log_finished(attempt.log):
            return None
    except OSError:
        return "Unreadable log"
    return "No stable finish marker"


def _digest(path: Path) -> str | None:
    try:
        before = snapshot_file(path)
        digest = hash_file(path).hex()
        return digest if snapshot_is_unchanged(before) else None
    except OSError:
        return None


def _observed(peaks: DataFrame) -> dict[PeakKey, list[tuple[Path, object]]]:
    observed: dict[PeakKey, list[tuple[Path, object]]] = defaultdict(list)
    columns = ["internalName", "Location", "Type", "path", "AbsMax"]
    if not peaks.empty:
        if not peaks.columns.is_unique or not set(columns).issubset(peaks.columns):
            msg = f"Expected unique raw peak columns including {columns}"
            raise ValueError(msg)
        for run, location, quantity, source, value in peaks[columns].itertuples(index=False, name=None):
            observed[PeakKey(run, location, quantity)].append((Path(source).absolute(), value))
    return observed


def _check_result(
    path: Path, value: object, receipt: Receipt | None, attempt: Attempt | None, digests: dict[Path, str | None]
) -> list[str]:
    issues: list[str] = []
    if isinstance(value, bool) or not isinstance(value, Real) or not isfinite(value) or value < 0:
        issues.append("Invalid peak")
    if not receipt or not attempt or receipt.attempt != attempt.reference:
        issues.append("Missing or stale attempt link")
    if receipt is None:
        return issues
    if path not in digests:
        digests[path] = _digest(path)
    if digests[path] != receipt.sha256.lower():
        issues.append("Unverified result bytes")
    return issues


def population_table(plan: PopulationPlan, peaks: DataFrame) -> DataFrame:
    """Retain every expected and unexpected key, including an entirely missing cohort.

    Supply the raw aggregate and a complete launch ledger for the same scope.
    This checks file identity against archived receipts, not hydraulic fitness.
    """
    selected = plan.latest()
    problems = {run: attempt_problem(attempt) for run, attempt in selected.items()}
    evidence: dict[Path, Receipt] = {}
    for receipt in plan.receipts:
        path = receipt.path.absolute()
        if path in evidence:
            msg = "Ambiguous result path in receipts"
            raise ValueError(msg)
        evidence[path] = receipt
    observed = _observed(peaks)
    rows: list[dict[str, object]] = []
    required = set(plan.required)
    digests: dict[Path, str | None] = {}
    for key in sorted(required | observed.keys()):
        attempt = selected.get(key.run)
        problem = problems.get(key.run, "No attempt")
        reasons = [problem] if problem else []
        if key not in required:
            reasons.append("Unplanned result")
        entries = observed.get(key, [])
        if not entries:
            reasons.append("Missing result")
        elif len(entries) > 1:
            reasons.append("Duplicate result")
        for path, value in entries or [(None, None)]:
            issues = reasons.copy()
            receipt = evidence.get(path) if path else None
            if path:
                issues.extend(_check_result(path, value, receipt, attempt, digests))
            rows.append(
                {
                    "plan_ref": plan.reference,
                    "result_run": key.run,
                    "result_location": key.location,
                    "result_quantity": key.quantity,
                    "attempt_ref": attempt.reference if attempt else None,
                    "producer": receipt.attempt if receipt else None,
                    "evidence_ref": str(attempt.log) if attempt else None,
                    "exit_code": attempt.exit_code if attempt else None,
                    "expected_sha256": receipt.sha256 if receipt else None,
                    "locator": str(path) if path else None,
                    "sha256": digests.get(path) if path else None,
                    "review_status": "Hold" if issues else "Matched",
                    "reason": "; ".join(issues) or None,
                }
            )
    for run in sorted(selected.keys() - {key.run for key in required | observed.keys()}):
        rows.append(
            {
                **dict.fromkeys(rows[0]),
                "plan_ref": plan.reference,
                "result_run": run,
                "attempt_ref": selected[run].reference,
                "review_status": "Hold",
                "reason": "Unplanned launch",
            }
        )
    return DataFrame(rows, dtype=object)


def require_population(plan: PopulationPlan, peaks: DataFrame) -> None:
    """Prevent publication on any exception. Use population_table for the full ledger."""
    checks = population_table(plan, peaks)
    held = checks.loc[checks["review_status"].eq("Hold")]
    if not held.empty:
        row = held.iloc[0]
        msg = f"Population hold ({len(held)} rows): {row['result_run']} - {row['reason']}"
        raise ValueError(msg)


def event_order_table(
    plan: PopulationPlan,
    peaks: DataFrame,
    *,
    aep_percent: Mapping[str, float],
    scenario: str,
    duration_min: int,
    unit: str,
) -> DataFrame:
    """Screen adjacent AbsMax values in one independently scheduled design cohort.

    Supply one run per percent AEP for a single scenario, duration, location,
    quantity, variant and selection rule. Run names are opaque. Do not mix EY,
    ARI or individual temporal patterns with adopted design events. A reversal
    warrants investigation and never changes the original peak.
    """
    if not scenario.strip() or not unit.strip() or type(duration_min) is not int or duration_min <= 0:
        msg = "Supply scenario, unit and positive integer duration in minutes"
        raise ValueError(msg)
    keys = {key.run: key for key in plan.required}
    if (
        len(keys) < 2
        or len(keys) != len(plan.required)
        or len({(key.location, key.quantity) for key in plan.required}) != 1
        or keys.keys() != aep_percent.keys()
    ):
        msg = "Expected one location and quantity with at least two runs and exactly one AEP per planned run"
        raise ValueError(msg)
    if any(type(p) not in (int, float) or not 0 < p <= 100 for p in aep_percent.values()):
        msg = "Expected numeric AEP percentages in (0, 100]"
        raise ValueError(msg)
    if len(set(aep_percent.values())) != len(keys):
        msg = "Duplicate AEP within design cohort"
        raise ValueError(msg)
    require_population(plan, peaks)
    values = dict(zip(peaks["internalName"].tolist(), peaks["AbsMax"].tolist(), strict=True))
    rows: list[dict[str, object]] = []
    for frequent, rare in pairwise(sorted(keys, key=aep_percent.__getitem__, reverse=True)):
        first, second = values[frequent], values[rare]
        rows.append(
            {
                "plan_ref": plan.reference,
                "result_scenario": scenario,
                "duration_min": duration_min,
                "result_location": keys[frequent].location,
                "result_quantity": keys[frequent].quantity,
                "result_unit": unit,
                "frequent_run": frequent,
                "rare_run": rare,
                "frequent_aep_pct": aep_percent[frequent],
                "rare_aep_pct": aep_percent[rare],
                "frequent_peak": first,
                "rare_peak": second,
                "peak_change": second - first,
                "event_order": "Reversal" if second < first else "Tie" if second == first else "Increase",
            }
        )
    return DataFrame(rows, dtype=object)
