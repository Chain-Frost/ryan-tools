"""Disposable, paired installed-wheel consumer validation; never update production pins."""

import base64
import csv
import hashlib
import importlib.metadata as metadata
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import zipfile

CONSUMER = "3090d040f2a4c10159080039d49069bb7ebb6c1a"
CANDIDATE = "61a732196c7ee55c582e00f6a8948bfff7c63497"
BASELINE = "0121101650fd8e931af8d09cadb23bd43f6fefbd"
BASE_DIGEST = "b223a803d5c900b85c50855fc18128855dde016ac60e191de63043b440538fc3"
BASE_BYTES = 978_076
WHEEL_NAME = "pytuflow-1.3.1-py3-none-any.whl"
FIXTURES = "b7fca6986abb870564452c6ed8f886461e2e8a10"
ROOT = Path.cwd()
PARSER = ROOT.parent / "pytuflow-candidate"
EVIDENCE = Path(os.environ["RUNNER_TEMP"]) / "pytuflow-consumer"
EVIDENCE.mkdir(exist_ok=True)
TESTS = [
    "tests/functions/tuflow/test_pytuflow_compatibility.py",
    "tests/functions/tuflow/test_run_progress.py",
    "tests/functions/tuflow/test_command_plan.py",
    "tests/orchestrators/tuflow/test_input_preflight.py",
    "tests/orchestrators/tuflow/test_command_preflight.py",
    "tests/orchestrators/tuflow/test_command_preflight_real.py",
    "tests/orchestrators/tuflow/test_advisory_run_progress.py",
    "tests/functions/hydrology/test_nested_storm_pytuflow.py",
    "tests/repo_scripts/test_install_latest_wheel.py",
    "tests/repo_scripts/test_ci_gis_bootstrap.py",
    "tests/repo_scripts/test_vendor_pytuflow_wheel.py",
    "tests/orchestrators/tuflow/test_example_models_real.py",
]


def run(*args, cwd=ROOT, **kwargs):
    print(">", subprocess.list2cmdline([str(a) for a in args]), flush=True)
    return subprocess.run([str(a) for a in args], cwd=cwd, check=True, **kwargs)


def git_sha(path):
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=path, text=True).strip()


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def checked_replace(path, old, new):
    text = path.read_text(encoding="utf-8")
    assert text.count(old) == 1, (path, old)
    path.write_text(text.replace(old, new), encoding="utf-8")


def build_candidate():
    assert git_sha(PARSER) == CANDIDATE
    assert not subprocess.check_output(["git", "status", "--porcelain"], cwd=PARSER, text=True).strip()
    target = ROOT / "repo-scripts" / "wheels" / "pytuflow" / CANDIDATE
    target.mkdir(parents=True)
    run(sys.executable, "-m", "pip", "wheel", "--no-deps", "--no-cache-dir", "--no-build-isolation",
        "--wheel-dir", target, PARSER)
    wheel = target / WHEEL_NAME
    with zipfile.ZipFile(wheel) as archive:
        assert archive.testzip() is None
        members = [n for n in archive.namelist() if n.startswith("pytuflow/") and not n.endswith("/")]
        assert "pytuflow/py.typed" in members
        for name in members:
            # Compare to Git's exact source bytes, not the Windows checkout's possible CRLF conversion.
            committed = subprocess.check_output(["git", "show", f"{CANDIDATE}:{name}"], cwd=PARSER)
            packed = archive.read(name)
            assert packed == committed or packed.replace(b"\r\n", b"\n") == committed.replace(b"\r\n", b"\n"), name
        record = next(n for n in archive.namelist() if n.endswith(".dist-info/RECORD"))
        for name, checksum, length in csv.reader(io.StringIO(archive.read(record).decode())):
            if checksum:
                content = archive.read(name)
                assert int(length) == len(content), name
                assert checksum == "sha256=" + base64.urlsafe_b64encode(hashlib.sha256(content).digest()).decode().rstrip("="), name
    sha, size = digest(wheel), wheel.stat().st_size
    receipt = {"consumer": CONSUMER, "candidate": CANDIDATE, "baseline": BASELINE,
               "fixture_commit": FIXTURES, "wheel_sha256": sha, "wheel_bytes": size,
               "verified_package_members": len(members), "python": sys.version,
               "baseline_sha256": BASE_DIGEST, "baseline_bytes": BASE_BYTES}
    (EVIDENCE / "provenance.json").write_text(json.dumps(receipt, indent=2))
    print("Candidate provenance:", json.dumps(receipt), flush=True)
    return wheel, sha, size


def stage_candidate(wheel, sha, size):
    vendor = ROOT / "repo-scripts/vendor_pytuflow_wheel.py"
    checked_replace(vendor, f'SOURCE_COMMIT = "{BASELINE}"', f'SOURCE_COMMIT = "{CANDIDATE}"')
    checked_replace(vendor, f'WHEEL_SHA256 = "{BASE_DIGEST}"', f'WHEEL_SHA256 = "{sha}"')
    checked_replace(vendor, "WHEEL_BYTES = 978_076", f"WHEEL_BYTES = {size}")
    requirement = ROOT / "repo-scripts/pytuflow-requirement.txt"
    checked_replace(requirement, BASELINE, CANDIDATE)
    checked_replace(ROOT / "tests/orchestrators/tuflow/test_example_models_real.py",
                    f'accepted_sha = "{BASE_DIGEST}"', f'accepted_sha = "{sha}"')
    checked_replace(ROOT / "tests/repo_scripts/test_vendor_pytuflow_wheel.py",
                    "assert vendor.WHEEL_PATH.stat().st_size == 978_076",
                    f"assert vendor.WHEEL_PATH.stat().st_size == {size}")
    checked_replace(ROOT / "tests/repo_scripts/test_install_latest_wheel.py",
                    f'assert "{BASELINE}" in output', f'assert "{CANDIDATE}" in output')
    changed = set(subprocess.check_output(["git", "diff", "--name-only"], text=True).splitlines())
    assert changed == {"repo-scripts/vendor_pytuflow_wheel.py", "repo-scripts/pytuflow-requirement.txt",
                       "tests/orchestrators/tuflow/test_example_models_real.py",
                       "tests/repo_scripts/test_vendor_pytuflow_wheel.py",
                       "tests/repo_scripts/test_install_latest_wheel.py"}, changed
    (EVIDENCE / "temporary-pin-diff.txt").write_bytes(subprocess.check_output(["git", "diff"]))
    # Keep the real vendor verifier, with only its immutable identity constants updated.
    run(sys.executable, "repo-scripts/vendor_pytuflow_wheel.py", "--stage", wheel)
    run(sys.executable, "-m", "pip", "install", "--force-reinstall", "--no-deps", wheel)


def verify_installed_members(wheel):
    dist = metadata.distribution("pytuflow")
    assert dist.version == "1.3.1"
    with zipfile.ZipFile(wheel) as archive:
        names = [n for n in archive.namelist() if n.startswith("pytuflow/") and not n.endswith("/")]
        for name in names:
            assert Path(dist.locate_file(name)).read_bytes() == archive.read(name), name
    run(sys.executable, "repo-scripts/vendor_pytuflow_wheel.py", "--installed")
    run(sys.executable, "-c", "from ryan_library.functions.tuflow.pytuflow_compatibility import require_validation_api; print(require_validation_api().diagnostic.message)")
    print("Verified installed package members:", len(names), flush=True)


def run_tests(label):
    report = EVIDENCE / label
    report.mkdir()
    env = dict(os.environ, GITHUB_SHA=CONSUMER, TUFLOW_EXAMPLE_REPORT_DIR=str(report))
    with (report / "pip-freeze.txt").open("w") as f:
        run(sys.executable, "-m", "pip", "freeze", stdout=f)
    # Use one disposable pytest root for both executions so path inventories compare directly.
    args = [sys.executable, "-m", "pytest", "-q", "-ra", "--tb=short",
            f"--basetemp={EVIDENCE / 'pytest-temp'}", f"--junitxml={report / 'junit.xml'}", *TESTS]
    print(f"=== {label} consumer tests ===", flush=True)
    result = subprocess.run(args, cwd=ROOT, env=env, check=False)
    print(f"{label} exit status: {result.returncode}", flush=True)
    return result.returncode


def compare_public():
    a = json.loads((EVIDENCE / "baseline/results.json").read_text(encoding="utf-8"))
    b = json.loads((EVIDENCE / "candidate/results.json").read_text(encoding="utf-8"))
    for report in (a, b):
        assert report["consumer_revision"] == CONSUMER
        assert (report["tcfs"], report["runs"], report["passed_tcfs"], report["passed_runs"]) == (161, 174, 161, 174)
        assert not report["unexpected_failures"]
    assert a["archive_sha256"] == b["archive_sha256"]
    assert a["results"] == b["results"], "Public model result/provenance inventories differ"
    print("All 161 public model records / 174 run selections and checked-path inventories are identical.", flush=True)


def main():
    assert git_sha(ROOT) == CONSUMER
    assert git_sha(ROOT / "tests/test_data") == FIXTURES
    accepted = ROOT / "repo-scripts" / "wheels" / "pytuflow" / BASELINE / WHEEL_NAME
    assert digest(accepted) == BASE_DIGEST
    verify_installed_members(accepted)
    wheel, sha, size = build_candidate()
    baseline_status = run_tests("baseline")
    stage_candidate(wheel, sha, size)
    verify_installed_members(wheel)
    candidate_status = run_tests("candidate")
    print("Paired test exit codes:", baseline_status, candidate_status, flush=True)
    assert baseline_status == candidate_status == 0
    compare_public()


if __name__ == "__main__":
    main()
