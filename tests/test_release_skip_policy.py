"""Tests for immutable commit markers and explicit PR release labels."""

import hashlib
import importlib.util
import io
import json
import shutil
import subprocess
import sys
import textwrap
import urllib.error
import urllib.request
from email.message import Message
from pathlib import Path

import pytest

_ROOT = Path(__file__).absolute().parents[1]
_SCRIPT = _ROOT / "repo-scripts" / "release_skip_policy.py"
_SPEC = importlib.util.spec_from_file_location("release_skip_policy", _SCRIPT)
assert _SPEC is not None
assert _SPEC.loader is not None
_policy = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_policy)


@pytest.mark.parametrize(
    ("labels", "message", "expected"),
    [
        ([], "feat: new hydraulic model (#17)", False),
        (["docs"], "docs: update files", False),
        (["skip-release"], "docs: update files", True),
        (["SKIP-RELEASE"], "docs: update files", True),
        (["skip_release"], "docs: update files", False),
        ([], "docs: change [skip release] (#18)", True),
        ([], "docs: change [SKIP RELEASE]", True),
        ([], "docs: change skip release", False),
        (["maintenance", "skip-release"], "fix: unrelated", True),
    ],
)
def test_release_opt_out(labels: list[str], message: str, *, expected: bool) -> None:
    assert _policy.should_skip_release(labels, message) is expected


@pytest.mark.parametrize(
    ("record", "decision"),
    [
        ({"labels": [], "commit_message": "feat: add feature"}, "publish"),
        ({"labels": ["skip-release"], "commit_message": "docs: update"}, "skip"),
        ({"labels": [], "commit_message": "docs: update [SKIP RELEASE]"}, "skip"),
    ],
)
def test_cli_release_decision(record: object, decision: str) -> None:
    result = subprocess.run(
        [sys.executable, str(_SCRIPT)], input=json.dumps(record), capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == decision


@pytest.mark.parametrize(
    "payload",
    [
        "not json",
        "[]",
        "{}",
        '{"labels": "skip-release", "commit_message": "change"}',
        '{"labels": [null], "commit_message": "change"}',
        '{"labels": [], "commit_message": null}',
    ],
)
def test_invalid_cli_input_cannot_authorize_publication(payload: str) -> None:
    result = subprocess.run([sys.executable, str(_SCRIPT)], input=payload, capture_output=True, text=True, check=False)
    assert result.returncode != 0
    assert result.stdout.strip() == ""


def test_all_release_workflows_are_merge_only() -> None:
    automatic = (_ROOT / ".github/workflows/auto-publish.yml").read_text(encoding="utf-8")
    publisher = (_ROOT / ".github/workflows/pypi-publish.yml").read_text(encoding="utf-8")
    assets = (_ROOT / ".github/workflows/sync-release-assets.yml").read_text(encoding="utf-8")
    for source in (automatic, publisher, assets):
        assert "\n  workflow_run:" in source
        assert "\n  schedule:" not in source
        assert "\n  workflow_dispatch:" not in source
        assert "\n  release:\n    types:" not in source
        assert "createWorkflowDispatch" not in source
    assert "workflows: [Python CI]" in automatic
    assert "workflows: [Release new verified main merges]" in publisher
    assert "workflows: [Publish to PyPI]" in assets
    assert "repo-scripts/release_skip_policy.py" in automatic
    assert automatic.index("repo-scripts/release_skip_policy.py") < automatic.index("const tags =")
    assert "pypa/gh-action-pypi-publish@release/v1" in publisher
    # Never publish a previously verified merge that was superseded
    # while its Windows distribution build was running.
    assert "Refuse superseded main merge immediately before upload" in publisher
    guard = publisher.index("Refuse superseded main merge immediately before upload")
    upload = publisher.index("Publish to PyPI using Trusted Publishing")
    assert guard < upload
    assert "mainRef.object.sha !== expected" in publisher[guard:upload]
    assert "tagRef.object.sha !== expected" in publisher[guard:upload]
    assert "RELEASE_SHA: ${{ needs.release.outputs.sha }}" in publisher[guard:upload]
    assert "pypi-publication-${{ github.run_attempt }}" in publisher
    assert "pypi-publication-${{ github.event.workflow_run.run_attempt }}" in assets
    assert "run-id: ${{ github.event.workflow_run.id }}" in assets


@pytest.mark.parametrize(
    ("case", "plan", "outcome"),
    [
        ("superseded", "skipped-superseded", "skipped-superseded"),
        ("first-eligible-after-rollout", "publish", "published"),
        ("opt-out", "skipped-opt-out", "skipped-opt-out"),
        ("rerun", "already-published", "already-published"),
    ],
)
def test_publisher_records_exact_outcome(tmp_path: Path, case: str, plan: str, outcome: str) -> None:
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is required to execute the embedded publisher scripts")

    publisher = (_ROOT / ".github/workflows/pypi-publish.yml").read_text(encoding="utf-8")
    plan_script = textwrap.dedent(publisher.split("          script: |\n", 1)[1].split("\n  build:", 1)[0])
    receipt_script = textwrap.dedent(
        publisher.split("  receipt:\n", 1)[1].split("          script: |\n", 1)[1].split("\n      - name:", 1)[0]
    )
    runner = r"""
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {caseName, planScript, receiptScript, expectedPlan} = JSON.parse(readFileSync(0, 'utf8'));
const source = caseName === 'superseded' ? 'first-merge' : 'second-merge';
const tag = 'v26.12.21.2';
const context = {
  repo: {owner: 'Chain-Frost', repo: 'ryan-tools'},
  payload: {workflow_run: {head_sha: source}},
};
const data = value => ({data: value});
const github = {
  paginate: (fn, options) => fn(options),
  rest: {
    git: {getRef: ({ref}) => data({object: {
      type: 'commit', sha: ref === 'heads/main' ? 'second-merge' : source,
    }})},
    pulls: {get: () => data({
      merged_at: 'yes', merge_commit_sha: source,
      labels: caseName === 'opt-out' ? [{name: 'skip-release'}] : [],
    })},
    repos: {
      listPullRequestsAssociatedWithCommit: () => [{
        number: 1, merged_at: 'yes', merge_commit_sha: source,
        base: {ref: 'main', repo: {full_name: 'Chain-Frost/ryan-tools'}},
      }],
      getCommit: () => data({commit: {message: 'Merge PR'}}),
      listTags: () => [{name: tag, commit: {sha: source}}],
      getReleaseByTag: () => data({draft: false, prerelease: false, published_at: 'yes', tag_name: tag}),
      compareCommits: () => data({status: 'identical'}),
      getContent: () => data({content: Buffer.from('[project]\nversion = "26.12.21.1"\n').toString('base64')}),
    },
  },
};
const fetch = async () => ({
  ok: true,
  json: async () => ({releases: caseName === 'rerun' ? {'26.12.21.2': []} : {'26.12.21.1': []}}),
});
const outputs = {};
const core = {info: () => {}, setOutput: (name, value) => {outputs[name] = value;}};
const AsyncFunction = Object.getPrototypeOf(async function() {}).constructor;
async function run() {
  await new AsyncFunction('github', 'context', 'core', 'fetch', planScript)(github, context, core, fetch);
  assert.equal(outputs.outcome, expectedPlan);
  assert.equal(outputs.publish, expectedPlan === 'publish' ? 'true' : 'false');
  const writeReceipt = new AsyncFunction('require', 'context', 'process', receiptScript);
  const env = {
    OUTCOME: outputs.outcome, PUBLISH_RESULT: 'skipped', RELEASE_TAG: outputs.tag, RELEASE_SHA: outputs.sha,
  };
  if (outputs.publish === 'true') {
    await assert.rejects(() => writeReceipt(require, context, {env}), /does not match/);
    env.PUBLISH_RESULT = 'success';
  }
  await writeReceipt(require, context, {env});
}
run().catch(error => { console.error(error); process.exitCode = 1; });
"""
    result = subprocess.run(
        [node, "-e", runner],
        cwd=tmp_path,
        input=json.dumps(
            {"caseName": case, "planScript": plan_script, "receiptScript": receipt_script, "expectedPlan": plan}
        ),
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    receipt = json.loads((tmp_path / "pypi-publication.json").read_text(encoding="utf-8"))
    assert receipt["outcome"] == outcome
    assert receipt["source_sha"] == ("first-merge" if case == "superseded" else "second-merge")
    assert receipt.get("tag") == ("v26.12.21.2" if outcome in {"published", "already-published"} else None)


@pytest.mark.parametrize(
    ("outcome", "case", "error", "uploads"),
    [
        ("skipped-superseded", "wrong-source", "", 0),
        ("skipped-opt-out", "", "", 0),
        ("published", "", "", 1),
        ("already-published", "", "", 1),
        ("already-published", "existing-match", "", 0),
        ("published", "missing-version", "no matching published PyPI version", 0),
        ("published", "missing-wheel", "no wheel distribution", 0),
        ("published", "bad-wheel", "wheel SHA256/size mismatch", 0),
        ("published", "existing-mismatch", "never overwrite an existing artifact", 0),
        ("published", "tag-moved", "lightweight tag for publisher source", 0),
        ("published", "wrong-source", "does not match workflow source SHA", 0),
        ("published", "missing-receipt", "pypi-publication.json", 0),
        ("unknown", "", "Unrecognized PyPI publication outcome", 0),
    ],
)
def test_asset_sync_requires_explicit_outcome_and_verified_wheel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str, case: str, error: str, uploads: int
) -> None:
    tag = "v26.12.21.2"
    name = "ryan_tools-26.12.21.2-py3-none-any.whl"
    contents = b"test wheel bytes"
    checksum = hashlib.sha256(contents).hexdigest()
    download_url = f"https://files.pythonhosted.org/packages/{name}"
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GITHUB_REPOSITORY", "Chain-Frost/ryan-tools")
    monkeypatch.setenv("PYPI_PROJECT", "ryan-tools")
    monkeypatch.setenv("TRIGGER_SHA", "merge")
    publication = tmp_path / "publication"
    publication.mkdir()
    if case != "missing-receipt":
        (publication / "pypi-publication.json").write_text(
            json.dumps({"source_sha": "other" if case == "wrong-source" else "merge", "tag": tag, "outcome": outcome}),
            encoding="utf-8",
        )
    gh_calls: list[list[str]] = []
    url_calls: list[str] = []

    def gh_run(args: list[str], **_options: object) -> subprocess.CompletedProcess[str]:
        gh_calls.append(args)
        if args[:3] == ["gh", "release", "upload"]:
            assert args[3:5] == [tag, name]
            assert Path(name).read_bytes() == contents
            return subprocess.CompletedProcess(args, 0)
        endpoint = args[-1].removeprefix("repos/Chain-Frost/ryan-tools/")
        response = {
            f"git/ref/tags/{tag}": {"object": {"type": "commit", "sha": "other" if case == "tag-moved" else "merge"}},
            "compare/merge...main": {"status": "ahead"},
            "commits/merge": {"parents": [{"sha": "parent"}]},
            "contents/.github/release-cutover.md?ref=parent": {},
            f"releases/tags/{tag}": {
                "draft": False,
                "prerelease": False,
                "tag_name": tag,
                "published_at": "yes",
                "target_commitish": "main",
                "assets": (
                    [{"name": name, "digest": f"sha256:{checksum if case == 'existing-match' else 'wrong'}"}]
                    if case.startswith("existing-")
                    else []
                ),
            },
        }[endpoint]
        return subprocess.CompletedProcess(args, 0, json.dumps(response), "")

    def urlopen(url: str, *, timeout: int) -> io.BytesIO:
        url_calls.append(url)
        if url == download_url:
            assert timeout == 60
            return io.BytesIO(b"wrong wheel bytes" if case == "bad-wheel" else contents)
        assert timeout == 30
        assert url == "https://pypi.org/pypi/ryan-tools/26.12.21.2/json"
        if case == "missing-version":
            raise urllib.error.HTTPError(url, 404, "Missing", Message(), None)
        record = {"filename": name, "url": download_url, "digests": {"sha256": checksum}, "size": len(contents)}
        registry = {"info": {"version": "26.12.21.2"}, "urls": [] if case == "missing-wheel" else [record]}
        return io.BytesIO(json.dumps(registry).encode())

    monkeypatch.setattr(subprocess, "run", gh_run)
    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    assets = (_ROOT / ".github/workflows/sync-release-assets.yml").read_text(encoding="utf-8")
    script = textwrap.dedent(assets.split("          python - <<'PY'\n", 1)[1].rsplit("          PY", 1)[0])
    compiled = compile(script, "sync-release-assets.yml", "exec")
    if error:
        error_type = FileNotFoundError if case == "missing-receipt" else ValueError
        with pytest.raises(error_type, match=error):
            exec(compiled, {})  # noqa: S102
    else:
        exec(compiled, {})  # noqa: S102

    assert sum(args[:3] == ["gh", "release", "upload"] for args in gh_calls) == uploads
    assert not Path(name).exists()
    if outcome.startswith("skipped-") or case in {"wrong-source", "missing-receipt"}:
        assert gh_calls == url_calls == []
