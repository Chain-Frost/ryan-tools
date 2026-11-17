# QGIS batch drive-prefix replacement

- Status: Needs review; functional Windows acceptance passes, static tools blocked.
- Owner: ChatGPT / maintainer.
- Updated: 2026-11-17. Next review: 2026-11-24.
- Branch: `feat/qgis-batch-repath`; worktree `C:/Codex-local/ryan-tools-qgis-repath`.
- Scope: maintained standalone `ryan-scripts/other/replace_qgis_project_paths.py`;
  folder or selected QGS/QGZ files, optional recursion, independent target directory,
  editable defaults and CLI overrides, Q: to W: throughout XML, separate copies only.
- Validation: Windows Python 3.14.4 disposable smoke passes for forward/backslash
  and encoded/file URL paths, exact expected XML bytes, QGS companion/QGZ embedded
  QGD and unknown ZIP member/comment preservation, preview, selection, recursion,
  existing outputs, missing inputs/directory, corrupt ZIP and active QGD journal
  refusal. Original hashes unchanged. Syntax and piped-source CLI help pass.
  Repository documentation checker passes for all five changed Markdown files
  with `--links-only`; staged whitespace checks pass.
- Actual supplied P: project: read-only preview succeeds, 279 matching prefixes;
  no project copy written and no referenced data accessed.
- Environment limitation: endpoint control blocks Ruff, Pyright's Node and WSL
  with WinError 5. Direct Python script reads on the new local worktree silently
  return empty source; `cmd /c type ... | python - ...` executes the actual source
  and was used for CLI smoke. Do not credit blocked static checks as passing.
- The identical script was also copied to the user's W: checkout as an untracked
  convenience copy. Direct `python ... --help` and the real-project preview both
  pass from W:, including opening/closing installed-package banners.
- Delivery: scoped local commit on the branch; no merge or release. Script remains
  repository-only and is not added to wheel or MCP. Optional banner uses installed
  ryan-tools when available; otherwise no package dependency or build is needed.
- Next action: run Ruff format/lint and strict Pyright on the single new script
  on an endpoint allowing the tools, review, and optionally reopen a disposable
  output in QGIS. A maintainer can then integrate this branch. The existing
  QGIS comparison and other overdue work-register reviews remain separate.
