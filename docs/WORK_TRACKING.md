# Tracking ongoing work

Keep the smallest useful set of records. Do not duplicate issue and PR history in Markdown session logs.

| Location | Responsibility |
| --- | --- |
| [GitHub issues](https://github.com/Chain-Frost/ryan-tools/issues) | Outstanding scope, acceptance gates, decisions needed, ownership and next action. |
| Pull requests | Implementation, exact revision, review, validation and delivery history. |
| [Active work register](work/README.md) | One short row per substantial ongoing front, linked to its owning issue or useful local handoff. Not an exhaustive issue inventory. |
| Local work records | Optional reusable handoff, technical investigation or reproducible evidence that benefits from version control. |
| Canonical/local documentation and tests | Lasting behaviour, engineering methodology, validation vectors and source provenance. |
| [Documentation index](README.md) | Links to repository-owned Markdown that is still retained. |

## Routing work after the package split

Look up the implementation in the [compatibility map](../repo-scripts/migration/compatibility-map.tsv).
Use the implementation repository for a single-package change. Transfer an existing issue with its history
when ownership moves. Link the new address from active trackers and preserve older evidence links.
Keep installed workflows and cross-package acceptance in Ryan Tools. Link a focused owner issue only
when the package has concrete work to do. A merged implementation can still require project evidence.

## Starting, reviewing and handing off

1. Consult the register, current issues/PRs and relevant local evidence. Recheck current branch, commit, validation
   and ownership before acting on a previous handoff. A row is not authorization to start unrelated work.
2. Use an existing issue or PR rather than creating a second status record. Register a substantial multi-session
   or cross-project front when coordination needs it; small fixes need no register entry.
3. Record actual delivery state, evidence (commands, environment, date, result and commit), remaining acceptance,
   blocker and a concrete next action on the owning issue/PR. Separate synthetic, hosted, installed and native
   application acceptance. A merged implementation does not close an outstanding engineering qualification.
4. If a local handoff is genuinely useful, link it from the issue and documentation index. Keep it focused on
   technical evidence, reproducibility and exact remaining procedure, not repeated session narration.
5. Re-read shared register/index sections before editing and preserve concurrent updates or unrelated work.

Every active row has a status, owner (or Unassigned), Updated date, Next review date and next action. Use ISO dates;
normally review planned, active or needs-review work within 14 days. Use a justified date or dependency trigger for
blocked/deferred work. Mention due items without restarting them, and do not advance dates just because a file was read.
An active row does not imply an agent is currently running. This is session-driven, not an automated reminder service.

## Completion and retention

- When the scoped work and required validation are complete, record the closeout on its issue/PR, remove the active
  row, and retire redundant local plans and progress logs. Do not maintain a permanent closed-work table.
- Preserve unique engineering specifications, reference data, source provenance, validation evidence, recovery
  procedures, scheduled compatibility notices and outstanding native handoffs in a suitable canonical document,
  fixture or focused evidence record. Link replacements before deleting superseded files; use commit-pinned links
  when an exact historical baseline is still relevant.
- Git history and merged PRs retain the historical implementation. Routine completed planning material does not need
  a second archive in the current tree. Do not treat deleting a progress record as passing a test, closing an issue,
  removing a compatibility safeguard or authorizing deletion of external sources.
- Separate outstanding acceptance into the owning issue or active row; avoid keeping completed software work open
  solely because a different upstream project or optional future enhancement exists.

## Validation

Run `python repo-scripts/check_work_register.py` to validate all open-row dates and shape, and compare summaries of
existing local records that opt in using `<!-- check-work-register -->`. New local evidence files do not need to
duplicate status fields from the register. Existing opted-in records must agree until their duplicated summary is
retired. Run `python repo-scripts/check_documentation.py` and explicit `--links-only` checks for touched documentation.
The checks do not validate live issue state; reconcile that against GitHub when reviewing a front.
