---
name: review
description: "Adversarial code review for Sanguine diffs and PRs. Use when reviewing a branch, PR, or diff, or before opening or updating a PR."
---

Run a fresh-context adversarial review against [REVIEW.md](../../../REVIEW.md).

## Steps

1. **Measure the diff:** Run `git diff --stat <base>..HEAD` (default `<base>`: `origin/main`).
   - If the diff exceeds ~25 files or ~3,000 changed lines (excluding pure renames and generated tables), split into disjoint subsystem slices (`Raft / WAL / Meta`, `Storage / Drives / Cluster / EC`, `HTTP / Authz / Domain / Lint`, `Sim / Bench`) plus one short cross-boundary pass.
2. **Dispatch fresh, read-only, cross-model reviewer(s):**
   - Launch a fresh read-only reviewer on a different provider/model than the implementer when available.
   - Use this minimal prompt verbatim (add the optional `Slice:` line only when sliced) so the reviewer inspects the diff cold, without framing bias or redundant full-gate runs:
     ```text
     Read REVIEW.md and perform a read-only adversarial code review of `git diff <base>..HEAD` (plus any untracked new files in scope).
     Slice: <file list, omit line if unsliced>
     Do not edit files and do not run `--verify` (run at most targeted tests needed to confirm a specific suspected bug).
     For every finding, cite severity (`Critical` / `High` / `Medium` / `Low`), `file:line`, the concrete reachable failure path, and a Find -> Verify confirmation against actual source. End with `APPROVE` or `REQUEST CHANGES`.
     ```
   - For re-checks after fixes, pass only the updated `<base>..HEAD` (or `<prev-reviewed-sha>..HEAD`), the prior finding IDs/locations to re-verify, and `REVIEW.md`.
3. **Verify before fixing:**
   - Re-check every reported finding against actual source (and run targeted repros/tests for performance or behavioral claims) before applying fixes.
   - If a finding is a recurring mechanical pattern, graduate it to `apps/lint` or a test rather than expanding `REVIEW.md`.
4. **Close on the final `HEAD`:**
   - Before opening or updating a PR, the latest `APPROVE` verdict must cover the exact `HEAD` diff (any post-review edit to production, lint, or `apps/sim` code requires a re-check before pushing/opening the PR).
