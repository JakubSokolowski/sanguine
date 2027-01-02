---
name: review
description: "Invariant-focused bug-hunting code review for Sanguine diffs and PRs. Use when reviewing a branch, PR, or diff, or before opening or updating a PR."
---

Run a fresh-context, invariant-focused code review against [REVIEW.md](../../../REVIEW.md).

## Steps

1. **Measure the diff:** Run `git diff --stat <base>..HEAD` (default `<base>`: `origin/main`).
   - If the diff exceeds ~25 files or ~3,000 changed lines (excluding pure renames and generated tables), split into disjoint subsystem slices (`Raft / WAL / Meta`, `Storage / Drives / Cluster / EC`, `HTTP / Authz / Domain / Lint`, `Sim / Bench`) plus one short cross-boundary pass.
2. **Dispatch fresh, read-only, cross-model reviewer(s):**
   - Launch a fresh read-only reviewer on a different provider/model than the implementer when available.
   - Use this minimal prompt verbatim (add the optional `Slice:` line only when sliced) so the reviewer inspects the diff cold, without framing bias or redundant full-gate runs:
     ```text
     Read REVIEW.md and perform a read-only, invariant-focused bug-hunting code review of `git diff <base>..HEAD` (plus any untracked new files in scope).
     Slice: <file list, omit line if unsliced>
     Do not edit files and do not run `--verify` (run at most targeted tests needed to confirm a specific suspected bug).
     For every finding, cite severity (`Critical` / `High` / `Medium` / `Low`), `file:line`, the concrete reachable failure path, and a Find -> Verify confirmation against actual source. End with `APPROVE` or `REQUEST CHANGES`.
     ```
   - For **re-checks (Round 2+)**, checkpoint the fix commit and diff only `<prev-reviewed-sha>..HEAD` (never re-open the full `<base>..HEAD` diff):
     ```text
     Read REVIEW.md and perform a read-only re-check of `git diff <prev-reviewed-sha>..HEAD` against the prior findings below.
     Prior findings to verify: <IDs/locations>
     Do not edit files and do not run `--verify`.
     Verify each prior finding is fixed and report only new regressions introduced in `<prev-reviewed-sha>..HEAD` (record any pre-existing issue already on `<base>` as a non-blocking follow-up note rather than blocking). End with `APPROVE` or `REQUEST CHANGES`.
     ```
3. **Verify before fixing:**
   - Re-check every reported finding against actual source (and run targeted repros/tests for performance or behavioral claims) before applying fixes.
   - Cover every newly introduced conditional branch in a fix commit with both positive and negative tests before dispatching the Round 2 re-check.
   - If a finding is a recurring mechanical pattern, graduate it to `apps/lint` or a test rather than expanding `REVIEW.md`.
4. **Bound the loop and close on final `HEAD`:**
   - Cap autonomous review-fix cycles at **2 rounds** (Round 1 full review → fix → Round 2 fix-only re-check; allow a single Round 3 re-check only if Round 2 catches a genuine regression introduced by the Round 1 fix).
   - If `REQUEST CHANGES` remains after the cap, stop looping and report the remaining items (separating regressions from pre-existing follow-ups) to the user for a decision.
   - Before opening or updating a PR, the latest `APPROVE` verdict must cover the exact `HEAD` diff (any post-review edit to production, lint, or `apps/sim` code requires a re-check within the cap above before pushing/opening the PR).
