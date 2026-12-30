---
name: review
description: "Adversarial code review for Sanguine diffs and PRs. Use when reviewing a branch, PR, or diff, or before opening a PR."
---

Run a fresh-context adversarial review against [REVIEW.md](../../../REVIEW.md).

## Steps

1. **Measure the diff:** Run `git diff --stat <base>..HEAD` (default `<base>`: `origin/main`).
   - If the diff exceeds ~25 files or ~3,000 changed lines (excluding pure renames and generated tables), split into disjoint subsystem slices (`Raft / WAL / Meta`, `Storage / Drives / Cluster / EC`, `HTTP / Authz / Domain / Lint`) plus a final cross-boundary pass.
2. **Dispatch fresh, read-only, cross-model reviewer(s):**
   - Never self-review in the implementing session. Launch a read-only reviewer on a different provider/model than the implementer when available.
   - Pass only: the commit/diff range, the slice file list (if sliced), and `REVIEW.md`. Omit PR descriptions, commit rationale, and "all tests passed" summaries to prevent framing bias.
3. **Require verified structured verdicts:**
   - Every finding must include severity (`Critical` / `High` / `Medium` / `Low`), `file:line`, the concrete reachable failure path, and a Find → Verify confirmation against actual source code.
   - Verdict must be `APPROVE` or `REQUEST CHANGES`.
4. **Verify before fixing:**
   - Re-check every reported finding against actual code (and run targeted repros/tests for performance or behavioral claims) before applying fixes.
   - If a finding represents a mechanical pattern that recurred, add a check to `apps/lint` or a test rather than expanding `REVIEW.md`.
