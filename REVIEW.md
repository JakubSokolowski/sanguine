# Sanguine Code Review Rubric

Read this only when reviewing a diff or preparing a PR. Skip anything already enforced by CI and `sanguine-lint` (types, strict `blood lint`, naming glossary, architecture DAG, shell-script ban, formatting).

## Invariant Questions

1. **Proof & state-machine binding:** Which production decision constructs each proof (`DurableStep`, `ReadPermit`, `SecuredWrite`, `DrainedUploadBody`, `StagedMap`), and what prevents stale, mismatched, or forged consumption? On error or failed seeding/recovery, does the state machine leave `.Serving` and fail closed rather than retaining poisoned state?
2. **Fail-closed durability & operator intent:** Under crash, torn write, EIO, `SyncMode.Stable` failure, leadership loss, or partial multi-shard failure, does the code fail closed without clearing operator offline pins, unlinking quarantined segments, or diverging silently?
3. **Production-path test & oracle fidelity:** Do unit tests and `apps/sim` scenarios run the same production codecs and decision helpers as `apps/server` (never parallel test-only paths), derive oracle state strictly from committed/applied commands, and prove a targeted mutation fails?
4. **Hot-path Blood ownership & perf claims:** Do enum/buffer transfers, mutex scopes, or repeated SHA-256/CRC32C passes allocate or copy proportionally to payload size or concurrency? Performance PRs must show per-change before/after counters or ablations, never bundled attributions.
5. **Boundary-only validation & fail-fast internals:** Are external inputs parsed once at the owning boundary (HTTP/SigV4, wire RPC, disk/I/O, config) and trusted as typed/proof values inward? Flag internal helpers that redundantly revalidate preconditions already guaranteed by callers or types, swallow errors into silent fallbacks, or add speculative guards for unreachable states.
6. **Signature cohesion & idiomatic Blood bundling:** Prefer 1–3 arguments by reusing cohesive domain types (`*Ref` for `@derive(Copy)` borrowed bundles, `*Context` strictly for request-scoped data, `*Options`/`*Config` for choices/settings, `*State` for owned `mut` lifecycles, `*Start`/`*Job` for cross-`fork`/channel payloads). Reject one-off parameter bags added solely to dodge arity caps, keep distinct safety authorities (such as `read_peers` vs voter quorum peers, `GcState` vs `GcReadiness`, and `RuntimeRef`'s 2-field cap) separate, and use struct fields directly instead of shim-unpacking boilerplate (`let x = s.x`).

## Scope, Slicing & Precision

- **Slice large diffs upfront:** If a diff exceeds ~25 files or ~3,000 changed lines (excluding pure renames and generated tables), split Round 1 into disjoint subsystem slices (`Raft / WAL / Meta`, `Storage / Drives / Cluster / EC`, `HTTP / Authz / Domain / Lint`) plus one short cross-boundary pass over callers, persistence, recovery, and wire contracts.
- **Find → Verify:** Every finding must cite `file:line`, trace a concrete reachable failure path (not a hypothetical edge case already prevented by callers or types), and be re-verified against actual source before reporting. Drop unverifiable speculation, pre-existing issues outside the diff, and out-of-scope refactors.
- **Nit cap:** At most 3 non-blocking nits per review.
- **Graduate, don't accumulate:** Any defect class caught twice belongs in `apps/lint` or a test — delete it from this file once enforced mechanically.
