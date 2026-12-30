# Sanguine TigerStyle Charter

Priority order: **Safety > Performance > Developer Experience**. Zero technical debt and no legacy on-disk/wire compat shims.

Adapted from TigerBeetle's `TIGER_STYLE.md`, NASA/JPL's *Power of 10*, and TigerBeetle's `src/stdx` / `src/testing/marks.zig` / `src/tidy.zig` / `vsr.fatal` architecture for Blood and Savescum Assertions v2.

## The 10 Rules

1. **Types first.** Use Blood `where` refinement types, exhaustive `match`, `linear struct` proofs (`DurableStep`, `ReadPermit`, `SecuredWrite`, `SweepPermit`), `caps: []` pure cores, and refined `const` static asserts before adding runtime checks.
2. **Errors are not assertions.** Untrusted external, disk, and environmental faults (S3 HTTP/XML/SigV4, peer RPC framing, `EIO`, `ENOSPC`, bit-rot, corrupt WAL/meta, poisoned group `DiskMetaStore`) are typed errors handled once at the owning boundary — triggering repair, isolating the affected Raft group (`fail_closed_meta_kv`), or exiting cleanly with a discrete `FatalReason` code for unrecoverable process limits. Never `assert` on untrusted or disk-derived inputs.
3. **Assert what types cannot say:** relations across time (monotonic terms/indices), across components (Raft ↔ `DiskMetaStore` ↔ `PackStore`), and between memory and disk. Split compound assertions (`assert a; assert b`) and write implications as `if a { assert b }`. Never clamp, default, or silently continue on a violated programmer invariant.
4. **Emit, then crash.** On a true programmer invariant failure in `apps/server` (production or Savescum guests), synchronously emit the structured Savescum v2 event + DWARF call stack first (when active) plus stderr, then hard-crash (`assert false`) to downgrade silent corruption into a recoverable liveness fault. In `apps/sim` (`verify.simulate`), drain `EventSink` failures into `verify.Check.fail` so `verify.breaks` mutation gates record exact verdicts.
5. **Check before the irreversible step:** persist, dispatch, unlink, seal, strip, acknowledge.
6. **Safety checks run in every build.** Production checks are O(1) and zero-allocation (`@budget(max_heap_allocs: 0)` on the pass fast path); expensive O(log)/full-state scans run in Savescum and `apps/sim`.
7. **One catalog, direct storage ownership.** Every Savescum assertion is an exhaustive `enum` variant owning its ID, kind, and guidance (`.def()`, `.next()`, `AssertEvent.from_def`). One atomic property per assertion. Storage libraries (`libs/store/*`, `libs/erasure`) assert O(1) internal invariants directly and record `BoundLte`/`BoundGte` margins and `Sometimes`/`Reachable`/`BitsAll` marks using pure `savescum` (`caps: []`, zero FFI; `allow_ffi: true` stays exclusive to `apps/server`).
8. **Prove the check works.** Every safety invariant runs in `apps/sim` with a `verify.breaks` mutation proving a broken production decision fails it; every conditional invariant has a `Reachable`/`Sometimes` witness so campaigns never pass vacuously. Keep `savescum.buggify` strictly on legal scheduling/pressure paths — never inject semantic corruption via `buggify`.
9. **Bound everything:** zero direct recursion, explicit bounds on loops, queues, channels, retries, scans, and buffers using named unit-suffixed constants (`_BYTES`, `_MS`, `_COUNT`). Reserve byte budgets before allocating.
10. **Lint facts, review judgment.** Like TigerBeetle's `src/tidy.zig`, enforce mechanical facts in `apps/lint` + `architecture.json` with shrink-only, reasoned baselines and stale-exemption failures. Prefer concise, self-contained functions (using push-`if`s-up / push-`for`s-down when a split clarifies control flow), without imposing a mechanical line-count cap when a self-contained function makes sense. Leave semantic judgments (function length, assertion density, pair coverage, "why" comments) to review and the Savescum assertion matrix.

## Anti-Cargo-Cult Boundaries

- Do **not** impose a mechanical function-length cap or artificially split self-contained functions or exhaustive command tables (such as `State.apply`) when splitting scatters control flow.
- Do **not** pad trivial getters/wrappers with tautological assertions to hit a numeric "assertions per function" quota.
- Do **not** force zero heap allocation after startup for variable-size S3 HTTP/XML/metadata payloads — enforce bounded pre-allocation budgets instead.
- Do **not** rename existing identifiers against `naming-glossary.json` (`_BYTES`/`_COUNT` trailing suffixes) or Blood's Lexicon (`.len()`).
