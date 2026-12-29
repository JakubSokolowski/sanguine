# Savescum Blood SUT SDK (`sdk/blood`)

Native Blood (`0.0.25+`; upgrade Sanguine's pinned `0.0.19` toolchain when adopting) SUT assertion SDK implementing [Savescum Assertions v2](../../docs/sdk-wire-protocol.md), designed for Blood systems with a pure functional core (`caps: []`) and imperative server/runtime layer (such as **Sanguine**).

## Capabilities & Boundary

- **Zero-cost no-op outside Savescum guests:** an atomic-int startup check short-circuits all assertions and `buggify` calls without syscalls or allocations when neither `/run/savescum/sdk.sock` nor `/dev/savescum` exists.
- **SUT-only surface:** exposes `define`, `always`, `always_or_unreachable`, `always_lte`, `always_gte`, `always_some`, `sometimes`, `sometimes_all`, `sometimes_gte`, `sometimes_lte`, `reachable`, `unreachable`, `buggify`, and `explore`. Never touches `/dev/savescum-choice` and never emits `setup_complete`.
- **Pure core compatibility (`caps: []`):** pure packages like `sanguine-core` and `sanguine-raft` can construct `savescum.AssertEvent` values with zero capabilities, while `sanguine-server` flushes them through `savescum.flush_events(events)` over `/run/savescum/sdk.sock`.

## Usage in Sanguine

1. Add `savescum` to your `workspace.blood` / `package.blood` dependencies.
2. Register startup definitions in `sanguine-server`:
   ```blood
   let commit_inv = savescum.define(savescum.AssertionDef {
       id: "sanguine_raft_commit_monotonic",
       kind: .Always,
       title: "Raft commit index never regresses",
       description: "Each Raft group's commit_index is monotonically non-decreasing across restarts.",
       loc: savescum.SourceLoc.new("sanguine-raft/node.blood", 412u32, "RaftNode.advance_commit"),
       tags: ["raft", "durability"],
   })
   ```
3. Check invariants on hot paths or flush pure-core `AssertEvent` batches:
   ```blood
   commit_inv.check(
       next_commit >= prev_commit,
       "commit_index regressed after WAL replay",
       savescum.SourceLoc.new("sanguine-raft/node.blood", 418u32, "RaftNode.advance_commit"),
   )
   ```

## Running Tests

```bash
cd sdk/blood && BLOOD_TOOLCHAIN=local blood test
```
