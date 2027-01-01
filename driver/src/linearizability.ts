/**
 * Exact Wing-Gong backtracking linearizability checker for a
 * single-key unversioned S3 register with unique write value tokens.
 *
 * Semantics modeled faithfully for S3:
 * - `put(value)`: unconditionally sets register to `value` on `ok`.
 * - `delete()`: unconditionally sets register to `null` on `ok` (S3 DELETE is
 *   idempotent and returns 204 even when the key was already absent).
 * - `cas_create(value)` (`PutObject If-None-Match: *`):
 *     - `ok`: valid iff register is `null`; transitions to `value`.
 *     - `precondition_failed` (412): valid iff register is non-`null`; state unchanged.
 * - `cas_update(expectedValue, value)` (`PutObject If-Match: <etag>`):
 *     - `ok`: valid iff register equals `expectedValue`; transitions to `value`.
 *     - `precondition_failed` (412): valid iff register !== `expectedValue`; state unchanged.
 * - `get()`:
 *     - `ok`: valid iff register equals `observedValue` (`string | null`); state unchanged.
 * - `indeterminate` mutating ops (timeout / TCP RST / 5xx): treated as open-ended
 *   (`completeNs = +Infinity`) and optional — they may linearize at any eligible step
 *   `>= invokeNs` (with their precondition satisfied) OR never take effect at all.
 * - `fail` (definite 4xx rejection like 400 / 403-skew) and `indeterminate` reads
 *   have no register effect and are filtered out before search.
 */

export type RegisterOpKind = "put" | "delete" | "cas_create" | "cas_update" | "get";

export type RegisterOpOutcome = "ok" | "precondition_failed" | "indeterminate" | "fail";

export interface RegisterHistoryOp {
  id: number;
  clientId: string;
  kind: RegisterOpKind;
  outcome: RegisterOpOutcome;
  /** Value written by `put`, `cas_create`, or `cas_update`. */
  value?: string;
  /** Expected prior value for `cas_update` (`If-Match`). */
  expectedValue?: string | null;
  /** Value observed by `get` (`null` means HTTP 404). */
  observedValue?: string | null;
  /** Monotonic invocation timestamp (`Bun.nanoseconds()`). */
  invokeNs: number;
  /** Monotonic completion timestamp (`Bun.nanoseconds()`). */
  completeNs: number;
}

export interface LinearizabilityOptions {
  /** Initial state of the register before any operation in `ops` (default `null`). */
  initialValue?: string | null;
  /** Hard search step cap to bound CPU cost inside simulation slices (default `50_000`). */
  maxSteps?: number;
}

export type LinearizabilityResult =
  | {
      kind: "ok";
      /** Operation IDs in one valid linearization order. */
      order: number[];
      steps: number;
      checkedOps: number;
      /** Count of non-indeterminate operations in `active` that were constrained by the check. */
      completedOps: number;
    }
  | {
      kind: "violation";
      reason: string;
      steps: number;
      checkedOps: number;
      completedOps: number;
    }
  | {
      kind: "budget_exceeded";
      reason: string;
      steps: number;
      checkedOps: number;
      completedOps: number;
    };

const MAX_BITMASK_OPS = 24;

function stepRegister(
  state: string | null,
  op: RegisterHistoryOp
): { valid: boolean; nextState: string | null } {
  switch (op.kind) {
    case "get": {
      const obs = op.observedValue ?? null;
      return { valid: state === obs, nextState: state };
    }
    case "put": {
      if (op.value === undefined) {
        return { valid: false, nextState: state };
      }
      return { valid: true, nextState: op.value };
    }
    case "delete": {
      return { valid: true, nextState: null };
    }
    case "cas_create": {
      if (op.outcome === "precondition_failed") {
        return { valid: state !== null, nextState: state };
      }
      if (op.value === undefined) {
        return { valid: false, nextState: state };
      }
      if (state !== null) {
        return { valid: false, nextState: state };
      }
      return { valid: true, nextState: op.value };
    }
    case "cas_update": {
      const expected = op.expectedValue ?? null;
      if (op.outcome === "precondition_failed") {
        return { valid: state !== expected, nextState: state };
      }
      if (op.value === undefined) {
        return { valid: false, nextState: state };
      }
      if (state !== expected) {
        return { valid: false, nextState: state };
      }
      return { valid: true, nextState: op.value };
    }
  }
}

export function checkRegisterLinearizability(
  rawOps: readonly RegisterHistoryOp[],
  options: LinearizabilityOptions = {}
): LinearizabilityResult {
  const initialValue = options.initialValue ?? null;
  const maxSteps = options.maxSteps ?? 50_000;

  // Drop definite 4xx rejections (`fail`) and indeterminate reads (they cannot mutate state
  // and produced no observation). Keep completed ops and indeterminate mutating ops.
  const active: RegisterHistoryOp[] = [];
  for (const op of rawOps) {
    if (op.outcome === "fail") continue;
    if (op.outcome === "indeterminate" && op.kind === "get") continue;
    active.push(op);
  }

  let completedOps = 0;
  for (const op of active) {
    if (op.outcome !== "indeterminate") {
      completedOps += 1;
    }
  }

  if (active.length === 0) {
    return { kind: "ok", order: [], steps: 0, checkedOps: 0, completedOps: 0 };
  }
  if (active.length > MAX_BITMASK_OPS) {
    return {
      kind: "budget_exceeded",
      reason: `history has ${active.length} active ops (cap=${MAX_BITMASK_OPS})`,
      steps: 0,
      checkedOps: active.length,
      completedOps,
    };
  }

  // Fast phantom-value sanity check: every non-null observed GET value must come from
  // either `initialValue` or some write in `active`.
  const knownValues = new Set<string>();
  if (initialValue !== null) knownValues.add(initialValue);
  for (const op of active) {
    if (
      (op.kind === "put" || op.kind === "cas_create" || op.kind === "cas_update") &&
      op.outcome !== "precondition_failed" &&
      op.value !== undefined
    ) {
      knownValues.add(op.value);
    }
  }
  for (const op of active) {
    if (op.kind === "get" && op.outcome === "ok") {
      const obs = op.observedValue ?? null;
      if (obs !== null && !knownValues.has(obs)) {
        return {
          kind: "violation",
          reason: `GET op ${op.id} observed phantom value '${obs}' never written in history`,
          steps: 1,
          checkedOps: active.length,
          completedOps,
        };
      }
    }
  }

  // Sort by completion time so earliest-completing ops are tried first (faster search).
  active.sort((a, b) => {
    const ca = a.outcome === "indeterminate" ? Number.POSITIVE_INFINITY : a.completeNs;
    const cb = b.outcome === "indeterminate" ? Number.POSITIVE_INFINITY : b.completeNs;
    if (ca !== cb) return ca - cb;
    return a.invokeNs - b.invokeNs;
  });

  const n = active.length;
  let completedMask = 0;
  for (let i = 0; i < n; i++) {
    if (active[i]!.outcome !== "indeterminate") {
      completedMask |= 1 << i;
    }
  }

  // Precompute real-time happens-before prerequisite bitmasks:
  // `prereqMask[i]` has bit `j` set iff completed op `j` finished strictly before op `i` started.
  const prereqMask = new Int32Array(n);
  for (let i = 0; i < n; i++) {
    let mask = 0;
    const invI = active[i]!.invokeNs;
    for (let j = 0; j < n; j++) {
      if (i === j) continue;
      const opJ = active[j]!;
      if (opJ.outcome !== "indeterminate" && opJ.completeNs < invI) {
        mask |= 1 << j;
      }
    }
    prereqMask[i] = mask;
  }

  // Map distinct register states (null + knownValues) to compact integers for fast memoization.
  const stateToId = new Map<string | null, number>();
  stateToId.set(null, 0);
  let nextStateId = 1;
  for (const v of knownValues) {
    stateToId.set(v, nextStateId++);
  }

  const visited = new Set<string>();
  const order: number[] = [];
  let steps = 0;
  let budgetHit = false;

  function dfs(linMask: number, state: string | null): boolean {
    if ((linMask & completedMask) === completedMask) {
      return true;
    }
    if (steps >= maxSteps) {
      budgetHit = true;
      return false;
    }
    steps += 1;

    const memoKey = `${linMask}:${stateToId.get(state) ?? -1}`;
    if (visited.has(memoKey)) {
      return false;
    }
    visited.add(memoKey);

    for (let i = 0; i < n; i++) {
      const bit = 1 << i;
      if ((linMask & bit) !== 0) continue;
      // Real-time constraint: every completed op `j` that finished before `i` started must
      // already be linearized.
      if ((linMask & prereqMask[i]!) !== prereqMask[i]!) continue;

      const op = active[i]!;
      const transition = stepRegister(state, op);
      if (!transition.valid) continue;

      order.push(op.id);
      if (dfs(linMask | bit, transition.nextState)) {
        return true;
      }
      order.pop();
      if (budgetHit) return false;
    }

    return false;
  }

  if (dfs(0, initialValue)) {
    return { kind: "ok", order, steps, checkedOps: n, completedOps };
  }
  if (budgetHit) {
    return {
      kind: "budget_exceeded",
      reason: `linearizability search exceeded ${maxSteps} steps on ${n} active ops`,
      steps,
      checkedOps: n,
      completedOps,
    };
  }
  return {
    kind: "violation",
    reason: `no valid linearization exists for ${n} active ops (possible stale read, read-inversion, or CAS conflict)`,
    steps,
    checkedOps: n,
    completedOps,
  };
}

export function isLinearizabilityCoverageVerified(
  result: LinearizabilityResult,
  minCompletedOps = 6
): boolean {
  return result.kind === "ok" && result.completedOps >= minCompletedOps;
}
