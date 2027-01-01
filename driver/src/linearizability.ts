export type RegisterOpKind = "put" | "delete" | "cas_create" | "cas_update" | "get";

export type RegisterOpOutcome = "ok" | "precondition_failed" | "indeterminate" | "fail";

export interface RegisterHistoryOp {
  id: number;
  clientId: string;
  kind: RegisterOpKind;
  outcome: RegisterOpOutcome;
  value?: string;
  expectedValue?: string | null;
  observedValue?: string | null;
  invokeNs: number;
  completeNs: number;
}

export interface LinearizabilityOptions {
  initialValue?: string | null;
  maxSteps?: number;
}

export type LinearizabilityResult =
  | {
      kind: "ok";
      order: number[];
      steps: number;
      checkedOps: number;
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
const DEFAULT_MAX_SEARCH_STEPS = 50_000;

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

function filterActiveHistoryOps(rawOps: readonly RegisterHistoryOp[]): RegisterHistoryOp[] {
  const active: RegisterHistoryOp[] = [];
  for (const op of rawOps) {
    if (op.outcome === "fail") continue;
    if (op.outcome === "indeterminate" && op.kind === "get") continue;
    active.push(op);
  }
  return active;
}

function countCompletedOps(active: readonly RegisterHistoryOp[]): number {
  let completedOps = 0;
  for (const op of active) {
    if (op.outcome !== "indeterminate") {
      completedOps += 1;
    }
  }
  return completedOps;
}

function collectKnownWriteValues(
  initialValue: string | null,
  active: readonly RegisterHistoryOp[]
): Set<string> {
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
  return knownValues;
}

function findPhantomObservedRead(
  active: readonly RegisterHistoryOp[],
  knownValues: ReadonlySet<string>
): { opId: number; value: string } | null {
  for (const op of active) {
    if (op.kind === "get" && op.outcome === "ok") {
      const observed = op.observedValue ?? null;
      if (observed !== null && !knownValues.has(observed)) {
        return { opId: op.id, value: observed };
      }
    }
  }
  return null;
}

function effectiveCompletionNs(op: RegisterHistoryOp): number {
  return op.outcome === "indeterminate" ? Number.POSITIVE_INFINITY : op.completeNs;
}

function compareByCompletionThenInvoke(a: RegisterHistoryOp, b: RegisterHistoryOp): number {
  const aEnd = effectiveCompletionNs(a);
  const bEnd = effectiveCompletionNs(b);
  if (aEnd !== bEnd) return aEnd < bEnd ? -1 : 1;
  return a.invokeNs - b.invokeNs;
}

function buildHappensBeforeMasks(active: readonly RegisterHistoryOp[]): Int32Array {
  const count = active.length;
  const happensBeforeMasks = new Int32Array(count);
  for (let i = 0; i < count; i++) {
    let mask = 0;
    const invokeNs = active[i]!.invokeNs;
    for (let j = 0; j < count; j++) {
      if (i === j) continue;
      const priorOp = active[j]!;
      if (priorOp.outcome !== "indeterminate" && priorOp.completeNs < invokeNs) {
        mask |= 1 << j;
      }
    }
    happensBeforeMasks[i] = mask;
  }
  return happensBeforeMasks;
}

function buildStateIdMap(knownValues: ReadonlySet<string>): Map<string | null, number> {
  const stateToId = new Map<string | null, number>();
  stateToId.set(null, 0);
  let nextStateId = 1;
  for (const value of knownValues) {
    stateToId.set(value, nextStateId++);
  }
  return stateToId;
}

export function checkRegisterLinearizability(
  rawOps: readonly RegisterHistoryOp[],
  options: LinearizabilityOptions = {}
): LinearizabilityResult {
  const initialValue = options.initialValue ?? null;
  const maxSteps = options.maxSteps ?? DEFAULT_MAX_SEARCH_STEPS;

  const active = filterActiveHistoryOps(rawOps);
  const completedOps = countCompletedOps(active);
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

  const knownValues = collectKnownWriteValues(initialValue, active);
  const phantomRead = findPhantomObservedRead(active, knownValues);
  if (phantomRead !== null) {
    return {
      kind: "violation",
      reason: `GET op ${phantomRead.opId} observed phantom value '${phantomRead.value}' never written in history`,
      steps: 1,
      checkedOps: active.length,
      completedOps,
    };
  }

  active.sort(compareByCompletionThenInvoke);

  const count = active.length;
  let completedMask = 0;
  for (let i = 0; i < count; i++) {
    if (active[i]!.outcome !== "indeterminate") {
      completedMask |= 1 << i;
    }
  }

  const happensBeforeMasks = buildHappensBeforeMasks(active);
  const stateToId = buildStateIdMap(knownValues);

  const visited = new Set<string>();
  const order: number[] = [];
  let steps = 0;
  let budgetHit = false;

  function searchLinearization(linearizedMask: number, state: string | null): boolean {
    if ((linearizedMask & completedMask) === completedMask) {
      return true;
    }
    if (steps >= maxSteps) {
      budgetHit = true;
      return false;
    }
    steps += 1;

    const memoKey = `${linearizedMask}:${stateToId.get(state) ?? -1}`;
    if (visited.has(memoKey)) {
      return false;
    }
    visited.add(memoKey);

    for (let i = 0; i < count; i++) {
      const bit = 1 << i;
      if ((linearizedMask & bit) !== 0) continue;
      const happensBeforeSatisfied =
        (linearizedMask & happensBeforeMasks[i]!) === happensBeforeMasks[i]!;
      if (!happensBeforeSatisfied) continue;

      const op = active[i]!;
      const transition = stepRegister(state, op);
      if (!transition.valid) continue;

      order.push(op.id);
      if (searchLinearization(linearizedMask | bit, transition.nextState)) {
        return true;
      }
      order.pop();
      if (budgetHit) return false;
    }

    return false;
  }

  if (searchLinearization(0, initialValue)) {
    return { kind: "ok", order, steps, checkedOps: count, completedOps };
  }
  if (budgetHit) {
    return {
      kind: "budget_exceeded",
      reason: `linearizability search exceeded ${maxSteps} steps on ${count} active ops`,
      steps,
      checkedOps: count,
      completedOps,
    };
  }
  return {
    kind: "violation",
    reason: `no valid linearization exists for ${count} active ops (possible stale read, read-inversion, or CAS conflict)`,
    steps,
    checkedOps: count,
    completedOps,
  };
}

export function isLinearizabilityCoverageVerified(
  result: LinearizabilityResult,
  minCompletedOps = 6
): boolean {
  return result.kind === "ok" && result.completedOps >= minCompletedOps;
}
