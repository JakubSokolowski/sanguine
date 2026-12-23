import { createHash } from "node:crypto";
import {
  CreateBucketCommand,
  DeleteBucketCommand,
  DeleteObjectCommand,
  GetObjectCommand,
  HeadBucketCommand,
  HeadObjectCommand,
  ListBucketsCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";

interface NodeTarget {
  index: number;
  nodeId: string;
  endpoint: string;
  client: S3Client;
}

type KeyValState =
  | { kind: "absent" }
  | { kind: "present"; seq: number; payload: string; etag: string; size: number };

interface KeyTracker {
  confirmed: KeyValState;
  /**
   * Revision-pinned states from ambiguous (timed-out / 503 / TCP-reset) writes or deletes
   * that may still commit out-of-band after the client stopped waiting.
   */
  indeterminate: Map<string, KeyValState>;
  everConfirmedPut: boolean;
}

const rawEndpoints =
  process.env.SANGUINE_ENDPOINTS ??
  "http://sanguine-1:9000,http://sanguine-2:9000,http://sanguine-3:9000";

const DRIVER_MAX_ROUNDS = Number(process.env.DRIVER_MAX_ROUNDS ?? "0");
const REQUEST_TIMEOUT_MS = Number(process.env.DRIVER_TIMEOUT_MS ?? "2500");

const DATA_BUCKET = "sanguine-data";
const EPHEM_BUCKET = "sanguine-ephem";
const KEY_SLOTS = 8;

const endpoints = rawEndpoints
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter((s) => s.length > 0);

if (endpoints.length === 0) {
  throw new Error("SANGUINE_ENDPOINTS must contain at least one endpoint");
}

function makeClient(endpoint: string): S3Client {
  return new S3Client({
    endpoint,
    region: "us-east-1",
    forcePathStyle: true,
    maxAttempts: 1,
    credentials: {
      accessKeyId: "sanguine-dev",
      secretAccessKey: "sanguine-dev-secret",
    },
    requestChecksumCalculation: "WHEN_REQUIRED",
    responseChecksumValidation: "WHEN_REQUIRED",
  });
}

const nodes: NodeTarget[] = endpoints.map((endpoint, idx) => ({
  index: idx + 1,
  nodeId: `sanguine-${idx + 1}`,
  endpoint,
  client: makeClient(endpoint),
}));

function abortSignal(timeoutMs = REQUEST_TIMEOUT_MS): AbortSignal {
  return AbortSignal.timeout(timeoutMs);
}

function httpStatusOf(err: unknown): number | undefined {
  if (typeof err === "object" && err !== null && "$metadata" in err) {
    const meta = (err as { $metadata?: { httpStatusCode?: number } }).$metadata;
    return meta?.httpStatusCode;
  }
  return undefined;
}

function errorNameOf(err: unknown): string {
  if (err instanceof Error) return err.name;
  return String(err);
}

function md5Etag(payload: string): string {
  const hex = createHash("md5").update(payload, "utf8").digest("hex");
  return `"${hex}"`;
}

function buildPayload(key: string, seq: number, repeat: number): string {
  const unit = `v${seq}:${key}`;
  const body = unit.repeat(repeat);
  const checksum = createHash("sha256").update(body, "utf8").digest("hex").slice(0, 16);
  return `SANG|${key}|${seq}|${body.length}|${checksum}|${body}|END`;
}

function verifyPayloadFraming(payload: string, expectedKey: string): boolean {
  if (!payload.startsWith("SANG|") || !payload.endsWith("|END")) {
    return false;
  }
  const inner = payload.slice(5, -4);
  const parts = inner.split("|");
  if (parts.length < 5) return false;
  const [key, seqRaw, lenRaw, checksum, ...rest] = parts;
  if (key !== expectedKey) return false;
  const body = rest.join("|");
  const expectedLen = Number(lenRaw);
  if (!Number.isFinite(expectedLen) || body.length !== expectedLen) return false;
  if (!/^\d+$/.test(seqRaw ?? "")) return false;
  const actualHash = createHash("sha256").update(body, "utf8").digest("hex").slice(0, 16);
  return actualHash === checksum;
}

function stateId(st: KeyValState): string {
  if (st.kind === "absent") return "absent";
  return `present:${st.seq}:${st.etag}`;
}

function isStateAllowed(tracker: KeyTracker, observed: KeyValState): boolean {
  if (stateId(tracker.confirmed) === stateId(observed)) {
    return true;
  }
  return tracker.indeterminate.has(stateId(observed));
}

function allowedSummary(tracker: KeyTracker): string[] {
  const out = [stateId(tracker.confirmed)];
  for (const id of tracker.indeterminate.keys()) {
    if (!out.includes(id)) out.push(id);
  }
  return out;
}

function assertAllowedHttpStatus(op: string, node: NodeTarget, status: number | undefined, err: unknown): void {
  if (status === undefined) return;
  // 503 ServiceUnavailable is expected during leader elections, minority partitions, or disk faults.
  // Unexpected 500/502/504 responses from S3 endpoints indicate an internal server bug.
  savescum.always("s3_no_unexpected_5xx", status < 500 || status === 503, {
    op,
    node: node.nodeId,
    status,
    error: errorNameOf(err),
  });
}

interface HealthzInfo {
  ok: boolean;
  role?: string;
  leaderId?: number | null;
  term?: number;
}

async function probeHealthz(node: NodeTarget): Promise<HealthzInfo> {
  try {
    const res = await fetch(`${node.endpoint}/healthz`, {
      method: "GET",
      headers: { connection: "close" },
      signal: abortSignal(800),
    });
    if (res.status !== 200) {
      savescum.always("healthz_no_5xx", res.status < 500, {
        node: node.nodeId,
        status: res.status,
      });
      return { ok: false };
    }
    const body = (await res.json()) as {
      status?: unknown;
      node_id?: unknown;
      role?: unknown;
      leader_id?: unknown;
      term?: unknown;
    };
    const valid =
      body.status === "ok" &&
      typeof body.node_id === "string" &&
      body.node_id.length > 0;
    savescum.always("healthz_response_valid", valid, {
      node: node.nodeId,
      body,
    });
    return {
      ok: valid,
      role: typeof body.role === "string" ? body.role : undefined,
      leaderId: typeof body.leader_id === "number" ? body.leader_id : null,
      term: typeof body.term === "number" ? body.term : undefined,
    };
  } catch {
    return { ok: false };
  }
}

async function waitForClusterReady(): Promise<void> {
  console.log(
    `driver: waiting for ${nodes.length} sanguine nodes & Raft leader: ${nodes
      .map((n) => n.endpoint)
      .join(", ")}`
  );
  for (let attempt = 1; attempt <= 300; attempt++) {
    const healths = await Promise.all(nodes.map((n) => probeHealthz(n)));
    const allOk = healths.every((h) => h.ok);
    const hasLeader = healths.some((h) => h.role === "Leader");
    if (allOk && hasLeader) {
      // Ensure primary data bucket exists and ListBuckets succeeds on all 3 nodes (verifying forwarding + ReadIndex).
      let bucketReady = false;
      try {
        await nodes[0]!.client.send(
          new CreateBucketCommand({ Bucket: DATA_BUCKET }),
          { abortSignal: abortSignal(1500) }
        );
        bucketReady = true;
      } catch (err) {
        if (httpStatusOf(err) === 409) {
          bucketReady = true;
        }
      }
      if (bucketReady) {
        // Seed a permanent sentinel object (outside Prefix "obj/") so DATA_BUCKET is provably
        // non-empty even if a delayed DeleteBucket(DATA_BUCKET) arrives when all obj/* keys are deleted.
        let sentinelReady = false;
        try {
          await nodes[0]!.client.send(
            new PutObjectCommand({
              Bucket: DATA_BUCKET,
              Key: "sentinel/keep.txt",
              Body: "sanguine-data-bucket-guard",
              ContentType: "text/plain",
            }),
            { abortSignal: abortSignal(1500) }
          );
          sentinelReady = true;
        } catch {
          sentinelReady = false;
        }
        const listChecks = sentinelReady
          ? await Promise.all(
              nodes.map(async (node) => {
                try {
                  const res = await node.client.send(new ListBucketsCommand({}), {
                    abortSignal: abortSignal(1500),
                  });
                  return (res.Buckets ?? []).some((b) => b.Name === DATA_BUCKET);
                } catch {
                  return false;
                }
              })
            )
          : [false];
        if (listChecks.every(Boolean)) {
          console.log(
            `driver: all ${nodes.length} nodes healthy, Raft elected, and ${DATA_BUCKET} replicated after attempt=${attempt}`
          );
          return;
        }
      }
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for 3-node sanguine Raft cluster to become ready");
}

// Per-key linearizable model with indeterminate-set tracking.
const keyTrackers = new Map<string, KeyTracker>();
const keyNames: string[] = [];
for (let i = 0; i < KEY_SLOTS; i++) {
  const k = `obj/k${i}.dat`;
  keyNames.push(k);
  keyTrackers.set(k, {
    confirmed: { kind: "absent" },
    indeterminate: new Map(),
    everConfirmedPut: false,
  });
}

let writeSeq = 0;
let ephemExists: "absent" | "present" | "indeterminate" = "absent";
let lastLeaderSeen: number | null = null;

function pickNode(excludeIndex?: number): NodeTarget {
  if (excludeIndex !== undefined && nodes.length > 1) {
    const candidates = nodes.filter((n) => n.index !== excludeIndex);
    return candidates[savescum.randomInt(candidates.length)]!;
  }
  return nodes[savescum.randomInt(nodes.length)]!;
}

async function doPutObject(node: NodeTarget, key: string): Promise<boolean> {
  const tracker = keyTrackers.get(key)!;
  writeSeq += 1;
  const seq = writeSeq;
  const repeat = 4 + savescum.randomInt(24);
  const payload = buildPayload(key, seq, repeat);
  const expectedEtag = md5Etag(payload);
  const targetState: KeyValState = {
    kind: "present",
    seq,
    payload,
    etag: expectedEtag,
    size: Buffer.byteLength(payload, "utf8"),
  };

  try {
    const res = await node.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        Body: payload,
        ContentType: "application/octet-stream",
      }),
      { abortSignal: abortSignal() }
    );
    const gotEtag = res.ETag ?? "";
    savescum.always("s3_put_etag_valid", gotEtag === expectedEtag, {
      node: node.nodeId,
      key,
      expectedEtag,
      gotEtag,
    });
    const wasOverwrite = tracker.confirmed.kind === "present";
    tracker.confirmed = targetState;
    tracker.everConfirmedPut = true;
    savescum.reachable("s3_put_committed");
    if (wasOverwrite) {
      savescum.reachable("s3_overwrite_committed");
    }
    return true;
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("PutObject", node, status, err);
    // Any 4xx (not 5xx/timeout/reset) was definitively rejected by S3 state machine.
    // Timeout / network reset / 503 means the write may still commit asynchronously!
    if (status === undefined || status >= 500) {
      tracker.indeterminate.set(stateId(targetState), targetState);
    } else {
      // DATA_BUCKET always exists, so PutObject should never receive 404 NoSuchBucket.
      savescum.always("s3_put_data_bucket_exists", status !== 404, {
        node: node.nodeId,
        key,
        status,
        error: errorNameOf(err),
      });
    }
    return false;
  }
}

async function doGetAndVerify(node: NodeTarget, key: string, afterWriterNodeIdx?: number): Promise<void> {
  const tracker = keyTrackers.get(key)!;
  try {
    const res = await node.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const body = (await res.Body?.transformToString()) ?? "";
    const gotEtag = res.ETag ?? "";
    const computedEtag = md5Etag(body);

    // Atomicity: NEVER a torn/corrupted payload or mismatched ETag.
    const framedOk = verifyPayloadFraming(body, key);
    const etagOk = gotEtag === computedEtag;
    savescum.always("s3_atomic_no_torn_read", framedOk && etagOk, {
      node: node.nodeId,
      key,
      framedOk,
      etagOk,
      gotEtag,
      computedEtag,
      bodyPreview: body.slice(0, 120),
    });

    // Extract sequence from verified payload and compare against allowed states.
    const seqNum = Number(body.split("|")[2] ?? "-1");
    const observed: KeyValState = {
      kind: "present",
      seq: seqNum,
      payload: body,
      etag: computedEtag,
      size: Buffer.byteLength(body, "utf8"),
    };

    const allowed = isStateAllowed(tracker, observed);
    // Specifically distinguish delete resurrection vs general stale read for clearer triage.
    if (!allowed && tracker.confirmed.kind === "absent" && tracker.indeterminate.size === 0) {
      savescum.always("s3_no_delete_resurrection", false, {
        node: node.nodeId,
        key,
        observed: stateId(observed),
        confirmed: stateId(tracker.confirmed),
      });
    }
    savescum.always("s3_linearizable_get", allowed, {
      node: node.nodeId,
      key,
      observed: stateId(observed),
      allowed: allowedSummary(tracker),
    });

    // If an indeterminate write materialized, advance confirmed to it and remove it from indeterminate.
    if (allowed && stateId(observed) !== stateId(tracker.confirmed)) {
      tracker.indeterminate.delete(stateId(observed));
      tracker.confirmed = observed;
    }

    if (allowed) {
      savescum.reachable(`s3_node_${node.index}_served`);
      if (afterWriterNodeIdx !== undefined && afterWriterNodeIdx !== node.index) {
        savescum.reachable("s3_cross_node_linearizable_get");
      }
    }
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject", node, status, err);
    if (status === 404) {
      const observed: KeyValState = { kind: "absent" };
      const allowed = isStateAllowed(tracker, observed);
      // Durability check: a committed object with no pending/confirmed delete must NEVER return 404!
      if (!allowed && tracker.confirmed.kind === "present") {
        savescum.always("s3_durable_get", false, {
          node: node.nodeId,
          key,
          confirmed: stateId(tracker.confirmed),
          allowed: allowedSummary(tracker),
        });
      }
      savescum.always("s3_linearizable_get", allowed, {
        node: node.nodeId,
        key,
        observed: "absent(404)",
        allowed: allowedSummary(tracker),
      });
      if (allowed && tracker.confirmed.kind !== "absent") {
        tracker.indeterminate.delete("absent");
        tracker.confirmed = observed;
      }
      if (allowed && tracker.everConfirmedPut) {
        savescum.reachable("s3_delete_verified_404");
      }
    }
  }
}

async function doHeadAndVerify(node: NodeTarget, key: string): Promise<void> {
  const tracker = keyTrackers.get(key)!;
  try {
    const res = await node.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const gotEtag = res.ETag ?? "";
    const gotLen = res.ContentLength ?? -1;
    // Must match either confirmed or one of indeterminate present states.
    const matchesPresent =
      (tracker.confirmed.kind === "present" &&
        tracker.confirmed.etag === gotEtag &&
        tracker.confirmed.size === gotLen) ||
      Array.from(tracker.indeterminate.values()).some(
        (st) => st.kind === "present" && st.etag === gotEtag && st.size === gotLen
      );
    savescum.always("s3_linearizable_head_object", matchesPresent, {
      node: node.nodeId,
      key,
      gotEtag,
      gotLen,
      allowed: allowedSummary(tracker),
    });
    if (matchesPresent) {
      savescum.reachable("s3_head_object_ok");
    }
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("HeadObject", node, status, err);
    if (status === 404) {
      const allowed = isStateAllowed(tracker, { kind: "absent" });
      savescum.always("s3_linearizable_head_object", allowed, {
        node: node.nodeId,
        key,
        observed: "absent(404)",
        allowed: allowedSummary(tracker),
      });
    }
  }
}

async function doDeleteObject(node: NodeTarget, key: string): Promise<boolean> {
  const tracker = keyTrackers.get(key)!;
  try {
    await node.client.send(
      new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    tracker.confirmed = { kind: "absent" };
    savescum.reachable("s3_delete_committed");
    return true;
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("DeleteObject", node, status, err);
    if (status === undefined || status >= 500) {
      tracker.indeterminate.set("absent", { kind: "absent" });
    }
    return false;
  }
}

async function doListObjectsAndVerify(node: NodeTarget): Promise<void> {
  try {
    const res = await node.client.send(
      new ListObjectsV2Command({ Bucket: DATA_BUCKET, Prefix: "obj/", MaxKeys: 100 }),
      { abortSignal: abortSignal() }
    );
    const items = res.Contents ?? [];
    const keys = items.map((c) => c.Key ?? "");

    // 1. Lexicographical order + bucket name.
    let sorted = true;
    for (let i = 1; i < keys.length; i++) {
      if (keys[i - 1]! >= keys[i]!) {
        sorted = false;
        break;
      }
    }
    savescum.always("s3_list_v2_sorted_and_named", res.Name === DATA_BUCKET && sorted, {
      node: node.nodeId,
      name: res.Name ?? null,
      keys,
    });

    const listedByKey = new Map(items.map((c) => [c.Key ?? "", c]));

    // 2. Check every key with NO indeterminate mutations for exact presence, absence, size, and ETag!
    for (const [k, tracker] of keyTrackers.entries()) {
      if (tracker.indeterminate.size > 0) continue;
      const entry = listedByKey.get(k);
      if (tracker.confirmed.kind === "present") {
        const ok =
          entry !== undefined &&
          entry.ETag === tracker.confirmed.etag &&
          entry.Size === tracker.confirmed.size;
        savescum.always("s3_list_v2_consistent", ok, {
          node: node.nodeId,
          key: k,
          expected: stateId(tracker.confirmed),
          expectedSize: tracker.confirmed.size,
          gotEntry: entry ? { key: entry.Key, etag: entry.ETag, size: entry.Size } : null,
        });
      } else {
        savescum.always("s3_list_v2_consistent", entry === undefined, {
          node: node.nodeId,
          key: k,
          expected: "absent",
          gotEntry: entry ? { key: entry.Key, etag: entry.ETag, size: entry.Size } : null,
        });
      }
    }
    savescum.reachable("s3_list_v2_consistent");
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("ListObjectsV2", node, status, err);
    savescum.always("s3_list_data_bucket_exists", status !== 404, {
      node: node.nodeId,
      status,
    });
  }
}

async function doBucketNotEmptyAndConflictChecks(node: NodeTarget): Promise<void> {
  // 1. Duplicate CreateBucket on DATA_BUCKET must return 409 BucketAlreadyOwnedByYou (and NOT abort!).
  try {
    await node.client.send(new CreateBucketCommand({ Bucket: DATA_BUCKET }), {
      abortSignal: abortSignal(),
    });
    // DATA_BUCKET was created during setup and is never deleted — 200 OK here would mean lost bucket metadata!
    savescum.always("s3_create_existing_bucket_returns_409", false, {
      node: node.nodeId,
      bucket: DATA_BUCKET,
    });
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("CreateBucket(dup)", node, status, err);
    if (status === 409) {
      savescum.reachable("s3_create_bucket_409_handled");
    }
  }

  // 2. If DATA_BUCKET has at least one clean committed key, DeleteBucket MUST return 409 BucketNotEmpty!
  const hasCleanKey = Array.from(keyTrackers.values()).some(
    (t) => t.confirmed.kind === "present" && t.indeterminate.size === 0
  );
  if (hasCleanKey) {
    try {
      await node.client.send(new DeleteBucketCommand({ Bucket: DATA_BUCKET }), {
        abortSignal: abortSignal(),
      });
      savescum.always("s3_bucket_not_empty_enforced", false, {
        node: node.nodeId,
        bucket: DATA_BUCKET,
        reason: "DeleteBucket succeeded on non-empty bucket!",
      });
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("DeleteBucket(non-empty)", node, status, err);
      if (status !== undefined && status !== 503) {
        savescum.always("s3_bucket_not_empty_enforced", status === 409, {
          node: node.nodeId,
          bucket: DATA_BUCKET,
          status,
          error: errorNameOf(err),
        });
        if (status === 409) {
          savescum.reachable("s3_bucket_not_empty_409");
        }
      }
    }
  }

  // 3. Full ephemeral bucket lifecycle: Create -> Put -> DeleteBucket(409) -> DeleteObject -> DeleteBucket(204).
  const b = EPHEM_BUCKET;
  if (ephemExists === "absent") {
    try {
      await node.client.send(new CreateBucketCommand({ Bucket: b }), { abortSignal: abortSignal() });
      ephemExists = "present";
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("CreateBucket(ephem)", node, status, err);
      if (status === 409) {
        ephemExists = "present";
      } else if (status === undefined || status >= 500) {
        ephemExists = "indeterminate";
      }
      return;
    }
  } else if (ephemExists === "indeterminate") {
    try {
      await node.client.send(new HeadBucketCommand({ Bucket: b }), { abortSignal: abortSignal() });
      ephemExists = "present";
    } catch (err) {
      const status = httpStatusOf(err);
      if (status === 404) ephemExists = "absent";
      return;
    }
  }

  if (ephemExists === "present") {
    const guardKey = `guard-${writeSeq + 1}.txt`;
    const putOk = await (async () => {
      try {
        await node.client.send(
          new PutObjectCommand({ Bucket: b, Key: guardKey, Body: "hold-bucket", ContentType: "text/plain" }),
          { abortSignal: abortSignal() }
        );
        return true;
      } catch (err) {
        assertAllowedHttpStatus("PutObject(ephem)", node, httpStatusOf(err), err);
        return false;
      }
    })();

    if (putOk) {
      // Must reject non-empty bucket deletion with 409!
      try {
        await node.client.send(new DeleteBucketCommand({ Bucket: b }), { abortSignal: abortSignal() });
        savescum.always("s3_ephem_bucket_not_empty_enforced", false, {
          node: node.nodeId,
          bucket: b,
        });
      } catch (err) {
        const status = httpStatusOf(err);
        assertAllowedHttpStatus("DeleteBucket(ephem-nonempty)", node, status, err);
        if (status === 409) {
          savescum.reachable("s3_bucket_not_empty_409");
        }
      }

      // Now delete the object and delete the empty bucket.
      try {
        await node.client.send(new DeleteObjectCommand({ Bucket: b, Key: guardKey }), {
          abortSignal: abortSignal(),
        });
        await node.client.send(new DeleteBucketCommand({ Bucket: b }), {
          abortSignal: abortSignal(),
        });
        ephemExists = "absent";
        savescum.reachable("s3_bucket_lifecycle_complete");
      } catch (err) {
        const status = httpStatusOf(err);
        assertAllowedHttpStatus("Cleanup(ephem)", node, status, err);
        if (status === 404) {
          ephemExists = "absent";
        } else if (status === undefined || status >= 500) {
          ephemExists = "indeterminate";
        }
      }
    }
  }
}

await waitForClusterReady();
savescum.setupComplete();
await savescum.flush();
savescum.reachable("all_three_nodes_ready");
await savescum.flush();
console.log("driver: setupComplete sent; starting distributed 3-node S3 linearizability & durability loop");

let round = 0;
while (DRIVER_MAX_ROUNDS === 0 || round < DRIVER_MAX_ROUNDS) {
  round += 1;

  // 1. Healthz telemetry across all 3 nodes (tracks leader failover witnesses).
  const probeNode = nodes[(round - 1) % nodes.length]!;
  const hz = await probeHealthz(probeNode);
  if (hz.ok) {
    savescum.reachable(`healthz_node_${probeNode.index}_ok`);
    if (hz.leaderId !== null && hz.leaderId !== undefined) {
      if (lastLeaderSeen !== null && lastLeaderSeen !== hz.leaderId) {
        savescum.reachable("raft_leader_failover_observed");
      }
      lastLeaderSeen = hz.leaderId;
    }
  }

  // 2. Pick a deterministic key and writer node, perform PUT, then immediately verify
  //    linearizable GET & HEAD from a DIFFERENT node (cross-node linearizability + forwarding).
  const key = keyNames[savescum.randomInt(keyNames.length)]!;
  const writerNode = pickNode();
  const readerNode = pickNode(writerNode.index);

  const action = savescum.randomInt(10);
  if (action < 5) {
    // PUT -> cross-node GET -> HEAD
    const committed = await doPutObject(writerNode, key);
    if (committed) {
      await doGetAndVerify(readerNode, key, writerNode.index);
      await doHeadAndVerify(pickNode(), key);
    } else {
      // Even after an ambiguous PUT, verify GET on another node returns only allowed atomic state!
      await doGetAndVerify(readerNode, key);
    }
  } else if (action < 7) {
    // DELETE -> cross-node GET (no delete resurrection!)
    const deleted = await doDeleteObject(writerNode, key);
    if (deleted) {
      await doGetAndVerify(readerNode, key, writerNode.index);
    } else {
      await doGetAndVerify(readerNode, key);
    }
  } else if (action < 9) {
    // Consistent ListObjectsV2 across arbitrary node + random spot GET.
    await doListObjectsAndVerify(pickNode());
    await doGetAndVerify(pickNode(), keyNames[savescum.randomInt(keyNames.length)]!);
  } else {
    // BucketNotEmpty (409), duplicate CreateBucket (409), and ephemeral bucket lifecycle.
    await doBucketNotEmptyAndConflictChecks(pickNode());
  }

  await savescum.flush();
  await Bun.sleep(25);
}

console.log(`driver: completed ${round} distributed rounds cleanly`);
