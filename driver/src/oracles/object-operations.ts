import {
  CreateBucketCommand,
  DeleteBucketCommand,
  DeleteObjectCommand,
  GetObjectCommand,
  HeadBucketCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { DATA_BUCKET, EPHEMERAL_BUCKET, KEY_SLOTS } from "../config";
import { type NodeTarget } from "../cluster";
import { md5Etag } from "../crypto";
import { abortSignal, assertAllowedHttpStatus, errorNameOf, httpStatusOf, isClockSkewError } from "../http-raw";
import { buildPayload, verifyPayloadFraming } from "../payload";

export type KeyValState =
  | { kind: "absent" }
  | { kind: "present"; seq: number; payload: string; etag: string; size: number };

export interface KeyTracker {
  confirmed: KeyValState;
  /**
   * Revision-pinned states from ambiguous (timed-out / 503 / TCP-reset) writes or deletes
   * that may still commit out-of-band after the client stopped waiting.
   */
  indeterminate: Map<string, KeyValState>;
  everConfirmedPut: boolean;
}

export function stateId(st: KeyValState): string {
  if (st.kind === "absent") return "absent";
  return `present:${st.seq}:${st.etag}`;
}

export function isStateAllowed(tracker: KeyTracker, observed: KeyValState): boolean {
  if (stateId(tracker.confirmed) === stateId(observed)) {
    return true;
  }
  return tracker.indeterminate.has(stateId(observed));
}

export function allowedSummary(tracker: KeyTracker): string[] {
  const out = [stateId(tracker.confirmed)];
  for (const id of tracker.indeterminate.keys()) {
    if (!out.includes(id)) out.push(id);
  }
  return out;
}

export const keyTrackers = new Map<string, KeyTracker>();
export const keyNames: string[] = [];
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
let ephemeralBucketExists: "absent" | "present" | "indeterminate" = "absent";

export function pickCleanPresentKey(): { key: string; payload: string; etag: string } | null {
  for (const [k, t] of keyTrackers.entries()) {
    if (t.confirmed.kind === "present" && t.indeterminate.size === 0) {
      return { key: k, payload: t.confirmed.payload, etag: t.confirmed.etag };
    }
  }
  return null;
}

export async function doPutObject(node: NodeTarget, key: string): Promise<boolean> {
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
    if (status === undefined || status >= 500) {
      tracker.indeterminate.set(stateId(targetState), targetState);
    } else if (!isClockSkewError(err)) {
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

export async function doGetAndVerify(node: NodeTarget, key: string, afterWriterNodeIdx?: number): Promise<void> {
  const tracker = keyTrackers.get(key)!;
  try {
    const res = await node.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const body = (await res.Body?.transformToString()) ?? "";
    const gotEtag = res.ETag ?? "";
    const computedEtag = md5Etag(body);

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

    const seqNum = Number(body.split("|")[2] ?? "-1");
    const observed: KeyValState = {
      kind: "present",
      seq: seqNum,
      payload: body,
      etag: computedEtag,
      size: Buffer.byteLength(body, "utf8"),
    };

    const allowed = isStateAllowed(tracker, observed);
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

export async function doHeadAndVerify(node: NodeTarget, key: string): Promise<void> {
  const tracker = keyTrackers.get(key)!;
  try {
    const res = await node.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const gotEtag = res.ETag ?? "";
    const gotLen = res.ContentLength ?? -1;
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

export async function doDeleteObject(node: NodeTarget, key: string): Promise<boolean> {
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

export async function doListObjectsAndVerify(node: NodeTarget): Promise<void> {
  try {
    const res = await node.client.send(
      new ListObjectsV2Command({ Bucket: DATA_BUCKET, Prefix: "obj/", MaxKeys: 100 }),
      { abortSignal: abortSignal() }
    );
    const items = res.Contents ?? [];
    const keys = items.map((c) => c.Key ?? "");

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
    savescum.reachable("s3_list_v2_ok");
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("ListObjectsV2", node, status, err);
    if (!isClockSkewError(err)) {
      savescum.always("s3_list_data_bucket_exists", status !== 404, {
        node: node.nodeId,
        status,
      });
    }
  }
}

export async function doBucketNotEmptyAndConflictChecks(node: NodeTarget): Promise<void> {
  try {
    await node.client.send(new CreateBucketCommand({ Bucket: DATA_BUCKET }), {
      abortSignal: abortSignal(),
    });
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
      if (status !== undefined && status !== 503 && !isClockSkewError(err)) {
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

  const b = EPHEMERAL_BUCKET;
  if (ephemeralBucketExists === "absent") {
    try {
      await node.client.send(new CreateBucketCommand({ Bucket: b }), { abortSignal: abortSignal() });
      ephemeralBucketExists = "present";
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("CreateBucket(ephem)", node, status, err);
      if (status === 409) {
        ephemeralBucketExists = "present";
      } else if (status === undefined || status >= 500) {
        ephemeralBucketExists = "indeterminate";
      }
      return;
    }
  } else if (ephemeralBucketExists === "indeterminate") {
    try {
      await node.client.send(new HeadBucketCommand({ Bucket: b }), { abortSignal: abortSignal() });
      ephemeralBucketExists = "present";
    } catch (err) {
      const status = httpStatusOf(err);
      if (status === 404) ephemeralBucketExists = "absent";
      return;
    }
  }

  if (ephemeralBucketExists === "present") {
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
          savescum.always("s3_ephem_bucket_not_empty_enforced", true, {
            node: node.nodeId,
            bucket: b,
          });
          savescum.reachable("s3_bucket_not_empty_409");
        }
      }

      try {
        await node.client.send(new DeleteObjectCommand({ Bucket: b, Key: guardKey }), {
          abortSignal: abortSignal(),
        });
        await node.client.send(new DeleteBucketCommand({ Bucket: b }), {
          abortSignal: abortSignal(),
        });
        ephemeralBucketExists = "absent";
        savescum.reachable("s3_bucket_lifecycle_complete");
      } catch (err) {
        const status = httpStatusOf(err);
        assertAllowedHttpStatus("Cleanup(ephem)", node, status, err);
        if (status === 404) {
          ephemeralBucketExists = "absent";
        } else if (status === undefined || status >= 500) {
          ephemeralBucketExists = "indeterminate";
        }
      }
    }
  }
}
