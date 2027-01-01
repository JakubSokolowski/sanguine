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
import { assertAlways, markReachable, nodeServedReachableId, oracleOpts } from "../assertions";
import { DATA_BUCKET, EPHEMERAL_BUCKET, KEY_SLOTS } from "../config";
import { pickNode, type NodeTarget } from "../cluster";
import { md5Etag, sha256Hex } from "../crypto";
import { abortSignal, assertAllowedHttpStatus, errorNameOf, httpStatusOf, isClockSkewError } from "../http-raw";
import { BOUNDARY_PAYLOAD_SIZES, buildExactBytes, buildPayload, verifyPayloadFraming } from "../payload";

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
let boundarySeq = 0;
let ephemeralBucketExists: "absent" | "present" | "indeterminate" = "absent";

export function pickCleanPresentKey(): { key: string; payload: string; etag: string } | null {
  for (const [k, t] of keyTrackers.entries()) {
    if (t.confirmed.kind === "present" && t.indeterminate.size === 0) {
      return { key: k, payload: t.confirmed.payload, etag: t.confirmed.etag };
    }
  }
  return null;
}

/**
 * Picks a confirmed-present key when one exists so DELETE rounds reliably exercise
 * live-key deletion and `s3_delete_verified_404`, falling back to any slot otherwise.
 */
export function pickKeyPreferPresent(): string {
  const present: string[] = [];
  for (const [k, t] of keyTrackers.entries()) {
    if (t.confirmed.kind === "present") {
      present.push(k);
    }
  }
  if (present.length > 0) {
    return present[savescum.randomInt(present.length)]!;
  }
  return keyNames[savescum.randomInt(keyNames.length)]!;
}

/**
 * Sweeps explicit Sanguine size boundaries (0 B, 1 B, 16 KiB±1 WAL-inline, 64 KiB±1 CRC32C block,
 * 128 KiB±1 EC 2+1 64 KiB shard, 256 KiB±1 streaming chunk) with cross-node PUT, HEAD, GET,
 * and cross-boundary Range verification.
 */
export async function doBoundarySizeRoundtrip(): Promise<void> {
  boundarySeq += 1;
  const size = BOUNDARY_PAYLOAD_SIZES[savescum.randomInt(BOUNDARY_PAYLOAD_SIZES.length)]!;
  const key = `boundary/b-${boundarySeq}-${size}.bin`;
  const payload = buildExactBytes(size, 0x0b000000 + boundarySeq * 31 + size);
  const wantEtag = md5Etag(payload);
  const wantSha = sha256Hex(payload);
  const writer = pickNode();
  const reader = pickNode(writer.index);

  try {
    const put = await writer.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        Body: payload,
        ContentType: "application/octet-stream",
      }),
      { abortSignal: abortSignal(size >= 131_072 ? 5000 : undefined) }
    );
    {
      const ok = (put.ETag ?? "") === wantEtag;
      assertAlways("s3_boundary_put_etag_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: writer.nodeId,
      key,
      size,
      got: put.ETag ?? null,
      want: wantEtag,
    } })));
    }
  } catch (err) {
    assertAllowedHttpStatus("PutObject(boundary)", writer, httpStatusOf(err), err);
    return;
  }

  try {
    const hd = await reader.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    {
      const ok = hd.ContentLength === size && hd.ETag === wantEtag;
      assertAlways("s3_boundary_head_exact", ok, undefined, oracleOpts(ok, () => ({ details: { node: reader.nodeId, key, size, gotLen: hd.ContentLength ?? null, gotEtag: hd.ETag ?? null } })));
    }
  } catch (err) {
    assertAllowedHttpStatus("HeadObject(boundary)", reader, httpStatusOf(err), err);
  }

  try {
    const got = await reader.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal(size >= 131_072 ? 5000 : undefined) }
    );
    const bytes = Buffer.from(await got.Body!.transformToByteArray());
    const exact = bytes.length === size && sha256Hex(bytes) === wantSha && got.ETag === wantEtag;
    assertAlways("s3_boundary_get_exact", exact, undefined, oracleOpts(exact, () => ({ details: {
      node: reader.nodeId,
      key,
      size,
      gotLen: bytes.length,
      gotEtag: got.ETag ?? null,
    } })));
    if (exact) {
      markReachable("s3_boundary_size_roundtrip_ok");
      savescum.explore("boundary_size", String(size));
    }
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(boundary)", reader, st, err);
    if (st === 404) {
      assertAlways("s3_boundary_get_exact", false, undefined, oracleOpts(false, () => ({ details: {
        node: reader.nodeId,
        key,
        size,
        reason: "Boundary object returned 404 after confirmed PUT",
      } })));
    }
  }

  // Exercise a partial Range read straddling the middle / block boundary on non-empty payloads.
  if (size >= 2) {
    const mid = Math.floor(size / 2);
    const rStart = Math.max(0, mid - 32);
    const rEnd = Math.min(size - 1, mid + 31);
    const rngReader = pickNode(reader.index);
    try {
      const rRes = await rngReader.client.send(
        new GetObjectCommand({
          Bucket: DATA_BUCKET,
          Key: key,
          Range: `bytes=${rStart}-${rEnd}`,
        }),
        { abortSignal: abortSignal() }
      );
      const gotSlice = Buffer.from(await rRes.Body!.transformToByteArray());
      const wantSlice = payload.subarray(rStart, rEnd + 1);
      const rngOk = gotSlice.equals(wantSlice);
      assertAlways("s3_boundary_range_exact", rngOk, undefined, oracleOpts(rngOk, () => ({ details: {
        node: rngReader.nodeId,
        key,
        size,
        rStart,
        rEnd,
        gotLen: gotSlice.length,
        wantLen: wantSlice.length,
      } })));
      if (rngOk) markReachable("s3_boundary_range_ok");
    } catch (err) {
      assertAllowedHttpStatus("GetObject(boundary-range)", rngReader, httpStatusOf(err), err);
    }
  }

  // Clean up >= 16 KiB boundary objects so crash volumes stay lean.
  if (size >= 16_383) {
    try {
      await writer.client.send(
        new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
        { abortSignal: abortSignal() }
      );
    } catch {
      // Best-effort cleanup.
    }
  }
}

export type OracleVerdict = "pass" | "fail" | "inconclusive";

/**
 * Pure verdict for `s3_no_delete_resurrection`:
 * Conclusive ONLY when the tracker confirms the key is absent with zero indeterminate writes
 * in flight (returns `"pass"` on observed 404, `"fail"` on observed 200).
 */
export function evaluateNoDeleteResurrection(
  tracker: KeyTracker,
  observed: KeyValState
): OracleVerdict {
  if (tracker.confirmed.kind !== "absent" || tracker.indeterminate.size > 0) {
    return "inconclusive";
  }
  return observed.kind === "absent" ? "pass" : "fail";
}

/**
 * Pure verdict for `s3_durable_get`:
 * Conclusive ONLY when the tracker confirms the key is present and no indeterminate delete
 * (`"absent"`) is in flight (returns `"pass"` on observed 200, `"fail"` on observed 404).
 */
export function evaluateDurableGet(
  tracker: KeyTracker,
  observed: KeyValState
): OracleVerdict {
  if (tracker.confirmed.kind !== "present" || tracker.indeterminate.has("absent")) {
    return "inconclusive";
  }
  return observed.kind === "present" ? "pass" : "fail";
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
    assertAlways("s3_put_data_bucket_exists", true, undefined, oracleOpts(true, () => ({})));
    const gotEtag = res.ETag ?? "";
    {
      const ok = gotEtag === expectedEtag;
      assertAlways(
        "s3_put_etag_valid",
        ok,
        undefined,
        oracleOpts(ok, () => ({
          expected: expectedEtag,
          actual: gotEtag,
          details: {
            node: node.nodeId,
            key,
            expectedEtag,
            gotEtag,
          },
        }))
      );
    }
    const wasOverwrite = tracker.confirmed.kind === "present";
    tracker.confirmed = targetState;
    tracker.everConfirmedPut = true;
    markReachable("s3_put_committed");
    if (wasOverwrite) {
      markReachable("s3_overwrite_committed");
    }
    return true;
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("PutObject", node, status, err);
    if (status === undefined || status >= 500) {
      tracker.indeterminate.set(stateId(targetState), targetState);
    } else if (!isClockSkewError(err)) {
      {
        const ok = status !== 404;
        assertAlways("s3_put_data_bucket_exists", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: node.nodeId,
        key,
        status,
        error: errorNameOf(err),
      } })));
      }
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
    {
      const ok = framedOk && etagOk;
      assertAlways("s3_atomic_no_torn_read", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: node.nodeId,
      key,
      framedOk,
      etagOk,
      gotEtag,
      computedEtag,
      bodyPreview: body.slice(0, 120),
    } })));
    }

    const seqNum = Number(body.split("|")[2] ?? "-1");
    const observed: KeyValState = {
      kind: "present",
      seq: seqNum,
      payload: body,
      etag: computedEtag,
      size: Buffer.byteLength(body, "utf8"),
    };

    const allowed = isStateAllowed(tracker, observed);
    const noResVerdict = evaluateNoDeleteResurrection(tracker, observed);
    if (noResVerdict !== "inconclusive") {
      const noResOk = noResVerdict === "pass";
      assertAlways(
        "s3_no_delete_resurrection",
        noResOk,
        undefined,
        oracleOpts(noResOk, () => ({
          message: `deleted key ${key} resurrected on ${node.nodeId}`,
          expected: "absent(404)",
          actual: stateId(observed),
          details: {
            node: node.nodeId,
            key,
            observed: stateId(observed),
            confirmed: stateId(tracker.confirmed),
          },
        }))
      );
    }
    const durableVerdict = evaluateDurableGet(tracker, observed);
    if (durableVerdict !== "inconclusive") {
      const durableOk = durableVerdict === "pass";
      assertAlways(
        "s3_durable_get",
        durableOk,
        undefined,
        oracleOpts(durableOk, () => ({
          details: {
            node: node.nodeId,
            key,
            confirmed: stateId(tracker.confirmed),
            allowed: allowedSummary(tracker),
          },
        }))
      );
    }
    assertAlways("s3_linearizable_get", allowed, undefined, oracleOpts(allowed, () => ({ details: {
      node: node.nodeId,
      key,
      observed: stateId(observed),
      allowed: allowedSummary(tracker),
    } })));

    if (allowed && stateId(observed) !== stateId(tracker.confirmed)) {
      tracker.indeterminate.delete(stateId(observed));
      tracker.confirmed = observed;
    }

    if (allowed) {
      markReachable(nodeServedReachableId(node.index));
      if (afterWriterNodeIdx !== undefined && afterWriterNodeIdx !== node.index) {
        markReachable("s3_cross_node_linearizable_get");
      }
    }
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject", node, status, err);
    if (status === 404) {
      const observed: KeyValState = { kind: "absent" };
      const allowed = isStateAllowed(tracker, observed);
      const durableVerdict = evaluateDurableGet(tracker, observed);
      if (durableVerdict !== "inconclusive") {
        const durableOk = durableVerdict === "pass";
        assertAlways(
          "s3_durable_get",
          durableOk,
          undefined,
          oracleOpts(durableOk, () => ({
            message: `confirmed present key ${key} returned 404 on ${node.nodeId}`,
            expected: stateId(tracker.confirmed),
            actual: "absent(404)",
            details: {
              node: node.nodeId,
              key,
              confirmed: stateId(tracker.confirmed),
              allowed: allowedSummary(tracker),
            },
          }))
        );
      }
      const noResVerdict = evaluateNoDeleteResurrection(tracker, observed);
      if (noResVerdict !== "inconclusive") {
        const noResOk = noResVerdict === "pass";
        assertAlways(
          "s3_no_delete_resurrection",
          noResOk,
          undefined,
          oracleOpts(noResOk, () => ({
            details: {
              node: node.nodeId,
              key,
              observed: "absent(404)",
              confirmed: stateId(tracker.confirmed),
            },
          }))
        );
      }
      assertAlways("s3_linearizable_get", allowed, undefined, oracleOpts(allowed, () => ({ details: {
        node: node.nodeId,
        key,
        observed: "absent(404)",
        allowed: allowedSummary(tracker),
      } })));
      if (allowed && tracker.confirmed.kind !== "absent") {
        tracker.indeterminate.delete("absent");
        tracker.confirmed = observed;
      }
      if (allowed && tracker.everConfirmedPut) {
        markReachable("s3_delete_verified_404");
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
    assertAlways("s3_linearizable_head_object", matchesPresent, undefined, oracleOpts(matchesPresent, () => ({ details: {
      node: node.nodeId,
      key,
      gotEtag,
      gotLen,
      allowed: allowedSummary(tracker),
    } })));
    if (matchesPresent) {
      markReachable("s3_head_object_ok");
    }
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("HeadObject", node, status, err);
    if (status === 404) {
      const allowed = isStateAllowed(tracker, { kind: "absent" });
      assertAlways("s3_linearizable_head_object", allowed, undefined, oracleOpts(allowed, () => ({ details: {
        node: node.nodeId,
        key,
        observed: "absent(404)",
        allowed: allowedSummary(tracker),
      } })));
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
    markReachable("s3_delete_committed");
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
    assertAlways("s3_list_data_bucket_exists", true, undefined, oracleOpts(true, () => ({})));
    const items = res.Contents ?? [];
    const keys = items.map((c) => c.Key ?? "");

    let sorted = true;
    for (let i = 1; i < keys.length; i++) {
      if (keys[i - 1]! >= keys[i]!) {
        sorted = false;
        break;
      }
    }
    {
      const ok = res.Name === DATA_BUCKET && sorted;
      assertAlways("s3_list_v2_sorted_and_named", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: node.nodeId,
      name: res.Name ?? null,
      keys,
    } })));
    }

    const listedByKey = new Map(items.map((c) => [c.Key ?? "", c]));

    for (const [k, tracker] of keyTrackers.entries()) {
      if (tracker.indeterminate.size > 0) continue;
      const entry = listedByKey.get(k);
      const confirmed = tracker.confirmed;
      if (confirmed.kind === "present") {
        const ok =
          entry !== undefined &&
          entry.ETag === confirmed.etag &&
          entry.Size === confirmed.size;
        assertAlways("s3_list_v2_consistent", ok, undefined, oracleOpts(ok, () => ({ details: {
          node: node.nodeId,
          key: k,
          expected: stateId(confirmed),
          expectedSize: confirmed.size,
          gotEntry: entry ? { key: entry.Key, etag: entry.ETag, size: entry.Size } : null,
        } })));
      } else {
        {
          const ok = entry === undefined;
          assertAlways("s3_list_v2_consistent", ok, undefined, oracleOpts(ok, () => ({ details: {
          node: node.nodeId,
          key: k,
          expected: "absent",
          gotEntry: entry ? { key: entry.Key, etag: entry.ETag, size: entry.Size } : null,
        } })));
        }
      }
    }
    markReachable("s3_list_v2_ok");
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("ListObjectsV2", node, status, err);
    if (status !== undefined && !isClockSkewError(err)) {
      const ok = status !== 404;
      assertAlways(
        "s3_list_data_bucket_exists",
        ok,
        undefined,
        oracleOpts(ok, () => ({
          expected: "HTTP != 404",
          actual: `HTTP ${status}`,
          details: {
            node: node.nodeId,
            status,
          },
        }))
      );
    }
  }
}

export async function doBucketNotEmptyAndConflictChecks(node: NodeTarget): Promise<void> {
  try {
    await node.client.send(new CreateBucketCommand({ Bucket: DATA_BUCKET }), {
      abortSignal: abortSignal(),
    });
    assertAlways(
      "s3_create_existing_bucket_returns_409",
      false,
      undefined,
      oracleOpts(false, () => ({
        message: `CreateBucket(${DATA_BUCKET}) unexpectedly succeeded on ${node.nodeId}`,
        expected: "HTTP 409 BucketAlreadyOwnedByYou",
        actual: "HTTP 200",
        details: {
          node: node.nodeId,
          bucket: DATA_BUCKET,
        },
      }))
    );
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("CreateBucket(dup)", node, status, err);
    if (status === 409) {
      assertAlways("s3_create_existing_bucket_returns_409", true, undefined, oracleOpts(true, () => ({})));
      markReachable("s3_create_bucket_409_handled");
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
      assertAlways("s3_bucket_not_empty_enforced", false, undefined, oracleOpts(false, () => ({ details: {
        node: node.nodeId,
        bucket: DATA_BUCKET,
        reason: "DeleteBucket succeeded on non-empty bucket!",
      } })));
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("DeleteBucket(non-empty)", node, status, err);
      if (status !== undefined && status !== 503 && !isClockSkewError(err)) {
        {
          const ok = status === 409;
          assertAlways("s3_bucket_not_empty_enforced", ok, undefined, oracleOpts(ok, () => ({ details: {
          node: node.nodeId,
          bucket: DATA_BUCKET,
          status,
          error: errorNameOf(err),
        } })));
        }
        if (status === 409) {
          markReachable("s3_bucket_not_empty_409");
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
        assertAlways("s3_ephem_bucket_not_empty_enforced", false, undefined, oracleOpts(false, () => ({ details: {
          node: node.nodeId,
          bucket: b,
        } })));
      } catch (err) {
        const status = httpStatusOf(err);
        assertAllowedHttpStatus("DeleteBucket(ephem-nonempty)", node, status, err);
        if (status === 409) {
          assertAlways("s3_ephem_bucket_not_empty_enforced", true, undefined, oracleOpts(true, () => ({ details: {
            node: node.nodeId,
            bucket: b,
          } })));
          markReachable("s3_bucket_not_empty_409");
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
        markReachable("s3_bucket_lifecycle_complete");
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
