import {
  AbortMultipartUploadCommand,
  CreateMultipartUploadCommand,
  DeleteObjectCommand,
  GetObjectCommand,
  PutObjectCommand,
  UploadPartCommand,
} from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { DATA_BUCKET } from "../config";
import { pickNode, pickThreeNodes, type NodeTarget } from "../cluster";
import { md5Etag, sha256Hex } from "../crypto";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf } from "../http-raw";
import { buildExactBytes, buildPayload, buildSizedPayload } from "../payload";

let churnSeq = 0;
let churnBurstCount = 0;
let gcRaceSeq = 0;
let churnPinReady = false;

interface PendingDedupResurrection {
  seq: number;
  payload: Buffer;
  etag: string;
  sha: string;
  deletedAtNs: number;
}

const pendingDedupCandidates: PendingDedupResurrection[] = [];
const GC_GRACE_WAIT_NS = 1_100_000_000; // > SANGUINE_GC_GRACE_MS=1000

export async function doChurnAndCompactionBurst(): Promise<void> {
  const writer = pickNode();
  churnBurstCount += 1;

  // Alternate between:
  //  - Even bursts: empty-segment reclaim wave (write & delete 4x ~40 KiB objects so
  //    each EC 2+1 shard is ~20 KiB > PACK_COMPACT_MIN_BYTES=16384 and segment can hit 0 live).
  //  - Odd bursts: underutilized-segment compaction wave (pin 1 small live sentinel + overwrite
  //    churn with ~36-48 KiB payloads so closed/active segments exceed PACK_COMPACT_MIN_BYTES
  //    with >50% dead bytes and >= 1 live blob).
  if (churnBurstCount % 2 === 0) {
    const emptyKeys: string[] = [];
    for (let i = 0; i < 4; i++) {
      churnSeq += 1;
      const key = `churn/empty-${churnSeq}.dat`;
      const payload = buildSizedPayload(key, churnSeq, 40_960);
      const expectedEtag = md5Etag(payload);
      try {
        const res = await writer.client.send(
          new PutObjectCommand({
            Bucket: DATA_BUCKET,
            Key: key,
            Body: payload,
            ContentType: "application/octet-stream",
          }),
          { abortSignal: abortSignal(4000) }
        );
        {
          const ok = (res.ETag ?? "") === expectedEtag;
          assertAlways("s3_churn_put_etag_valid", ok, undefined, oracleOpts(ok, () => ({ details: {
          node: writer.nodeId,
          key,
          got: res.ETag,
          expected: expectedEtag,
        } })));
        }
        emptyKeys.push(key);
      } catch (err) {
        assertAllowedHttpStatus("PutObject(churn-empty)", writer, httpStatusOf(err), err);
        break;
      }
    }
    for (const k of emptyKeys) {
      try {
        await writer.client.send(
          new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: k }),
          { abortSignal: abortSignal() }
        );
      } catch (err) {
        assertAllowedHttpStatus("DeleteObject(churn-empty)", writer, httpStatusOf(err), err);
      }
    }
    return;
  }

  // Keep 1 live pinned blob in the pack segment so GC cannot rely on empty-segment unlink
  // (`seg_live == 0`) and must compact partial-churn segments.
  if (!churnPinReady) {
    try {
      await writer.client.send(
        new PutObjectCommand({
          Bucket: DATA_BUCKET,
          Key: "churn/pin-live.dat",
          Body: "pack-compaction-pin-live-sentinel",
          ContentType: "text/plain",
        }),
        { abortSignal: abortSignal() }
      );
      churnPinReady = true;
    } catch (err) {
      assertAllowedHttpStatus("PutObject(churn-pin)", writer, httpStatusOf(err), err);
    }
  }

  // True 36-48 KiB payloads ensure each EC 2+1 shard is 18-24 KiB (> PACK_COMPACT_MIN_BYTES=16384).
  const burstOps = 5 + savescum.randomInt(3);
  let lastKey = "churn/c0.dat";
  let lastPayload = "";
  let lastEtag = "";
  let lastCommitted = false;

  for (let i = 0; i < burstOps; i++) {
    churnSeq += 1;
    const key = `churn/c${i % 2}.dat`;
    const targetBytes = 36_864 + ((churnSeq % 4) * 3_072);
    const payload = buildSizedPayload(key, churnSeq, targetBytes);
    const expectedEtag = md5Etag(payload);
    try {
      const res = await writer.client.send(
        new PutObjectCommand({
          Bucket: DATA_BUCKET,
          Key: key,
          Body: payload,
          ContentType: "application/octet-stream",
        }),
        { abortSignal: abortSignal(4000) }
      );
      {
        const ok = (res.ETag ?? "") === expectedEtag;
        assertAlways("s3_churn_put_etag_valid", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: writer.nodeId,
        key,
        got: res.ETag,
        expected: expectedEtag,
      } })));
      }
      lastKey = key;
      lastPayload = payload;
      lastEtag = expectedEtag;
      lastCommitted = true;
    } catch (err) {
      assertAllowedHttpStatus("PutObject(churn)", writer, httpStatusOf(err), err);
      break;
    }
  }

  // Delete the alternate scratch key and abort a multipart upload to generate orphan blobs for GC.
  const delKey = lastKey === "churn/c0.dat" ? "churn/c1.dat" : "churn/c0.dat";
  try {
    await writer.client.send(
      new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: delKey }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("DeleteObject(churn)", writer, httpStatusOf(err), err);
  }

  try {
    const abKey = `churn/aborted-${churnSeq}.bin`;
    const init = await writer.client.send(
      new CreateMultipartUploadCommand({ Bucket: DATA_BUCKET, Key: abKey }),
      { abortSignal: abortSignal() }
    );
    if (init.UploadId) {
      await writer.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: abKey,
          UploadId: init.UploadId,
          PartNumber: 1,
          Body: buildExactBytes(24_576, 0x51a00000 + churnSeq),
        }),
        { abortSignal: abortSignal(4000) }
      );
      await writer.client.send(
        new AbortMultipartUploadCommand({
          Bucket: DATA_BUCKET,
          Key: abKey,
          UploadId: init.UploadId,
        }),
        { abortSignal: abortSignal() }
      );
    }
  } catch (err) {
    assertAllowedHttpStatus("AbortMultipart(churn)", writer, httpStatusOf(err), err);
  }

  // Verify the surviving scratch key on a DIFFERENT node (exercises cross-node read + snapshot/repair integrity).
  if (lastCommitted) {
    const reader = pickNode(writer.index);
    try {
      const got = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: lastKey }),
        { abortSignal: abortSignal(4000) }
      );
      assertAlways("s3_churn_surviving_key_durable", true, undefined, oracleOpts(true, () => ({})));
      const body = (await got.Body?.transformToString()) ?? "";
      {
        const ok = body === lastPayload && got.ETag === lastEtag;
        assertAlways("s3_churn_surviving_key_exact", ok, undefined, oracleOpts(ok, () => ({ details: { node: reader.nodeId, key: lastKey, gotEtag: got.ETag, expectedEtag: lastEtag } })));
      }
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(churn)", reader, st, err);
      if (st === 404) {
        assertAlways("s3_churn_surviving_key_durable", false, undefined, oracleOpts(false, () => ({ details: {
          node: reader.nodeId,
          key: lastKey,
        } })));
      }
    }
  }
}

export async function doGcConcurrentReadRace(): Promise<void> {
  gcRaceSeq += 1;
  const [n1, n2, n3] = pickThreeNodes();

  // Phase A: Delayed content-addressed dedup ABA race past SANGUINE_GC_GRACE_MS.
  // Re-PUTting identical bytes (same SHA-256) right as GC marks & sweeps the deleted
  // digest exercises `try_acquire_sweep_permit` refusal under pin/lease/recent-write.
  const nowNs = Bun.nanoseconds();
  const readyIdx = pendingDedupCandidates.findIndex(
    (c) => nowNs - c.deletedAtNs >= GC_GRACE_WAIT_NS
  );
  if (readyIdx !== -1) {
    const cand = pendingDedupCandidates.splice(readyIdx, 1)[0]!;
    const resurrectKey = `gcrace/dedup-b-${cand.seq}.bin`;
    const rePutTasks = [n1, n2].map(async (node) => {
      try {
        const res = await node.client.send(
          new PutObjectCommand({
            Bucket: DATA_BUCKET,
            Key: resurrectKey,
            Body: cand.payload,
            ContentType: "application/octet-stream",
          }),
          { abortSignal: abortSignal(4000) }
        );
        return res.ETag === cand.etag;
      } catch (err) {
        assertAllowedHttpStatus("PutObject(gcrace-dedup-resurrect)", node, httpStatusOf(err), err);
        return false;
      }
    });
    const putOutcomes = await Promise.all(rePutTasks);
    if (putOutcomes.some(Boolean)) {
      // Wait briefly across a GC tick, then read from a third node to confirm GC did NOT unlink
      // the resurrected content-addressed blob.
      await Bun.sleep(60);
      try {
        const got = await n3.client.send(
          new GetObjectCommand({ Bucket: DATA_BUCKET, Key: resurrectKey }),
          { abortSignal: abortSignal(4000) }
        );
        const bytes = Buffer.from(await got.Body!.transformToByteArray());
        const intact =
          bytes.length === cand.payload.length &&
          sha256Hex(bytes) === cand.sha &&
          got.ETag === cand.etag;
        assertAlways("s3_gc_dedup_resurrection_intact", intact, undefined, oracleOpts(intact, () => ({ details: {
          node: n3.nodeId,
          key: resurrectKey,
          gotLen: bytes.length,
          wantLen: cand.payload.length,
          gotEtag: got.ETag ?? null,
          wantEtag: cand.etag,
        } })));
        if (intact) markReachable("gc_dedup_resurrection_ok");
      } catch (err) {
        const st = httpStatusOf(err);
        assertAllowedHttpStatus("GetObject(gcrace-dedup-verify)", n3, st, err);
        if (st === 404) {
          assertAlways("s3_gc_dedup_resurrection_intact", false, undefined, oracleOpts(false, () => ({ details: {
            node: n3.nodeId,
            key: resurrectKey,
            reason: "Resurrected content-addressed object returned 404 after GC window",
          } })));
        }
      }
      try {
        await n1.client.send(
          new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: resurrectKey }),
          { abortSignal: abortSignal() }
        );
      } catch {
        // Best-effort cleanup.
      }
    }
  } else if (pendingDedupCandidates.length < 4) {
    // Seed a fresh content-addressed 24 KiB object and immediately delete it so it ages
    // past SANGUINE_GC_GRACE_MS=1000 across subsequent rounds.
    const dedupKey = `gcrace/dedup-a-${gcRaceSeq}.bin`;
    const dedupBuf = buildExactBytes(24_576, 0x9c000000 + gcRaceSeq);
    const dedupEtag = md5Etag(dedupBuf);
    const dedupSha = sha256Hex(dedupBuf);
    try {
      await n1.client.send(
        new PutObjectCommand({
          Bucket: DATA_BUCKET,
          Key: dedupKey,
          Body: dedupBuf,
          ContentType: "application/octet-stream",
        }),
        { abortSignal: abortSignal(4000) }
      );
      await n2.client.send(
        new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: dedupKey }),
        { abortSignal: abortSignal() }
      );
      pendingDedupCandidates.push({
        seq: gcRaceSeq,
        payload: dedupBuf,
        etag: dedupEtag,
        sha: dedupSha,
        deletedAtNs: Bun.nanoseconds(),
      });
    } catch (err) {
      assertAllowedHttpStatus("Seed(gcrace-dedup)", n1, httpStatusOf(err), err);
    }
  }

  // Phase B: Concurrent read vs overwrite+delete integrity race.
  const key = `gcrace/k-${gcRaceSeq}.dat`;
  const v1 = buildPayload(key, gcRaceSeq * 10 + 1, 16);
  const v2 = buildPayload(key, gcRaceSeq * 10 + 2, 16);
  const etag1 = md5Etag(v1);
  const etag2 = md5Etag(v2);

  try {
    await n1.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: v1 }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(gcrace-v1)", n1, httpStatusOf(err), err);
    return;
  }

  // Any read returning 200 MUST return intact v1 or v2 (never torn/corrupt/500).
  const readOne = async (reader: NodeTarget): Promise<boolean> => {
    try {
      const got = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
        { abortSignal: abortSignal() }
      );
      const body = (await got.Body?.transformToString()) ?? "";
      const validV1 = body === v1 && got.ETag === etag1;
      const validV2 = body === v2 && got.ETag === etag2;
      {
        const ok = validV1 || validV2;
        assertAlways("s3_gc_read_race_intact", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: reader.nodeId,
        key,
        gotEtag: got.ETag,
        etag1,
        etag2,
      } })));
      }
      return validV1 || validV2;
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(gcrace)", reader, st, err);
      return st === 404;
    }
  };

  const mutator = async (): Promise<void> => {
    try {
      await n1.client.send(
        new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: v2 }),
        { abortSignal: abortSignal() }
      );
      await n1.client.send(
        new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
        { abortSignal: abortSignal() }
      );
    } catch (err) {
      assertAllowedHttpStatus("Mutate(gcrace)", n1, httpStatusOf(err), err);
    }
  };

  const [r2Ok, r3Ok] = await Promise.all([readOne(n2), readOne(n3), mutator()]);
  if (r2Ok && r3Ok) {
    markReachable("gc_concurrent_read_race_ok");
  }
}
