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
const SERVER_GC_GRACE_MS = 1_000;
const GC_GRACE_SAFETY_MARGIN_MS = 100;
const GC_GRACE_WAIT_NS = (SERVER_GC_GRACE_MS + GC_GRACE_SAFETY_MARGIN_MS) * 1_000_000;
const GC_TICK_WAIT_MS = 60;
const EMPTY_RECLAIM_OBJECT_BYTES = 40_960;
const COMPACTION_CHURN_MIN_BYTES = 36_864;
const COMPACTION_CHURN_STEP_BYTES = 3_072;
const ABORTED_MULTIPART_PART_BYTES = 24_576;
const DEDUP_RESURRECTION_OBJECT_BYTES = 24_576;

async function runEmptySegmentReclaimBurst(writer: NodeTarget): Promise<void> {
  const emptyKeys: string[] = [];
  for (let i = 0; i < 4; i++) {
    churnSeq += 1;
    const key = `churn/empty-${churnSeq}.dat`;
    const payload = buildSizedPayload(key, churnSeq, EMPTY_RECLAIM_OBJECT_BYTES);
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
}

async function ensureLivePackSegmentPin(writer: NodeTarget): Promise<void> {
  if (churnPinReady) return;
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

async function createAndAbortMultipartOrphan(writer: NodeTarget): Promise<void> {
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
          Body: buildExactBytes(ABORTED_MULTIPART_PART_BYTES, 0x51a00000 + churnSeq),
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
}

export async function doChurnAndCompactionBurst(): Promise<void> {
  const writer = pickNode();
  churnBurstCount += 1;

  if (churnBurstCount % 2 === 0) {
    await runEmptySegmentReclaimBurst(writer);
    return;
  }

  await ensureLivePackSegmentPin(writer);

  const burstOps = 5 + savescum.randomInt(3);
  let lastKey = "churn/c0.dat";
  let lastPayload = "";
  let lastEtag = "";
  let lastCommitted = false;

  for (let i = 0; i < burstOps; i++) {
    churnSeq += 1;
    const key = `churn/c${i % 2}.dat`;
    const targetBytes = COMPACTION_CHURN_MIN_BYTES + (churnSeq % 4) * COMPACTION_CHURN_STEP_BYTES;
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

  const delKey = lastKey === "churn/c0.dat" ? "churn/c1.dat" : "churn/c0.dat";
  try {
    await writer.client.send(
      new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: delKey }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("DeleteObject(churn)", writer, httpStatusOf(err), err);
  }

  await createAndAbortMultipartOrphan(writer);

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

async function seedDedupResurrectionCandidate(n1: NodeTarget, n2: NodeTarget): Promise<void> {
  const dedupKey = `gcrace/dedup-a-${gcRaceSeq}.bin`;
  const dedupBuf = buildExactBytes(DEDUP_RESURRECTION_OBJECT_BYTES, 0x9c000000 + gcRaceSeq);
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

async function runDedupResurrectionRace(
  n1: NodeTarget,
  n2: NodeTarget,
  n3: NodeTarget
): Promise<void> {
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
      await Bun.sleep(GC_TICK_WAIT_MS);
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
      } catch {}
    }
  } else if (pendingDedupCandidates.length < 4) {
    await seedDedupResurrectionCandidate(n1, n2);
  }
}

async function runConcurrentReadOverwriteDeleteRace(
  n1: NodeTarget,
  n2: NodeTarget,
  n3: NodeTarget
): Promise<void> {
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

export async function doGcConcurrentReadRace(): Promise<void> {
  gcRaceSeq += 1;
  const [n1, n2, n3] = pickThreeNodes();
  await runDedupResurrectionRace(n1, n2, n3);
  await runConcurrentReadOverwriteDeleteRace(n1, n2, n3);
}
