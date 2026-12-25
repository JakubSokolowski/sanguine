import {
  AbortMultipartUploadCommand,
  CreateMultipartUploadCommand,
  DeleteObjectCommand,
  GetObjectCommand,
  PutObjectCommand,
  UploadPartCommand,
} from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { DATA_BUCKET } from "../config";
import { pickNode, pickThreeNodes, type NodeTarget } from "../cluster";
import { md5Etag } from "../crypto";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf } from "../http-raw";
import { buildPayload } from "../payload";

let churnSeq = 0;
let gcRaceSeq = 0;
let churnPinReady = false;

export async function doChurnAndCompactionBurst(): Promise<void> {
  const writer = pickNode();
  // Keep 1 live pinned blob in the pack segment so GC cannot rely on empty-segment unlink
  // (`seg_live == 0`) and must actually compact partial-churn segments.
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

  const burstOps = 10 + savescum.randomInt(6);
  let lastKey = "churn/c0.dat";
  let lastPayload = "";
  let lastEtag = "";
  let lastCommitted = false;

  for (let i = 0; i < burstOps; i++) {
    churnSeq += 1;
    const key = `churn/c${i % 2}.dat`;
    // Larger (~24-40 KiB) churn payloads exercise real pack-segment space growth across rounds
    // while staying well inside SaveScum's per-round instruction budget.
    const payload = buildPayload(key, churnSeq, 240 + (churnSeq % 160));
    const expectedEtag = md5Etag(payload);
    try {
      const res = await writer.client.send(
        new PutObjectCommand({
          Bucket: DATA_BUCKET,
          Key: key,
          Body: payload,
          ContentType: "application/octet-stream",
        }),
        { abortSignal: abortSignal() }
      );
      savescum.always("s3_churn_put_etag_valid", (res.ETag ?? "") === expectedEtag, {
        node: writer.nodeId,
        key,
        got: res.ETag,
        expected: expectedEtag,
      });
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
          Body: Buffer.from(`churn-aborted-part-${churnSeq}`),
        }),
        { abortSignal: abortSignal() }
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
        { abortSignal: abortSignal() }
      );
      const body = (await got.Body?.transformToString()) ?? "";
      savescum.always(
        "s3_churn_surviving_key_exact",
        body === lastPayload && got.ETag === lastEtag,
        { node: reader.nodeId, key: lastKey, gotEtag: got.ETag, expectedEtag: lastEtag }
      );
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(churn)", reader, st, err);
      if (st === 404) {
        savescum.always("s3_churn_surviving_key_durable", false, {
          node: reader.nodeId,
          key: lastKey,
        });
      }
    }
  }
}

export async function doGcConcurrentReadRace(): Promise<void> {
  gcRaceSeq += 1;
  const key = `gcrace/k-${gcRaceSeq}.dat`;
  const v1 = buildPayload(key, gcRaceSeq * 10 + 1, 16);
  const v2 = buildPayload(key, gcRaceSeq * 10 + 2, 16);
  const etag1 = md5Etag(v1);
  const etag2 = md5Etag(v2);

  const [n1, n2, n3] = pickThreeNodes();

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
      savescum.always("s3_gc_read_race_intact", validV1 || validV2, {
        node: reader.nodeId,
        key,
        gotEtag: got.ETag,
        etag1,
        etag2,
      });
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
    savescum.reachable("gc_concurrent_read_race_ok");
  }
}
