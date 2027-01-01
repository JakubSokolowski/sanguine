import {
  CopyObjectCommand,
  DeleteObjectsCommand,
  GetObjectCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { DATA_BUCKET, SENTINEL_BODY, SENTINEL_KEY } from "../config";
import { pickNode, type NodeTarget } from "../cluster";
import { md5Etag } from "../crypto";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf } from "../http-raw";
import { pickCleanPresentKey } from "./object-operations";

let copySeq = 0;
let batchSeq = 0;

export async function doRangeReadChecks(node: NodeTarget): Promise<void> {
  // Pick any clean confirmed present key (no indeterminate mutations), or fall back to sentinel.
  const picked = pickCleanPresentKey();
  const targetKey = picked?.key ?? SENTINEL_KEY;
  const targetPayload = picked?.payload ?? SENTINEL_BODY;
  const buf = Buffer.from(targetPayload, "utf8");
  const endPos = Math.min(15, buf.length - 1);

  try {
    const res = await node.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: targetKey, Range: `bytes=0-${endPos}` }),
      { abortSignal: abortSignal() }
    );
    const got = Buffer.from(await res.Body!.transformToByteArray());
    const expected = buf.subarray(0, endPos + 1);
    const expectedCr = `bytes 0-${endPos}/${buf.length}`;
    {
      const ok = got.equals(expected) && res.ContentRange === expectedCr;
      assertAlways("s3_range_206_exact", ok, undefined, oracleOpts(ok, () => ({ details: { node: node.nodeId, key: targetKey, gotCr: res.ContentRange, expectedCr } })));
    }
    markReachable("s3_range_206_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObject(Range-206)", node, httpStatusOf(err), err);
  }

  try {
    await node.client.send(
      new GetObjectCommand({
        Bucket: DATA_BUCKET,
        Key: targetKey,
        Range: `bytes=${buf.length + 100}-${buf.length + 200}`,
      }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_range_416_enforced", false, undefined, oracleOpts(false, () => ({
      expected: "HTTP 416 InvalidRange",
      actual: "HTTP 200/206",
      details: {
        node: node.nodeId,
        key: targetKey,
        reason: "Out-of-bounds Range returned 200/206 instead of 416",
      },
    })));
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(Range-416)", node, st, err);
    if (st === 416) {
      assertAlways("s3_range_416_enforced", true, undefined, oracleOpts(true, () => ({})));
      markReachable("s3_range_416_ok");
    }
  }
}

export async function doCopyObjectCheck(): Promise<void> {
  const picked = pickCleanPresentKey();
  const srcKey = picked?.key ?? SENTINEL_KEY;
  const srcBody = picked?.payload ?? SENTINEL_BODY;
  const srcEtag = picked?.etag ?? md5Etag(SENTINEL_BODY);
  copySeq += 1;
  const dstKey = `copy/c-${copySeq}.dat`;
  const writer = pickNode();
  const reader = pickNode(writer.index);

  try {
    const cp = await writer.client.send(
      new CopyObjectCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        CopySource: `${DATA_BUCKET}/${srcKey}`,
      }),
      { abortSignal: abortSignal() }
    );
    {
      const ok = cp.CopyObjectResult?.ETag === srcEtag;
      assertAlways("s3_copy_object_etag", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: writer.nodeId,
      dstKey,
      got: cp.CopyObjectResult?.ETag,
      expected: srcEtag,
    } })));
    }
    markReachable("s3_copy_object_ok");
  } catch (err) {
    assertAllowedHttpStatus("CopyObject", writer, httpStatusOf(err), err);
    return;
  }

  try {
    const got = await reader.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_copy_object_durable", true, undefined, oracleOpts(true, () => ({})));
    const body = (await got.Body?.transformToString()) ?? "";
    {
      const ok = body === srcBody && got.ETag === srcEtag;
      assertAlways("s3_copy_object_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: reader.nodeId,
      dstKey,
      gotEtag: got.ETag,
      expectedEtag: srcEtag,
    } })));
    }
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(copy)", reader, st, err);
    if (st === 404) {
      assertAlways("s3_copy_object_durable", false, undefined, oracleOpts(false, () => ({ details: { node: reader.nodeId, dstKey } })));
    }
  }
}

export async function doDeleteObjectsBatchCheck(): Promise<void> {
  batchSeq += 1;
  const k1 = `batch/b-${batchSeq}-1.txt`;
  const k2 = `batch/b-${batchSeq}-2.txt`;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  try {
    await n1.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: k1, Body: "batch-1" }),
      { abortSignal: abortSignal() }
    );
    await n1.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: k2, Body: "batch-2" }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(batch-setup)", n1, httpStatusOf(err), err);
    return;
  }

  try {
    const del = await n2.client.send(
      new DeleteObjectsCommand({
        Bucket: DATA_BUCKET,
        Delete: { Objects: [{ Key: k1 }, { Key: k2 }] },
      }),
      { abortSignal: abortSignal() }
    );
    const delKeys = new Set((del.Deleted ?? []).map((d) => d.Key));
    const ok = delKeys.has(k1) && delKeys.has(k2) && (del.Errors ?? []).length === 0;
    assertAlways("s3_delete_objects_response_ok", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      deleted: Array.from(delKeys),
      errors: del.Errors ?? [],
    } })));
    if (ok) markReachable("s3_delete_objects_ok");
  } catch (err) {
    assertAllowedHttpStatus("DeleteObjects", n2, httpStatusOf(err), err);
    return;
  }

  // Verify deleted keys return 404 on another node.
  const n3 = pickNode(n2.index);
  for (const k of [k1, k2]) {
    try {
      await n3.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: k }),
        { abortSignal: abortSignal() }
      );
      assertAlways("s3_delete_objects_no_resurrection", false, undefined, oracleOpts(false, () => ({
        expected: "HTTP 404",
        actual: "HTTP 200",
        details: {
          node: n3.nodeId,
          key: k,
        },
      })));
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(after-batch-del)", n3, st, err);
      if (st === 404) {
        assertAlways("s3_delete_objects_no_resurrection", true, undefined, oracleOpts(true, () => ({})));
      }
    }
  }
}
