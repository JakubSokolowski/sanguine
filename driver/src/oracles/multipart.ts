import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListMultipartUploadsCommand,
  ListPartsCommand,
  PutObjectCommand,
  UploadPartCommand,
  UploadPartCopyCommand,
} from "@aws-sdk/client-s3";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { DATA_BUCKET, LARGE_TIMEOUT_MS } from "../config";
import { pickNode, pickThreeNodes } from "../cluster";
import { compositeEtag, md5Base64, md5Etag, sha256Hex } from "../crypto";
import { abortSignal, assertAllowedHttpStatus, errorNameOf, httpStatusOf, rawHttpRequest } from "../http-raw";
import { buildSigV4Headers } from "../sigv4";

let mpuSeq = 0;
let uploadPartCopySeq = 0;
let mpuOvSeq = 0;
let largeDone = false;
let largeUploadPartCopyDone = false;

export function isLargeObjectDone(): boolean {
  return largeDone;
}

export async function doMultipartUploadFlow(): Promise<void> {
  mpuSeq += 1;
  const key = `mpu/obj-${mpuSeq}.bin`;
  const abortKey = `mpu/abort-${mpuSeq}.bin`;
  const [n1, n2, n3] = pickThreeNodes();

  // 1. Full Create -> UploadPart x2 (across different nodes) -> ListParts -> ListMultipartUploads -> Complete -> Get + Cross-Part Range.
  let uploadId: string | undefined;
  try {
    const initRes = await n1.client.send(
      new CreateMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        ContentType: "application/octet-stream",
      }),
      { abortSignal: abortSignal() }
    );
    uploadId = initRes.UploadId;
  } catch (err) {
    assertAllowedHttpStatus("CreateMultipartUpload", n1, httpStatusOf(err), err);
    return;
  }
  if (!uploadId) return;

  const part1Buf = Buffer.from(`P1-${mpuSeq}-`.repeat(512), "utf8");
  const part2Buf = Buffer.from(`P2-${mpuSeq}-`.repeat(512), "utf8");
  let etag1: string | undefined;
  let etag2: string | undefined;

  try {
    const r1 = await n2.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uploadId,
        PartNumber: 1,
        Body: part1Buf,
      }),
      { abortSignal: abortSignal() }
    );
    etag1 = r1.ETag;
    {
      const ok = etag1 === md5Etag(part1Buf);
      assertAlways("s3_multipart_part1_etag", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      etag1,
      expected: md5Etag(part1Buf),
    } })));
    }
  } catch (err) {
    assertAllowedHttpStatus("UploadPart(1)", n2, httpStatusOf(err), err);
    return;
  }

  try {
    const r2 = await n3.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uploadId,
        PartNumber: 2,
        Body: part2Buf,
      }),
      { abortSignal: abortSignal() }
    );
    etag2 = r2.ETag;
    {
      const ok = etag2 === md5Etag(part2Buf);
      assertAlways("s3_multipart_part2_etag", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n3.nodeId,
      etag2,
      expected: md5Etag(part2Buf),
    } })));
    }
  } catch (err) {
    assertAllowedHttpStatus("UploadPart(2)", n3, httpStatusOf(err), err);
    return;
  }

  if (!etag1 || !etag2) return;

  try {
    await n1.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_multipart_uncommitted_invisible", false, undefined, oracleOpts(false, () => ({
      expected: "HTTP 404",
      actual: "HTTP 200",
      details: {
        node: n1.nodeId,
        key,
        reason: "Uncommitted multipart object was visible before CompleteMultipartUpload",
      },
    })));
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(mpu-before)", n1, st, err);
    if (st === 404) {
      assertAlways("s3_multipart_uncommitted_invisible", true, undefined, oracleOpts(true, () => ({})));
    }
  }

  // ListParts + ListMultipartUploads checks.
  try {
    const lp = await n1.client.send(
      new ListPartsCommand({ Bucket: DATA_BUCKET, Key: key, UploadId: uploadId }),
      { abortSignal: abortSignal() }
    );
    const pnums = (lp.Parts ?? []).map((p) => p.PartNumber);
    {
      const ok = pnums.length === 2 && pnums[0] === 1 && pnums[1] === 2;
      assertAlways("s3_multipart_list_parts_ok", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n1.nodeId,
      pnums,
    } })));
    }
    markReachable("s3_multipart_list_parts");
  } catch (err) {
    assertAllowedHttpStatus("ListParts", n1, httpStatusOf(err), err);
  }

  try {
    const lu = await n2.client.send(
      new ListMultipartUploadsCommand({ Bucket: DATA_BUCKET, Prefix: "mpu/" }),
      { abortSignal: abortSignal() }
    );
    const found = (lu.Uploads ?? []).some((u) => u.UploadId === uploadId && u.Key === key);
    assertAlways("s3_multipart_list_uploads_contains_active", found, undefined, oracleOpts(found, () => ({ details: {
      node: n2.nodeId,
      uploadId,
    } })));
    if (found) markReachable("s3_multipart_list_uploads");
  } catch (err) {
    assertAllowedHttpStatus("ListMultipartUploads", n2, httpStatusOf(err), err);
  }

  // CompleteMultipartUpload on n3.
  const expectedComposite = compositeEtag([etag1, etag2]);
  try {
    const comp = await n3.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uploadId,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: etag1 },
            { PartNumber: 2, ETag: etag2 },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    {
      const ok = comp.ETag === expectedComposite;
      assertAlways("s3_multipart_composite_etag_valid", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n3.nodeId,
      got: comp.ETag,
      expected: expectedComposite,
    } })));
    }
    markReachable("s3_multipart_completed");
  } catch (err) {
    assertAllowedHttpStatus("CompleteMultipartUpload", n3, httpStatusOf(err), err);
    return;
  }

  const fullExpected = Buffer.concat([part1Buf, part2Buf]);
  try {
    const got = await n1.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_multipart_durable_after_complete", true, undefined, oracleOpts(true, () => ({})));
    const gotBytes = Buffer.from(await got.Body!.transformToByteArray());
    {
      const ok = gotBytes.equals(fullExpected) && got.ETag === expectedComposite;
      assertAlways("s3_multipart_get_exact", ok, undefined, oracleOpts(ok, () => ({ details: { node: n1.nodeId, key, gotLen: gotBytes.length, expectedLen: fullExpected.length } })));
    }
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(mpu-after)", n1, st, err);
    if (st === 404) {
      assertAlways("s3_multipart_durable_after_complete", false, undefined, oracleOpts(false, () => ({ details: { node: n1.nodeId, key } })));
    }
  }

  const boundaryStart = Math.max(0, part1Buf.length - 64);
  const boundaryEnd = Math.min(fullExpected.length - 1, part1Buf.length + 63);
  try {
    const rngRes = await n2.client.send(
      new GetObjectCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        Range: `bytes=${boundaryStart}-${boundaryEnd}`,
      }),
      { abortSignal: abortSignal() }
    );
    const slice = Buffer.from(await rngRes.Body!.transformToByteArray());
    const wantSlice = fullExpected.subarray(boundaryStart, boundaryEnd + 1);
    {
      const ok = slice.equals(wantSlice);
      assertAlways("s3_multipart_range_cross_part", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      key,
      gotLen: slice.length,
      wantLen: wantSlice.length,
    } })));
    }
    if (slice.equals(wantSlice)) markReachable("s3_multipart_range_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObject(mpu-range)", n2, httpStatusOf(err), err);
  }

  // 2. AbortMultipartUpload flow.
  try {
    const abInit = await n2.client.send(
      new CreateMultipartUploadCommand({ Bucket: DATA_BUCKET, Key: abortKey }),
      { abortSignal: abortSignal() }
    );
    if (abInit.UploadId) {
      await n1.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: abortKey,
          UploadId: abInit.UploadId,
          PartNumber: 1,
          Body: Buffer.from("aborted-part-bytes"),
        }),
        { abortSignal: abortSignal() }
      );
      await n3.client.send(
        new AbortMultipartUploadCommand({
          Bucket: DATA_BUCKET,
          Key: abortKey,
          UploadId: abInit.UploadId,
        }),
        { abortSignal: abortSignal() }
      );
      markReachable("s3_multipart_aborted");
    }
  } catch (err) {
    assertAllowedHttpStatus("AbortMultipartUpload", n3, httpStatusOf(err), err);
  }
}

export async function doLargeObjectRoundtrip(): Promise<void> {
  if (largeDone) return;
  const key = "large/big.bin";
  // 1.1 MiB payload (> 1 MiB) with deterministic content.
  const chunk = Buffer.from("SANGUINE-LARGE-1MIB-BLOCK-0123456789abcdef\n", "utf8");
  const repeats = Math.ceil(1_150_000 / chunk.length);
  const payload = Buffer.concat(Array.from({ length: repeats }, () => chunk)).subarray(0, 1_150_000);
  const expectedEtag = md5Etag(payload);
  const expectedSha = sha256Hex(payload);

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
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    {
      const ok = put.ETag === expectedEtag;
      assertAlways("s3_large_put_etag", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: writer.nodeId,
      got: put.ETag,
      expected: expectedEtag,
    } })));
    }
  } catch (err) {
    assertAllowedHttpStatus("PutObject(large)", writer, httpStatusOf(err), err);
    return;
  }

  try {
    const got = await reader.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    assertAlways("s3_large_object_durable", true, undefined, oracleOpts(true, () => ({})));
    const bytes = Buffer.from(await got.Body!.transformToByteArray());
    // Under mid-stream tcp_rst faults, Bun's fetch stream can resolve short instead of throwing.
    // Only treat a short read as transport truncation when the server declared the exact Content-Length.
    if (got.ContentLength === payload.length && bytes.length < payload.length) {
      return;
    }
    const ok = bytes.length === payload.length && sha256Hex(bytes) === expectedSha;
    assertAlways("s3_large_object_roundtrip", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: reader.nodeId,
      gotLen: bytes.length,
      expectedLen: payload.length,
      contentLength: got.ContentLength ?? null,
    } })));
    if (ok) {
      largeDone = true;
      markReachable("s3_large_object_ok");
    }
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(large)", reader, st, err);
    if (st === 404) {
      assertAlways("s3_large_object_durable", false, undefined, oracleOpts(false, () => ({ details: { node: reader.nodeId, key } })));
    }
  }
}

export async function doUploadPartCopyCheck(): Promise<void> {
  uploadPartCopySeq += 1;
  const srcKey = `partcopy/src-${uploadPartCopySeq}.bin`;
  const dstKey = `partcopy/dst-${uploadPartCopySeq}.bin`;
  const part1Size = 6144;
  const part2Size = 6144;
  const totalSize = part1Size + part2Size;
  const unit = Buffer.from(`UPC-${uploadPartCopySeq}-0123456789abcdef`, "utf8");
  const repeats = Math.ceil(totalSize / unit.length);
  const srcBuf = Buffer.concat(Array.from({ length: repeats }, () => unit)).subarray(0, totalSize);
  const p1Expected = srcBuf.subarray(0, part1Size);
  const p2Expected = srcBuf.subarray(part1Size, totalSize);

  const [n1, n2, n3] = pickThreeNodes();

  try {
    await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: srcKey,
        Body: srcBuf,
        ContentType: "application/octet-stream",
      }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(upload-part-copy-src)", n1, httpStatusOf(err), err);
    return;
  }

  let uploadId: string | undefined;
  try {
    const init = await n2.client.send(
      new CreateMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        ContentType: "application/octet-stream",
        Metadata: { origin: "upload-part-copy" },
      }),
      { abortSignal: abortSignal() }
    );
    uploadId = init.UploadId;
  } catch (err) {
    assertAllowedHttpStatus("CreateMultipartUpload(upload-part-copy)", n2, httpStatusOf(err), err);
    return;
  }
  if (!uploadId) return;

  let et1: string | undefined;
  let et2: string | undefined;
  try {
    const c1 = await n3.client.send(
      new UploadPartCopyCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        UploadId: uploadId,
        PartNumber: 1,
        CopySource: `${DATA_BUCKET}/${srcKey}`,
        CopySourceRange: `bytes=0-${part1Size - 1}`,
      }),
      { abortSignal: abortSignal() }
    );
    et1 = c1.CopyPartResult?.ETag;
  } catch (err) {
    assertAllowedHttpStatus("UploadPartCopy(1)", n3, httpStatusOf(err), err);
    return;
  }

  try {
    const c2 = await n1.client.send(
      new UploadPartCopyCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        UploadId: uploadId,
        PartNumber: 2,
        CopySource: `${DATA_BUCKET}/${srcKey}`,
        CopySourceRange: `bytes=${part1Size}-${totalSize - 1}`,
      }),
      { abortSignal: abortSignal() }
    );
    et2 = c2.CopyPartResult?.ETag;
  } catch (err) {
    assertAllowedHttpStatus("UploadPartCopy(2)", n1, httpStatusOf(err), err);
    return;
  }
  if (!et1 || !et2) return;

  const expectedComposite = compositeEtag([et1, et2]);
  try {
    const comp = await n2.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        UploadId: uploadId,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: et1 },
            { PartNumber: 2, ETag: et2 },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    {
      const ok = comp.ETag === expectedComposite;
      assertAlways("s3_upload_part_copy_complete_etag", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      got: comp.ETag,
      expected: expectedComposite,
    } })));
    }
    if (comp.ETag === expectedComposite) {
      markReachable("s3_upload_part_copy_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("CompleteMultipartUpload(upload-part-copy)", n2, httpStatusOf(err), err);
    return;
  }

  try {
    const got = await n3.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey }),
      { abortSignal: abortSignal() }
    );
    const bytes = Buffer.from(await got.Body!.transformToByteArray());
    const ok =
      bytes.equals(srcBuf) &&
      got.ETag === expectedComposite &&
      got.Metadata?.origin === "upload-part-copy";
    assertAlways("s3_upload_part_copy_get_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n3.nodeId,
      dstKey,
      gotLen: bytes.length,
      expectedLen: srcBuf.length,
      metadata: got.Metadata ?? {},
    } })));
  } catch (err) {
    assertAllowedHttpStatus("GetObject(upload-part-copy)", n3, httpStatusOf(err), err);
  }

  try {
    const gp1 = await n1.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey, PartNumber: 1 }),
      { abortSignal: abortSignal() }
    );
    const p1Bytes = Buffer.from(await gp1.Body!.transformToByteArray());
    const ok = p1Bytes.equals(p1Expected) && gp1.PartsCount === 2;
    assertAlways("s3_part_number_get_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n1.nodeId,
      dstKey,
      gotLen: p1Bytes.length,
      wantLen: p1Expected.length,
      partsCount: gp1.PartsCount ?? null,
    } })));
    if (ok) markReachable("s3_part_number_read_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObject(partNumber=1)", n1, httpStatusOf(err), err);
  }

  try {
    const hp2 = await n2.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey, PartNumber: 2 }),
      { abortSignal: abortSignal() }
    );
    const ok = hp2.ContentLength === p2Expected.length && hp2.PartsCount === 2;
    assertAlways("s3_part_number_head_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      dstKey,
      contentLength: hp2.ContentLength ?? null,
      partsCount: hp2.PartsCount ?? null,
    } })));
  } catch (err) {
    assertAllowedHttpStatus("HeadObject(partNumber=2)", n2, httpStatusOf(err), err);
  }
}

export async function checkLargeEcUploadPartCopy(): Promise<void> {
  const [n1, n2, n3] = pickThreeNodes();

  const badMd5Path = `/${DATA_BUCKET}/adv-badmd5.txt`;
  const badMd5Body = Buffer.from("actual-body-bytes", "utf8");
  const wrongMd5B64 = md5Base64("different-bytes");
  const md5Hdrs = {
    ...buildSigV4Headers({
      method: "PUT",
      path: badMd5Path,
      hostHeader: n1.hostHeader,
      body: badMd5Body,
      date: new Date(),
    }),
    "Content-MD5": wrongMd5B64,
  };
  const md5Res = await rawHttpRequest({
    host: n1.host,
    port: n1.port,
    method: "PUT",
    target: badMd5Path,
    headers: md5Hdrs,
    body: badMd5Body,
  });
  if (md5Res !== null && md5Res.status !== 503 && md5Res.status !== 403) {
    const txt = md5Res.body.toString("utf8");
    const ok = md5Res.status === 400 && txt.includes("BadDigest");
    assertAlways("s3_adv_bad_md5_rejected", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n1.nodeId,
      status: md5Res.status,
      body: txt.slice(0, 120),
    } })));
    if (ok) markReachable("s3_adv_bad_md5_400_ok");
  }

  if (largeUploadPartCopyDone) return;

  // Upload a 2.2 MiB 3-part EC multipart source object across 3 nodes, then server-side copy via
  const srcKey = "adv-large/src-2m.bin";
  const dstKey = "adv-large/upc-2m.bin";
  const p1Size = 750_000;
  const p2Size = 750_000;
  const p3Size = 750_000;
  const totalSize = p1Size + p2Size + p3Size;
  const seedChunk = Buffer.from("SANGUINE-ADV-2MIB-EC-UPC-0123456789abcdef\n", "utf8");
  const fullBuf = Buffer.concat(
    Array.from({ length: Math.ceil(totalSize / seedChunk.length) }, () => seedChunk)
  ).subarray(0, totalSize);
  const wantSha = sha256Hex(fullBuf);

  try {
    const initSrc = await n1.client.send(
      new CreateMultipartUploadCommand({ Bucket: DATA_BUCKET, Key: srcKey }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    if (!initSrc.UploadId) return;
    const [sp1, sp2, sp3] = await Promise.all([
      n1.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: srcKey,
          UploadId: initSrc.UploadId,
          PartNumber: 1,
          Body: fullBuf.subarray(0, p1Size),
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
      n2.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: srcKey,
          UploadId: initSrc.UploadId,
          PartNumber: 2,
          Body: fullBuf.subarray(p1Size, p1Size + p2Size),
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
      n3.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: srcKey,
          UploadId: initSrc.UploadId,
          PartNumber: 3,
          Body: fullBuf.subarray(p1Size + p2Size, totalSize),
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
    ]);
    if (!sp1.ETag || !sp2.ETag || !sp3.ETag) return;
    await n2.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: srcKey,
        UploadId: initSrc.UploadId,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: sp1.ETag },
            { PartNumber: 2, ETag: sp2.ETag },
            { PartNumber: 3, ETag: sp3.ETag },
          ],
        },
      }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );

    // Non-aligned 3-part UploadPartCopy: [0..699999], [700000..1599999], [1600000..totalSize-1]
    const initDst = await n3.client.send(
      new CreateMultipartUploadCommand({ Bucket: DATA_BUCKET, Key: dstKey }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    if (!initDst.UploadId) return;
    const [cp1, cp2, cp3] = await Promise.all([
      n2.client.send(
        new UploadPartCopyCommand({
          Bucket: DATA_BUCKET,
          Key: dstKey,
          UploadId: initDst.UploadId,
          PartNumber: 1,
          CopySource: `${DATA_BUCKET}/${srcKey}`,
          CopySourceRange: "bytes=0-699999",
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
      n3.client.send(
        new UploadPartCopyCommand({
          Bucket: DATA_BUCKET,
          Key: dstKey,
          UploadId: initDst.UploadId,
          PartNumber: 2,
          CopySource: `${DATA_BUCKET}/${srcKey}`,
          CopySourceRange: "bytes=700000-1599999",
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
      n1.client.send(
        new UploadPartCopyCommand({
          Bucket: DATA_BUCKET,
          Key: dstKey,
          UploadId: initDst.UploadId,
          PartNumber: 3,
          CopySource: `${DATA_BUCKET}/${srcKey}`,
          CopySourceRange: `bytes=1600000-${totalSize - 1}`,
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
    ]);
    const e1 = cp1.CopyPartResult?.ETag;
    const e2 = cp2.CopyPartResult?.ETag;
    const e3 = cp3.CopyPartResult?.ETag;
    if (!e1 || !e2 || !e3) return;
    await n1.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        UploadId: initDst.UploadId,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: e1 },
            { PartNumber: 2, ETag: e2 },
            { PartNumber: 3, ETag: e3 },
          ],
        },
      }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );

    const gotFull = await n3.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    const fullBytes = Buffer.from(await gotFull.Body!.transformToByteArray());
    if (gotFull.ContentLength === totalSize && fullBytes.length < totalSize) {
      return;
    }
    const shaOk = fullBytes.length === totalSize && sha256Hex(fullBytes) === wantSha;
    assertAlways("s3_adv_large_upc_sha256_exact", shaOk, undefined, oracleOpts(shaOk, () => ({ details: {
      node: n3.nodeId,
      gotLen: fullBytes.length,
      wantLen: totalSize,
    } })));

    const gotP2 = await n2.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey, PartNumber: 2 }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    const p2Bytes = Buffer.from(await gotP2.Body!.transformToByteArray());
    const p2WantLen = 900_000;
    if (gotP2.ContentLength === p2WantLen && p2Bytes.length < p2WantLen) {
      return;
    }
    const p2Ok = p2Bytes.equals(fullBuf.subarray(700_000, 1_600_000)) && gotP2.PartsCount === 3;
    assertAlways("s3_adv_large_upc_part2_exact", p2Ok, undefined, oracleOpts(p2Ok, () => ({ details: {
      node: n2.nodeId,
      gotLen: p2Bytes.length,
      partsCount: gotP2.PartsCount ?? null,
    } })));

    const gotRng = await n1.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey, Range: "bytes=699900-700099" }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    const rngBytes = Buffer.from(await gotRng.Body!.transformToByteArray());
    const rngOk = rngBytes.equals(fullBuf.subarray(699_900, 700_100));
    assertAlways("s3_adv_large_upc_cross_range_exact", rngOk, undefined, oracleOpts(rngOk, () => ({ details: {
      node: n1.nodeId,
      gotLen: rngBytes.length,
    } })));

    if (shaOk && p2Ok && rngOk) {
      largeUploadPartCopyDone = true;
      markReachable("s3_adv_large_upc_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("LargeEcUpc(adv)", n1, httpStatusOf(err), err);
  }
}

export async function checkMultipartPartOverwrite(): Promise<void> {
  mpuOvSeq += 1;
  const key = `adv-mpu-ov/k-${mpuOvSeq}.bin`;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  const p1Old = Buffer.from(`OLD-P1-${mpuOvSeq}-`.repeat(128), "utf8");
  const p1New = Buffer.from(`NEW-P1-${mpuOvSeq}-`.repeat(192), "utf8");
  const p2 = Buffer.from(`PART-2-${mpuOvSeq}-`.repeat(160), "utf8");

  let uid: string | undefined;
  let et1Old: string | undefined;
  let et1New: string | undefined;
  let et2: string | undefined;
  try {
    const init = await n1.client.send(
      new CreateMultipartUploadCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    uid = init.UploadId;
    if (!uid) return;
    et2 = (
      await n2.client.send(
        new UploadPartCommand({ Bucket: DATA_BUCKET, Key: key, UploadId: uid, PartNumber: 2, Body: p2 }),
        { abortSignal: abortSignal() }
      )
    ).ETag;
    et1Old = (
      await n1.client.send(
        new UploadPartCommand({ Bucket: DATA_BUCKET, Key: key, UploadId: uid, PartNumber: 1, Body: p1Old }),
        { abortSignal: abortSignal() }
      )
    ).ETag;
    et1New = (
      await n2.client.send(
        new UploadPartCommand({ Bucket: DATA_BUCKET, Key: key, UploadId: uid, PartNumber: 1, Body: p1New }),
        { abortSignal: abortSignal() }
      )
    ).ETag;
  } catch (err) {
    assertAllowedHttpStatus("UploadPart(adv-ov)", n1, httpStatusOf(err), err);
    return;
  }
  if (!uid || !et1Old || !et1New || !et2) return;

  try {
    await n1.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uid,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: et1Old },
            { PartNumber: 2, ETag: et2 },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_adv_mpu_stale_etag_rejected", false, undefined, oracleOpts(false, () => ({
      expected: "HTTP 400 InvalidPart",
      actual: "HTTP 200",
      details: { node: n1.nodeId, key },
    })));
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("CompleteMultipart(stale-etag)", n1, st, err);
    if (st === 400) {
      const code = errorNameOf(err);
      const ok = code === "InvalidPart";
      assertAlways("s3_adv_mpu_stale_etag_rejected", ok, undefined, oracleOpts(ok, () => ({
        expected: "HTTP 400 InvalidPart",
        actual: `HTTP 400 ${code}`,
        details: { node: n1.nodeId, key, error: code },
      })));
      if (ok) markReachable("s3_adv_mpu_stale_etag_400_ok");
    }
  }

  try {
    await n2.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uid,
        MultipartUpload: {
          Parts: [
            { PartNumber: 2, ETag: et2 },
            { PartNumber: 1, ETag: et1New },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_adv_mpu_bad_order_rejected", false, undefined, oracleOpts(false, () => ({
      expected: "HTTP 400 InvalidPartOrder",
      actual: "HTTP 200",
      details: { node: n2.nodeId, key },
    })));
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("CompleteMultipart(bad-order)", n2, st, err);
    if (st === 400) {
      const code = errorNameOf(err);
      const ok = code === "InvalidPartOrder";
      assertAlways("s3_adv_mpu_bad_order_rejected", ok, undefined, oracleOpts(ok, () => ({
        expected: "HTTP 400 InvalidPartOrder",
        actual: `HTTP 400 ${code}`,
        details: { node: n2.nodeId, key, error: code },
      })));
      if (ok) markReachable("s3_adv_mpu_bad_order_400_ok");
    }
  }

  try {
    await n1.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uid,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: et1New },
            { PartNumber: 2, ETag: et2 },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    const got = await n2.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const bytes = Buffer.from(await got.Body!.transformToByteArray());
    const want = Buffer.concat([p1New, p2]);
    const ok = bytes.equals(want);
    assertAlways("s3_adv_mpu_overwrite_assembled_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      key,
      gotLen: bytes.length,
      wantLen: want.length,
    } })));
    if (ok) markReachable("s3_adv_mpu_overwrite_ok");
  } catch (err) {
    assertAllowedHttpStatus("Complete/Get(adv-ov)", n1, httpStatusOf(err), err);
  }
}
