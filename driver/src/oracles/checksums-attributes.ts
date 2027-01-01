import {
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  GetObjectAttributesCommand,
  GetObjectCommand,
  HeadObjectCommand,
  PutObjectCommand,
  UploadPartCommand,
} from "@aws-sdk/client-s3";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { ACCESS_KEY, DATA_BUCKET, REGION, SECRET_KEY } from "../config";
import { pickThreeNodes } from "../cluster";
import {
  compositeSha256Base64,
  crc32cBase64,
  hmacSha256Hex,
  sha256Base64,
  sha256Hex,
} from "../crypto";
import { abortSignal, assertAllowedHttpStatus, errorNameOf, httpStatusOf, rawHttpRequest } from "../http-raw";
import { deriveSigningKey, formatAmzDate, sigv4Encode } from "../sigv4";

let ckSeq = 0;
let attrSeq = 0;

export async function doFlexibleChecksumCheck(): Promise<void> {
  ckSeq += 1;
  const singleKey = `checksum/single-${ckSeq}.dat`;
  const trailerKey = `checksum/trailer-${ckSeq}.dat`;
  const mpuKey = `checksum/mpu-${ckSeq}.bin`;
  const payload = Buffer.from(`checksum-payload-${ckSeq}-123456789`, "utf8");
  const wantCrc32c = crc32cBase64(payload);

  const [n1, n2, n3] = pickThreeNodes();

  try {
    const putRes = await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: singleKey,
        Body: payload,
        ContentType: "application/octet-stream",
        ChecksumAlgorithm: "CRC32C",
        ChecksumCRC32C: wantCrc32c,
      }),
      { abortSignal: abortSignal() }
    );
    {
      const ok = putRes.ChecksumCRC32C === wantCrc32c;
      assertAlways("s3_checksum_put_crc32c_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n1.nodeId,
      singleKey,
      got: putRes.ChecksumCRC32C ?? null,
      want: wantCrc32c,
    } })));
    }
    if (putRes.ChecksumCRC32C === wantCrc32c) {
      markReachable("s3_checksum_put_checksum_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("PutObject(checksum-crc32c)", n1, httpStatusOf(err), err);
    return;
  }

  try {
    const hd = await n2.client.send(
      new HeadObjectCommand({
        Bucket: DATA_BUCKET,
        Key: singleKey,
        ChecksumMode: "ENABLED",
      }),
      { abortSignal: abortSignal() }
    );
    const ok = hd.ChecksumCRC32C === wantCrc32c;
    assertAlways("s3_checksum_head_checksum_enabled_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      singleKey,
      got: hd.ChecksumCRC32C ?? null,
      want: wantCrc32c,
    } })));
    if (ok) markReachable("s3_checksum_head_checksum_enabled_ok");
  } catch (err) {
    assertAllowedHttpStatus("HeadObject(checksum-crc32c)", n2, httpStatusOf(err), err);
  }

  try {
    const gt = await n3.client.send(
      new GetObjectCommand({
        Bucket: DATA_BUCKET,
        Key: singleKey,
        ChecksumMode: "ENABLED",
      }),
      { abortSignal: abortSignal() }
    );
    const gotBytes = Buffer.from(await gt.Body!.transformToByteArray());
    const ok = gotBytes.equals(payload) && gt.ChecksumCRC32C === wantCrc32c;
    assertAlways("s3_checksum_get_checksum_enabled_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n3.nodeId,
      singleKey,
      got: gt.ChecksumCRC32C ?? null,
      want: wantCrc32c,
      gotLen: gotBytes.length,
    } })));
  } catch (err) {
    assertAllowedHttpStatus("GetObject(checksum-crc32c)", n3, httpStatusOf(err), err);
  }

  try {
    await n2.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: `checksum/bad-${ckSeq}.dat`,
        Body: payload,
        ChecksumAlgorithm: "CRC32C",
        ChecksumCRC32C: "AAAAAA==",
      }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_checksum_bad_digest_rejected", false, undefined, oracleOpts(false, () => ({
      expected: "HTTP 400 BadDigest",
      actual: "HTTP 200",
      details: {
        node: n2.nodeId,
        reason: "PutObject accepted mismatched CRC32C checksum!",
      },
    })));
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("PutObject(checksum-baddigest)", n2, st, err);
    if (st === 400) {
      const code = errorNameOf(err);
      const ok = code === "BadDigest";
      assertAlways("s3_checksum_bad_digest_rejected", ok, undefined, oracleOpts(ok, () => ({
        expected: "HTTP 400 BadDigest",
        actual: `HTTP 400 ${code}`,
        details: { node: n2.nodeId, error: code },
      })));
      if (ok) markReachable("s3_checksum_bad_digest_400_ok");
    }
  }

  const trailerPath = `/${DATA_BUCKET}/${trailerKey}`;
  const trDate = new Date();
  const { amzDate, dateStamp } = formatAmzDate(trDate);
  const scope = `${dateStamp}/${REGION}/s3/aws4_request`;
  const modeHdr = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";
  const canonHdrs =
    `content-encoding:aws-chunked\n` +
    `host:${n2.hostHeader}\n` +
    `x-amz-content-sha256:${modeHdr}\n` +
    `x-amz-date:${amzDate}\n` +
    `x-amz-decoded-content-length:${payload.length}\n` +
    `x-amz-trailer:x-amz-checksum-crc32c\n`;
  const signedHdrs =
    "content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-trailer";
  const canonReq = `PUT\n${sigv4Encode(trailerPath, false)}\n\n${canonHdrs}\n${signedHdrs}\n${modeHdr}`;
  const sts = `AWS4-HMAC-SHA256\n${amzDate}\n${scope}\n${sha256Hex(canonReq)}`;
  const kSigning = deriveSigningKey(SECRET_KEY, dateStamp);
  const seedSig = hmacSha256Hex(kSigning, sts);
  const emptyHash = sha256Hex(Buffer.alloc(0));
  const c1Sts = `AWS4-HMAC-SHA256-PAYLOAD\n${amzDate}\n${scope}\n${seedSig}\n${emptyHash}\n${sha256Hex(payload)}`;
  const c1Sig = hmacSha256Hex(kSigning, c1Sts);
  const c0Sts = `AWS4-HMAC-SHA256-PAYLOAD\n${amzDate}\n${scope}\n${c1Sig}\n${emptyHash}\n${emptyHash}`;
  const c0Sig = hmacSha256Hex(kSigning, c0Sts);
  const trSts = `AWS4-HMAC-SHA256-TRAILER\n${amzDate}\n${scope}\n${c0Sig}\n${sha256Hex(`x-amz-checksum-crc32c:${wantCrc32c}\n`)}`;
  const trSig = hmacSha256Hex(kSigning, trSts);
  const wireBody = Buffer.concat([
    Buffer.from(`${payload.length.toString(16)};chunk-signature=${c1Sig}\r\n`, "utf8"),
    payload,
    Buffer.from(
      `\r\n0;chunk-signature=${c0Sig}\r\nx-amz-checksum-crc32c:${wantCrc32c}\r\nx-amz-trailer-signature:${trSig}\r\n\r\n`,
      "utf8"
    ),
  ]);
  const trRes = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "PUT",
    target: trailerPath,
    headers: {
      Host: n2.hostHeader,
      "Content-Encoding": "aws-chunked",
      "x-amz-date": amzDate,
      "x-amz-content-sha256": modeHdr,
      "x-amz-decoded-content-length": String(payload.length),
      "x-amz-trailer": "x-amz-checksum-crc32c",
      Authorization: `AWS4-HMAC-SHA256 Credential=${ACCESS_KEY}/${scope}, SignedHeaders=${signedHdrs}, Signature=${seedSig}`,
    },
    body: wireBody,
  });
  if (trRes !== null && trRes.status === 200) {
    const trOk = trRes.headers["x-amz-checksum-crc32c"] === wantCrc32c;
    assertAlways("s3_checksum_aws_chunked_trailer_put_exact", trOk, undefined, oracleOpts(trOk, () => ({ details: {
      node: n2.nodeId,
      trailerKey,
      got: trRes.headers["x-amz-checksum-crc32c"] ?? null,
      want: wantCrc32c,
    } })));
    if (trOk) markReachable("s3_checksum_aws_chunked_trailer_ok");
  }

  const p1 = Buffer.from(`CK-MPU-P1-${ckSeq}-`.repeat(256), "utf8");
  const p2 = Buffer.from(`CK-MPU-P2-${ckSeq}-`.repeat(256), "utf8");
  const p1Sha = sha256Base64(p1);
  const p2Sha = sha256Base64(p2);
  const wantCompSha = compositeSha256Base64([p1, p2]);

  let uid: string | undefined;
  try {
    const init = await n1.client.send(
      new CreateMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        ChecksumAlgorithm: "SHA256",
      }),
      { abortSignal: abortSignal() }
    );
    uid = init.UploadId;
  } catch (err) {
    assertAllowedHttpStatus("CreateMultipartUpload(checksum-sha256)", n1, httpStatusOf(err), err);
    return;
  }
  if (!uid) return;

  let et1: string | undefined;
  let et2: string | undefined;
  try {
    const u1 = await n2.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        PartNumber: 1,
        Body: p1,
        ChecksumAlgorithm: "SHA256",
        ChecksumSHA256: p1Sha,
      }),
      { abortSignal: abortSignal() }
    );
    et1 = u1.ETag;
    const u2 = await n3.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        PartNumber: 2,
        Body: p2,
        ChecksumAlgorithm: "SHA256",
        ChecksumSHA256: p2Sha,
      }),
      { abortSignal: abortSignal() }
    );
    et2 = u2.ETag;
  } catch (err) {
    assertAllowedHttpStatus("UploadPart(checksum-sha256)", n2, httpStatusOf(err), err);
    return;
  }
  if (!et1 || !et2) return;

  try {
    const comp = await n1.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        ChecksumSHA256: wantCompSha,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: et1, ChecksumSHA256: p1Sha },
            { PartNumber: 2, ETag: et2, ChecksumSHA256: p2Sha },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    const compOk = comp.ChecksumSHA256 === wantCompSha;
    assertAlways("s3_checksum_multipart_composite_checksum_exact", compOk, undefined, oracleOpts(compOk, () => ({ details: {
      node: n1.nodeId,
      mpuKey,
      got: comp.ChecksumSHA256 ?? null,
      want: wantCompSha,
    } })));
    if (compOk) markReachable("s3_checksum_multipart_composite_checksum_ok");
  } catch (err) {
    assertAllowedHttpStatus("CompleteMultipartUpload(checksum-sha256)", n1, httpStatusOf(err), err);
  }
}

export async function doGetObjectAttributesCheck(): Promise<void> {
  attrSeq += 1;
  const mpuKey = `attributes/mpu-${attrSeq}.bin`;
  const p1 = Buffer.from(`ATTR-P1-${attrSeq}-`.repeat(128), "utf8");
  const p2 = Buffer.from(`ATTR-P2-${attrSeq}-`.repeat(192), "utf8");
  const p1Sha = sha256Base64(p1);
  const p2Sha = sha256Base64(p2);
  const wantCompSha = compositeSha256Base64([p1, p2]);
  const wantCompBase = wantCompSha.slice(0, wantCompSha.lastIndexOf("-"));

  const [n1, n2, n3] = pickThreeNodes();

  let uid: string | undefined;
  let et1: string | undefined;
  let et2: string | undefined;
  let compEtag: string | undefined;
  try {
    const init = await n1.client.send(
      new CreateMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        ChecksumAlgorithm: "SHA256",
      }),
      { abortSignal: abortSignal() }
    );
    uid = init.UploadId;
    if (!uid) return;
    const u1 = await n2.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        PartNumber: 1,
        Body: p1,
        ChecksumAlgorithm: "SHA256",
        ChecksumSHA256: p1Sha,
      }),
      { abortSignal: abortSignal() }
    );
    const u2 = await n3.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        PartNumber: 2,
        Body: p2,
        ChecksumAlgorithm: "SHA256",
        ChecksumSHA256: p2Sha,
      }),
      { abortSignal: abortSignal() }
    );
    et1 = u1.ETag;
    et2 = u2.ETag;
    if (!et1 || !et2) return;
    const comp = await n2.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: et1, ChecksumSHA256: p1Sha },
            { PartNumber: 2, ETag: et2, ChecksumSHA256: p2Sha },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    compEtag = comp.ETag;
  } catch (err) {
    assertAllowedHttpStatus("Setup(object-attributes)", n1, httpStatusOf(err), err);
    return;
  }
  if (!compEtag) return;
  const unquotedEtag = compEtag.replace(/^"|"$/g, "");

  try {
    const attr1 = await n3.client.send(
      new GetObjectAttributesCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        ObjectAttributes: ["ETag", "Checksum", "ObjectParts", "StorageClass", "ObjectSize"],
        MaxParts: 1,
      }),
      { abortSignal: abortSignal() }
    );
    const p1Ok =
      attr1.ETag === unquotedEtag &&
      attr1.Checksum?.ChecksumSHA256 === wantCompBase &&
      attr1.Checksum?.ChecksumType === "COMPOSITE" &&
      attr1.StorageClass === "STANDARD" &&
      attr1.ObjectSize === p1.length + p2.length &&
      attr1.ObjectParts?.TotalPartsCount === 2 &&
      attr1.ObjectParts?.IsTruncated === true &&
      attr1.ObjectParts?.Parts?.length === 1 &&
      attr1.ObjectParts?.Parts?.[0]?.PartNumber === 1 &&
      attr1.ObjectParts?.Parts?.[0]?.ChecksumSHA256 === p1Sha;
    assertAlways("s3_checksum_get_object_attributes_page1_exact", p1Ok, undefined, oracleOpts(p1Ok, () => ({ details: {
      node: n3.nodeId,
      mpuKey,
      etag: attr1.ETag ?? null,
      wantEtag: unquotedEtag,
      checksum: attr1.Checksum ?? null,
      parts: attr1.ObjectParts ?? null,
      objectSize: attr1.ObjectSize ?? null,
    } })));
    if (p1Ok) markReachable("s3_checksum_get_object_attributes_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObjectAttributes(page1)", n3, httpStatusOf(err), err);
    return;
  }

  try {
    const attr2 = await n1.client.send(
      new GetObjectAttributesCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        ObjectAttributes: ["ObjectParts"],
        MaxParts: 1,
        PartNumberMarker: "1",
      }),
      { abortSignal: abortSignal() }
    );
    const p2Ok =
      attr2.ObjectParts?.TotalPartsCount === 2 &&
      attr2.ObjectParts?.IsTruncated === false &&
      attr2.ObjectParts?.Parts?.length === 1 &&
      attr2.ObjectParts?.Parts?.[0]?.PartNumber === 2 &&
      attr2.ObjectParts?.Parts?.[0]?.Size === p2.length &&
      attr2.ObjectParts?.Parts?.[0]?.ChecksumSHA256 === p2Sha;
    assertAlways("s3_checksum_get_object_attributes_page2_exact", p2Ok, undefined, oracleOpts(p2Ok, () => ({ details: {
      node: n1.nodeId,
      mpuKey,
      parts: attr2.ObjectParts ?? null,
    } })));
    if (p2Ok) markReachable("s3_checksum_get_object_attributes_paginated_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObjectAttributes(page2)", n1, httpStatusOf(err), err);
  }
}
