import {
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  GetObjectAttributesCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListPartsCommand,
  PutObjectCommand,
  UploadPartCommand,
} from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { ACCESS_KEY, DATA_BUCKET, REGION, SECRET_KEY } from "../config";
import { pickNode, pickThreeNodes } from "../cluster";
import {
  compositeSha256Base64,
  crc32cBase64,
  hmacSha256,
  sha256Base64,
  sha256Hex,
  sha256Raw,
} from "../crypto";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf, rawHttpRequest } from "../http-raw";
import { createHmac } from "node:crypto";
import { deriveSigningKey, formatAmzDate, sigv4Encode } from "../sigv4";

let ckSeq = 0;
let attrSeq = 0;

export async function doFlexibleChecksumCheck(): Promise<void> {
  ckSeq += 1;
  const singleKey = `m8ck/single-${ckSeq}.dat`;
  const trailerKey = `m8ck/trailer-${ckSeq}.dat`;
  const mpuKey = `m8ck/mpu-${ckSeq}.bin`;
  const payload = Buffer.from(`m8-checksum-payload-${ckSeq}-123456789`, "utf8");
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
    savescum.always("s3_m8_put_crc32c_exact", putRes.ChecksumCRC32C === wantCrc32c, {
      node: n1.nodeId,
      singleKey,
      got: putRes.ChecksumCRC32C ?? null,
      want: wantCrc32c,
    });
    if (putRes.ChecksumCRC32C === wantCrc32c) {
      savescum.reachable("s3_m8_put_checksum_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("PutObject(m8-crc32c)", n1, httpStatusOf(err), err);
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
    savescum.always("s3_m8_head_checksum_enabled_exact", ok, {
      node: n2.nodeId,
      singleKey,
      got: hd.ChecksumCRC32C ?? null,
      want: wantCrc32c,
    });
    if (ok) savescum.reachable("s3_m8_head_checksum_enabled_ok");
  } catch (err) {
    assertAllowedHttpStatus("HeadObject(m8-crc32c)", n2, httpStatusOf(err), err);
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
    savescum.always("s3_m8_get_checksum_enabled_exact", ok, {
      node: n3.nodeId,
      singleKey,
      got: gt.ChecksumCRC32C ?? null,
      want: wantCrc32c,
      gotLen: gotBytes.length,
    });
  } catch (err) {
    assertAllowedHttpStatus("GetObject(m8-crc32c)", n3, httpStatusOf(err), err);
  }

  try {
    await n2.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: `m8ck/bad-${ckSeq}.dat`,
        Body: payload,
        ChecksumAlgorithm: "CRC32C",
        ChecksumCRC32C: "AAAAAA==",
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_m8_bad_digest_rejected", false, {
      node: n2.nodeId,
      reason: "PutObject accepted mismatched CRC32C checksum!",
    });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("PutObject(m8-baddigest)", n2, st, err);
    if (st === 400) {
      savescum.reachable("s3_m8_bad_digest_400_ok");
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
  const kDate = hmacSha256(`AWS4${SECRET_KEY}`, dateStamp);
  const kRegion = hmacSha256(kDate, REGION);
  const kService = hmacSha256(kRegion, "s3");
  const kSigning = hmacSha256(kService, "aws4_request");
  const seedSig = createHmac("sha256", kSigning).update(sts, "utf8").digest("hex");
  const emptyHash = sha256Hex(Buffer.alloc(0));
  const c1Sts = `AWS4-HMAC-SHA256-PAYLOAD\n${amzDate}\n${scope}\n${seedSig}\n${emptyHash}\n${sha256Hex(payload)}`;
  const c1Sig = createHmac("sha256", kSigning).update(c1Sts, "utf8").digest("hex");
  const c0Sts = `AWS4-HMAC-SHA256-PAYLOAD\n${amzDate}\n${scope}\n${c1Sig}\n${emptyHash}\n${emptyHash}`;
  const c0Sig = createHmac("sha256", kSigning).update(c0Sts, "utf8").digest("hex");
  const trSts = `AWS4-HMAC-SHA256-TRAILER\n${amzDate}\n${scope}\n${c0Sig}\n${sha256Hex(`x-amz-checksum-crc32c:${wantCrc32c}\n`)}`;
  const trSig = createHmac("sha256", kSigning).update(trSts, "utf8").digest("hex");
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
    savescum.always("s3_m8_aws_chunked_trailer_put_exact", trOk, {
      node: n2.nodeId,
      trailerKey,
      got: trRes.headers["x-amz-checksum-crc32c"] ?? null,
      want: wantCrc32c,
    });
    if (trOk) savescum.reachable("s3_m8_aws_chunked_trailer_ok");
  }

  const p1 = Buffer.from(`M8-MPU-P1-${ckSeq}-`.repeat(256), "utf8");
  const p2 = Buffer.from(`M8-MPU-P2-${ckSeq}-`.repeat(256), "utf8");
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
    assertAllowedHttpStatus("CreateMultipartUpload(m8-sha256)", n1, httpStatusOf(err), err);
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
    assertAllowedHttpStatus("UploadPart(m8-sha256)", n2, httpStatusOf(err), err);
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
    savescum.always("s3_m8_multipart_composite_checksum_exact", compOk, {
      node: n1.nodeId,
      mpuKey,
      got: comp.ChecksumSHA256 ?? null,
      want: wantCompSha,
    });
    if (compOk) savescum.reachable("s3_m8_multipart_composite_checksum_ok");
  } catch (err) {
    assertAllowedHttpStatus("CompleteMultipartUpload(m8-sha256)", n1, httpStatusOf(err), err);
  }
}

export async function doGetObjectAttributesCheck(): Promise<void> {
  attrSeq += 1;
  const mpuKey = `m8attr/mpu-${attrSeq}.bin`;
  const p1 = Buffer.from(`M8-ATTR-P1-${attrSeq}-`.repeat(128), "utf8");
  const p2 = Buffer.from(`M8-ATTR-P2-${attrSeq}-`.repeat(192), "utf8");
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
    assertAllowedHttpStatus("Setup(m8-attributes)", n1, httpStatusOf(err), err);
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
    savescum.always("s3_m8_get_object_attributes_page1_exact", p1Ok, {
      node: n3.nodeId,
      mpuKey,
      etag: attr1.ETag ?? null,
      wantEtag: unquotedEtag,
      checksum: attr1.Checksum ?? null,
      parts: attr1.ObjectParts ?? null,
      objectSize: attr1.ObjectSize ?? null,
    });
    if (p1Ok) savescum.reachable("s3_m8_get_object_attributes_ok");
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
    savescum.always("s3_m8_get_object_attributes_page2_exact", p2Ok, {
      node: n1.nodeId,
      mpuKey,
      parts: attr2.ObjectParts ?? null,
    });
    if (p2Ok) savescum.reachable("s3_m8_get_object_attributes_paginated_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObjectAttributes(page2)", n1, httpStatusOf(err), err);
  }
}
