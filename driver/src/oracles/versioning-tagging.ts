import {
  DeleteBucketCommand,
  CreateMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  DeleteObjectCommand,
  DeleteObjectTaggingCommand,
  GetBucketVersioningCommand,
  GetObjectCommand,
  GetObjectTaggingCommand,
  HeadObjectCommand,
  ListObjectVersionsCommand,
  PutBucketVersioningCommand,
  PutObjectCommand,
  PutObjectTaggingCommand,
  UploadPartCopyCommand,
} from "@aws-sdk/client-s3";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { DATA_BUCKET, SUSPENDED_BUCKET, VERSIONED_BUCKET } from "../config";
import { ensureBucketCreated, pickNode, pickThreeNodes, type NodeTarget } from "../cluster";
import { abortSignal, assertAllowedHttpStatus, errorNameOf, httpStatusOf } from "../http-raw";
import { buildPayload } from "../payload";

let verSeq = 0;
let tagSeq = 0;
let versionedUploadPartCopySeq = 0;
let suspSeq = 0;
let verBucketReady = false;
let suspBucketReady = false;

async function ensureVersionedBucket(node: NodeTarget): Promise<boolean> {
  if (verBucketReady) return true;
  if (!(await ensureBucketCreated(node, VERSIONED_BUCKET, "ver"))) return false;
  try {
    await node.client.send(
      new PutBucketVersioningCommand({
        Bucket: VERSIONED_BUCKET,
        VersioningConfiguration: { Status: "Enabled" },
      }),
      { abortSignal: abortSignal() }
    );
    const gv = await node.client.send(
      new GetBucketVersioningCommand({ Bucket: VERSIONED_BUCKET }),
      { abortSignal: abortSignal() }
    );
    {
      const ok = gv.Status === "Enabled";
      assertAlways("s3_versioning_status_enabled", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: node.nodeId,
      status: gv.Status ?? null,
    } })));
    }
    if (gv.Status === "Enabled") {
      verBucketReady = true;
      markReachable("s3_versioning_enabled_ok");
      return true;
    }
    return false;
  } catch (err) {
    assertAllowedHttpStatus("Put/GetBucketVersioning", node, httpStatusOf(err), err);
    return false;
  }
}

export async function doBucketVersioningCheck(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  if (!(await ensureVersionedBucket(n1))) return;

  verSeq += 1;
  const key = `ver/obj-${verSeq}.dat`;
  const body1 = buildPayload(key, verSeq * 10 + 1, 6);
  const body2 = buildPayload(key, verSeq * 10 + 2, 10);

  let v1: string | undefined;
  let v2: string | undefined;
  try {
    const p1 = await n1.client.send(
      new PutObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key, Body: body1 }),
      { abortSignal: abortSignal() }
    );
    v1 = p1.VersionId;
  } catch (err) {
    assertAllowedHttpStatus("PutObject(ver-v1)", n1, httpStatusOf(err), err);
    return;
  }
  const hasV1 = Boolean(v1 && v1 !== "null");
  assertAlways(
    "s3_versioning_generates_version_id",
    hasV1,
    undefined,
    oracleOpts(hasV1, () => ({
      expected: "non-null VersionId",
      actual: v1 ?? "missing",
      details: { node: n1.nodeId, key, v1: v1 ?? null },
    }))
  );
  if (!hasV1) {
    return;
  }

  try {
    const p2 = await n2.client.send(
      new PutObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key, Body: body2 }),
      { abortSignal: abortSignal() }
    );
    v2 = p2.VersionId;
  } catch (err) {
    assertAllowedHttpStatus("PutObject(ver-v2)", n2, httpStatusOf(err), err);
    return;
  }
  const hasV2 = Boolean(v2 && v2 !== "null");
  assertAlways(
    "s3_versioning_generates_version_id",
    hasV2,
    undefined,
    oracleOpts(hasV2, () => ({
      expected: "non-null VersionId",
      actual: v2 ?? "missing",
      details: { node: n2.nodeId, key, v2: v2 ?? null },
    }))
  );
  if (!hasV2) return;

  {
    const ok = v1 !== v2;
    assertAlways("s3_versioning_distinct_ids", ok, undefined, oracleOpts(ok, () => ({ details: { key, v1, v2 } })));
  }
  markReachable("s3_versioning_put_ok");

  // Cross-node GET of noncurrent v1 and current v2.
  const n3 = pickNode(n2.index);
  try {
    const g1 = await n3.client.send(
      new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key, VersionId: v1 }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_versioning_noncurrent_durable", true, undefined, oracleOpts(true, () => ({})));
    const t1 = (await g1.Body?.transformToString()) ?? "";
    {
      const ok = t1 === body1 && g1.VersionId === v1;
      assertAlways("s3_versioning_get_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n3.nodeId,
      key,
      wantVid: v1,
      gotVid: g1.VersionId ?? null,
    } })));
    }
    if (t1 === body1) markReachable("s3_versioning_noncurrent_read_ok");
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(ver-v1)", n3, st, err);
    if (st === 404) {
      assertAlways("s3_versioning_noncurrent_durable", false, undefined, oracleOpts(false, () => ({ details: { node: n3.nodeId, key, v1 } })));
    }
  }

  let dmVid: string | undefined;
  try {
    const dRes = await n1.client.send(
      new DeleteObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    dmVid = dRes.VersionId;
    {
      const ok = dRes.DeleteMarker === true && !!dmVid;
      assertAlways("s3_versioning_delete_creates_marker", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n1.nodeId,
      key,
      deleteMarker: dRes.DeleteMarker ?? null,
      dmVid: dmVid ?? null,
    } })));
    }
    if (dRes.DeleteMarker === true && dmVid) {
      markReachable("s3_versioning_delete_marker_created");
    }
  } catch (err) {
    assertAllowedHttpStatus("DeleteObject(ver-dm)", n1, httpStatusOf(err), err);
    return;
  }
  if (!dmVid) return;

  try {
    await n2.client.send(
      new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_versioning_dm_hides_key", false, undefined, oracleOpts(false, () => ({
      expected: "HTTP 404",
      actual: "HTTP 200",
      details: {
        node: n2.nodeId,
        key,
        reason: "GET succeeded even though current version is a Delete Marker",
      },
    })));
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(ver-dm-404)", n2, st, err);
    if (st === 404) {
      assertAlways("s3_versioning_dm_hides_key", true, undefined, oracleOpts(true, () => ({})));
      markReachable("s3_versioning_dm_404_ok");
    }
  }

  const dmVidsToRemove = new Set<string>([dmVid]);
  try {
    const lv = await n2.client.send(
      new ListObjectVersionsCommand({ Bucket: VERSIONED_BUCKET, Prefix: key }),
      { abortSignal: abortSignal() }
    );
    const hasV1 = (lv.Versions ?? []).some((x) => x.Key === key && x.VersionId === v1);
    const hasV2 = (lv.Versions ?? []).some((x) => x.Key === key && x.VersionId === v2);
    const keyDms = (lv.DeleteMarkers ?? []).filter((x) => x.Key === key);
    for (const dm of keyDms) {
      if (dm.VersionId) dmVidsToRemove.add(dm.VersionId);
    }
    const hasDm = keyDms.some((x) => x.VersionId === dmVid && x.IsLatest === true);
    {
      const ok = hasV1 && hasV2 && hasDm;
      assertAlways("s3_versioning_list_contains_all", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      key,
      hasV1,
      hasV2,
      hasDm,
    } })));
    }
    if (hasV1 && hasV2 && hasDm) {
      markReachable("s3_versioning_list_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("ListObjectVersions", n2, httpStatusOf(err), err);
    // Without ListObjectVersions we cannot be sure an indeterminate DELETE retry did not
    // leave an additional delete marker beneath dmVid, so skip the restore check cleanly.
    return;
  }

  try {
    await n1.client.send(new DeleteBucketCommand({ Bucket: VERSIONED_BUCKET }), {
      abortSignal: abortSignal(),
    });
    assertAlways("s3_versioning_bucket_not_empty_enforced", false, undefined, oracleOpts(false, () => ({
      expected: "HTTP 409 BucketNotEmpty",
      actual: "HTTP 204",
      details: { node: n1.nodeId },
    })));
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("DeleteBucket(ver-nonempty)", n1, st, err);
    if (st === 409) {
      assertAlways("s3_versioning_bucket_not_empty_enforced", true, undefined, oracleOpts(true, () => ({})));
      markReachable("s3_versioning_bucket_not_empty_409");
    }
  }

  for (const vidToDel of dmVidsToRemove) {
    try {
      await n3.client.send(
        new DeleteObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key, VersionId: vidToDel }),
        { abortSignal: abortSignal() }
      );
    } catch (err) {
      assertAllowedHttpStatus("DeleteObject(ver-remove-dm)", n3, httpStatusOf(err), err);
      return;
    }
  }

  try {
    const gRestored = await n1.client.send(
      new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_versioning_dm_restore_durable", true, undefined, oracleOpts(true, () => ({})));
    const txt = (await gRestored.Body?.transformToString()) ?? "";
    const ok = txt === body2 && gRestored.VersionId === v2;
    assertAlways("s3_versioning_dm_restore_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n1.nodeId,
      key,
      gotVid: gRestored.VersionId ?? null,
      wantVid: v2,
    } })));
    if (ok) markReachable("s3_versioning_dm_restored_ok");
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(ver-restored)", n1, st, err);
    if (st === 404) {
      assertAlways("s3_versioning_dm_restore_durable", false, undefined, oracleOpts(false, () => ({ details: { node: n1.nodeId, key, v2 } })));
    }
  }
}

export async function doObjectTaggingCheck(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const useVersioned = await ensureVersionedBucket(n1);
  const bucket = useVersioned ? VERSIONED_BUCKET : DATA_BUCKET;

  tagSeq += 1;
  const key = `tags/obj-${tagSeq}.txt`;
  let vid: string | undefined;

  try {
    const put = await n1.client.send(
      new PutObjectCommand({
        Bucket: bucket,
        Key: key,
        Body: `tagged-payload-${tagSeq}`,
        Tagging: "env=chaos&tier=hot",
      }),
      { abortSignal: abortSignal() }
    );
    vid = put.VersionId;
  } catch (err) {
    assertAllowedHttpStatus("PutObject(tagging)", n1, httpStatusOf(err), err);
    return;
  }

  // Verify GetObjectTagging & HeadObject x-amz-tagging-count on a different node.
  try {
    const gt = await n2.client.send(
      new GetObjectTaggingCommand({ Bucket: bucket, Key: key, VersionId: vid }),
      { abortSignal: abortSignal() }
    );
    const map = new Map((gt.TagSet ?? []).map((t) => [t.Key ?? "", t.Value ?? ""]));
    const ok = map.size === 2 && map.get("env") === "chaos" && map.get("tier") === "hot";
    assertAlways("s3_tagging_roundtrip_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      key,
      tags: gt.TagSet ?? [],
    } })));
    if (ok) markReachable("s3_tagging_put_get_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObjectTagging", n2, httpStatusOf(err), err);
  }

  // Update tags via PutObjectTagging.
  try {
    await n2.client.send(
      new PutObjectTaggingCommand({
        Bucket: bucket,
        Key: key,
        VersionId: vid,
        Tagging: { TagSet: [{ Key: "env", Value: "updated" }] },
      }),
      { abortSignal: abortSignal() }
    );
    const gt2 = await n1.client.send(
      new GetObjectTaggingCommand({ Bucket: bucket, Key: key, VersionId: vid }),
      { abortSignal: abortSignal() }
    );
    const ok =
      (gt2.TagSet ?? []).length === 1 &&
      gt2.TagSet?.[0]?.Key === "env" &&
      gt2.TagSet?.[0]?.Value === "updated";
    assertAlways("s3_tagging_update_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n1.nodeId,
      key,
      tags: gt2.TagSet ?? [],
    } })));
    if (ok) markReachable("s3_tagging_updated_ok");
  } catch (err) {
    assertAllowedHttpStatus("PutObjectTagging", n2, httpStatusOf(err), err);
  }

  try {
    await n1.client.send(
      new PutObjectTaggingCommand({
        Bucket: bucket,
        Key: key,
        VersionId: vid,
        Tagging: {
          TagSet: Array.from({ length: 11 }, (_, idx) => ({ Key: `k${idx}`, Value: `v${idx}` })),
        },
      }),
      { abortSignal: abortSignal() }
    );
    assertAlways("s3_tagging_invalid_rejected", false, undefined, oracleOpts(false, () => ({
      expected: "HTTP 400 InvalidTag",
      actual: "HTTP 200",
      details: { node: n1.nodeId, key },
    })));
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("PutObjectTagging(invalid)", n1, st, err);
    if (st === 400) {
      const code = errorNameOf(err);
      const ok = code === "InvalidTag";
      assertAlways("s3_tagging_invalid_rejected", ok, undefined, oracleOpts(ok, () => ({
        expected: "HTTP 400 InvalidTag",
        actual: `HTTP 400 ${code}`,
        details: { node: n1.nodeId, key, error: code },
      })));
      if (ok) markReachable("s3_tagging_invalid_400_ok");
    }
  }

  // DeleteObjectTagging clears tags cleanly.
  try {
    await n1.client.send(
      new DeleteObjectTaggingCommand({ Bucket: bucket, Key: key, VersionId: vid }),
      { abortSignal: abortSignal() }
    );
    const gt3 = await n2.client.send(
      new GetObjectTaggingCommand({ Bucket: bucket, Key: key, VersionId: vid }),
      { abortSignal: abortSignal() }
    );
    const ok = (gt3.TagSet ?? []).length === 0;
    assertAlways("s3_tagging_delete_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      key,
      tags: gt3.TagSet ?? [],
    } })));
    if (ok) markReachable("s3_tagging_deleted_ok");
  } catch (err) {
    assertAllowedHttpStatus("DeleteObjectTagging", n1, httpStatusOf(err), err);
  }
}

export async function checkVersionedCopyMetadata(): Promise<void> {
  const [n1, n2, n3] = pickThreeNodes();
  if (!(await ensureVersionedBucket(n1))) return;

  versionedUploadPartCopySeq += 1;
  const srcKey = `adv-ver/src-${versionedUploadPartCopySeq}.bin`;
  const dstKey = `adv-ver/assembled-${versionedUploadPartCopySeq}.bin`;
  const v1Buf = Buffer.from(`V1-${versionedUploadPartCopySeq}-`.repeat(512), "utf8").subarray(0, 4096);
  const v2Buf = Buffer.from(`V2-${versionedUploadPartCopySeq}-`.repeat(512), "utf8").subarray(0, 4096);
  const v3Buf = Buffer.from(`V3-${versionedUploadPartCopySeq}-`.repeat(512), "utf8").subarray(0, 4096);

  let v1Id: string | undefined;
  let v2Id: string | undefined;
  try {
    const p1 = await n1.client.send(
      new PutObjectCommand({
        Bucket: VERSIONED_BUCKET,
        Key: srcKey,
        Body: v1Buf,
        Metadata: { gen: "v1", run: String(versionedUploadPartCopySeq) },
        Tagging: "gen=v1",
      }),
      { abortSignal: abortSignal() }
    );
    v1Id = p1.VersionId;
    const p2 = await n2.client.send(
      new PutObjectCommand({
        Bucket: VERSIONED_BUCKET,
        Key: srcKey,
        Body: v2Buf,
        Metadata: { gen: "v2", run: String(versionedUploadPartCopySeq) },
        Tagging: "gen=v2",
      }),
      { abortSignal: abortSignal() }
    );
    v2Id = p2.VersionId;
  } catch (err) {
    assertAllowedHttpStatus("PutObject(adv-ver-setup)", n1, httpStatusOf(err), err);
    return;
  }
  if (!v1Id || !v2Id) return;

  let uploadId: string | undefined;
  try {
    const init = await n3.client.send(
      new CreateMultipartUploadCommand({
        Bucket: VERSIONED_BUCKET,
        Key: dstKey,
        Metadata: { assembled: "cross-version" },
      }),
      { abortSignal: abortSignal() }
    );
    uploadId = init.UploadId;
  } catch (err) {
    assertAllowedHttpStatus("CreateMultipartUpload(adv-ver-upc)", n3, httpStatusOf(err), err);
    return;
  }
  if (!uploadId) return;

  // CONCURRENTLY run 3 cross-version UploadPartCopy calls (v1[0..2047], v2[1024..4095], v1[2048..4095])
  const [c1Res, c2Res, c3Res, dmRes] = await Promise.all([
    n1.client
      .send(
        new UploadPartCopyCommand({
          Bucket: VERSIONED_BUCKET,
          Key: dstKey,
          UploadId: uploadId,
          PartNumber: 1,
          CopySource: `${VERSIONED_BUCKET}/${srcKey}?versionId=${v1Id}`,
          CopySourceRange: "bytes=0-2047",
        }),
        { abortSignal: abortSignal() }
      )
      .catch((err) => {
        assertAllowedHttpStatus("UploadPartCopy(adv-ver-1)", n1, httpStatusOf(err), err);
        return null;
      }),
    n2.client
      .send(
        new UploadPartCopyCommand({
          Bucket: VERSIONED_BUCKET,
          Key: dstKey,
          UploadId: uploadId,
          PartNumber: 2,
          CopySource: `${VERSIONED_BUCKET}/${srcKey}?versionId=${v2Id}`,
          CopySourceRange: "bytes=1024-4095",
        }),
        { abortSignal: abortSignal() }
      )
      .catch((err) => {
        assertAllowedHttpStatus("UploadPartCopy(adv-ver-2)", n2, httpStatusOf(err), err);
        return null;
      }),
    n3.client
      .send(
        new UploadPartCopyCommand({
          Bucket: VERSIONED_BUCKET,
          Key: dstKey,
          UploadId: uploadId,
          PartNumber: 3,
          CopySource: `${VERSIONED_BUCKET}/${srcKey}?versionId=${v1Id}`,
          CopySourceRange: "bytes=2048-4095",
        }),
        { abortSignal: abortSignal() }
      )
      .catch((err) => {
        assertAllowedHttpStatus("UploadPartCopy(adv-ver-3)", n3, httpStatusOf(err), err);
        return null;
      }),
    n2.client
      .send(new DeleteObjectCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey }), {
        abortSignal: abortSignal(),
      })
      .catch((err) => {
        assertAllowedHttpStatus("DeleteObject(adv-ver-dm)", n2, httpStatusOf(err), err);
        return null;
      }),
  ]);

  const et1 = c1Res?.CopyPartResult?.ETag;
  const et2 = c2Res?.CopyPartResult?.ETag;
  const et3 = c3Res?.CopyPartResult?.ETag;
  if (et1 && et2 && et3) {
    try {
      await n1.client.send(
        new CompleteMultipartUploadCommand({
          Bucket: VERSIONED_BUCKET,
          Key: dstKey,
          UploadId: uploadId,
          MultipartUpload: {
            Parts: [
              { PartNumber: 1, ETag: et1 },
              { PartNumber: 2, ETag: et2 },
              { PartNumber: 3, ETag: et3 },
            ],
          },
        }),
        { abortSignal: abortSignal() }
      );
      const wantP1 = v1Buf.subarray(0, 2048);
      const wantP2 = v2Buf.subarray(1024, 4096);
      const wantP3 = v1Buf.subarray(2048, 4096);
      const wantFull = Buffer.concat([wantP1, wantP2, wantP3]);

      const fullGot = await n2.client.send(
        new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: dstKey }),
        { abortSignal: abortSignal() }
      );
      const fullBytes = Buffer.from(await fullGot.Body!.transformToByteArray());
      const fullOk = fullBytes.equals(wantFull) && fullGot.Metadata?.assembled === "cross-version";
      assertAlways("s3_adv_ver_upc_assembled_exact", fullOk, undefined, oracleOpts(fullOk, () => ({ details: {
        node: n2.nodeId,
        dstKey,
        gotLen: fullBytes.length,
        wantLen: wantFull.length,
      } })));

      const p2Got = await n3.client.send(
        new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: dstKey, PartNumber: 2 }),
        { abortSignal: abortSignal() }
      );
      const p2Bytes = Buffer.from(await p2Got.Body!.transformToByteArray());
      const p3Head = await n1.client.send(
        new HeadObjectCommand({ Bucket: VERSIONED_BUCKET, Key: dstKey, PartNumber: 3 }),
        { abortSignal: abortSignal() }
      );
      const partsOk =
        p2Bytes.equals(wantP2) &&
        p2Got.PartsCount === 3 &&
        p3Head.ContentLength === wantP3.length &&
        p3Head.PartsCount === 3;
      assertAlways("s3_adv_ver_upc_parts_exact", partsOk, undefined, oracleOpts(partsOk, () => ({ details: {
        node: n3.nodeId,
        dstKey,
        p2Len: p2Bytes.length,
        p2PartsCount: p2Got.PartsCount ?? null,
        p3Len: p3Head.ContentLength ?? null,
        p3PartsCount: p3Head.PartsCount ?? null,
      } })));
      if (fullOk && partsOk) {
        markReachable("s3_adv_ver_upc_cross_version_ok");
      }
    } catch (err) {
      assertAllowedHttpStatus("Complete/Get(adv-ver-upc)", n1, httpStatusOf(err), err);
    }
  }

  try {
    const p3 = await n3.client.send(
      new PutObjectCommand({
        Bucket: VERSIONED_BUCKET,
        Key: srcKey,
        Body: v3Buf,
        Metadata: { gen: "v3", run: String(versionedUploadPartCopySeq) },
        Tagging: "gen=v3",
      }),
      { abortSignal: abortSignal() }
    );
    const v3Id = p3.VersionId;
    if (v3Id) {
      const [g1, g2, g3, t1, t2] = await Promise.all([
        n1.client.send(new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey, VersionId: v1Id }), { abortSignal: abortSignal() }),
        n2.client.send(new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey, VersionId: v2Id }), { abortSignal: abortSignal() }),
        n3.client.send(new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey, VersionId: v3Id }), { abortSignal: abortSignal() }),
        n2.client.send(new GetObjectTaggingCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey, VersionId: v1Id }), { abortSignal: abortSignal() }),
        n3.client.send(new GetObjectTaggingCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey, VersionId: v2Id }), { abortSignal: abortSignal() }),
      ]);
      const b1 = Buffer.from(await g1.Body!.transformToByteArray());
      const b2 = Buffer.from(await g2.Body!.transformToByteArray());
      const b3 = Buffer.from(await g3.Body!.transformToByteArray());
      const isoOk =
        b1.equals(v1Buf) &&
        b2.equals(v2Buf) &&
        b3.equals(v3Buf) &&
        g1.Metadata?.gen === "v1" &&
        g2.Metadata?.gen === "v2" &&
        g3.Metadata?.gen === "v3" &&
        t1.TagSet?.[0]?.Value === "v1" &&
        t2.TagSet?.[0]?.Value === "v2";
      assertAlways("s3_adv_ver_isolation_exact", isoOk, undefined, oracleOpts(isoOk, () => ({ details: {
        srcKey,
        dmCreated: !!dmRes?.DeleteMarker,
        m1: g1.Metadata,
        m2: g2.Metadata,
        m3: g3.Metadata,
      } })));
      if (isoOk) markReachable("s3_adv_ver_isolation_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("Verify(adv-ver-isolation)", n3, httpStatusOf(err), err);
  }
}

async function ensureSuspendedBucket(node: NodeTarget): Promise<boolean> {
  if (suspBucketReady) return true;
  if (!(await ensureBucketCreated(node, SUSPENDED_BUCKET, "susp"))) return false;
  suspBucketReady = true;
  return true;
}

export async function checkSuspendedVersioning(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  if (!(await ensureSuspendedBucket(n1))) return;

  suspSeq += 1;
  const key = `susp/k ${suspSeq}+x.txt`;
  const v1Body = `enabled-v1-${suspSeq}`;
  const nullBody1 = `suspended-null-1-${suspSeq}`;
  const nullBody2 = `suspended-null-2-${suspSeq}`;

  try {
    // 1. Enabled -> write v1
    await n1.client.send(
      new PutBucketVersioningCommand({
        Bucket: SUSPENDED_BUCKET,
        VersioningConfiguration: { Status: "Enabled" },
      }),
      { abortSignal: abortSignal() }
    );
    const p1 = await n1.client.send(
      new PutObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key, Body: v1Body }),
      { abortSignal: abortSignal() }
    );
    const v1Id = p1.VersionId;
    if (!v1Id || v1Id === "null") return;

    await n2.client.send(
      new PutBucketVersioningCommand({
        Bucket: SUSPENDED_BUCKET,
        VersioningConfiguration: { Status: "Suspended" },
      }),
      { abortSignal: abortSignal() }
    );
    await n2.client.send(
      new PutObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key, Body: nullBody1 }),
      { abortSignal: abortSignal() }
    );
    await n1.client.send(
      new PutObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key, Body: nullBody2 }),
      { abortSignal: abortSignal() }
    );

    const [gCur, gV1] = await Promise.all([
      n2.client.send(new GetObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key }), { abortSignal: abortSignal() }),
      n1.client.send(new GetObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key, VersionId: v1Id }), { abortSignal: abortSignal() }),
    ]);
    const curTxt = (await gCur.Body?.transformToString()) ?? "";
    const v1Txt = (await gV1.Body?.transformToString()) ?? "";
    const nullOk = curTxt === nullBody2 && gCur.VersionId === "null" && v1Txt === v1Body;
    assertAlways("s3_adv_susp_null_replaces_null_keeps_v1", nullOk, undefined, oracleOpts(nullOk, () => ({ details: {
      key,
      curVid: gCur.VersionId,
      v1Id,
    } })));

    const del = await n2.client.send(
      new DeleteObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const gV1After = await n1.client.send(
      new GetObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key, VersionId: v1Id }),
      { abortSignal: abortSignal() }
    );
    const v1AfterTxt = (await gV1After.Body?.transformToString()) ?? "";
    const dmOk = del.DeleteMarker === true && del.VersionId === "null" && v1AfterTxt === v1Body;
    assertAlways("s3_adv_susp_dm_null_keeps_v1", dmOk, undefined, oracleOpts(dmOk, () => ({ details: {
      key,
      delDm: del.DeleteMarker,
      delVid: del.VersionId,
    } })));
    if (nullOk && dmOk) markReachable("s3_adv_susp_versioning_ok");

    let keyMarker: string | undefined;
    let vidMarker: string | undefined;
    let foundV1 = false;
    let foundNullDm = false;
    for (let page = 0; page < 8; page++) {
      const lv = await n2.client.send(
        new ListObjectVersionsCommand({
          Bucket: SUSPENDED_BUCKET,
          Prefix: key,
          MaxKeys: 1,
          EncodingType: "url",
          KeyMarker: keyMarker,
          VersionIdMarker: vidMarker,
        }),
        { abortSignal: abortSignal() }
      );
      for (const v of lv.Versions ?? []) {
        if (v.VersionId === v1Id) foundV1 = true;
      }
      for (const dm of lv.DeleteMarkers ?? []) {
        if (dm.VersionId === "null" && dm.IsLatest) foundNullDm = true;
      }
      if (!lv.IsTruncated) break;
      keyMarker = lv.NextKeyMarker ? decodeURIComponent(lv.NextKeyMarker) : undefined;
      vidMarker = lv.NextVersionIdMarker;
    }
    const pagOk = foundV1 && foundNullDm;
    assertAlways("s3_adv_susp_list_versions_paginated_exact", pagOk, undefined, oracleOpts(pagOk, () => ({ details: {
      key,
      foundV1,
      foundNullDm,
    } })));
    if (pagOk) markReachable("s3_adv_susp_list_paginated_ok");
  } catch (err) {
    assertAllowedHttpStatus("SuspendedGauntlet(adv)", n1, httpStatusOf(err), err);
  }
}
