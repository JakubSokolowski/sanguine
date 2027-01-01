import {
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  DeleteObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  type ListObjectsV2CommandOutput,
  ListObjectVersionsCommand,
  type ListObjectVersionsCommandOutput,
  PutBucketVersioningCommand,
  PutObjectCommand,
  UploadPartCommand,
} from "@aws-sdk/client-s3";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { DATA_BUCKET } from "../config";
import { ensureBucketCreated, pickNode, pickThreeNodes, type NodeTarget } from "../cluster";
import { compositeSha256Base64, md5Etag, sha256Base64, sha256Hex } from "../crypto";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf, rawHttpRequest } from "../http-raw";
import { buildSigV4Headers } from "../sigv4";

const STREAM_KV_BUCKET = "sanguine-stream-kv";
const STREAMING_SINGLE_PUT_BYTES = 1_150_000;
const CROSS_CHUNK_RANGE_START = 200_000;
const CROSS_CHUNK_RANGE_END = 600_123;
const STREAMING_PART_ONE_BYTES = 320_000;
const STREAMING_PART_TWO_BYTES = 310_000;
const KV_FOLDER_KEYS_PER_PREFIX = 6;
const KV_ROOT_KEY_COUNT = 4;
let streamKvBucketReady = false;
let streamPutSeq = 0;
let streamMpuSeq = 0;
let driveFaultSeq = 0;
let kvSeq = 0;

function makeDeterministicPayload(size: number, seed: number): Buffer {
  const buf = Buffer.allocUnsafe(size);
  let x = (seed >>> 0) || 1;
  for (let i = 0; i < size; i += 4) {
    x ^= (x << 13) >>> 0;
    x ^= x >>> 17;
    x ^= (x << 5) >>> 0;
    const rem = Math.min(4, size - i);
    for (let j = 0; j < rem; j++) {
      buf[i + j] = (x >>> (j * 8)) & 0xff;
    }
  }
  return buf;
}

async function ensureStreamKvBucket(node: NodeTarget): Promise<boolean> {
  if (streamKvBucketReady) return true;
  if (!(await ensureBucketCreated(node, STREAM_KV_BUCKET, "stream-kv"))) return false;
  try {
    await node.client.send(
      new PutBucketVersioningCommand({
        Bucket: STREAM_KV_BUCKET,
        VersioningConfiguration: { Status: "Enabled" },
      }),
      { abortSignal: abortSignal() }
    );
    streamKvBucketReady = true;
    return true;
  } catch (err) {
    assertAllowedHttpStatus("PutBucketVersioning(stream-kv)", node, httpStatusOf(err), err);
    return false;
  }
}

export async function doStreamingPutAndRangeOracle(): Promise<void> {
  const [n1, n2, n3] = pickThreeNodes();
  streamPutSeq += 1;
  const key = `stream-io/chunked-${streamPutSeq}.bin`;
  const payloadSize = STREAMING_SINGLE_PUT_BYTES;
  const payload = makeDeterministicPayload(payloadSize, 0x00100000 + streamPutSeq);
  const wantSha = sha256Hex(payload);
  const wantEtag = md5Etag(payload);

  try {
    const putRes = await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        Body: payload,
        ContentType: "application/octet-stream",
      }),
      { abortSignal: abortSignal(8000) }
    );
    const etagOk = (putRes.ETag ?? "") === wantEtag;
    assertAlways("stream_put_etag_exact", etagOk, undefined, oracleOpts(etagOk, () => ({ details: {
      node: n1.nodeId,
      key,
      got: putRes.ETag ?? null,
      want: wantEtag,
    } })));
  } catch (err) {
    assertAllowedHttpStatus("PutObject(stream-io)", n1, httpStatusOf(err), err);
    return;
  }

  try {
    const headRes = await n2.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal(5000) }
    );
    const headOk = headRes.ContentLength === payloadSize && headRes.ETag === wantEtag;
    assertAlways("stream_head_exact", headOk, undefined, oracleOpts(headOk, () => ({ details: {
      node: n2.nodeId,
      key,
      len: headRes.ContentLength ?? null,
      etag: headRes.ETag ?? null,
    } })));
  } catch (err) {
    assertAllowedHttpStatus("HeadObject(stream-io)", n2, httpStatusOf(err), err);
  }

  try {
    const getRes = await n2.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal(8000) }
    );
    const gotBytes = Buffer.from(await getRes.Body!.transformToByteArray());
    const fullOk = gotBytes.length === payloadSize && sha256Hex(gotBytes) === wantSha;
    assertAlways("stream_get_exact", fullOk, undefined, oracleOpts(fullOk, () => ({ details: {
      node: n2.nodeId,
      key,
      gotLen: gotBytes.length,
      wantLen: payloadSize,
    } })));
    if (fullOk) markReachable("streaming_chunked_put_get_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObject(stream-io)", n2, httpStatusOf(err), err);
  }

  const rStart = CROSS_CHUNK_RANGE_START;
  const rEnd = CROSS_CHUNK_RANGE_END;
  try {
    const rRes = await n3.client.send(
      new GetObjectCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        Range: `bytes=${rStart}-${rEnd}`,
      }),
      { abortSignal: abortSignal(8000) }
    );
    const gotSlice = Buffer.from(await rRes.Body!.transformToByteArray());
    const wantSlice = payload.subarray(rStart, rEnd + 1);
    const rangeOk =
      gotSlice.length === wantSlice.length && sha256Hex(gotSlice) === sha256Hex(wantSlice);
    assertAlways("stream_cross_chunk_range_exact", rangeOk, undefined, oracleOpts(rangeOk, () => ({ details: {
      node: n3.nodeId,
      key,
      gotLen: gotSlice.length,
      wantLen: wantSlice.length,
    } })));
    if (rangeOk) markReachable("streaming_cross_chunk_range_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObject(stream-range)", n3, httpStatusOf(err), err);
  }

  const targetPath = `/${DATA_BUCKET}/${key}`;
  const mrHdrs = {
    ...buildSigV4Headers({
      method: "GET",
      path: targetPath,
      hostHeader: n1.hostHeader,
      date: new Date(),
    }),
    Range: "bytes=100-4095, 260000-270000, 800000-804095",
  };
  const mrRes = await rawHttpRequest({
    host: n1.host,
    port: n1.port,
    method: "GET",
    target: targetPath,
    headers: mrHdrs,
    timeoutMs: 8000,
  });
  if (mrRes !== null && mrRes.status === 206) {
    const ct = mrRes.headers["content-type"] ?? "";
    const isMultipart = ct.toLowerCase().includes("multipart/byteranges");
    const hasAllRanges =
      mrRes.body.includes(payload.subarray(100, 4096)) &&
      mrRes.body.includes(payload.subarray(260_000, 270_001)) &&
      mrRes.body.includes(payload.subarray(800_000, 804_096));
    {
      const ok = isMultipart && hasAllRanges;
      assertAlways("stream_multirange_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n1.nodeId,
      key,
      ct,
      bodyLen: mrRes.body.length,
    } })));
    }
    if (isMultipart && hasAllRanges) markReachable("streaming_multirange_ok");
  }

  try {
    await n1.client.send(new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: key }), {
      abortSignal: abortSignal(5000),
    });
  } catch {}
}

export async function doStreamingMultipartOracle(): Promise<void> {
  const [n1, n2, n3] = pickThreeNodes();
  streamMpuSeq += 1;
  const mpKey = `stream-io/mpu-${streamMpuSeq}.bin`;
  const part1 = makeDeterministicPayload(STREAMING_PART_ONE_BYTES, 0x00200000 + streamMpuSeq);
  const part2 = makeDeterministicPayload(STREAMING_PART_TWO_BYTES, 0x00300000 + streamMpuSeq);
  const combined = Buffer.concat([part1, part2]);
  const wantMpSha = sha256Hex(combined);
  const useStreamChecksum = streamMpuSeq % 2 === 1;
  const p1Sha = useStreamChecksum ? sha256Base64(part1) : undefined;
  const p2Sha = useStreamChecksum ? sha256Base64(part2) : undefined;
  const wantCompSha = useStreamChecksum ? compositeSha256Base64([part1, part2]) : undefined;
  try {
    const init = await n2.client.send(
      new CreateMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: mpKey,
        ContentType: "application/octet-stream",
        ...(useStreamChecksum ? { ChecksumAlgorithm: "SHA256" } : {}),
      }),
      { abortSignal: abortSignal(5000) }
    );
    const uid = init.UploadId;
    if (uid) {
      const up1 = await n1.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: mpKey,
          UploadId: uid,
          PartNumber: 1,
          Body: part1,
        }),
        { abortSignal: abortSignal(8000) }
      );
      const up2 = await n3.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: mpKey,
          UploadId: uid,
          PartNumber: 2,
          Body: part2,
        }),
        { abortSignal: abortSignal(8000) }
      );
      const compRes = await n2.client.send(
        new CompleteMultipartUploadCommand({
          Bucket: DATA_BUCKET,
          Key: mpKey,
          UploadId: uid,
          ...(useStreamChecksum && wantCompSha ? { ChecksumSHA256: wantCompSha } : {}),
          MultipartUpload: {
            Parts: [
              { PartNumber: 1, ETag: up1.ETag, ...(p1Sha ? { ChecksumSHA256: p1Sha } : {}) },
              { PartNumber: 2, ETag: up2.ETag, ...(p2Sha ? { ChecksumSHA256: p2Sha } : {}) },
            ],
          },
        }),
        { abortSignal: abortSignal(8000) }
      );
      if (useStreamChecksum && wantCompSha) {
        assertAlways("stream_chunked_mpu_checksum_no_400", true, undefined, oracleOpts(true, () => ({})));
        const ckOk = compRes.ChecksumSHA256 === wantCompSha;
        assertAlways("stream_chunked_mpu_checksum_exact", ckOk, undefined, oracleOpts(ckOk, () => ({
          expected: wantCompSha,
          actual: compRes.ChecksumSHA256 ?? "missing",
          details: {
            node: n2.nodeId,
            mpKey,
            got: compRes.ChecksumSHA256 ?? null,
            want: wantCompSha,
          },
        })));
        if (ckOk) markReachable("streaming_chunked_mpu_checksum_ok");
      }
      const mpGet = await n3.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: mpKey }),
        { abortSignal: abortSignal(8000) }
      );
      const mpBytes = Buffer.from(await mpGet.Body!.transformToByteArray());
      const mpOk = mpBytes.length === combined.length && sha256Hex(mpBytes) === wantMpSha;
      assertAlways("stream_chunked_mpu_exact", mpOk, undefined, oracleOpts(mpOk, () => ({ details: {
        node: n3.nodeId,
        mpKey,
        gotLen: mpBytes.length,
        wantLen: combined.length,
      } })));
      if (mpOk) markReachable("streaming_chunked_multipart_ok");
    }
  } catch (err) {
    const st = httpStatusOf(err);
    if (useStreamChecksum && st === 400) {
      assertAlways("stream_chunked_mpu_checksum_no_400", false, undefined, oracleOpts(false, () => ({ details: {
        node: n2.nodeId,
        mpKey,
        status: st,
        err: String(err),
      } })));
    }
    assertAllowedHttpStatus("Multipart(stream-io)", n2, st, err);
  }

  try {
    await n1.client.send(new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: mpKey }), {
      abortSignal: abortSignal(5000),
    });
  } catch {}
}

interface AdminDriveEntry {
  index: number;
  root_dir: string;
  status: string;
  error_count: number;
}

interface AdminDrivesPayload {
  node_id: string;
  drives_total: number;
  drives_healthy: number;
  drives_offline: number;
  total_faults: number;
  drives: AdminDriveEntry[];
}

async function fetchAdminDrives(node: NodeTarget): Promise<AdminDrivesPayload | null> {
  const hdrs = buildSigV4Headers({
    method: "GET",
    path: "/_admin/drives",
    hostHeader: node.hostHeader,
    date: new Date(),
  });
  const res = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: "/_admin/drives",
    headers: hdrs,
    timeoutMs: 3000,
  });
  if (res === null || res.status !== 200) return null;
  try {
    return JSON.parse(res.body.toString("utf8")) as AdminDrivesPayload;
  } catch {
    return null;
  }
}

async function postAdminDrives(node: NodeTarget, bodyObj: Record<string, unknown>): Promise<number | null> {
  const bodyBuf = Buffer.from(JSON.stringify(bodyObj), "utf8");
  const hdrs = {
    ...buildSigV4Headers({
      method: "POST",
      path: "/_admin/drives",
      hostHeader: node.hostHeader,
      body: bodyBuf,
      date: new Date(),
    }),
    "content-type": "application/json",
  };
  const res = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "POST",
    target: "/_admin/drives",
    headers: hdrs,
    body: bodyBuf,
    timeoutMs: 3000,
  });
  return res?.status ?? null;
}

function isValidAdminDrivesPayload(p: AdminDrivesPayload): boolean {
  if (
    !Number.isInteger(p.drives_total) ||
    p.drives_total < 1 ||
    !Number.isInteger(p.drives_healthy) ||
    p.drives_healthy < 0 ||
    !Number.isInteger(p.drives_offline) ||
    p.drives_offline < 0 ||
    p.drives_healthy + p.drives_offline !== p.drives_total ||
    !Array.isArray(p.drives) ||
    p.drives.length !== p.drives_total
  ) {
    return false;
  }
  let healthy = 0;
  let offline = 0;
  for (const d of p.drives) {
    if (
      !Number.isInteger(d.index) ||
      d.index < 0 ||
      typeof d.root_dir !== "string" ||
      d.root_dir.length === 0 ||
      !Number.isInteger(d.error_count) ||
      d.error_count < 0
    ) {
      return false;
    }
    if (d.status === "healthy") {
      healthy += 1;
    } else if (d.status === "offline") {
      offline += 1;
    } else {
      return false;
    }
  }
  return healthy === p.drives_healthy && offline === p.drives_offline;
}

async function probeIfAnyDriveOffline(
  target: NodeTarget,
  current: AdminDrivesPayload
): Promise<AdminDrivesPayload> {
  if (current.drives_offline <= 0) return current;
  const probeStatus = await postAdminDrives(target, { action: "probe" });
  if (probeStatus !== 200) return current;
  return (await fetchAdminDrives(target)) ?? current;
}

export async function checkDriveFaultIsolation(): Promise<void> {
  const target = pickNode();
  const peer = pickNode(target.index);
  driveFaultSeq += 1;

  let current = await fetchAdminDrives(target);
  if (current === null) return;

  let shapeOk = isValidAdminDrivesPayload(current);
  if (shapeOk) {
    current = await probeIfAnyDriveOffline(target, current);
    shapeOk = isValidAdminDrivesPayload(current);
  }
  assertAlways("jbod_admin_drives_valid", shapeOk, undefined, oracleOpts(shapeOk, () => ({ details: {
    node: target.nodeId,
    initial: current,
  } })));
  if (shapeOk) markReachable("jbod_drives_admin_ok");

  const mRes = await rawHttpRequest({
    host: target.host,
    port: target.port,
    method: "GET",
    target: "/metrics",
    headers: { Host: target.hostHeader },
    timeoutMs: 1500,
  });
  if (mRes !== null && mRes.status === 200) {
    const mText = mRes.body.toString("utf8");
    const mOk =
      mText.includes("sanguine_jbod_drives_configured") &&
      mText.includes("sanguine_jbod_drives_healthy") &&
      mText.includes("sanguine_jbod_drives_offline");
    assertAlways("jbod_metrics_exposed", mOk, undefined, oracleOpts(mOk, () => ({ details: { node: target.nodeId } })));
  }

  if (current.drives_total >= 2 && current.drives_healthy >= 2) {
    const offStatus = await postAdminDrives(target, {
      action: "offline",
      drive_index: 1,
      reason: "savescum-jbod-fault",
    });
    if (offStatus === 200) {
      try {
        const degraded = await fetchAdminDrives(target);
        if (degraded !== null) {
          const drive1 = degraded.drives.find((d) => d.index === 1);
          const degOk =
            isValidAdminDrivesPayload(degraded) &&
            degraded.drives_offline >= 1 &&
            drive1?.status === "offline";
          assertAlways("jbod_drive_marked_offline", degOk, undefined, oracleOpts(degOk, () => ({ details: {
            node: target.nodeId,
            degraded,
          } })));
        }

        const key = `jbod-test/degraded-${driveFaultSeq}.bin`;
        const body = makeDeterministicPayload(40_960, 0x00400000 + driveFaultSeq);
        const wantSha = sha256Hex(body);
        try {
          await target.client.send(
            new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: body }),
            { abortSignal: abortSignal(5000) }
          );
          const got = await peer.client.send(
            new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
            { abortSignal: abortSignal(5000) }
          );
          const gotBuf = Buffer.from(await got.Body!.transformToByteArray());
          const rwOk = gotBuf.length === body.length && sha256Hex(gotBuf) === wantSha;
          assertAlways("jbod_degraded_rw_ok", rwOk, undefined, oracleOpts(rwOk, () => ({ details: {
            node: target.nodeId,
            peer: peer.nodeId,
            key,
          } })));
          if (rwOk) markReachable("jbod_fault_isolation_and_recovery_ok");
          await target.client.send(new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: key }), {
            abortSignal: abortSignal(4000),
          });
        } catch (err) {
          assertAllowedHttpStatus("JbodDegradedRW", target, httpStatusOf(err), err);
        }
      } finally {
        await postAdminDrives(target, { action: "online", drive_index: 1 });
        await postAdminDrives(target, { action: "probe" });
      }
    }
  }
}

export async function doStreamingSnapshotAndKvListingOracle(): Promise<void> {
  const [n1, n2, n3] = pickThreeNodes();
  if (!(await ensureStreamKvBucket(n1))) return;

  kvSeq += 1;
  const runPrefix = `r${String(kvSeq).padStart(4, "0")}/`;
  const expectedRootKeys: string[] = [];

  const keysToWrite: string[] = [];
  for (let i = 0; i < KV_FOLDER_KEYS_PER_PREFIX; i++) {
    keysToWrite.push(`${runPrefix}alpha/a-${String(i).padStart(2, "0")}.txt`);
    keysToWrite.push(`${runPrefix}beta/b-${String(i).padStart(2, "0")}.txt`);
  }
  for (let i = 0; i < KV_ROOT_KEY_COUNT; i++) {
    const rk = `${runPrefix}root-${String(i).padStart(2, "0")}.txt`;
    keysToWrite.push(rk);
    expectedRootKeys.push(rk);
  }

  let written = 0;
  for (const k of keysToWrite) {
    try {
      await n1.client.send(
        new PutObjectCommand({
          Bucket: STREAM_KV_BUCKET,
          Key: k,
          Body: Buffer.from(`kv-val-${k}`, "utf8"),
        }),
        { abortSignal: abortSignal(5000) }
      );
      written += 1;
    } catch (err) {
      assertAllowedHttpStatus("PutObject(stream-kv)", n1, httpStatusOf(err), err);
      return;
    }
  }
  if (written < keysToWrite.length) return;
  markReachable("streaming_snapshot_burst_ok");

  const k0 = `${runPrefix}root-00.txt`;
  const k1 = `${runPrefix}root-01.txt`;
  try {
    await n2.client.send(
      new PutObjectCommand({ Bucket: STREAM_KV_BUCKET, Key: k0, Body: Buffer.from("v2", "utf8") }),
      { abortSignal: abortSignal(5000) }
    );
    await n2.client.send(new DeleteObjectCommand({ Bucket: STREAM_KV_BUCKET, Key: k1 }), {
      abortSignal: abortSignal(5000),
    });
  } catch (err) {
    assertAllowedHttpStatus("VersionMut(stream-kv)", n2, httpStatusOf(err), err);
    return;
  }

  const gotPrefixes: string[] = [];
  const gotKeys: string[] = [];
  let token: string | undefined = undefined;
  let pages = 0;
  while (pages < 10) {
    pages += 1;
    try {
      const page: ListObjectsV2CommandOutput = await n3.client.send(
        new ListObjectsV2Command({
          Bucket: STREAM_KV_BUCKET,
          Prefix: runPrefix,
          Delimiter: "/",
          MaxKeys: 2,
          ContinuationToken: token,
        }),
        { abortSignal: abortSignal(5000) }
      );
      for (const cp of page.CommonPrefixes ?? []) {
        if (cp.Prefix) gotPrefixes.push(cp.Prefix);
      }
      for (const obj of page.Contents ?? []) {
        if (obj.Key) gotKeys.push(obj.Key);
      }
      if (!page.IsTruncated) break;
      token = page.NextContinuationToken;
      if (!token) break;
    } catch (err) {
      assertAllowedHttpStatus("ListObjectsV2(stream-kv)", n3, httpStatusOf(err), err);
      return;
    }
  }

  const wantPrefixes = [`${runPrefix}alpha/`, `${runPrefix}beta/`];
  const wantLiveRoot = expectedRootKeys.filter((k) => k !== k1);
  const v2Ok =
    JSON.stringify(gotPrefixes) === JSON.stringify(wantPrefixes) &&
    JSON.stringify(gotKeys) === JSON.stringify(wantLiveRoot);
  assertAlways("kv_paginated_list_v2_exact", v2Ok, undefined, oracleOpts(v2Ok, () => ({ details: {
    node: n3.nodeId,
    gotPrefixes,
    wantPrefixes,
    gotKeys,
    wantLiveRoot,
  } })));
  if (v2Ok) markReachable("kv_paginated_listing_ok");

  let vCount = 0;
  let dmCount = 0;
  let keyMarker: string | undefined = undefined;
  let vidMarker: string | undefined = undefined;
  let vPages = 0;
  while (vPages < 12) {
    vPages += 1;
    try {
      const vp: ListObjectVersionsCommandOutput = await n2.client.send(
        new ListObjectVersionsCommand({
          Bucket: STREAM_KV_BUCKET,
          Prefix: `${runPrefix}root-`,
          MaxKeys: 3,
          KeyMarker: keyMarker,
          VersionIdMarker: vidMarker,
        }),
        { abortSignal: abortSignal(5000) }
      );
      vCount += (vp.Versions ?? []).length;
      dmCount += (vp.DeleteMarkers ?? []).length;
      if (!vp.IsTruncated) break;
      keyMarker = vp.NextKeyMarker;
      vidMarker = vp.NextVersionIdMarker;
      if (!keyMarker) break;
    } catch (err) {
      assertAllowedHttpStatus("ListObjectVersions(stream-kv)", n2, httpStatusOf(err), err);
      return;
    }
  }

  const expectedVersionCount = KV_ROOT_KEY_COUNT + 1;
  const expectedDeleteMarkerCount = 1;
  const verOk = vCount === expectedVersionCount && dmCount === expectedDeleteMarkerCount;
  assertAlways("kv_paginated_list_versions_exact", verOk, undefined, oracleOpts(verOk, () => ({ details: {
    node: n2.nodeId,
    runPrefix,
    vCount,
    dmCount,
  } })));
  if (verOk) markReachable("kv_version_listing_ok");
}
