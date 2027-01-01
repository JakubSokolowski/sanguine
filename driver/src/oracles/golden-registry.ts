import {
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  GetObjectCommand,
  HeadObjectCommand,
  PutBucketVersioningCommand,
  PutObjectCommand,
  UploadPartCommand,
} from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { goldenScrubReachableId, type GoldenEntryId } from "../golden-ids";
import { DATA_BUCKET, VERSIONED_BUCKET } from "../config";
import { ensureBucketCreated, pickNode, pickThreeNodes, type NodeTarget } from "../cluster";
import { compositeEtag, crc32cBase64, md5Etag, sha256Hex } from "../crypto";
import {
  abortSignal,
  assertAllowedHttpStatus,
  httpStatusOf,
  isClockSkewError,
  signedRawRequest,
} from "../http-raw";
import { buildExactBytes } from "../payload";

/**
 * Small Immutable Golden Registry (< 1 MiB total live payload across 8 recipes).
 *
 * Design rules (informed by Savescum DST constraints):
 * - Dedicated immutable keys/prefixes that NO other oracle ever overwrites, deletes, or expires
 *   (strictly outside LIFECYCLE_BUCKET).
 * - Lazily seeded 1-2 recipes per round AFTER `setupComplete()` so boot instruction budgets
 *   stay untouched and objects age across real crashes, splits, compactions, and GC ticks.
 * - Only acknowledged (HTTP 200) writes are entered into `committed`.
 * - Each round scrubs 1-2 committed entries on a rotating peer via full GET, HEAD, and
 *   boundary-straddling Range GET:
 *     - 404, wrong bytes, wrong SHA-256, wrong ETag, wrong Content-Length, or missing
 *       VersionId/WORM header = HARD safety violation.
 *     - 503, transport timeout, or 403 RequestTimeTooSkewed = inconclusive (never false-positive).
 */

const WORM_BUCKET = "sanguine-worm-lock";

export interface GoldenEntry {
  id: GoldenEntryId;
  bucket: string;
  key: string;
  size: number;
  etag: string;
  sha256: string;
  seed: number;
  versionId?: string;
  checksumCrc32c?: string;
  wormCompliance?: boolean;
  /** Optional deterministic byte range to verify on every scrub. */
  rangeStart?: number;
  rangeEnd?: number;
}

type GoldenRecipeId =
  | "small_256b"
  | "ec_medium_40k"
  | "ec_shard_boundary_128k"
  | "chunked_stream_320k"
  | "multipart_2x40k"
  | "checksum_crc32c_20k"
  | "versioned_pair"
  | "worm_compliance";

const ALL_RECIPES: readonly GoldenRecipeId[] = [
  "small_256b",
  "ec_medium_40k",
  "ec_shard_boundary_128k",
  "chunked_stream_320k",
  "multipart_2x40k",
  "checksum_crc32c_20k",
  "versioned_pair",
  "worm_compliance",
];

const committed = new Map<GoldenEntryId, GoldenEntry>();
const seededRecipes = new Set<GoldenRecipeId>();
let goldenVerBucketReady = false;
let scrubCursor = 0;

function recipePayload(entry: GoldenEntry): Buffer {
  return buildExactBytes(entry.size, entry.seed);
}

async function ensureGoldenVersionedBucket(node: NodeTarget): Promise<boolean> {
  if (goldenVerBucketReady) return true;
  if (!(await ensureBucketCreated(node, VERSIONED_BUCKET, "golden-ver"))) return false;
  try {
    await node.client.send(
      new PutBucketVersioningCommand({
        Bucket: VERSIONED_BUCKET,
        VersioningConfiguration: { Status: "Enabled" },
      }),
      { abortSignal: abortSignal() }
    );
    goldenVerBucketReady = true;
    return true;
  } catch (err) {
    assertAllowedHttpStatus("PutBucketVersioning(golden)", node, httpStatusOf(err), err);
    return false;
  }
}

async function seedSingleObjectRecipe(
  id: Exclude<GoldenRecipeId, "multipart_2x40k" | "versioned_pair" | "worm_compliance">,
  key: string,
  size: number,
  seed: number,
  rangeStart?: number,
  rangeEnd?: number,
  withCrc32c = false
): Promise<boolean> {
  const writer = pickNode();
  const payload = buildExactBytes(size, seed);
  const wantEtag = md5Etag(payload);
  const wantSha = sha256Hex(payload);
  const wantCrc = withCrc32c ? crc32cBase64(payload) : undefined;
  try {
    const res = await writer.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        Body: payload,
        ContentType: "application/octet-stream",
        ...(wantCrc ? { ChecksumAlgorithm: "CRC32C", ChecksumCRC32C: wantCrc } : {}),
      }),
      { abortSignal: abortSignal(size >= 131_072 ? 6000 : 3000) }
    );
    const etagOk = (res.ETag ?? "") === wantEtag;
    assertAlways(
      "s3_golden_seed_etag_exact",
      etagOk,
      undefined,
      oracleOpts(etagOk, () => ({
        message: `golden seed ${id} ETag mismatch on ${writer.nodeId}`,
        expected: wantEtag,
        actual: res.ETag ?? "missing",
        details: {
          node: writer.nodeId,
          id,
          key,
          got: res.ETag ?? null,
          want: wantEtag,
        },
      }))
    );
    if (!etagOk) {
      return false;
    }
    committed.set(id, {
      id,
      bucket: DATA_BUCKET,
      key,
      size,
      etag: wantEtag,
      sha256: wantSha,
      seed,
      checksumCrc32c: wantCrc,
      rangeStart,
      rangeEnd,
    });
    seededRecipes.add(id);
    return true;
  } catch (err) {
    assertAllowedHttpStatus(`PutObject(golden-${id})`, writer, httpStatusOf(err), err);
    return false;
  }
}

async function seedMultipartRecipe(): Promise<boolean> {
  const [n1, n2, n3] = pickThreeNodes();
  const key = "golden/mpu-2x40k.bin";
  const p1Size = 40_960;
  const p2Size = 40_960;
  const totalSize = p1Size + p2Size;
  const seed = 0x601d0005;
  const full = buildExactBytes(totalSize, seed);
  const p1 = full.subarray(0, p1Size);
  const p2 = full.subarray(p1Size, totalSize);
  const wantSha = sha256Hex(full);

  try {
    const init = await n1.client.send(
      new CreateMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        ContentType: "application/octet-stream",
      }),
      { abortSignal: abortSignal() }
    );
    const uid = init.UploadId;
    if (!uid) return false;
    const up1 = await n2.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uid,
        PartNumber: 1,
        Body: p1,
      }),
      { abortSignal: abortSignal(4000) }
    );
    const up2 = await n3.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uid,
        PartNumber: 2,
        Body: p2,
      }),
      { abortSignal: abortSignal(4000) }
    );
    if (!up1.ETag || !up2.ETag) return false;
    const wantCompEtag = compositeEtag([up1.ETag, up2.ETag]);
    const comp = await n1.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uid,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: up1.ETag },
            { PartNumber: 2, ETag: up2.ETag },
          ],
        },
      }),
      { abortSignal: abortSignal(4000) }
    );
    const compEtagOk = (comp.ETag ?? "") === wantCompEtag;
    assertAlways(
      "s3_golden_seed_etag_exact",
      compEtagOk,
      undefined,
      oracleOpts(compEtagOk, () => ({
        message: `golden multipart seed ETag mismatch on ${n1.nodeId}`,
        expected: wantCompEtag,
        actual: comp.ETag ?? "missing",
        details: {
          node: n1.nodeId,
          id: "multipart_2x40k",
          key,
          got: comp.ETag ?? null,
          want: wantCompEtag,
        },
      }))
    );
    if (!compEtagOk) {
      return false;
    }
    committed.set("multipart_2x40k", {
      id: "multipart_2x40k",
      bucket: DATA_BUCKET,
      key,
      size: totalSize,
      etag: wantCompEtag,
      sha256: wantSha,
      seed,
      // Cross-part boundary range.
      rangeStart: p1Size - 64,
      rangeEnd: p1Size + 63,
    });
    seededRecipes.add("multipart_2x40k");
    return true;
  } catch (err) {
    assertAllowedHttpStatus("Multipart(golden)", n1, httpStatusOf(err), err);
    return false;
  }
}

async function seedVersionedPairRecipe(): Promise<boolean> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  if (!(await ensureGoldenVersionedBucket(n1))) return false;

  const key = "golden-ver/immutable-pair.bin";
  const v1Size = 8_192;
  const v2Size = 12_288;
  const v1Seed = 0x601d0007;
  const v2Seed = 0x601d0008;
  const v1Buf = buildExactBytes(v1Size, v1Seed);
  const v2Buf = buildExactBytes(v2Size, v2Seed);

  try {
    const p1 = await n1.client.send(
      new PutObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key, Body: v1Buf }),
      { abortSignal: abortSignal() }
    );
    const v1 = p1.VersionId;
    if (!v1 || v1 === "null") return false;

    const p2 = await n2.client.send(
      new PutObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key, Body: v2Buf }),
      { abortSignal: abortSignal() }
    );
    const v2 = p2.VersionId;
    if (!v2 || v2 === "null" || v2 === v1) return false;

    committed.set("versioned_v1_noncurrent", {
      id: "versioned_v1_noncurrent",
      bucket: VERSIONED_BUCKET,
      key,
      size: v1Size,
      etag: md5Etag(v1Buf),
      sha256: sha256Hex(v1Buf),
      seed: v1Seed,
      versionId: v1,
      rangeStart: 1024,
      rangeEnd: 3071,
    });
    committed.set("versioned_v2_current", {
      id: "versioned_v2_current",
      bucket: VERSIONED_BUCKET,
      key,
      size: v2Size,
      etag: md5Etag(v2Buf),
      sha256: sha256Hex(v2Buf),
      seed: v2Seed,
      versionId: v2,
      rangeStart: 2048,
      rangeEnd: 6143,
    });
    seededRecipes.add("versioned_pair");
    return true;
  } catch (err) {
    assertAllowedHttpStatus("PutObject(golden-ver)", n1, httpStatusOf(err), err);
    return false;
  }
}

async function seedWormRecipe(): Promise<boolean> {
  const n1 = pickNode();
  const mk = await signedRawRequest({
    node: n1,
    method: "PUT",
    path: `/${WORM_BUCKET}`,
    extraHeaders: { "x-amz-bucket-object-lock-enabled": "true" },
  });
  if (mk === null || (mk.status !== 200 && mk.status !== 409)) return false;

  const key = "golden-worm/immutable-lock.bin";
  const size = 4_096;
  const seed = 0x601d0009;
  const body = buildExactBytes(size, seed);
  const futureDate = new Date(Date.now() + 365 * 24 * 3600 * 1000).toISOString();
  const put = await signedRawRequest({
    node: n1,
    method: "PUT",
    path: `/${WORM_BUCKET}/${key}`,
    body,
    extraHeaders: {
      "x-amz-object-lock-mode": "COMPLIANCE",
      "x-amz-object-lock-retain-until-date": futureDate,
      "x-amz-object-lock-legal-hold": "ON",
    },
  });
  if (put === null || put.status !== 200) return false;
  const vid = put.headers["x-amz-version-id"];
  if (!vid || vid === "null") return false;

  committed.set("worm_compliance", {
    id: "worm_compliance",
    bucket: WORM_BUCKET,
    key,
    size,
    etag: md5Etag(body),
    sha256: sha256Hex(body),
    seed,
    versionId: vid,
    wormCompliance: true,
    rangeStart: 256,
    rangeEnd: 1023,
  });
  seededRecipes.add("worm_compliance");
  return true;
}

async function trySeedRecipe(recipe: GoldenRecipeId): Promise<boolean> {
  switch (recipe) {
    case "small_256b":
      return seedSingleObjectRecipe(recipe, "golden/small-256b.bin", 256, 0x601d0001, 32, 191);
    case "ec_medium_40k":
      return seedSingleObjectRecipe(recipe, "golden/ec-40k.bin", 40_960, 0x601d0002, 16_000, 24_575);
    case "ec_shard_boundary_128k":
      return seedSingleObjectRecipe(
        recipe,
        "golden/ec-128k.bin",
        131_072,
        0x601d0003,
        65_400,
        65_700
      );
    case "chunked_stream_320k":
      return seedSingleObjectRecipe(
        recipe,
        "golden/chunked-320k.bin",
        327_680,
        0x601d0004,
        262_000,
        262_400
      );
    case "multipart_2x40k":
      return seedMultipartRecipe();
    case "checksum_crc32c_20k":
      return seedSingleObjectRecipe(
        recipe,
        "golden/crc32c-20k.bin",
        20_480,
        0x601d0006,
        4_096,
        12_287,
        true
      );
    case "versioned_pair":
      return seedVersionedPairRecipe();
    case "worm_compliance":
      return seedWormRecipe();
  }
}

async function scrubEntry(entry: GoldenEntry): Promise<void> {
  const reader = pickNode();
  const rangeReader = pickNode(reader.index);
  const timeoutMs = entry.size >= 131_072 ? 6000 : 3000;

  // 1. Full GetObject check (SHA-256, ETag, VersionId, optional CRC32C/WORM headers).
  try {
    const res = await reader.client.send(
      new GetObjectCommand({
        Bucket: entry.bucket,
        Key: entry.key,
        ...(entry.versionId ? { VersionId: entry.versionId } : {}),
        ...(entry.checksumCrc32c ? { ChecksumMode: "ENABLED" } : {}),
      }),
      { abortSignal: abortSignal(timeoutMs) }
    );
    const bytes = Buffer.from(await res.Body!.transformToByteArray());
    const shaOk = bytes.length === entry.size && sha256Hex(bytes) === entry.sha256;
    const etagOk = (res.ETag ?? "") === entry.etag;
    const vidOk = !entry.versionId || res.VersionId === entry.versionId;
    const ckOk = !entry.checksumCrc32c || res.ChecksumCRC32C === entry.checksumCrc32c;
    const wormOk =
      !entry.wormCompliance ||
      (res.ObjectLockMode === "COMPLIANCE" && res.ObjectLockLegalHoldStatus === "ON");
    const intact = shaOk && etagOk && vidOk && ckOk && wormOk;
    assertAlways("s3_golden_registry_intact", intact, undefined, oracleOpts(intact, () => ({ details: {
      node: reader.nodeId,
      id: entry.id,
      bucket: entry.bucket,
      key: entry.key,
      versionId: entry.versionId ?? null,
      gotLen: bytes.length,
      wantLen: entry.size,
      shaOk,
      etagOk,
      vidOk,
      ckOk,
      wormOk,
    } })));
    if (intact) {
      markReachable(goldenScrubReachableId(entry.id));
    }
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus(`GetObject(golden-${entry.id})`, reader, st, err);
    if (st === 404 && !isClockSkewError(err)) {
      assertAlways("s3_golden_registry_intact", false, undefined, oracleOpts(false, () => ({ details: {
        node: reader.nodeId,
        id: entry.id,
        bucket: entry.bucket,
        key: entry.key,
        versionId: entry.versionId ?? null,
        reason: "Acknowledged immutable golden object vanished (404)!",
      } })));
    }
  }

  // 2. HeadObject check on another peer.
  try {
    const hd = await rangeReader.client.send(
      new HeadObjectCommand({
        Bucket: entry.bucket,
        Key: entry.key,
        ...(entry.versionId ? { VersionId: entry.versionId } : {}),
      }),
      { abortSignal: abortSignal(3000) }
    );
    const headOk = hd.ContentLength === entry.size && (hd.ETag ?? "") === entry.etag;
    assertAlways("s3_golden_registry_head_exact", headOk, undefined, oracleOpts(headOk, () => ({ details: {
      node: rangeReader.nodeId,
      id: entry.id,
      gotLen: hd.ContentLength ?? null,
      wantLen: entry.size,
      gotEtag: hd.ETag ?? null,
      wantEtag: entry.etag,
    } })));
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus(`HeadObject(golden-${entry.id})`, rangeReader, st, err);
    if (st === 404 && !isClockSkewError(err)) {
      assertAlways("s3_golden_registry_head_exact", false, undefined, oracleOpts(false, () => ({ details: {
        node: rangeReader.nodeId,
        id: entry.id,
        reason: "HEAD on acknowledged immutable golden object returned 404!",
      } })));
    }
  }

  // 3. Cross-boundary Range GET check (verifies partial CRC32C / EC / chunked / multipart slices).
  if (entry.rangeStart !== undefined && entry.rangeEnd !== undefined) {
    try {
      const rRes = await rangeReader.client.send(
        new GetObjectCommand({
          Bucket: entry.bucket,
          Key: entry.key,
          ...(entry.versionId ? { VersionId: entry.versionId } : {}),
          Range: `bytes=${entry.rangeStart}-${entry.rangeEnd}`,
        }),
        { abortSignal: abortSignal(timeoutMs) }
      );
      const gotSlice = Buffer.from(await rRes.Body!.transformToByteArray());
      const wantSlice = recipePayload(entry).subarray(entry.rangeStart, entry.rangeEnd + 1);
      const rngOk = gotSlice.equals(wantSlice);
      assertAlways("s3_golden_registry_range_exact", rngOk, undefined, oracleOpts(rngOk, () => ({ details: {
        node: rangeReader.nodeId,
        id: entry.id,
        rangeStart: entry.rangeStart,
        rangeEnd: entry.rangeEnd,
        gotLen: gotSlice.length,
        wantLen: wantSlice.length,
      } })));
      if (rngOk) markReachable("s3_golden_registry_range_ok");
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus(`GetObject(golden-range-${entry.id})`, rangeReader, st, err);
      if (st === 404 && !isClockSkewError(err)) {
        assertAlways("s3_golden_registry_range_exact", false, undefined, oracleOpts(false, () => ({ details: {
          node: rangeReader.nodeId,
          id: entry.id,
          reason: "Range GET on acknowledged immutable golden object returned 404!",
        } })));
      }
    }
  }
}

export function goldenRegistrySize(): number {
  return committed.size;
}

export function getCommittedGoldenEntries(): readonly GoldenEntry[] {
  return Array.from(committed.values());
}

/**
 * Lazily seeds 1 unseeded golden recipe per call (until all 8 are durable) and scrubs
 * 1-2 previously committed golden entries on rotating peers.
 */
export async function doGoldenRegistrySeedAndScrub(): Promise<void> {
  const unseeded = ALL_RECIPES.filter((r) => !seededRecipes.has(r));
  if (unseeded.length > 0) {
    const nextRecipe = unseeded[savescum.randomInt(unseeded.length)]!;
    const ok = await trySeedRecipe(nextRecipe);
    if (ok) {
      savescum.maximize("golden_registry_size", committed.size);
    }
  }

  const entries = Array.from(committed.values());
  if (entries.length === 0) return;

  const scrubCount = Math.min(2, entries.length);
  for (let i = 0; i < scrubCount; i++) {
    const entry = entries[scrubCursor % entries.length]!;
    scrubCursor += 1;
    await scrubEntry(entry);
  }
}
