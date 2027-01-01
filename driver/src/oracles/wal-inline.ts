import {
  DeleteObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { DATA_BUCKET } from "../config";
import { pickNode } from "../cluster";
import { md5Etag, sha256Hex } from "../crypto";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf, isClockSkewError } from "../http-raw";
import { buildExactBytes } from "../payload";

const WAL_INLINE_MAX_BYTES = 16_384;
export const INLINE_TEST_SIZES: readonly number[] = [
  0,
  64,
  4_096,
  WAL_INLINE_MAX_BYTES - 1,
  WAL_INLINE_MAX_BYTES,
];
const NON_INLINE_TEST_SIZES: readonly number[] = [
  WAL_INLINE_MAX_BYTES + 1,
  32_768,
  65_537,
  262_145,
];
const INLINE_BURST_WRITE_COUNT = 4;
const PERSISTED_INLINE_VERIFY_SAMPLE_COUNT = 3;

interface PersistedInlineEntry {
  key: string;
  size: number;
  seed: number;
  etag: string;
  sha256: string;
}

const persistedInline = new Map<string, PersistedInlineEntry>();
const MAX_PERSISTED_INLINE = 16;
let walInlineSeq = 0;
let inlineSizeCursor = 0;

async function writeWalInlineBurst(node: ReturnType<typeof pickNode>): Promise<void> {
  for (let i = 0; i < INLINE_BURST_WRITE_COUNT; i++) {
    walInlineSeq += 1;
    const size = INLINE_TEST_SIZES[inlineSizeCursor % INLINE_TEST_SIZES.length]!;
    inlineSizeCursor += 1;
    const slot = walInlineSeq % MAX_PERSISTED_INLINE;
    const key = `wal-inline/keep-${slot}.bin`;
    const seed = 0x7a100000 + walInlineSeq;
    const body = buildExactBytes(size, seed);
    const wantEtag = md5Etag(body);
    const wantSha = sha256Hex(body);

    try {
      const res = await node.client.send(
        new PutObjectCommand({
          Bucket: DATA_BUCKET,
          Key: key,
          Body: body,
          ContentType: "application/octet-stream",
        }),
        { abortSignal: abortSignal(3000) }
      );
      const etagOk = (res.ETag ?? "") === wantEtag;
      assertAlways("s3_wal_inline_put_etag_exact", etagOk, undefined, oracleOpts(etagOk, () => ({ details: {
        node: node.nodeId,
        key,
        size,
        got: res.ETag ?? null,
        want: wantEtag,
      } })));
      if (etagOk) {
        persistedInline.set(key, { key, size, seed, etag: wantEtag, sha256: wantSha });
        markReachable("s3_wal_inline_put_ok");
      }
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("PutObject(wal-inline)", node, st, err);
      const overwriteOutcomeAmbiguous = st === undefined || st >= 500;
      if (overwriteOutcomeAmbiguous) {
        persistedInline.delete(key);
      }
    }
  }
}

async function verifyNonInlineReplicatedRoundtrip(node: ReturnType<typeof pickNode>): Promise<void> {
  walInlineSeq += 1;
  const bigSize = NON_INLINE_TEST_SIZES[walInlineSeq % NON_INLINE_TEST_SIZES.length]!;
  const bigKey = `wal-inline/replicated-${walInlineSeq}.bin`;
  const bigBody = buildExactBytes(bigSize, 0x7a200000 + walInlineSeq);
  const bigEtag = md5Etag(bigBody);
  const bigSha = sha256Hex(bigBody);
  let putBigCommitted = false;
  try {
    const putBig = await node.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: bigKey,
        Body: bigBody,
        ContentType: "application/octet-stream",
      }),
      { abortSignal: abortSignal(5000) }
    );
    const putEtagOk = (putBig.ETag ?? "") === bigEtag;
    assertAlways("s3_replicated_non_inline_put_etag_exact", putEtagOk, undefined, oracleOpts(putEtagOk, () => ({ details: {
      node: node.nodeId,
      key: bigKey,
      size: bigSize,
      got: putBig.ETag ?? null,
      want: bigEtag,
    } })));
    putBigCommitted = true;
    const gotBig = await node.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: bigKey }),
      { abortSignal: abortSignal(5000) }
    );
    const gotBytes = Buffer.from(await gotBig.Body!.transformToByteArray());
    const ok = gotBytes.length === bigSize && sha256Hex(gotBytes) === bigSha && gotBig.ETag === bigEtag;
    assertAlways("s3_replicated_non_inline_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: node.nodeId,
      key: bigKey,
      size: bigSize,
      gotLen: gotBytes.length,
    } })));
    if (ok) markReachable("s3_replicated_non_inline_ok");
    await node.client.send(new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: bigKey }), {
      abortSignal: abortSignal(3000),
    });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("Put/Get(replicated-non-inline)", node, st, err);
    if (putBigCommitted && st === 404 && !isClockSkewError(err)) {
      assertAlways("s3_replicated_non_inline_exact", false, undefined, oracleOpts(false, () => ({ details: {
        node: node.nodeId,
        key: bigKey,
        size: bigSize,
        reason: "Acknowledged non-inline Replicated object returned 404!",
      } })));
    }
  }
}

async function verifyPersistedInlineSample(node: ReturnType<typeof pickNode>): Promise<void> {
  const entries = Array.from(persistedInline.values());
  const checks = Math.min(PERSISTED_INLINE_VERIFY_SAMPLE_COUNT, entries.length);
  for (let i = 0; i < checks; i++) {
    const entry = entries[savescum.randomInt(entries.length)]!;
    try {
      const [got, hd] = await Promise.all([
        node.client.send(new GetObjectCommand({ Bucket: DATA_BUCKET, Key: entry.key }), {
          abortSignal: abortSignal(3000),
        }),
        node.client.send(new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: entry.key }), {
          abortSignal: abortSignal(3000),
        }),
      ]);
      const bytes = Buffer.from(await got.Body!.transformToByteArray());
      const intact =
        bytes.length === entry.size &&
        sha256Hex(bytes) === entry.sha256 &&
        got.ETag === entry.etag &&
        hd.ContentLength === entry.size &&
        hd.ETag === entry.etag;
      assertAlways("s3_wal_inline_persisted_intact", intact, undefined, oracleOpts(intact, () => ({ details: {
        node: node.nodeId,
        key: entry.key,
        size: entry.size,
        gotLen: bytes.length,
        gotEtag: got.ETag ?? null,
        wantEtag: entry.etag,
      } })));
      if (intact) markReachable("s3_wal_inline_materialized_verified");
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(wal-inline-verify)", node, st, err);
      if (st === 404 && !isClockSkewError(err)) {
        assertAlways("s3_wal_inline_persisted_intact", false, undefined, oracleOpts(false, () => ({ details: {
          node: node.nodeId,
          key: entry.key,
          size: entry.size,
          reason: "Acknowledged WAL-inline object returned 404 after crash/strip!",
        } })));
      }
    }
  }
}

export async function doWalInlineAndReplicatedCheck(): Promise<void> {
  const node = pickNode();
  await writeWalInlineBurst(node);
  await verifyNonInlineReplicatedRoundtrip(node);
  await verifyPersistedInlineSample(node);
}
