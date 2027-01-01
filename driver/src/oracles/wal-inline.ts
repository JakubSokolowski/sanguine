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

/**
 * Single-node Replicated + WAL-inline (`PutObjectWalInline`) durability oracle.
 *
 * Targets the exact eligibility boundary in `apps/server/raft/raft_handle.blood`:
 * - Eligible inline writes: `<= 16,384 B` (0 B, 64 B, 4 KiB, 16,383 B, 16,384 B)
 *   exercising both WAL co-commit AND `sanguine_wal_inline_force_fallback` (2-sync fallback).
 * - Ineligible 2-sync writes: `> 16,384 B` (16,385 B, 32 KiB, 64 KiB, 262,145 B)
 *   exercising Replicated-mode PackStore writes alongside WAL-inline traffic.
 * - Maintains a persistent ring of committed inline objects re-verified across rounds so
 *   power-loss / restart materialization (`SyncMode.Ordered` -> `SyncMode.Stable` barrier)
 *   and WAL stripping bugs are caught immediately.
 */

export const INLINE_TEST_SIZES: readonly number[] = [0, 64, 4_096, 16_383, 16_384];
const NON_INLINE_TEST_SIZES: readonly number[] = [16_385, 32_768, 65_537, 262_145];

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

export async function doWalInlineAndReplicatedCheck(): Promise<void> {
  const node = pickNode();

  // 1. Burst 4 small (<= 16 KiB) writes + 1 over-threshold write to trigger WAL-inline
  //    co-commits, `sanguine_wal_inline_force_fallback`, and snapshot/strip barriers
  //    (SANGUINE_SNAPSHOT_THRESHOLD=12). Independent cursor ensures all 5 sizes (including
  //    exact 16,384 B inclusive max) are exercised evenly.
  for (let i = 0; i < 4; i++) {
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
      // Ambiguous overwrite on an existing slot invalidates our expected value for that slot.
      if (st === undefined || st >= 500) {
        persistedInline.delete(key);
      }
    }
  }

  // 2. Write one > 16 KiB object (exercises 2-sync Replicated PackStore path), verify, then delete.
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

  // 3. Re-read up to 3 previously committed inline objects across rounds to catch post-crash
  //    or post-WAL-strip materialization loss.
  const entries = Array.from(persistedInline.values());
  const checks = Math.min(3, entries.length);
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
