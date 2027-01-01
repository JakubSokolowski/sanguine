import {
  CompleteMultipartUploadCommand,
  CopyObjectCommand,
  CreateMultipartUploadCommand,
  DeleteObjectCommand,
  GetObjectCommand,
  GetObjectTaggingCommand,
  PutObjectCommand,
  UploadPartCommand,
} from "@aws-sdk/client-s3";
import { assertAlways, assertAlwaysLte, markReachable, oracleOpts } from "../assertions";
import { DATA_BUCKET } from "../config";
import { activeNodes, nodes, pickNode } from "../cluster";
import { md5Etag } from "../crypto";
import { probeHealthz } from "../health";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf, isClockSkewError } from "../http-raw";
import {
  checkRegisterLinearizability,
  isLinearizabilityCoverageVerified,
  type RegisterHistoryOp,
} from "../linearizability";
import { buildPayload, verifyPayloadFraming } from "../payload";

let casSeq = 0;
let casC16Seq = 0;
let concurrentLinearizabilitySeq = 0;
let wingGongLinearizabilitySeq = 0;
let selfCopySeq = 0;

const CAS_CONTENTION_CONCURRENCY = 16;
const IF_MATCH_CONTENTION_ROUNDS = 2;
const MIN_HEALTHY_QUORUM_NODES = 3;
const MIN_LIVE_QUORUM_RESPONSES = 4;
const FAST_ADMISSION_503_THRESHOLD_MS = 150;

function monotonicNowNs(): number {
  return Bun.nanoseconds();
}

export async function doConditionalCasRace(): Promise<void> {
  casSeq += 1;
  const key = `cas/race-${casSeq}.dat`;

  const attempts = await Promise.all(
    nodes.map(async (node) => {
      const payload = `CAS-WINNER|${key}|node=${node.index}`;
      const expectedEtag = md5Etag(payload);
      try {
        const res = await node.client.send(
          new PutObjectCommand({
            Bucket: DATA_BUCKET,
            Key: key,
            Body: payload,
            ContentType: "text/plain",
            IfNoneMatch: "*",
          }),
          { abortSignal: abortSignal() }
        );
        return { kind: "won" as const, node, payload, etag: res.ETag ?? expectedEtag };
      } catch (err) {
        const status = httpStatusOf(err);
        assertAllowedHttpStatus("PutObject(IfNoneMatch)", node, status, err);
        return { kind: "lost" as const, node, status };
      }
    })
  );

  const winners = attempts.filter((a) => a.kind === "won");
  assertAlwaysLte("s3_cas_if_none_match_unique_winner", winners.length, 1, undefined, oracleOpts(winners.length <= 1, () => ({ expected: "winners <= 1", actual: `winners=${winners.length}`, details: {
    key,
    winnerCount: winners.length,
    winners: winners.map((w) => w.node.nodeId),
  } })));

  for (const a of attempts) {
    if (a.kind === "lost" && a.status === 412) {
      markReachable("s3_cas_if_none_match_412");
    }
  }

  if (winners.length === 1) {
    const win = winners[0]!;
    markReachable("s3_cas_if_none_match_won");
    const reader = pickNode(win.node.index);

    try {
      const got = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
        { abortSignal: abortSignal() }
      );
      const body = (await got.Body?.transformToString()) ?? "";
      {
        const ok = body === win.payload && got.ETag === win.etag;
        assertAlways("s3_cas_winner_read_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
        key,
        reader: reader.nodeId,
        expected: win.payload,
        got: body,
      } })));
      }
    } catch (err) {
      assertAllowedHttpStatus("GetObject(cas)", reader, httpStatusOf(err), err);
    }

    try {
      await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key, IfNoneMatch: win.etag }),
        { abortSignal: abortSignal() }
      );
      assertAlways("s3_conditional_get_304", false, undefined, oracleOpts(false, () => ({ details: {
        key,
        reader: reader.nodeId,
        reason: "GET with matching If-None-Match returned 200 instead of 304",
      } })));
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(IfNoneMatch)", reader, status, err);
      if (status === 304) {
        assertAlways("s3_conditional_get_304", true, undefined, oracleOpts(true, () => ({})));
        markReachable("s3_conditional_get_304_ok");
      } else if (status !== undefined && status !== 503 && !isClockSkewError(err)) {
        assertAlways("s3_conditional_get_304", false, undefined, oracleOpts(false, () => ({
          expected: "HTTP 304",
          actual: `HTTP ${status}`,
          details: {
            key,
            reader: reader.nodeId,
            status,
          },
        })));
      }
    }

    const writer2 = pickNode();
    try {
      await writer2.client.send(
        new PutObjectCommand({
          Bucket: DATA_BUCKET,
          Key: key,
          Body: "wrong-etag-overwrite",
          IfMatch: '"00000000000000000000000000000000"',
        }),
        { abortSignal: abortSignal() }
      );
      assertAlways("s3_cas_if_match_rejects_mismatch", false, undefined, oracleOpts(false, () => ({
        expected: "HTTP 412 PreconditionFailed",
        actual: "HTTP 200",
        details: {
          key,
          node: writer2.nodeId,
        },
      })));
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("PutObject(IfMatch-bad)", writer2, status, err);
      if (status === 412) {
        assertAlways("s3_cas_if_match_rejects_mismatch", true, undefined, oracleOpts(true, () => ({})));
        markReachable("s3_cas_if_match_412");
      }
    }

    const v2Body = `CAS-V2|${key}|updated`;
    try {
      const res2 = await writer2.client.send(
        new PutObjectCommand({
          Bucket: DATA_BUCKET,
          Key: key,
          Body: v2Body,
          IfMatch: win.etag,
        }),
        { abortSignal: abortSignal() }
      );
      {
        const ok = res2.ETag === md5Etag(v2Body);
        assertAlways("s3_cas_if_match_update_etag", ok, undefined, oracleOpts(ok, () => ({ details: {
        key,
        got: res2.ETag,
        expected: md5Etag(v2Body),
      } })));
      }
      markReachable("s3_cas_if_match_ok");
    } catch (err) {
      assertAllowedHttpStatus("PutObject(IfMatch-good)", writer2, httpStatusOf(err), err);
    }
  }
}

interface ConcurrentWriteEvent {
  seq: number;
  etag: string;
  invokeNs: number;
  completeNs: number;
  confirmed: boolean;
}

type ObservedReadValue =
  | { kind: "present"; seq: number; etag: string | null }
  | { kind: "not_found" };

interface ConcurrentReadEvent {
  nodeId: string;
  invokeNs: number;
  completeNs: number;
  observed: ObservedReadValue;
}

function isStrictlySupersededByConfirmedWrite(
  observedWrite: ConcurrentWriteEvent,
  readInvokeNs: number,
  allWrites: readonly ConcurrentWriteEvent[]
): boolean {
  if (!observedWrite.confirmed) return false;
  return allWrites.some(
    (other) =>
      other.confirmed &&
      other.seq !== observedWrite.seq &&
      other.invokeNs > observedWrite.completeNs &&
      other.completeNs < readInvokeNs
  );
}

export async function checkConcurrentLinearizability(): Promise<void> {
  concurrentLinearizabilitySeq += 1;
  const key = `adv-lin/hot-${concurrentLinearizabilitySeq}.dat`;
  const pool = activeNodes();
  const baseSeq = concurrentLinearizabilitySeq * 100;

  const seedNode = pickNode();
  const v1Seq = baseSeq + 1;
  const v1Body = buildPayload(key, v1Seq, 6);
  const v1Etag = md5Etag(v1Body);
  const t0 = monotonicNowNs();
  try {
    const r = await seedNode.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: v1Body }),
      { abortSignal: abortSignal() }
    );
    {
      const ok = r.ETag === v1Etag;
      assertAlways("s3_adv_conc_put_etag", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: seedNode.nodeId,
      key,
      got: r.ETag,
      expected: v1Etag,
    } })));
    }
  } catch (err) {
    assertAllowedHttpStatus("PutObject(adv-lin-seed)", seedNode, httpStatusOf(err), err);
    return;
  }
  const tSeedDone = monotonicNowNs();

  const writes: ConcurrentWriteEvent[] = [
    { seq: v1Seq, etag: v1Etag, invokeNs: t0, completeNs: tSeedDone, confirmed: true },
  ];
  const reads: ConcurrentReadEvent[] = [];

  const wave1Tasks: Array<Promise<void>> = [];
  for (let wi = 0; wi < 3; wi++) {
    const wNode = pool[wi % pool.length]!;
    const seq = baseSeq + 2 + wi;
    const payload = buildPayload(key, seq, 5 + wi * 3);
    const etag = md5Etag(payload);
    wave1Tasks.push(
      (async () => {
        const inv = monotonicNowNs();
        try {
          const res = await wNode.client.send(
            new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: payload }),
            { abortSignal: abortSignal() }
          );
          const done = monotonicNowNs();
          {
            const ok = res.ETag === etag;
            assertAlways("s3_adv_conc_put_etag", ok, undefined, oracleOpts(ok, () => ({ details: {
            node: wNode.nodeId,
            key,
            got: res.ETag,
            expected: etag,
          } })));
          }
          writes.push({ seq, etag, invokeNs: inv, completeNs: done, confirmed: true });
        } catch (err) {
          const st = httpStatusOf(err);
          assertAllowedHttpStatus("PutObject(adv-lin-conc)", wNode, st, err);
          if (st === undefined || st >= 500) {
            writes.push({ seq, etag, invokeNs: inv, completeNs: monotonicNowNs(), confirmed: false });
          }
        }
      })()
    );
  }
  for (let ri = 0; ri < 3; ri++) {
    const rNode = pool[(ri + 1) % pool.length]!;
    wave1Tasks.push(
      (async () => {
        const inv = monotonicNowNs();
        try {
          const got = await rNode.client.send(
            new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
            { abortSignal: abortSignal() }
          );
          const body = (await got.Body?.transformToString()) ?? "";
          const done = monotonicNowNs();
          const framed = verifyPayloadFraming(body, key) && got.ETag === md5Etag(body);
          assertAlways("s3_adv_conc_no_torn_read", framed, undefined, oracleOpts(framed, () => ({ details: {
            node: rNode.nodeId,
            key,
            gotEtag: got.ETag,
          } })));
          const seqNum = Number(body.split("|")[2] ?? "-1");
          reads.push({
            nodeId: rNode.nodeId,
            invokeNs: inv,
            completeNs: done,
            observed: { kind: "present", seq: seqNum, etag: got.ETag ?? null },
          });
        } catch (err) {
          const st = httpStatusOf(err);
          assertAllowedHttpStatus("GetObject(adv-lin-conc)", rNode, st, err);
          if (st === 404) {
            reads.push({
              nodeId: rNode.nodeId,
              invokeNs: inv,
              completeNs: monotonicNowNs(),
              observed: { kind: "not_found" },
            });
          }
        }
      })()
    );
  }
  await Promise.all(wave1Tasks);

  const finalWriter = pickNode();
  const finalSeq = baseSeq + 10;
  const finalBody = buildPayload(key, finalSeq, 8);
  const finalEtag = md5Etag(finalBody);
  const invFinal = monotonicNowNs();
  let finalCommitted = false;
  try {
    const r = await finalWriter.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: finalBody }),
      { abortSignal: abortSignal() }
    );
    const doneFinal = monotonicNowNs();
    {
      const ok = r.ETag === finalEtag;
      assertAlways("s3_adv_conc_put_etag", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: finalWriter.nodeId,
      key,
      got: r.ETag,
      expected: finalEtag,
    } })));
    }
    writes.push({
      seq: finalSeq,
      etag: finalEtag,
      invokeNs: invFinal,
      completeNs: doneFinal,
      confirmed: true,
    });
    finalCommitted = true;
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("PutObject(adv-lin-final)", finalWriter, st, err);
    if (st === undefined || st >= 500) {
      writes.push({
        seq: finalSeq,
        etag: finalEtag,
        invokeNs: invFinal,
        completeNs: monotonicNowNs(),
        confirmed: false,
      });
    }
  }

  if (finalCommitted) {
    await Promise.all(
      pool.map(async (rNode) => {
        const inv = monotonicNowNs();
        try {
          const got = await rNode.client.send(
            new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
            { abortSignal: abortSignal() }
          );
          const body = (await got.Body?.transformToString()) ?? "";
          const done = monotonicNowNs();
          const framed = verifyPayloadFraming(body, key) && got.ETag === md5Etag(body);
          assertAlways("s3_adv_conc_no_torn_read", framed, undefined, oracleOpts(framed, () => ({ details: {
            node: rNode.nodeId,
            key,
            gotEtag: got.ETag,
          } })));
          const seqNum = Number(body.split("|")[2] ?? "-1");
          reads.push({
            nodeId: rNode.nodeId,
            invokeNs: inv,
            completeNs: done,
            observed: { kind: "present", seq: seqNum, etag: got.ETag ?? null },
          });
        } catch (err) {
          const st = httpStatusOf(err);
          assertAllowedHttpStatus("GetObject(adv-lin-post)", rNode, st, err);
          if (st === 404) {
            reads.push({
              nodeId: rNode.nodeId,
              invokeNs: inv,
              completeNs: monotonicNowNs(),
              observed: { kind: "not_found" },
            });
          }
        }
      })
    );
  }

  const writeBySeq = new Map(writes.map((w) => [w.seq, w]));
  let allLinOk = true;
  for (const r of reads) {
    if (r.observed.kind === "not_found") {
      if (tSeedDone < r.invokeNs) {
        allLinOk = false;
        assertAlways("s3_adv_conc_lin_realtime", false, undefined, oracleOpts(false, () => ({ details: {
          key,
          node: r.nodeId,
          reason: "Read returned 404 after confirmed PutObject completed!",
        } })));
      }
      continue;
    }
    const observedSeq = r.observed.seq;
    const obsW = writeBySeq.get(observedSeq);
    if (!obsW) {
      allLinOk = false;
      assertAlways("s3_adv_conc_lin_realtime", false, undefined, oracleOpts(false, () => ({ details: {
        key,
        node: r.nodeId,
        reason: "Read returned unknown seq never written!",
        observedSeq,
      } })));
      continue;
    }
    const superseded = isStrictlySupersededByConfirmedWrite(obsW, r.invokeNs, writes);
    if (superseded) {
      allLinOk = false;
      assertAlways("s3_adv_conc_lin_realtime", false, undefined, oracleOpts(false, () => ({ details: {
        key,
        node: r.nodeId,
        observedSeq,
        obsW,
        readInvokeMs: r.invokeNs,
        reason: "Stale read: observed write was strictly overwritten before read started!",
      } })));
    } else {
      assertAlways("s3_adv_conc_lin_realtime", true, undefined, oracleOpts(true, () => ({ details: { key, node: r.nodeId } })));
    }
  }

  if (allLinOk && reads.length >= 2) {
    markReachable("s3_adv_conc_storm_ok");
    if (finalCommitted && new Set(reads.map((r) => r.nodeId)).size >= 2) {
      markReachable("s3_adv_conc_multinode_overlap_ok");
    }
  }
}

export async function doSelfCopyAndCasMultipart(): Promise<void> {
  selfCopySeq += 1;
  const selfKey = `adv-self/obj-${selfCopySeq}.txt`;
  const casMpuKey = `adv-cas-mpu/race-${selfCopySeq}.bin`;
  const body = `self-copy-payload-${selfCopySeq}`;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  try {
    const put = await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: selfKey,
        Body: body,
        ContentType: "text/plain",
        Metadata: { phase: "before" },
        Tagging: "phase=before",
      }),
      { abortSignal: abortSignal() }
    );
    const etag = put.ETag;
    if (etag) {
      await n2.client.send(
        new CopyObjectCommand({
          Bucket: DATA_BUCKET,
          Key: selfKey,
          CopySource: `${DATA_BUCKET}/${selfKey}`,
          CopySourceIfMatch: etag,
          MetadataDirective: "REPLACE",
          TaggingDirective: "REPLACE",
          ContentType: "application/json",
          CacheControl: "no-store",
          Metadata: { phase: "after" },
          Tagging: "phase=after",
        }),
        { abortSignal: abortSignal() }
      );
      const [got, tags] = await Promise.all([
        n1.client.send(new GetObjectCommand({ Bucket: DATA_BUCKET, Key: selfKey }), { abortSignal: abortSignal() }),
        n2.client.send(new GetObjectTaggingCommand({ Bucket: DATA_BUCKET, Key: selfKey }), { abortSignal: abortSignal() }),
      ]);
      const txt = (await got.Body?.transformToString()) ?? "";
      const ok =
        txt === body &&
        got.ContentType === "application/json" &&
        got.CacheControl === "no-store" &&
        got.Metadata?.phase === "after" &&
        tags.TagSet?.[0]?.Value === "after";
      assertAlways("s3_adv_self_copy_replace_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
        selfKey,
        contentType: got.ContentType,
        cacheControl: got.CacheControl,
        metadata: got.Metadata,
        tags: tags.TagSet,
      } })));
      if (ok) markReachable("s3_adv_self_copy_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("SelfCopy(adv)", n2, httpStatusOf(err), err);
  }

  const pool = activeNodes().slice(0, 3);
  const prepared = await Promise.all(
    pool.map(async (node, idx) => {
      const partBody = Buffer.from(`CAS-MPU-WINNER|${casMpuKey}|node=${node.index}|idx=${idx}`, "utf8");
      try {
        const init = await node.client.send(
          new CreateMultipartUploadCommand({ Bucket: DATA_BUCKET, Key: casMpuKey }),
          { abortSignal: abortSignal() }
        );
        if (!init.UploadId) return null;
        const up = await node.client.send(
          new UploadPartCommand({
            Bucket: DATA_BUCKET,
            Key: casMpuKey,
            UploadId: init.UploadId,
            PartNumber: 1,
            Body: partBody,
          }),
          { abortSignal: abortSignal() }
        );
        if (!up.ETag) return null;
        return { node, uploadId: init.UploadId, etag: up.ETag, partBody };
      } catch (err) {
        assertAllowedHttpStatus("Prep(adv-cas-mpu)", node, httpStatusOf(err), err);
        return null;
      }
    })
  );
  const ready = prepared.filter((x): x is NonNullable<typeof x> => x !== null);
  if (ready.length < 2) return;

  const outcomes = await Promise.all(
    ready.map(async (item) => {
      try {
        const comp = await item.node.client.send(
          new CompleteMultipartUploadCommand({
            Bucket: DATA_BUCKET,
            Key: casMpuKey,
            UploadId: item.uploadId,
            IfNoneMatch: "*",
            MultipartUpload: { Parts: [{ PartNumber: 1, ETag: item.etag }] },
          }),
          { abortSignal: abortSignal() }
        );
        return { kind: "won" as const, item, compEtag: comp.ETag ?? "" };
      } catch (err) {
        const st = httpStatusOf(err);
        assertAllowedHttpStatus("CompleteMultipart(adv-cas)", item.node, st, err);
        return { kind: "lost" as const, item, status: st };
      }
    })
  );

  const winners = outcomes.filter((o) => o.kind === "won");
  assertAlwaysLte("s3_adv_cas_mpu_unique_winner", winners.length, 1, undefined, oracleOpts(winners.length <= 1, () => ({ expected: "winners <= 1", actual: `winners=${winners.length}`, details: {
    casMpuKey,
    winnerCount: winners.length,
    winners: winners.map((w) => w.item.node.nodeId),
  } })));
  for (const o of outcomes) {
    if (o.kind === "lost" && o.status === 412) {
      markReachable("s3_adv_cas_mpu_412");
    }
  }
  if (winners.length === 1) {
    markReachable("s3_adv_cas_mpu_won");
    const win = winners[0]!;
    const reader = pickNode(win.item.node.index);
    try {
      const got = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: casMpuKey }),
        { abortSignal: abortSignal() }
      );
      const bytes = Buffer.from(await got.Body!.transformToByteArray());
      {
        const ok = bytes.equals(win.item.partBody);
        assertAlways("s3_adv_cas_mpu_winner_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: reader.nodeId,
        casMpuKey,
      } })));
      }
    } catch (err) {
      assertAllowedHttpStatus("GetObject(adv-cas-mpu)", reader, httpStatusOf(err), err);
    }
  }
}

function isHealthyQuorumSameTerm(
  preHealth: readonly Awaited<ReturnType<typeof probeHealthz>>[],
  postHealth: readonly Awaited<ReturnType<typeof probeHealthz>>[]
): boolean {
  if (preHealth.length < MIN_HEALTHY_QUORUM_NODES || postHealth.length !== preHealth.length) {
    return false;
  }
  return preHealth.every((pre, idx) => {
    const post = postHealth[idx]!;
    return (
      pre.ok &&
      pre.leaderId !== null &&
      pre.leaderId !== undefined &&
      post.ok &&
      post.leaderId !== null &&
      post.leaderId !== undefined &&
      (post.term ?? -2) === (pre.term ?? -1)
    );
  });
}

export async function doHighConcurrencyCasContention(): Promise<void> {
  casC16Seq += 1;
  const key = `cas-c16/hot-${casC16Seq}.dat`;
  const pool = activeNodes();
  if (pool.length === 0) return;

  const preHealth = await Promise.all(pool.map((n) => probeHealthz(n, false)));

  const concurrency = CAS_CONTENTION_CONCURRENCY;
  const attempts = await Promise.all(
    Array.from({ length: concurrency }, async (_, wi) => {
      const node = pool[wi % pool.length]!;
      const payload = `CAS16-INIT|${key}|w=${wi}|node=${node.index}`;
      const expectedEtag = md5Etag(payload);
      const t0 = monotonicNowNs();
      try {
        const res = await node.client.send(
          new PutObjectCommand({
            Bucket: DATA_BUCKET,
            Key: key,
            Body: payload,
            ContentType: "text/plain",
            IfNoneMatch: "*",
          }),
          { abortSignal: abortSignal() }
        );
        const latencyMs = (monotonicNowNs() - t0) / 1e6;
        return {
          kind: "won" as const,
          status: 200 as number | undefined,
          errCode: "",
          latencyMs,
          clockSkew: false,
          node,
          payload,
          etag: res.ETag ?? expectedEtag,
        };
      } catch (err) {
        const latencyMs = (monotonicNowNs() - t0) / 1e6;
        const status = httpStatusOf(err);
        const errCode = String(
          (err as { Code?: unknown; name?: unknown } | null)?.Code ??
            (err as { name?: unknown } | null)?.name ??
            ""
        );
        assertAllowedHttpStatus("PutObject(cas-c16-inm)", node, status, err);
        return {
          kind: "lost" as const,
          status,
          errCode,
          latencyMs,
          clockSkew: isClockSkewError(err),
          node,
        };
      }
    })
  );

  const postHealth = await Promise.all(pool.map((n) => probeHealthz(n, false)));
  const sameTerms = isHealthyQuorumSameTerm(preHealth, postHealth);

  const winners = attempts.filter((a) => a.kind === "won");
  assertAlwaysLte("s3_cas_c16_unique_winner", winners.length, 1, undefined, oracleOpts(winners.length <= 1, () => ({ expected: "winners <= 1", actual: `winners=${winners.length}`, details: {
    key,
    winnerCount: winners.length,
    winners: winners.map((w) => w.node.nodeId),
  } })));

  const okOr412 = attempts.filter((a) => a.status === 200 || a.status === 412);
  const transportOrOtherErr = attempts.filter(
    (a) =>
      a.status === undefined ||
      a.clockSkew ||
      (a.status !== 200 && a.status !== 412 && a.status !== 503)
  );
  const fast503 = attempts.filter(
    (a) => a.status === 503 && a.latencyMs < FAST_ADMISSION_503_THRESHOLD_MS
  );
  const slowDown503 = attempts.filter((a) => a.status === 503 && a.errCode === "SlowDown");
  const total503 = attempts.filter((a) => a.status === 503);

  if (sameTerms && transportOrOtherErr.length === 0 && okOr412.length >= MIN_LIVE_QUORUM_RESPONSES) {
    {
      const ok = slowDown503.length === 0;
      assertAlways("s3_cas_c16_healthy_no_503_storm", ok, undefined, oracleOpts(ok, () => ({ details: {
        key,
        concurrency,
        okOr412Count: okOr412.length,
        slowDown503Count: slowDown503.length,
        fast503Count: fast503.length,
        total503Count: total503.length,
        fast503LatenciesMs: fast503.map((a) => Math.round(a.latencyMs * 10) / 10),
      } })));
    }
  }

  if (winners.length !== 1) return;
  if (total503.length === 0) {
    markReachable("s3_cas_c16_inm_clean_ok");
  }

  let currentEtag = winners[0]!.etag;
  let currentVal = 0;

  for (let step = 1; step <= IF_MATCH_CONTENTION_ROUNDS; step++) {
    const preH2 = await Promise.all(pool.map((n) => probeHealthz(n, false)));

    const nextVal = currentVal + 1;
    const roundRes = await Promise.all(
      Array.from({ length: concurrency }, async (_, wi) => {
        const node = pool[(wi + step) % pool.length]!;
        const payload = `CAS16-CTR|${key}|val=${nextVal}|w=${wi}`;
        const expectedEtag = md5Etag(payload);
        const t0 = monotonicNowNs();
        try {
          const res = await node.client.send(
            new PutObjectCommand({
              Bucket: DATA_BUCKET,
              Key: key,
              Body: payload,
              ContentType: "text/plain",
              IfMatch: currentEtag,
            }),
            { abortSignal: abortSignal() }
          );
          return {
            kind: "won" as const,
            status: 200 as number | undefined,
            errCode: "",
            latencyMs: (monotonicNowNs() - t0) / 1e6,
            clockSkew: false,
            node,
            payload,
            etag: res.ETag ?? expectedEtag,
          };
        } catch (err) {
          const status = httpStatusOf(err);
          const errCode = String(
            (err as { Code?: unknown; name?: unknown } | null)?.Code ??
              (err as { name?: unknown } | null)?.name ??
              ""
          );
          assertAllowedHttpStatus("PutObject(cas-c16-ifmatch)", node, status, err);
          return {
            kind: "lost" as const,
            status,
            errCode,
            latencyMs: (monotonicNowNs() - t0) / 1e6,
            clockSkew: isClockSkewError(err),
            node,
          };
        }
      })
    );

    const postH2 = await Promise.all(pool.map((n) => probeHealthz(n, false)));
    const sameTerms2 = isHealthyQuorumSameTerm(preH2, postH2);

    const roundWinners = roundRes.filter((r) => r.kind === "won");
    assertAlwaysLte("s3_cas_c16_if_match_unique_winner", roundWinners.length, 1, undefined, oracleOpts(roundWinners.length <= 1, () => ({ expected: "winners <= 1", actual: `winners=${roundWinners.length}`, details: {
      key,
      step,
      winnerCount: roundWinners.length,
    } })));

    const okOr412_2 = roundRes.filter((r) => r.status === 200 || r.status === 412);
    const otherErr2 = roundRes.filter(
      (r) =>
        r.status === undefined ||
        r.clockSkew ||
        (r.status !== 200 && r.status !== 412 && r.status !== 503)
    );
    const fast503_2 = roundRes.filter(
      (r) => r.status === 503 && r.latencyMs < FAST_ADMISSION_503_THRESHOLD_MS
    );
    const slowDown503_2 = roundRes.filter((r) => r.status === 503 && r.errCode === "SlowDown");
    if (sameTerms2 && otherErr2.length === 0 && okOr412_2.length >= MIN_LIVE_QUORUM_RESPONSES) {
      {
        const ok = slowDown503_2.length === 0;
        assertAlways("s3_cas_c16_if_match_healthy_no_503_storm", ok, undefined, oracleOpts(ok, () => ({ details: {
          key,
          step,
          concurrency,
          okOr412Count: okOr412_2.length,
          slowDown503Count: slowDown503_2.length,
          fast503Count: fast503_2.length,
        } })));
      }
    }

    if (roundWinners.length !== 1) break;
    const rw = roundWinners[0]!;
    currentVal = nextVal;
    currentEtag = rw.etag;

    const reader = pickNode(rw.node.index);
    try {
      const got = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
        { abortSignal: abortSignal() }
      );
      const body = (await got.Body?.transformToString()) ?? "";
      {
        const ok = body === rw.payload && got.ETag === rw.etag;
        assertAlways("s3_cas_c16_if_match_linearizable", ok, undefined, oracleOpts(ok, () => ({ details: { key, step, reader: reader.nodeId, gotEtag: got.ETag, expectedEtag: rw.etag } })));
      }
      if (step === IF_MATCH_CONTENTION_ROUNDS && body === rw.payload && fast503_2.length === 0) {
        markReachable("s3_cas_c16_if_match_clean_ok");
      }
    } catch (err) {
      assertAllowedHttpStatus("GetObject(cas-c16-verify)", reader, httpStatusOf(err), err);
      break;
    }
  }
}

export async function doWingGongLinearizabilityCheck(): Promise<void> {
  wingGongLinearizabilitySeq += 1;
  const seq = wingGongLinearizabilitySeq;
  const key = `wg-lin/reg-${seq}.dat`;
  const pool = activeNodes();
  if (pool.length === 0) return;

  const ops: RegisterHistoryOp[] = [];
  let nextOpId = 0;
  let lastKnownWrite: { token: string; etag: string } | null = null;

  const makeValue = (opId: number): { token: string; body: string; etag: string } => {
    const token = `${seq}-${opId}`;
    const body = buildPayload(key, seq * 100 + opId, 4 + (opId % 5));
    return { token, body, etag: md5Etag(body) };
  };

  const tokenFromBody = (body: string): string | null => {
    const parts = body.split("|");
    const num = Number(parts[2] ?? "-1");
    if (!Number.isInteger(num) || num < seq * 100) return null;
    return `${seq}-${num - seq * 100}`;
  };

  const runPut = async (nodeIdx: number): Promise<void> => {
    const id = ++nextOpId;
    const node = pool[nodeIdx % pool.length]!;
    const v = makeValue(id);
    const inv = Bun.nanoseconds();
    try {
      const res = await node.client.send(
        new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: v.body }),
        { abortSignal: abortSignal() }
      );
      const done = Bun.nanoseconds();
      {
        const ok = (res.ETag ?? "") === v.etag;
        assertAlways("s3_wg_put_etag_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: node.nodeId,
        key,
        got: res.ETag ?? null,
        want: v.etag,
      } })));
      }
      lastKnownWrite = { token: v.token, etag: v.etag };
      ops.push({
        id,
        clientId: node.nodeId,
        kind: "put",
        outcome: "ok",
        value: v.token,
        invokeNs: inv,
        completeNs: done,
      });
    } catch (err) {
      const done = Bun.nanoseconds();
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("PutObject(wg-lin)", node, st, err);
      const indeterminate = st === undefined || st >= 500;
      ops.push({
        id,
        clientId: node.nodeId,
        kind: "put",
        outcome: indeterminate ? "indeterminate" : "fail",
        value: v.token,
        invokeNs: inv,
        completeNs: done,
      });
    }
  };

  const runCasCreate = async (nodeIdx: number): Promise<void> => {
    const id = ++nextOpId;
    const node = pool[nodeIdx % pool.length]!;
    const v = makeValue(id);
    const inv = Bun.nanoseconds();
    try {
      const res = await node.client.send(
        new PutObjectCommand({
          Bucket: DATA_BUCKET,
          Key: key,
          Body: v.body,
          IfNoneMatch: "*",
        }),
        { abortSignal: abortSignal() }
      );
      const done = Bun.nanoseconds();
      {
        const ok = (res.ETag ?? "") === v.etag;
        assertAlways("s3_wg_put_etag_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: node.nodeId,
        key,
        got: res.ETag ?? null,
        want: v.etag,
      } })));
      }
      lastKnownWrite = { token: v.token, etag: v.etag };
      ops.push({
        id,
        clientId: node.nodeId,
        kind: "cas_create",
        outcome: "ok",
        value: v.token,
        invokeNs: inv,
        completeNs: done,
      });
    } catch (err) {
      const done = Bun.nanoseconds();
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("PutObject(wg-lin-inm)", node, st, err);
      const outcome =
        st === 412 ? "precondition_failed" : st === undefined || st >= 500 ? "indeterminate" : "fail";
      ops.push({
        id,
        clientId: node.nodeId,
        kind: "cas_create",
        outcome,
        value: v.token,
        invokeNs: inv,
        completeNs: done,
      });
    }
  };

  const runCasUpdate = async (
    nodeIdx: number,
    expected: { token: string; etag: string }
  ): Promise<void> => {
    const id = ++nextOpId;
    const node = pool[nodeIdx % pool.length]!;
    const v = makeValue(id);
    const inv = Bun.nanoseconds();
    try {
      const res = await node.client.send(
        new PutObjectCommand({
          Bucket: DATA_BUCKET,
          Key: key,
          Body: v.body,
          IfMatch: expected.etag,
        }),
        { abortSignal: abortSignal() }
      );
      const done = Bun.nanoseconds();
      {
        const ok = (res.ETag ?? "") === v.etag;
        assertAlways("s3_wg_put_etag_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: node.nodeId,
        key,
        got: res.ETag ?? null,
        want: v.etag,
      } })));
      }
      lastKnownWrite = { token: v.token, etag: v.etag };
      ops.push({
        id,
        clientId: node.nodeId,
        kind: "cas_update",
        outcome: "ok",
        expectedValue: expected.token,
        value: v.token,
        invokeNs: inv,
        completeNs: done,
      });
    } catch (err) {
      const done = Bun.nanoseconds();
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("PutObject(wg-lin-ifmatch)", node, st, err);
      const outcome =
        st === 412 ? "precondition_failed" : st === undefined || st >= 500 ? "indeterminate" : "fail";
      ops.push({
        id,
        clientId: node.nodeId,
        kind: "cas_update",
        outcome,
        expectedValue: expected.token,
        value: v.token,
        invokeNs: inv,
        completeNs: done,
      });
    }
  };

  const runDelete = async (nodeIdx: number): Promise<void> => {
    const id = ++nextOpId;
    const node = pool[nodeIdx % pool.length]!;
    const inv = Bun.nanoseconds();
    try {
      await node.client.send(
        new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
        { abortSignal: abortSignal() }
      );
      const done = Bun.nanoseconds();
      ops.push({
        id,
        clientId: node.nodeId,
        kind: "delete",
        outcome: "ok",
        invokeNs: inv,
        completeNs: done,
      });
    } catch (err) {
      const done = Bun.nanoseconds();
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("DeleteObject(wg-lin)", node, st, err);
      const indeterminate = st === undefined || st >= 500;
      ops.push({
        id,
        clientId: node.nodeId,
        kind: "delete",
        outcome: indeterminate ? "indeterminate" : "fail",
        invokeNs: inv,
        completeNs: done,
      });
    }
  };

  const runGet = async (nodeIdx: number): Promise<void> => {
    const id = ++nextOpId;
    const node = pool[nodeIdx % pool.length]!;
    const inv = Bun.nanoseconds();
    try {
      const got = await node.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
        { abortSignal: abortSignal() }
      );
      const body = (await got.Body?.transformToString()) ?? "";
      const done = Bun.nanoseconds();
      const framed = verifyPayloadFraming(body, key) && got.ETag === md5Etag(body);
      assertAlways("s3_wg_no_torn_read", framed, undefined, oracleOpts(framed, () => ({ details: {
        node: node.nodeId,
        key,
        gotEtag: got.ETag ?? null,
      } })));
      const tok = framed ? tokenFromBody(body) : null;
      if (tok !== null) {
        ops.push({
          id,
          clientId: node.nodeId,
          kind: "get",
          outcome: "ok",
          observedValue: tok,
          invokeNs: inv,
          completeNs: done,
        });
      }
    } catch (err) {
      const done = Bun.nanoseconds();
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(wg-lin)", node, st, err);
      if (st === 404 && !isClockSkewError(err)) {
        ops.push({
          id,
          clientId: node.nodeId,
          kind: "get",
          outcome: "ok",
          observedValue: null,
          invokeNs: inv,
          completeNs: done,
        });
      }
    }
  };

  await Promise.all([runCasCreate(0), runCasCreate(1), runPut(2), runGet(3)]);

  const targetForCas = lastKnownWrite;
  await Promise.all([
    targetForCas !== null ? runCasUpdate(1, targetForCas) : runPut(1),
    runDelete(2),
    runPut(0),
    runGet(3),
  ]);

  await Promise.all([runGet(0), runGet(1), runCasCreate(2), runGet(3)]);

  const result = checkRegisterLinearizability(ops, { initialValue: null, maxSteps: 50_000 });
  if (result.kind === "budget_exceeded") {
    markReachable("s3_wg_register_budget_exceeded");
    return;
  }

  const ok = result.kind === "ok";
  assertAlways("s3_wg_register_linearizable", ok, undefined, oracleOpts(ok, () => ({ details: {
    key,
    checkedOps: result.checkedOps,
    completedOps: result.completedOps,
    steps: result.steps,
    reason: ok ? "ok" : result.reason,
    ops: ok ? undefined : ops,
  } })));
  if (isLinearizabilityCoverageVerified(result)) {
    markReachable("s3_wg_register_lin_verified");
  }
}
