import {
  CreateBucketCommand,
  DeleteBucketCommand,
  DeleteObjectCommand,
  GetBucketCorsCommand,
  GetBucketVersioningCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  ListObjectVersionsCommand,
  PutBucketCorsCommand,
  PutBucketVersioningCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { DATA_BUCKET, SENTINEL_BODY, SENTINEL_KEY } from "../config";
import { activeNodes, activeVoterIds, nodes, pickNode, type NodeTarget } from "../cluster";
import { md5Etag } from "../crypto";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf, isClockSkewError, rawHttpRequest, signedRawRequest } from "../http-raw";
import { buildPayload, verifyPayloadFraming } from "../payload";
import { buildSigV4Headers } from "../sigv4";

interface ShardEntryJson {
  group_id?: unknown;
  start_hash?: unknown;
  end_hash?: unknown;
  role?: unknown;
  leader_id?: unknown;
  voters?: unknown;
  is_joint?: unknown;
}

interface ShardsResponseJson {
  epoch?: unknown;
  shard_count?: unknown;
  shards?: unknown;
}

let shardOpSeq = 0;
let crossShardListSeq = 0;
let rollbackBucketSeq = 0;
let configFanoutSeq = 0;

export function validateShardCoverage(shards: ShardEntryJson[]): boolean {
  if (shards.length === 0) return false;
  const maxU64 = (1n << 64n) - 1n;
  let expect = 0n;
  const seen = new Set<number>();
  for (let i = 0; i < shards.length; i++) {
    const s = shards[i]!;
    if (typeof s.group_id !== "number" || seen.has(s.group_id)) return false;
    seen.add(s.group_id);
    if (typeof s.start_hash !== "string" || typeof s.end_hash !== "string") return false;
    let start: bigint;
    let end: bigint;
    try {
      start = BigInt(s.start_hash);
      end = BigInt(s.end_hash);
    } catch {
      return false;
    }
    if (start !== expect || start > end) return false;
    if (i + 1 === shards.length) {
      if (end !== maxU64) return false;
    } else {
      expect = end + 1n;
    }
  }
  return true;
}

export async function checkShardSplitAndTransfer(node: NodeTarget): Promise<void> {
  // 1. Inspect GET /_admin/cluster/shards (SigV4 authenticated).
  const getHdrs = buildSigV4Headers({
    method: "GET",
    path: "/_admin/cluster/shards",
    hostHeader: node.hostHeader,
    date: new Date(),
  });
  const getRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: "/_admin/cluster/shards",
    headers: getHdrs,
    timeoutMs: 2500,
  });
  if (getRes !== null && getRes.status !== 503 && getRes.status !== 403) {
    const no5xx = getRes.status < 500;
    assertAlways(
      "admin_shards_get_no_5xx",
      no5xx,
      undefined,
      oracleOpts(no5xx, () => ({
        expected: "HTTP < 500",
        actual: `HTTP ${getRes.status}`,
        details: {
          node: node.nodeId,
          status: getRes.status,
        },
      }))
    );
  }
  if (getRes === null || getRes.status !== 200) {
    return;
  }

  let parsed: ShardsResponseJson;
  try {
    parsed = JSON.parse(getRes.body.toString("utf8")) as ShardsResponseJson;
    assertAlways("admin_shards_json_valid", true, undefined, oracleOpts(true, () => ({})));
  } catch {
    assertAlways("admin_shards_json_valid", false, undefined, oracleOpts(false, () => ({
      expected: "valid JSON",
      actual: "malformed JSON",
      details: {
        node: node.nodeId,
        body: getRes.body.toString("utf8").slice(0, 200),
      },
    })));
    return;
  }

  const shards = Array.isArray(parsed.shards) ? (parsed.shards as ShardEntryJson[]) : [];
  const epoch = typeof parsed.epoch === "number" ? parsed.epoch : 0;
  const coverageOk = epoch >= 1 && shards.length >= 1 && validateShardCoverage(shards);
  assertAlways("shard_map_hash_coverage_exact", coverageOk, undefined, oracleOpts(coverageOk, () => ({ details: {
    node: node.nodeId,
    epoch,
    shardCount: shards.length,
  } })));
  if (!coverageOk) {
    return;
  }
  markReachable("admin_shards_inspected");
  savescum.explore("shard_count", String(shards.length));
  savescum.maximize("shard_count", shards.length);

  // 2. Alternate between TimeoutNow leader transfer and online range split (bounded to 5 shards).
  const doSplit = shards.length < 5 && savescum.randomInt(2) === 0;
  if (doSplit) {
    const pick = shards[savescum.randomInt(shards.length)]!;
    const gid = pick.group_id as number;
    const splitLeaderId = typeof pick.leader_id === "number" ? pick.leader_id : null;
    const seq = ++shardOpSeq;
    const prefix = `split-probe/s${seq}-`;
    const preKey = `${prefix}k0.txt`;
    const v1Seq = seq * 100 + 1;
    const preBody = buildPayload(preKey, v1Seq, 4);
    const preEtag = md5Etag(preBody);
    let wrotePre = false;
    let tSeedDone = 0;

    // Seed 6 keys so keys land on BOTH left and right halves of the split.
    // k0 is mutated concurrently during the split; k1..k5 remain untouched and must never vanish
    // or appear duplicated in concurrent ListObjectsV2 responses.
    const untouchedConfirmed = new Set<string>();
    const tSeedStart = Bun.nanoseconds();
    try {
      await node.client.send(
        new PutObjectCommand({
          Bucket: DATA_BUCKET,
          Key: preKey,
          Body: preBody,
          ContentType: "text/plain",
        }),
        { abortSignal: abortSignal(2000) }
      );
      wrotePre = true;
      tSeedDone = Bun.nanoseconds();
    } catch (err) {
      assertAllowedHttpStatus("PutObject(pre-split)", node, httpStatusOf(err), err);
    }

    await Promise.all(
      Array.from({ length: 5 }, async (_, idx) => {
        const uk = `${prefix}k${idx + 1}.txt`;
        try {
          await node.client.send(
            new PutObjectCommand({
              Bucket: DATA_BUCKET,
              Key: uk,
              Body: buildPayload(uk, seq * 100 + 10 + idx, 3),
              ContentType: "text/plain",
            }),
            { abortSignal: abortSignal(2000) }
          );
          untouchedConfirmed.add(uk);
        } catch (err) {
          assertAllowedHttpStatus("PutObject(pre-split-untouched)", node, httpStatusOf(err), err);
        }
      })
    );

    const splitPayload = Buffer.from(
      JSON.stringify({ action: "split", group_id: gid }),
      "utf8"
    );
    const splitHdrs = {
      ...buildSigV4Headers({
        method: "POST",
        path: "/_admin/cluster/shards",
        hostHeader: node.hostHeader,
        body: splitPayload,
        date: new Date(),
      }),
      "Content-Type": "application/json",
    };

    // Launch SplitShard CONCURRENTLY with:
    //  (a) sequential overwrites + parallel multi-node GetObject readers (including the splitting
    //      shard leader's fast-read path!) checking real-time linearizability;
    //  (b) concurrent ListObjectsV2 calls checking sort order, uniqueness (no left+right dupes),
    //      and continuous visibility of all untouched pre-split committed keys.
    interface SplitWriteEvt {
      seq: number;
      invokeNs: number;
      completeNs: number;
      confirmed: boolean;
    }
    interface SplitReadEvt {
      nodeId: string;
      invokeNs: number;
      completeNs: number;
      observedSeq: number | null;
    }
    const splitWrites: SplitWriteEvt[] = wrotePre
      ? [{ seq: v1Seq, invokeNs: tSeedStart, completeNs: tSeedDone, confirmed: true }]
      : [];
    const splitReads: SplitReadEvt[] = [];
    const pool = activeNodes();
    const splitLeaderNode =
      (splitLeaderId !== null ? nodes.find((n) => n.index === splitLeaderId) : undefined) ??
      pickNode();

    const splitTask = rawHttpRequest({
      host: node.host,
      port: node.port,
      method: "POST",
      target: "/_admin/cluster/shards",
      headers: splitHdrs,
      body: splitPayload,
      timeoutMs: 4000,
    });

    // When >=2 shards exist, also fire an overlapping concurrent split on a different shard
    // through another peer node (testing stale-map / concurrent split group_id collision safety).
    const otherShards = shards.filter((s) => s.group_id !== gid);
    const doOverlapSplit =
      otherShards.length > 0 && shards.length + 1 < 5 && savescum.randomInt(2) === 0;
    const overlapSplitTask = (async () => {
      if (!doOverlapSplit) return null;
      const otherGid = otherShards[savescum.randomInt(otherShards.length)]!.group_id as number;
      const peerNode = pickNode(node.index);
      const oPayload = Buffer.from(
        JSON.stringify({ action: "split", group_id: otherGid }),
        "utf8"
      );
      const oHdrs = {
        ...buildSigV4Headers({
          method: "POST",
          path: "/_admin/cluster/shards",
          hostHeader: peerNode.hostHeader,
          body: oPayload,
          date: new Date(),
        }),
        "Content-Type": "application/json",
      };
      const oRes = await rawHttpRequest({
        host: peerNode.host,
        port: peerNode.port,
        method: "POST",
        target: "/_admin/cluster/shards",
        headers: oHdrs,
        body: oPayload,
        timeoutMs: 4000,
      });
      if (oRes !== null && oRes.status === 200) {
        try {
          const after = JSON.parse(oRes.body.toString("utf8")) as ShardsResponseJson;
          assertAlways("shard_overlap_split_json_valid", true, undefined, oracleOpts(true, () => ({})));
          const afterShards = Array.isArray(after.shards) ? (after.shards as ShardEntryJson[]) : [];
          {
            const ok = validateShardCoverage(afterShards);
            assertAlways("shard_overlap_split_coverage_valid", ok, undefined, oracleOpts(ok, () => ({ details: {
            node: peerNode.nodeId,
            otherGid,
            afterShards,
          } })));
          }
          markReachable("shard_overlap_split_committed");
        } catch {
          assertAlways("shard_overlap_split_json_valid", false, undefined, oracleOpts(false, () => ({
            expected: "valid JSON",
            actual: "malformed JSON",
            details: { node: peerNode.nodeId },
          })));
        }
      }
      return oRes;
    })();

    // Race PutBucketPolicy (explicit Deny on a dedicated bucket) against the concurrent split so
    // any child shard spawned mid-fan-out must enforce Deny once PutBucketPolicy returns 204.
    const polBucket = `sanguine-split-pol-${seq}`;
    const polKey = `secret-${seq}.txt`;
    const policyRaceTask = (async () => {
      try {
        const mkHdrs = buildSigV4Headers({
          method: "PUT",
          path: `/${polBucket}`,
          hostHeader: node.hostHeader,
          date: new Date(),
        });
        const mk = await rawHttpRequest({
          host: node.host,
          port: node.port,
          method: "PUT",
          target: `/${polBucket}`,
          headers: mkHdrs,
          timeoutMs: 2500,
        });
        if (mk === null || (mk.status !== 200 && mk.status !== 409)) return;
        const putBody = Buffer.from(`deny-check-${seq}`, "utf8");
        const putHdrs = buildSigV4Headers({
          method: "PUT",
          path: `/${polBucket}/${polKey}`,
          hostHeader: node.hostHeader,
          body: putBody,
          date: new Date(),
        });
        const put = await rawHttpRequest({
          host: node.host,
          port: node.port,
          method: "PUT",
          target: `/${polBucket}/${polKey}`,
          headers: putHdrs,
          body: putBody,
          timeoutMs: 2500,
        });
        if (put === null || put.status !== 200) return;

        const polBody = Buffer.from(
          JSON.stringify({
            Version: "2012-10-17",
            Statement: [
              {
                Sid: "AllowAll",
                Effect: "Allow",
                Principal: "*",
                Action: "s3:GetObject",
                Resource: `arn:aws:s3:::${polBucket}/*`,
              },
              {
                Sid: "DenyKey",
                Effect: "Deny",
                Principal: "*",
                Action: "s3:GetObject",
                Resource: `arn:aws:s3:::${polBucket}/${polKey}`,
              },
            ],
          }),
          "utf8"
        );
        const polNode = pickNode(node.index);
        const polHdrs = buildSigV4Headers({
          method: "PUT",
          path: `/${polBucket}`,
          query: "policy=",
          hostHeader: polNode.hostHeader,
          body: polBody,
          date: new Date(),
        });
        const putPol = await rawHttpRequest({
          host: polNode.host,
          port: polNode.port,
          method: "PUT",
          target: `/${polBucket}?policy=`,
          headers: polHdrs,
          body: polBody,
          timeoutMs: 3000,
        });
        if (putPol !== null && putPol.status === 204) {
          const checkNode = pickNode(polNode.index);
          const anonGet = await rawHttpRequest({
            host: checkNode.host,
            port: checkNode.port,
            method: "GET",
            target: `/${polBucket}/${polKey}`,
            headers: { Host: checkNode.hostHeader },
            timeoutMs: 2500,
          });
          if (anonGet !== null) {
            assertAllowedHttpStatus("GetObject(split-policy-anon)", checkNode, anonGet.status, anonGet.body.toString("utf8"));
            if (anonGet.status !== 503) {
              const denied = anonGet.status === 403;
              assertAlways("s3_split_concurrent_policy_deny_enforced", denied, undefined, oracleOpts(denied, () => ({ details: {
                node: checkNode.nodeId,
                polBucket,
                polKey,
                status: anonGet.status,
              } })));
              if (denied) markReachable("s3_split_concurrent_policy_deny_403");
            }
          }
        }
      } catch {
        // Best-effort chaos race.
      }
    })();

    const mutWriterTask = (async () => {
      if (!wrotePre) return;
      for (let w = 2; w <= 4; w++) {
        const wNode = pool[(w + seq) % pool.length] ?? node;
        const wSeq = seq * 100 + w;
        const wBody = buildPayload(preKey, wSeq, 4 + w);
        const wEtag = md5Etag(wBody);
        const inv = Bun.nanoseconds();
        try {
          const r = await wNode.client.send(
            new PutObjectCommand({ Bucket: DATA_BUCKET, Key: preKey, Body: wBody }),
            { abortSignal: abortSignal(2000) }
          );
          const done = Bun.nanoseconds();
          {
            const ok = r.ETag === wEtag;
            assertAlways("s3_split_concurrent_put_etag", ok, undefined, oracleOpts(ok, () => ({ details: {
            node: wNode.nodeId,
            key: preKey,
            got: r.ETag,
            expected: wEtag,
          } })));
          }
          splitWrites.push({ seq: wSeq, invokeNs: inv, completeNs: done, confirmed: true });
        } catch (err) {
          const st = httpStatusOf(err);
          assertAllowedHttpStatus("PutObject(split-conc)", wNode, st, err);
          if (st === undefined || st >= 500) {
            splitWrites.push({ seq: wSeq, invokeNs: inv, completeNs: Bun.nanoseconds(), confirmed: false });
          }
        }
      }
    })();

    const concReaderTasks = [splitLeaderNode, pickNode(splitLeaderNode.index)].map(
      async (rNode) => {
        if (!wrotePre) return;
        for (let r = 0; r < 5; r++) {
          const inv = Bun.nanoseconds();
          try {
            const got = await rNode.client.send(
              new GetObjectCommand({ Bucket: DATA_BUCKET, Key: preKey }),
              { abortSignal: abortSignal(2000) }
            );
            const body = (await got.Body?.transformToString()) ?? "";
            const done = Bun.nanoseconds();
            const framed = verifyPayloadFraming(body, preKey) && got.ETag === md5Etag(body);
            assertAlways("s3_split_concurrent_no_torn_read", framed, undefined, oracleOpts(framed, () => ({ details: {
              node: rNode.nodeId,
              key: preKey,
              gotEtag: got.ETag,
            } })));
            const obsSeq = Number(body.split("|")[2] ?? "-1");
            splitReads.push({ nodeId: rNode.nodeId, invokeNs: inv, completeNs: done, observedSeq: obsSeq });
          } catch (err) {
            const st = httpStatusOf(err);
            assertAllowedHttpStatus("GetObject(split-conc)", rNode, st, err);
            if (st === 404) {
              splitReads.push({
                nodeId: rNode.nodeId,
                invokeNs: inv,
                completeNs: Bun.nanoseconds(),
                observedSeq: null,
              });
            }
          }
        }
      }
    );

    const concListTask = (async () => {
      const lister = pickNode(node.index);
      for (let li = 0; li < 4; li++) {
        try {
          const lr = await lister.client.send(
            new ListObjectsV2Command({ Bucket: DATA_BUCKET, Prefix: prefix }),
            { abortSignal: abortSignal(2500) }
          );
          const keys = (lr.Contents ?? []).map((o) => o.Key ?? "");
          let strictlySorted = true;
          for (let i = 1; i < keys.length; i++) {
            if (keys[i - 1]! >= keys[i]!) {
              strictlySorted = false;
              break;
            }
          }
          assertAlways("s3_split_concurrent_list_no_duplicates", strictlySorted, undefined, oracleOpts(strictlySorted, () => ({ details: {
            node: lister.nodeId,
            prefix,
            keys,
          } })));
          if (untouchedConfirmed.size > 0) {
            const keySet = new Set(keys);
            const missing = Array.from(untouchedConfirmed).filter((k) => !keySet.has(k));
            {
              const ok = missing.length === 0;
              assertAlways("s3_split_concurrent_list_untouched_present", ok, undefined, oracleOpts(ok, () => ({ details: {
              node: lister.nodeId,
              prefix,
              missing,
              gotKeys: keys,
            } })));
            }
          }
          if (strictlySorted && untouchedConfirmed.size > 0) {
            markReachable("s3_split_concurrent_list_ok");
          }
        } catch (err) {
          assertAllowedHttpStatus("ListObjectsV2(split-conc)", lister, httpStatusOf(err), err);
        }
      }
    })();

    const [splitRes] = await Promise.all([
      splitTask,
      overlapSplitTask,
      policyRaceTask,
      mutWriterTask,
      ...concReaderTasks,
      concListTask,
    ]);

    // Real-time linearizability check for all concurrent reads during SplitShard.
    if (wrotePre && splitReads.length > 0) {
      const writeBySeq = new Map(splitWrites.map((w) => [w.seq, w]));
      for (const rd of splitReads) {
        if (rd.observedSeq === null) {
          if (tSeedDone < rd.invokeNs) {
            assertAlways("s3_split_concurrent_lin_get", false, undefined, oracleOpts(false, () => ({ details: {
              key: preKey,
              node: rd.nodeId,
              reason: "Concurrent read during SplitShard returned 404 for committed key",
            } })));
          }
          continue;
        }
        const obsW = writeBySeq.get(rd.observedSeq);
        if (!obsW) {
          assertAlways("s3_split_concurrent_lin_get", false, undefined, oracleOpts(false, () => ({ details: {
            key: preKey,
            node: rd.nodeId,
            observedSeq: rd.observedSeq,
            reason: "Concurrent read during SplitShard observed unknown sequence",
          } })));
          continue;
        }
        const superseded =
          obsW.confirmed &&
          splitWrites.some(
            (w2) =>
              w2.confirmed &&
              w2.seq !== obsW.seq &&
              w2.invokeNs > obsW.completeNs &&
              w2.completeNs < rd.invokeNs
          );
        {
          const ok = !superseded;
          assertAlways("s3_split_concurrent_lin_get", ok, undefined, oracleOpts(ok, () => ({ details: {
          key: preKey,
          node: rd.nodeId,
          observedSeq: rd.observedSeq,
          obsW,
          readInvokeNs: rd.invokeNs,
          reason: superseded ? "Stale read during SplitShard (fast-read race window!)" : "ok",
        } })));
        }
      }
    }
    if (
      splitRes !== null &&
      splitRes.status !== 409 &&
      splitRes.status !== 503 &&
      splitRes.status !== 403
    ) {
      const no5xx = splitRes.status < 500;
      assertAlways(
        "admin_shards_split_no_5xx",
        no5xx,
        undefined,
        oracleOpts(no5xx, () => ({
          expected: "HTTP < 500",
          actual: `HTTP ${splitRes.status}`,
          details: {
            node: node.nodeId,
            gid,
            status: splitRes.status,
          },
        }))
      );
    }
    if (splitRes !== null && splitRes.status === 200) {
      try {
        const after = JSON.parse(splitRes.body.toString("utf8")) as ShardsResponseJson;
        const afterShards = Array.isArray(after.shards) ? (after.shards as ShardEntryJson[]) : [];
        const afterEpoch = typeof after.epoch === "number" ? after.epoch : 0;
        const splitOk =
          afterEpoch > epoch &&
          afterShards.length > shards.length &&
          validateShardCoverage(afterShards);
        assertAlways("shard_split_result_valid", splitOk, undefined, oracleOpts(splitOk, () => ({ details: {
          node: node.nodeId,
          gid,
          beforeEpoch: epoch,
          afterEpoch,
          beforeCount: shards.length,
          afterCount: afterShards.length,
        } })));
        if (splitOk) {
          markReachable("multi_raft_shard_split_committed");
        }
      } catch {
        assertAlways("shard_split_result_valid", false, undefined, oracleOpts(false, () => ({ details: {
          node: node.nodeId,
          body: splitRes.body.toString("utf8").slice(0, 200),
        } })));
      }
    }

    // Verify both SENTINEL_KEY and pre-split object remain linearizably readable on another node.
    const reader = pickNode(node.index);
    try {
      const gotSentinel = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: SENTINEL_KEY }),
        { abortSignal: abortSignal(2500) }
      );
      assertAlways("s3_post_split_sentinel_durable", true, undefined, oracleOpts(true, () => ({})));
      const txt = (await gotSentinel.Body?.transformToString()) ?? "";
      {
        const ok = txt === SENTINEL_BODY;
        assertAlways("s3_post_split_sentinel_intact", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: reader.nodeId,
        got: txt,
      } })));
      }
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(post-split-sentinel)", reader, st, err);
      if (st === 404) {
        assertAlways("s3_post_split_sentinel_durable", false, undefined, oracleOpts(false, () => ({
          expected: "HTTP 200",
          actual: "HTTP 404",
          details: {
            node: reader.nodeId,
          },
        })));
      }
    }

    if (wrotePre) {
      const validSeqs = new Set(splitWrites.map((w) => w.seq));
      try {
        const gotPre = await reader.client.send(
          new GetObjectCommand({ Bucket: DATA_BUCKET, Key: preKey }),
          { abortSignal: abortSignal(2500) }
        );
        assertAlways("s3_post_split_object_durable", true, undefined, oracleOpts(true, () => ({})));
        const body = (await gotPre.Body?.transformToString()) ?? "";
        const obsSeq = Number(body.split("|")[2] ?? "-1");
        const intact = verifyPayloadFraming(body, preKey) && gotPre.ETag === md5Etag(body) && validSeqs.has(obsSeq);
        assertAlways("s3_post_split_object_intact", intact, undefined, oracleOpts(intact, () => ({ details: {
          node: reader.nodeId,
          key: preKey,
          obsSeq,
          gotEtag: gotPre.ETag,
          preEtag,
        } })));
        if (intact) {
          markReachable("s3_post_split_linearizable_read");
        }
      } catch (err) {
        const st = httpStatusOf(err);
        assertAllowedHttpStatus("GetObject(post-split)", reader, st, err);
        if (st === 404) {
          assertAlways("s3_post_split_object_durable", false, undefined, oracleOpts(false, () => ({
            expected: "HTTP 200",
            actual: "HTTP 404",
            details: {
              node: reader.nodeId,
            key: preKey,
          } })));
        }
      }
    }

    // Also check ListObjectsV2 across the split shards returns valid results without error.
    // Retry briefly on 503 while the newly spawned right-hand shard finishes its initial election.
    for (let attempt = 0; attempt < 4; attempt++) {
      try {
        const lr = await reader.client.send(
          new ListObjectsV2Command({ Bucket: DATA_BUCKET, Prefix: prefix }),
          { abortSignal: abortSignal(2500) }
        );
        if (wrotePre) {
          const found = (lr.Contents ?? []).some((o) => o.Key === preKey);
          assertAlways("s3_post_split_list_contains_key", found, undefined, oracleOpts(found, () => ({ details: {
            node: reader.nodeId,
            key: preKey,
            keys: (lr.Contents ?? []).map((o) => o.Key),
          } })));
        }
        break;
      } catch (err) {
        const st = httpStatusOf(err);
        assertAllowedHttpStatus("ListObjectsV2(post-split)", reader, st, err);
        if (st === 503 && attempt < 3) {
          await Bun.sleep(180);
          continue;
        }
        break;
      }
    }
    return;
  }

  // 3. Alternate between shard voter rebalance (custom_voter_groups) and TimeoutNow leader transfer.
  const childShards = shards.filter((s) => typeof s.group_id === "number" && s.group_id > 0);
  if (childShards.length > 0 && nodes.length >= 4 && savescum.randomInt(2) === 0) {
    const rPick = childShards[savescum.randomInt(childShards.length)]!;
    const rGid = rPick.group_id as number;
    const allIds = nodes.map((n) => n.index);
    const dropIdx = savescum.randomInt(allIds.length);
    const targetVoters = allIds.filter((_, i) => i !== dropIdx);
    const rebPayload = Buffer.from(
      JSON.stringify({ action: "rebalance", group_id: rGid, voters: targetVoters }),
      "utf8"
    );
    const rebHdrs = {
      ...buildSigV4Headers({
        method: "POST",
        path: "/_admin/cluster/shards",
        hostHeader: node.hostHeader,
        body: rebPayload,
        date: new Date(),
      }),
      "Content-Type": "application/json",
    };
    const rebRes = await rawHttpRequest({
      host: node.host,
      port: node.port,
      method: "POST",
      target: "/_admin/cluster/shards",
      headers: rebHdrs,
      body: rebPayload,
      timeoutMs: 3500,
    });
    if (rebRes !== null && rebRes.status === 200) {
      markReachable("multi_raft_shard_rebalance_committed");
    }
    return;
  }

  // Transfer leadership of a shard via TimeoutNow to another active voter.
  const pick = shards[savescum.randomInt(shards.length)]!;
  const gid = pick.group_id as number;
  const curLeader = typeof pick.leader_id === "number" ? pick.leader_id : null;
  const shardVoters: number[] = Array.isArray(pick.voters)
    ? pick.voters.filter((x): x is number => typeof x === "number")
    : [...activeVoterIds];
  const candidates = shardVoters.filter((v: number) => v !== curLeader);
  if (candidates.length === 0) return;
  const targetId = candidates[savescum.randomInt(candidates.length)]!;

  const xferPayload = Buffer.from(
    JSON.stringify({ action: "transfer_leader", group_id: gid, target_raft_id: targetId }),
    "utf8"
  );
  const xferHdrs = {
    ...buildSigV4Headers({
      method: "POST",
      path: "/_admin/cluster/shards",
      hostHeader: node.hostHeader,
      body: xferPayload,
      date: new Date(),
    }),
    "Content-Type": "application/json",
  };
  const xferRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "POST",
    target: "/_admin/cluster/shards",
    headers: xferHdrs,
    body: xferPayload,
    timeoutMs: 3500,
  });
  if (
    xferRes !== null &&
    xferRes.status !== 400 &&
    xferRes.status !== 409 &&
    xferRes.status !== 503 &&
    xferRes.status !== 403
  ) {
    const no5xx = xferRes.status < 500;
    assertAlways(
      "admin_shards_transfer_no_5xx",
      no5xx,
      undefined,
      oracleOpts(no5xx, () => ({
        expected: "HTTP < 500",
        actual: `HTTP ${xferRes.status}`,
        details: {
          node: node.nodeId,
          gid,
          targetId,
          status: xferRes.status,
        },
      }))
    );
  }
  if (xferRes !== null && xferRes.status === 200) {
    markReachable("raft_leader_transfer_ok");
    const reader = nodes.find((n) => n.index === targetId) ?? pickNode();
    try {
      const got = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: SENTINEL_KEY }),
        { abortSignal: abortSignal(2000) }
      );
      assertAlways("s3_post_transfer_sentinel_durable", true, undefined, oracleOpts(true, () => ({})));
      const txt = (await got.Body?.transformToString()) ?? "";
      {
        const ok = txt === SENTINEL_BODY;
        assertAlways("s3_post_transfer_sentinel_intact", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: reader.nodeId,
        gid,
        targetId,
        got: txt,
      } })));
      }
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(post-transfer)", reader, st, err);
      if (st === 404) {
        assertAlways("s3_post_transfer_sentinel_durable", false, undefined, oracleOpts(false, () => ({
          expected: "HTTP 200",
          actual: "HTTP 404",
          details: {
            node: reader.nodeId,
            gid,
          },
        })));
      }
    }
  }
}

/**
 * Cross-shard ListObjectsV2 causal snapshot oracle:
 * Writes a strictly sequential causal chain of 8 keys (`k0` confirmed -> `k1` confirmed -> ... -> `k7`)
 * across multiple Multi-Raft shards while concurrent readers execute `ListObjectsV2`.
 * Because `Put(k_i)` returns HTTP 200 strictly before `Put(k_j)` (`i < j`) is invoked and none of
 * these keys are ever deleted, any linearizable cross-shard `ListObjectsV2` snapshot that observes
 * `k_j` MUST also observe every earlier `k_i`.
 */
export async function doCrossShardListSnapshotCheck(): Promise<void> {
  crossShardListSeq += 1;
  const seq = crossShardListSeq;
  const prefix = `xlist-${seq}/`;
  const totalKeys = 8;
  const keys = Array.from({ length: totalKeys }, (_, i) => `${prefix}item-${i}.txt`);

  // For each key index j, `committedBefore[j]` records all indices i < j whose PutObject returned
  // HTTP 200 strictly BEFORE PutObject(keys[j]) was invoked.
  const committedBefore: number[][] = Array.from({ length: totalKeys }, () => []);
  const confirmedSoFar: number[] = [];

  const writerTask = (async () => {
    const pool = activeNodes();
    for (let j = 0; j < totalKeys; j++) {
      committedBefore[j] = [...confirmedSoFar];
      const wNode = pool[(j + seq) % pool.length] ?? pickNode();
      const key = keys[j]!;
      try {
        await wNode.client.send(
          new PutObjectCommand({
            Bucket: DATA_BUCKET,
            Key: key,
            Body: `xlist-val-${seq}-${j}`,
            ContentType: "text/plain",
          }),
          { abortSignal: abortSignal(2000) }
        );
        confirmedSoFar.push(j);
      } catch (err) {
        assertAllowedHttpStatus("PutObject(xlist)", wNode, httpStatusOf(err), err);
        break;
      }
    }
  })();

  const listerNodes = [pickNode(), pickNode()];
  const listerTasks = listerNodes.map(async (lNode) => {
    for (let iter = 0; iter < 6; iter++) {
      try {
        const res = await lNode.client.send(
          new ListObjectsV2Command({ Bucket: DATA_BUCKET, Prefix: prefix, MaxKeys: 100 }),
          { abortSignal: abortSignal(2500) }
        );
        const gotKeys = (res.Contents ?? []).map((o) => o.Key ?? "");
        let strictlySorted = true;
        for (let i = 1; i < gotKeys.length; i++) {
          if (gotKeys[i - 1]! >= gotKeys[i]!) {
            strictlySorted = false;
            break;
          }
        }
        assertAlways("s3_cross_shard_list_no_duplicates", strictlySorted, undefined, oracleOpts(strictlySorted, () => ({ details: {
          node: lNode.nodeId,
          prefix,
          gotKeys,
        } })));

        const presentSet = new Set(gotKeys);
        let causalViolation: { seenKey: string; missingEarlierKey: string } | null = null;
        for (let j = 0; j < totalKeys; j++) {
          if (!presentSet.has(keys[j]!)) continue;
          for (const i of committedBefore[j]!) {
            if (!presentSet.has(keys[i]!)) {
              causalViolation = { seenKey: keys[j]!, missingEarlierKey: keys[i]! };
              break;
            }
          }
          if (causalViolation) break;
        }
        {
          const ok = causalViolation === null;
          assertAlways("s3_cross_shard_list_causal_snapshot", ok, undefined, oracleOpts(ok, () => ({ details: {
          node: lNode.nodeId,
          prefix,
          gotKeys,
          causalViolation,
        } })));
        }
        if (gotKeys.length >= 2 && gotKeys.length < totalKeys && causalViolation === null) {
          markReachable("s3_cross_shard_list_mid_write_consistent");
        }
      } catch (err) {
        assertAllowedHttpStatus("ListObjectsV2(xlist)", lNode, httpStatusOf(err), err);
      }
    }
  });

  await Promise.all([writerTask, ...listerTasks]);
}

/**
 * Multi-shard DeleteBucket rollback metadata preservation oracle:
 * Configures Versioning=Enabled + CORS on a fresh ephemeral bucket, then races `DeleteBucket`
 * against concurrent `PutObject` calls across multiple keys/shards. If `DeleteBucket` fails
 * partway across shards and triggers `restore_deleted_bucket_shards`, rolled-back shards MUST
 * retain bucket versioning and CORS metadata (not be recreated as bare unversioned buckets).
 */
export async function doDeleteBucketRollbackMetadataCheck(): Promise<void> {
  rollbackBucketSeq += 1;
  const bucket = `sanguine-rb-${rollbackBucketSeq}`;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  try {
    await n1.client.send(new CreateBucketCommand({ Bucket: bucket }), {
      abortSignal: abortSignal(2000),
    });
    await n1.client.send(
      new PutBucketVersioningCommand({
        Bucket: bucket,
        VersioningConfiguration: { Status: "Enabled" },
      }),
      { abortSignal: abortSignal(2000) }
    );
    await n1.client.send(
      new PutBucketCorsCommand({
        Bucket: bucket,
        CORSConfiguration: {
          CORSRules: [
            {
              AllowedOrigins: ["https://rollback-check.example"],
              AllowedMethods: ["GET", "PUT"],
            },
          ],
        },
      }),
      { abortSignal: abortSignal(2000) }
    );
  } catch (err) {
    assertAllowedHttpStatus("Setup(rb-bucket)", n1, httpStatusOf(err), err);
    return;
  }

  // Race DeleteBucket on n2 against 6 concurrent PutObjects spanning multiple shards.
  const raceKeys = Array.from({ length: 6 }, (_, i) => `race-${i}.txt`);
  let deleteStatus: number | undefined = undefined;
  let deleteSucceeded = false;

  const delTask = (async () => {
    try {
      await n2.client.send(new DeleteBucketCommand({ Bucket: bucket }), {
        abortSignal: abortSignal(2500),
      });
      deleteStatus = 204;
      deleteSucceeded = true;
    } catch (err) {
      deleteStatus = httpStatusOf(err);
      assertAllowedHttpStatus("DeleteBucket(rb-race)", n2, deleteStatus, err);
    }
  })();

  const putTasks = raceKeys.map(async (k, i) => {
    const target = i % 2 === 0 ? n1 : n2;
    try {
      const res = await target.client.send(
        new PutObjectCommand({ Bucket: bucket, Key: k, Body: `rb-payload-${i}` }),
        { abortSignal: abortSignal(2000) }
      );
      return { ok: true as const, key: k, versionId: res.VersionId ?? null };
    } catch (err) {
      assertAllowedHttpStatus("PutObject(rb-race)", target, httpStatusOf(err), err);
      return { ok: false as const, key: k, versionId: null };
    }
  });

  const [, ...putResults] = await Promise.all([delTask, ...putTasks]);
  const succeededPuts = putResults.filter((r) => r.ok);

  if (!deleteSucceeded && succeededPuts.length > 0) {
    if (deleteStatus === 409) {
      markReachable("s3_delete_bucket_rollback_race_409");
    }

    // 1. Bucket versioning config on Group 0 must still be Enabled.
    try {
      const ver = await n1.client.send(new GetBucketVersioningCommand({ Bucket: bucket }), {
        abortSignal: abortSignal(2000),
      });
      {
        const ok = ver.Status === "Enabled";
        assertAlways("s3_delete_bucket_rollback_preserves_versioning", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: n1.nodeId,
        bucket,
        deleteStatus,
        gotStatus: ver.Status ?? null,
      } })));
      }
    } catch (err) {
      assertAllowedHttpStatus("GetBucketVersioning(rb-verify)", n1, httpStatusOf(err), err);
    }

    // 2. Bucket CORS config must still be present (not stripped to 404).
    try {
      const cors = await n2.client.send(new GetBucketCorsCommand({ Bucket: bucket }), {
        abortSignal: abortSignal(2000),
      });
      const hasRule = (cors.CORSRules ?? []).some((r) =>
        (r.AllowedOrigins ?? []).includes("https://rollback-check.example")
      );
      assertAlways("s3_delete_bucket_rollback_preserves_cors", hasRule, undefined, oracleOpts(hasRule, () => ({ details: {
        node: n2.nodeId,
        bucket,
        deleteStatus,
        rules: cors.CORSRules ?? [],
      } })));
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetBucketCors(rb-verify)", n2, st, err);
      if (st === 404 && !isClockSkewError(err)) {
        assertAlways("s3_delete_bucket_rollback_preserves_cors", false, undefined, oracleOpts(false, () => ({ details: {
          node: n2.nodeId,
          bucket,
          deleteStatus,
          reason: "Bucket CORS lost (404) after failed DeleteBucket rollback",
        } })));
      }
    }

    // 3. Probe writes across 8 keys spanning ALL shards: EVERY committed PutObject on a
    //    versioned bucket MUST receive a real VersionId (a rolled-back shard recreated with bare
    //    CreateBucket drops versioning and omits VersionId!).
    const probeKeys = Array.from({ length: 8 }, (_, i) => `probe-shard-${rollbackBucketSeq}-${i}.txt`);
    const probeResults = await Promise.all(
      probeKeys.map(async (pk, i) => {
        const target = nodes[i % nodes.length] ?? n1;
        try {
          const r = await target.client.send(
            new PutObjectCommand({ Bucket: bucket, Key: pk, Body: `probe-${i}` }),
            { abortSignal: abortSignal(2000) }
          );
          const hasVer = typeof r.VersionId === "string" && r.VersionId.length > 0 && r.VersionId !== "null";
          assertAlways("s3_delete_bucket_rollback_shard_versioning_intact", hasVer, undefined, oracleOpts(hasVer, () => ({ details: {
            node: target.nodeId,
            bucket,
            key: pk,
            deleteStatus,
            versionId: r.VersionId ?? null,
          } })));
          return hasVer;
        } catch (err) {
          assertAllowedHttpStatus("PutObject(rb-probe)", target, httpStatusOf(err), err);
          return null;
        }
      })
    );
    if (probeResults.some((x) => x === true)) {
      markReachable("s3_delete_bucket_rollback_verified");
    }
  }

  // Best-effort cleanup so ephemeral buckets don't accumulate.
  try {
    const lv = await n1.client.send(new ListObjectVersionsCommand({ Bucket: bucket }), {
      abortSignal: abortSignal(2000),
    });
    for (const v of lv.Versions ?? []) {
      if (v.Key) {
        await n1.client.send(
          new DeleteObjectCommand({ Bucket: bucket, Key: v.Key, VersionId: v.VersionId }),
          { abortSignal: abortSignal(1500) }
        );
      }
    }
    for (const dm of lv.DeleteMarkers ?? []) {
      if (dm.Key) {
        await n1.client.send(
          new DeleteObjectCommand({ Bucket: bucket, Key: dm.Key, VersionId: dm.VersionId }),
          { abortSignal: abortSignal(1500) }
        );
      }
    }
    await n1.client.send(new DeleteBucketCommand({ Bucket: bucket }), {
      abortSignal: abortSignal(2000),
    });
  } catch {
    // Best-effort cleanup under faults.
  }
}

/**
 * Partial Bucket-Config Fan-Out Consistency Oracle:
 * `propose_bucket_config_and_sync` commits policy/versioning updates to Group 0 and then
 * fans out `RestoreBucketConfig` to data shards. If fan-out fails partway (e.g., returns 503)
 * and Group 0 already committed the stricter config, `GetBucketPolicy` / `GetBucketVersioning`
 * reports the new Group 0 config while a missed data shard can still enforce the stale config
 * (allowing explicitly denied anonymous reads or dropping VersionIds).
 *
 * Fault soundness:
 * - Only asserts cross-shard enforcement AFTER `PutBucketPolicy` / `PutBucketVersioning`
 *   returned an explicit HTTP status (`204`/`200` or `503`), proving the server handler has
 *   already finished (no race against an in-flight fan-out), AND Group 0 confirms the new config.
 * - Uses a fresh bucket per sequence and never re-sends `CreateBucket` (which would mask drift).
 */
export async function doBucketConfigFanoutConsistencyCheck(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  // Only meaningful once >= 2 shards exist; skip cheaply on single-shard topology.
  const shardRes = await signedRawRequest({
    node: n1,
    method: "GET",
    path: "/_admin/cluster/shards",
    timeoutMs: 2000,
  });
  if (shardRes === null || shardRes.status !== 200) return;
  let shardCount = 1;
  try {
    const parsed = JSON.parse(shardRes.body.toString("utf8")) as ShardsResponseJson;
    const arr = Array.isArray(parsed.shards) ? parsed.shards : [];
    shardCount = arr.length;
  } catch {
    return;
  }
  if (shardCount < 2) return;

  markReachable("bucket_config_multishard_fanout_probed");
  configFanoutSeq += 1;
  const seq = configFanoutSeq;
  const bucket = `sanguine-fanout-${seq}`;
  const keys = Array.from({ length: 8 }, (_, i) => `fanout-k-${seq}-${i}.txt`);

  // Create fresh bucket ONCE (never retry CreateBucket on 409, which repairs shards).
  const mk = await signedRawRequest({
    node: n1,
    method: "PUT",
    path: `/${bucket}`,
    timeoutMs: 2500,
  });
  if (mk === null || mk.status !== 200) return;

  // Seed 8 objects spanning multiple shards so data shards hold real keys.
  const seededKeys: string[] = [];
  await Promise.all(
    keys.map(async (k, idx) => {
      const target = idx % 2 === 0 ? n1 : n2;
      const put = await signedRawRequest({
        node: target,
        method: "PUT",
        path: `/${bucket}/${k}`,
        body: Buffer.from(`fanout-seed-${seq}-${idx}`, "utf8"),
        timeoutMs: 2500,
      });
      if (put !== null && put.status === 200) {
        seededKeys.push(k);
      }
    })
  );
  if (seededKeys.length < 4) return;

  // Install an initial permissive anonymous-read policy across all shards.
  const allowPolicy = Buffer.from(
    JSON.stringify({
      Version: "2012-10-17",
      Statement: [
        {
          Sid: "AllowAnonInitial",
          Effect: "Allow",
          Principal: "*",
          Action: "s3:GetObject",
          Resource: `arn:aws:s3:::${bucket}/*`,
        },
      ],
    }),
    "utf8"
  );
  const initPol = await signedRawRequest({
    node: n1,
    method: "PUT",
    path: `/${bucket}`,
    query: "policy=",
    body: allowPolicy,
    timeoutMs: 2500,
  });
  if (initPol === null || initPol.status !== 204) return;

  // 1. Tighten policy to explicit Deny. Check enforcement whether the server returns 204 OR 503
  //    (503 after Group 0 commit is the exact partial fan-out window!).
  const denyPolicy = Buffer.from(
    JSON.stringify({
      Version: "2012-10-17",
      Statement: [
        {
          Sid: "AllowAnonInitial",
          Effect: "Allow",
          Principal: "*",
          Action: "s3:GetObject",
          Resource: `arn:aws:s3:::${bucket}/*`,
        },
        {
          Sid: "DenyAllAfterTighten",
          Effect: "Deny",
          Principal: "*",
          Action: "s3:GetObject",
          Resource: `arn:aws:s3:::${bucket}/*`,
        },
      ],
    }),
    "utf8"
  );
  const tightenRes = await signedRawRequest({
    node: n2,
    method: "PUT",
    path: `/${bucket}`,
    query: "policy=",
    body: denyPolicy,
    timeoutMs: 2500,
  });
  if (tightenRes !== null) {
    assertAllowedHttpStatus("PutBucketPolicy(fanout-deny)", n2, tightenRes.status, tightenRes.body.toString("utf8"));
    if (tightenRes.status === 503) {
      markReachable("bucket_config_policy_fanout_503_observed");
    }
    if (tightenRes.status === 204 || tightenRes.status === 503) {
      const getPol = await signedRawRequest({
        node: n1,
        method: "GET",
        path: `/${bucket}`,
        query: "policy=",
        timeoutMs: 2500,
      });
      if (getPol !== null && getPol.status === 200 && getPol.body.toString("utf8").includes("DenyAllAfterTighten")) {
        const pool = activeNodes();
        await Promise.all(
          seededKeys.map(async (k, idx) => {
            const checkNode = pool[idx % pool.length] ?? n1;
            const anon = await rawHttpRequest({
              host: checkNode.host,
              port: checkNode.port,
              method: "GET",
              target: `/${bucket}/${k}`,
              headers: { Host: checkNode.hostHeader },
              timeoutMs: 2500,
            });
            if (anon !== null && anon.status !== 503) {
              const denied = anon.status === 403;
              assertAlways("s3_policy_fanout_deny_enforced", denied, undefined, oracleOpts(denied, () => ({ details: {
                node: checkNode.nodeId,
                bucket,
                key: k,
                putPolicyStatus: tightenRes.status,
                anonStatus: anon.status,
                shardCount,
              } })));
              if (denied) markReachable("s3_policy_fanout_deny_ok");
            }
          })
        );
      }
    }
  }

  // 2. Enable versioning and verify every shard enforces VersionId generation once Group 0
  //    reports Versioning=Enabled (even if PutBucketVersioning returned 503 mid-fan-out!).
  const verXml = Buffer.from(
    `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`,
    "utf8"
  );
  const putVer = await signedRawRequest({
    node: n1,
    method: "PUT",
    path: `/${bucket}`,
    query: "versioning=",
    body: verXml,
    timeoutMs: 2500,
  });
  if (putVer !== null) {
    assertAllowedHttpStatus("PutBucketVersioning(fanout)", n1, putVer.status, putVer.body.toString("utf8"));
    if (putVer.status === 503) {
      markReachable("bucket_config_versioning_fanout_503_observed");
    }
    if (putVer.status === 200 || putVer.status === 503) {
      const getVer = await signedRawRequest({
        node: n2,
        method: "GET",
        path: `/${bucket}`,
        query: "versioning=",
        timeoutMs: 2500,
      });
      if (getVer !== null && getVer.status === 200 && getVer.body.toString("utf8").includes("<Status>Enabled</Status>")) {
        const pool = activeNodes();
        const verKeys = Array.from({ length: 8 }, (_, i) => `fanout-ver-${seq}-${i}.txt`);
        await Promise.all(
          verKeys.map(async (vk, idx) => {
            const target = pool[idx % pool.length] ?? n2;
            const r = await signedRawRequest({
              node: target,
              method: "PUT",
              path: `/${bucket}/${vk}`,
              body: Buffer.from(`fanout-ver-body-${idx}`, "utf8"),
              timeoutMs: 2500,
            });
            if (r !== null && r.status === 200) {
              const vid = r.headers["x-amz-version-id"] ?? "";
              const hasVer = vid.length > 0 && vid !== "null";
              assertAlways("s3_versioning_fanout_enforced", hasVer, undefined, oracleOpts(hasVer, () => ({ details: {
                node: target.nodeId,
                bucket,
                key: vk,
                putVerStatus: putVer.status,
                versionId: vid || null,
                shardCount,
              } })));
              if (hasVer) markReachable("s3_versioning_fanout_ok");
            }
          })
        );
      }
    }
  }

  // Best-effort cleanup so ephemeral buckets do not accumulate across long runs.
  try {
    const lv = await n1.client.send(new ListObjectVersionsCommand({ Bucket: bucket }), {
      abortSignal: abortSignal(2000),
    });
    for (const v of lv.Versions ?? []) {
      if (v.Key) {
        await n1.client.send(
          new DeleteObjectCommand({ Bucket: bucket, Key: v.Key, VersionId: v.VersionId }),
          { abortSignal: abortSignal(1500) }
        );
      }
    }
    for (const dm of lv.DeleteMarkers ?? []) {
      if (dm.Key) {
        await n1.client.send(
          new DeleteObjectCommand({ Bucket: bucket, Key: dm.Key, VersionId: dm.VersionId }),
          { abortSignal: abortSignal(1500) }
        );
      }
    }
    await n1.client.send(new DeleteBucketCommand({ Bucket: bucket }), {
      abortSignal: abortSignal(2000),
    });
  } catch {
    // Best-effort cleanup under faults.
  }
}
