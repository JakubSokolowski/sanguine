import { GetObjectCommand, ListObjectsV2Command, PutObjectCommand } from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { DATA_BUCKET, SENTINEL_BODY, SENTINEL_KEY } from "../config";
import { activeVoterIds, nodes, pickNode, type NodeTarget } from "../cluster";
import { md5Etag } from "../crypto";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf, rawHttpRequest } from "../http-raw";
import { buildPayload } from "../payload";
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

function validateShardCoverage(shards: ShardEntryJson[]): boolean {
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

export async function doShardSplitAndTransferChaos(node: NodeTarget): Promise<void> {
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
  if (getRes === null || getRes.status !== 200) {
    if (getRes !== null && getRes.status !== 503 && getRes.status !== 403) {
      savescum.always("admin_shards_get_no_5xx", getRes.status < 500, {
        node: node.nodeId,
        status: getRes.status,
      });
    }
    return;
  }

  let parsed: ShardsResponseJson;
  try {
    parsed = JSON.parse(getRes.body.toString("utf8")) as ShardsResponseJson;
  } catch {
    savescum.always("admin_shards_json_valid", false, {
      node: node.nodeId,
      body: getRes.body.toString("utf8").slice(0, 200),
    });
    return;
  }

  const shards = Array.isArray(parsed.shards) ? (parsed.shards as ShardEntryJson[]) : [];
  const epoch = typeof parsed.epoch === "number" ? parsed.epoch : 0;
  const coverageOk = epoch >= 1 && shards.length >= 1 && validateShardCoverage(shards);
  savescum.always("shard_map_hash_coverage_exact", coverageOk, {
    node: node.nodeId,
    epoch,
    shardCount: shards.length,
  });
  if (!coverageOk) {
    return;
  }
  savescum.reachable("admin_shards_inspected");

  // 2. Alternate between TimeoutNow leader transfer and online range split (bounded to 5 shards).
  const doSplit = shards.length < 5 && savescum.randomInt(2) === 0;
  if (doSplit) {
    const pick = shards[savescum.randomInt(shards.length)]!;
    const gid = pick.group_id as number;
    const preKey = `split-probe/k-${++shardOpSeq}.txt`;
    const preBody = buildPayload(preKey, shardOpSeq, 4);
    const preEtag = md5Etag(preBody);
    let wrotePre = false;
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
    } catch (err) {
      assertAllowedHttpStatus("PutObject(pre-split)", node, httpStatusOf(err), err);
    }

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
    const splitRes = await rawHttpRequest({
      host: node.host,
      port: node.port,
      method: "POST",
      target: "/_admin/cluster/shards",
      headers: splitHdrs,
      body: splitPayload,
      timeoutMs: 4000,
    });
    if (splitRes !== null && splitRes.status === 200) {
      try {
        const after = JSON.parse(splitRes.body.toString("utf8")) as ShardsResponseJson;
        const afterShards = Array.isArray(after.shards) ? (after.shards as ShardEntryJson[]) : [];
        const afterEpoch = typeof after.epoch === "number" ? after.epoch : 0;
        const splitOk =
          afterEpoch > epoch &&
          afterShards.length > shards.length &&
          validateShardCoverage(afterShards);
        savescum.always("shard_split_result_valid", splitOk, {
          node: node.nodeId,
          gid,
          beforeEpoch: epoch,
          afterEpoch,
          beforeCount: shards.length,
          afterCount: afterShards.length,
        });
        if (splitOk) {
          savescum.reachable("multi_raft_shard_split_committed");
        }
      } catch {
        savescum.always("shard_split_result_valid", false, {
          node: node.nodeId,
          body: splitRes.body.toString("utf8").slice(0, 200),
        });
      }
    } else if (
      splitRes !== null &&
      splitRes.status !== 409 &&
      splitRes.status !== 503 &&
      splitRes.status !== 403
    ) {
      savescum.always("admin_shards_split_no_5xx", splitRes.status < 500, {
        node: node.nodeId,
        gid,
        status: splitRes.status,
      });
    }

    // Verify both SENTINEL_KEY and pre-split object remain linearizably readable on another node.
    const reader = pickNode(node.index);
    try {
      const gotSentinel = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: SENTINEL_KEY }),
        { abortSignal: abortSignal(2500) }
      );
      const txt = (await gotSentinel.Body?.transformToString()) ?? "";
      savescum.always("s3_post_split_sentinel_intact", txt === SENTINEL_BODY, {
        node: reader.nodeId,
        got: txt,
      });
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(post-split-sentinel)", reader, st, err);
      if (st === 404) {
        savescum.always("s3_post_split_sentinel_durable", false, {
          node: reader.nodeId,
        });
      }
    }

    if (wrotePre) {
      try {
        const gotPre = await reader.client.send(
          new GetObjectCommand({ Bucket: DATA_BUCKET, Key: preKey }),
          { abortSignal: abortSignal(2500) }
        );
        const body = (await gotPre.Body?.transformToString()) ?? "";
        savescum.always(
          "s3_post_split_object_intact",
          body === preBody && gotPre.ETag === preEtag,
          { node: reader.nodeId, key: preKey, gotEtag: gotPre.ETag, expectedEtag: preEtag }
        );
        if (body === preBody && gotPre.ETag === preEtag) {
          savescum.reachable("s3_post_split_linearizable_read");
        }
      } catch (err) {
        const st = httpStatusOf(err);
        assertAllowedHttpStatus("GetObject(post-split)", reader, st, err);
        if (st === 404) {
          savescum.always("s3_post_split_object_durable", false, {
            node: reader.nodeId,
            key: preKey,
          });
        }
      }
    }

    // Also check ListObjectsV2 across the split shards returns valid results without error.
    // Retry briefly on 503 while the newly spawned right-hand shard finishes its initial election.
    for (let attempt = 0; attempt < 4; attempt++) {
      try {
        const lr = await reader.client.send(
          new ListObjectsV2Command({ Bucket: DATA_BUCKET, Prefix: "split-probe/" }),
          { abortSignal: abortSignal(2500) }
        );
        if (wrotePre) {
          const found = (lr.Contents ?? []).some((o) => o.Key === preKey);
          savescum.always("s3_post_split_list_contains_key", found, {
            node: reader.nodeId,
            key: preKey,
            keys: (lr.Contents ?? []).map((o) => o.Key),
          });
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

  // 3. Transfer leadership of a shard via TimeoutNow to another active voter.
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
  if (xferRes !== null && xferRes.status === 200) {
    savescum.reachable("raft_leader_transfer_ok");
    const reader = nodes.find((n) => n.index === targetId) ?? pickNode();
    try {
      const got = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: SENTINEL_KEY }),
        { abortSignal: abortSignal(2000) }
      );
      const txt = (await got.Body?.transformToString()) ?? "";
      savescum.always("s3_post_transfer_sentinel_intact", txt === SENTINEL_BODY, {
        node: reader.nodeId,
        gid,
        targetId,
        got: txt,
      });
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(post-transfer)", reader, st, err);
      if (st === 404) {
        savescum.always("s3_post_transfer_sentinel_durable", false, {
          node: reader.nodeId,
          gid,
        });
      }
    }
  } else if (
    xferRes !== null &&
    xferRes.status !== 400 &&
    xferRes.status !== 409 &&
    xferRes.status !== 503 &&
    xferRes.status !== 403
  ) {
    savescum.always("admin_shards_transfer_no_5xx", xferRes.status < 500, {
      node: node.nodeId,
      gid,
      targetId,
      status: xferRes.status,
    });
  }
}
