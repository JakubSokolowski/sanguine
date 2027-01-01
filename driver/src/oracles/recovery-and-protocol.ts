import {
  DeleteObjectCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { assertAfterHealInvariant, assertAlways, markReachable, oracleOpts } from "../assertions";
import { DATA_BUCKET, SENTINEL_BODY, SENTINEL_KEY } from "../config";
import { activeNodes, activeVoterIds, nodes, pickNode, setActiveVoterIds, type NodeTarget } from "../cluster";
import { md5Etag, sha256Hex } from "../crypto";
import { probeHealthz } from "../health";
import {
  abortSignal,
  assertAllowedHttpStatus,
  httpStatusOf,
  isClockSkewError,
  rawHttpRequest,
  rawKeepAliveSequence,
  rawTruncatedUpload,
  signedRawRequest,
  type KeepAliveStepRequest,
} from "../http-raw";
import { buildExactBytes } from "../payload";
import { buildSigV4Headers } from "../sigv4";
import { getCommittedGoldenEntries } from "./golden-registry";
import { validateShardCoverage } from "./shard-operations";

let protoSeq = 0;
let wipeCompletedCount = 0;

const POST_HEAL_SETTLE_POLL_ATTEMPTS = 6;
const POST_HEAL_LIST_POLL_ATTEMPTS = 3;
const POST_HEAL_POLL_INTERVAL_MS = 150;
const POST_HEAL_GOLDEN_SAMPLE_LIMIT = 2;
const MAX_DESTRUCTIVE_WIPES_PER_BRANCH = 1;
const MIN_SURVIVING_SHARD_VOTERS = 3;
const WIPED_NODE_BOOT_POLL_ATTEMPTS = 10;
const WIPED_NODE_BOOT_POLL_INTERVAL_MS = 200;
const TRUNCATED_UPLOAD_PARTIAL_BYTES = 307_200;
const TRUNCATED_UPLOAD_DECLARED_BYTES = 786_432;
const TRUNCATED_UPLOAD_BURST_COUNT = 3;
const POST_ABORT_DRAIN_MS = 150;
const POST_ABORT_STREAMING_PROBE_BYTES = 290_000;

interface ShardSnapshot {
  epoch: number;
  shardCount: number;
  signature: string;
  valid: boolean;
}

async function fetchShardSnapshot(node: NodeTarget): Promise<ShardSnapshot | null> {
  const res = await signedRawRequest({
    node,
    method: "GET",
    path: "/_admin/cluster/shards",
    timeoutMs: 2500,
  });
  if (res === null || res.status !== 200) return null;
  try {
    const parsed = JSON.parse(res.body.toString("utf8")) as {
      epoch?: unknown;
      shards?: Array<{
        group_id?: unknown;
        start_hash?: unknown;
        end_hash?: unknown;
        voters?: unknown;
      }>;
    };
    const epoch = typeof parsed.epoch === "number" ? parsed.epoch : 0;
    const shards = Array.isArray(parsed.shards) ? parsed.shards : [];
    const valid = epoch >= 1 && validateShardCoverage(shards);
    const sigParts = shards.map((s) => {
      const voters = Array.isArray(s.voters)
        ? s.voters.filter((v): v is number => typeof v === "number").sort((a, b) => a - b)
        : [];
      return `${String(s.group_id)}:${String(s.start_hash)}-${String(s.end_hash)}:[${voters.join(",")}]`;
    });
    return {
      epoch,
      shardCount: shards.length,
      signature: `${epoch}|${sigParts.join(";")}`,
      valid,
    };
  } catch {
    return null;
  }
}

async function waitForHealthyQuorumSettle(voters: readonly NodeTarget[]): Promise<boolean> {
  for (let attempt = 0; attempt < POST_HEAL_SETTLE_POLL_ATTEMPTS; attempt++) {
    const healths = await Promise.all(voters.map((n) => probeHealthz(n, false)));
    const allHealthy = healths.every(
      (h) =>
        h.ok &&
        h.clusterHealth === "healthy" &&
        h.leaderId !== null &&
        h.leaderId !== undefined &&
        h.isJoint === false
    );
    if (allHealthy) {
      return true;
    }
    await Bun.sleep(POST_HEAL_POLL_INTERVAL_MS);
  }
  return false;
}

async function verifyShardMapConvergence(
  voters: readonly NodeTarget[]
): Promise<"verified" | "inconclusive" | "violation"> {
  let shardSnaps: Array<ShardSnapshot | null> = [];
  for (let attempt = 0; attempt < POST_HEAL_SETTLE_POLL_ATTEMPTS; attempt++) {
    shardSnaps = await Promise.all(voters.map((n) => fetchShardSnapshot(n)));
    if (shardSnaps.every((s): s is ShardSnapshot => s !== null)) {
      const validSnaps: ShardSnapshot[] = shardSnaps;
      const allValid = validSnaps.every((s) => s.valid);
      if (!allValid) {
        assertAlways("s3_post_heal_shard_map_converged", false, undefined, oracleOpts(false, () => ({ details: {
          voters: voters.map((n) => n.nodeId),
          signatures: validSnaps.map((s) => s.signature),
          reason: "Invalid shard hash coverage after heal",
        } })));
        return "violation";
      }
      const first = validSnaps[0]!;
      if (validSnaps.every((s) => s.signature === first.signature)) {
        assertAlways("s3_post_heal_shard_map_converged", true, undefined, oracleOpts(true, () => ({ details: {
          voters: voters.map((n) => n.nodeId),
          signature: first.signature,
        } })));
        markReachable("post_heal_shard_map_converged_ok");
        return "verified";
      }
    }
    if (attempt + 1 < POST_HEAL_SETTLE_POLL_ATTEMPTS) {
      await Bun.sleep(POST_HEAL_POLL_INTERVAL_MS);
    } else if (shardSnaps.every((s): s is ShardSnapshot => s !== null)) {
      const validSnaps: ShardSnapshot[] = shardSnaps;
      const first = validSnaps[0]!;
      const converged = validSnaps.every((s) => s.signature === first.signature);
      assertAlways("s3_post_heal_shard_map_converged", converged, undefined, oracleOpts(converged, () => ({ details: {
        voters: voters.map((n) => n.nodeId),
        signatures: validSnaps.map((s) => s.signature),
      } })));
      return converged ? "verified" : "violation";
    }
  }
  return "inconclusive";
}

async function verifyGoldenListingAgreement(
  voters: readonly NodeTarget[]
): Promise<"verified" | "inconclusive" | "violation"> {
  for (let attempt = 0; attempt < POST_HEAL_LIST_POLL_ATTEMPTS; attempt++) {
    const listSnaps = await Promise.all(
      voters.map(async (n) => {
        try {
          const res = await n.client.send(
            new ListObjectsV2Command({ Bucket: DATA_BUCKET, Prefix: "golden/", MaxKeys: 100 }),
            { abortSignal: abortSignal(2500) }
          );
          return (res.Contents ?? []).map((c) => `${c.Key ?? ""}:${c.ETag ?? ""}:${c.Size ?? -1}`);
        } catch (err) {
          assertAllowedHttpStatus("ListObjectsV2(post-heal)", n, httpStatusOf(err), err);
          return null;
        }
      })
    );
    if (listSnaps.every((l): l is string[] => l !== null)) {
      const baseline = JSON.stringify(listSnaps[0]);
      const allMatch = listSnaps.every((l) => JSON.stringify(l) === baseline);
      if (allMatch) {
        assertAlways("s3_post_heal_golden_list_consistent", true, undefined, oracleOpts(true, () => ({ details: {
          voters: voters.map((n) => n.nodeId),
        } })));
        markReachable("post_heal_golden_list_ok");
        return "verified";
      }
      if (attempt + 1 === POST_HEAL_LIST_POLL_ATTEMPTS) {
        assertAlways("s3_post_heal_golden_list_consistent", false, undefined, oracleOpts(false, () => ({ details: {
          voters: voters.map((n) => n.nodeId),
          lists: listSnaps,
        } })));
        return "violation";
      }
    }
    if (attempt + 1 < POST_HEAL_LIST_POLL_ATTEMPTS) {
      await Bun.sleep(POST_HEAL_POLL_INTERVAL_MS);
    }
  }
  return "inconclusive";
}

async function verifyGoldenEntriesAcrossVoters(
  voters: readonly NodeTarget[],
  diskCorruptInjected: boolean
): Promise<{ violation: boolean; verifiedEntries: number }> {
  const goldenEntries = getCommittedGoldenEntries();
  const sample = goldenEntries.slice(0, Math.min(POST_HEAL_GOLDEN_SAMPLE_LIMIT, goldenEntries.length));
  let verifiedEntries = 0;
  for (const entry of sample) {
    let entryVerifiedNodes = 0;
    for (const voter of voters) {
      try {
        const got = await voter.client.send(
          new GetObjectCommand({
            Bucket: entry.bucket,
            Key: entry.key,
            ...(entry.versionId ? { VersionId: entry.versionId } : {}),
          }),
          { abortSignal: abortSignal(entry.size >= 131_072 ? 5000 : 2500) }
        );
        const bytes = Buffer.from(await got.Body!.transformToByteArray());
        const intact =
          bytes.length === entry.size &&
          sha256Hex(bytes) === entry.sha256 &&
          (got.ETag ?? "") === entry.etag;
        assertAlways("s3_post_heal_golden_all_nodes_intact", intact, undefined, oracleOpts(intact, () => ({ details: {
          node: voter.nodeId,
          id: entry.id,
          gotLen: bytes.length,
          wantLen: entry.size,
          gotEtag: got.ETag ?? null,
          wantEtag: entry.etag,
        } })));
        if (!intact) return { violation: true, verifiedEntries };
        entryVerifiedNodes += 1;
      } catch (err) {
        const st = httpStatusOf(err);
        assertAllowedHttpStatus(`GetObject(post-heal-${entry.id})`, voter, st, err);
        if (st === 404 && !isClockSkewError(err)) {
          assertAlways("s3_post_heal_golden_all_nodes_intact", false, undefined, oracleOpts(false, () => ({ details: {
            node: voter.nodeId,
            id: entry.id,
            reason: "Committed golden object returned 404 after heal!",
          } })));
          return { violation: true, verifiedEntries };
        }
        const isExpectedFailClosedUnderDiskCorrupt =
          diskCorruptInjected && (st === 503 || st === 500);
        if (isExpectedFailClosedUnderDiskCorrupt) {
          continue;
        }
      }
    }
    if (entryVerifiedNodes === voters.length) {
      verifiedEntries += 1;
    }
  }
  return { violation: false, verifiedEntries };
}

export async function doPostHealConvergenceSweep(): Promise<void> {
  const preState = await savescum.faultState();
  if (!preState.available) return;

  await assertAfterHealInvariant(
    "s3_post_heal_convergence_sweep",
    async () => {
      const postState = await savescum.faultState();
      const voters = activeNodes();
      if (!postState.available || voters.length === 0) {
        markReachable("post_heal_sweep_inconclusive");
        return true;
      }

      const anyActiveFault =
        postState.globalActive.length > 0 ||
        voters.some((n) => (postState.active[n.nodeId]?.length ?? 0) > 0);
      if (anyActiveFault) {
        markReachable("post_heal_sweep_inconclusive");
        return true;
      }

      if (!(await waitForHealthyQuorumSettle(voters))) {
        markReachable("post_heal_sweep_inconclusive");
        return true;
      }

      let verifiedChecks = 0;

      const shardResult = await verifyShardMapConvergence(voters);
      if (shardResult === "violation") return false;
      if (shardResult === "verified") verifiedChecks += 1;

      const listResult = await verifyGoldenListingAgreement(voters);
      if (listResult === "violation") return false;
      if (listResult === "verified") verifiedChecks += 1;

      const goldenResult = await verifyGoldenEntriesAcrossVoters(
        voters,
        postState.anyEverInjected("disk_corrupt")
      );
      if (goldenResult.violation) return false;
      verifiedChecks += goldenResult.verifiedEntries;

      if (verifiedChecks >= 2) {
        markReachable("post_heal_convergence_sweep_ok");
      } else {
        markReachable("post_heal_sweep_inconclusive");
      }
      return true;
    },
    { heal: true, settleMs: 250, timeoutMs: 0 }
  );
}

async function confirmVictimExitedAllShards(
  survivors: readonly NodeTarget[],
  victimIndex: number
): Promise<boolean> {
  for (let attempt = 0; attempt < POST_HEAL_SETTLE_POLL_ATTEMPTS; attempt++) {
    const checks = await Promise.all(
      survivors.map(async (surv) => {
        const shardRes = await signedRawRequest({
          node: surv,
          method: "GET",
          path: "/_admin/cluster/shards",
          timeoutMs: 2500,
        });
        if (shardRes === null || shardRes.status !== 200) return false;
        try {
          const parsed = JSON.parse(shardRes.body.toString("utf8")) as {
            epoch?: unknown;
            shards?: Array<{
              group_id?: unknown;
              start_hash?: unknown;
              end_hash?: unknown;
              voters?: unknown;
              is_joint?: unknown;
            }>;
          };
          const epoch = typeof parsed.epoch === "number" ? parsed.epoch : 0;
          const shards = Array.isArray(parsed.shards) ? parsed.shards : [];
          if (epoch < 1 || !validateShardCoverage(shards)) return false;
          return shards.every((s) => {
            const v = Array.isArray(s.voters)
              ? s.voters.filter((x): x is number => typeof x === "number")
              : [];
            return (
              v.length >= MIN_SURVIVING_SHARD_VOTERS &&
              s.is_joint !== true &&
              !v.includes(victimIndex)
            );
          });
        } catch {
          return false;
        }
      })
    );
    if (checks.length >= MIN_SURVIVING_SHARD_VOTERS && checks.every(Boolean)) {
      return true;
    }
    await Bun.sleep(POST_HEAL_POLL_INTERVAL_MS);
  }
  return false;
}

async function waitForNodeBoot(node: NodeTarget): Promise<boolean> {
  for (let attempt = 0; attempt < WIPED_NODE_BOOT_POLL_ATTEMPTS; attempt++) {
    const health = await probeHealthz(node, false);
    if (health.ok) {
      return true;
    }
    await Bun.sleep(WIPED_NODE_BOOT_POLL_INTERVAL_MS);
  }
  return false;
}

export async function doSafeNodeWipeAndReplace(): Promise<void> {
  if (
    nodes.length < 4 ||
    activeVoterIds.size < 4 ||
    wipeCompletedCount >= MAX_DESTRUCTIVE_WIPES_PER_BRANCH
  ) {
    return;
  }
  const fs = await savescum.faultState();
  if (!fs.available) return;

  const currentVoters = activeNodes();
  const survivorProbe = currentVoters[0]!;
  const hz = await probeHealthz(survivorProbe, false);
  if (!hz.ok || hz.isJoint) return;

  const nonLeaders = currentVoters.filter((n) => n.index !== hz.leaderId);
  if (nonLeaders.length === 0) return;
  const victim = nonLeaders[savescum.randomInt(nonLeaders.length)]!;
  const coordinator = currentVoters.find((n) => n.index !== victim.index) ?? survivorProbe;

  const remBody = Buffer.from(JSON.stringify({ action: "remove", node_id: victim.nodeId }), "utf8");
  const remRes = await signedRawRequest({
    node: coordinator,
    method: "POST",
    path: "/_admin/cluster/members",
    body: remBody,
    extraHeaders: { "Content-Type": "application/json" },
    timeoutMs: 4000,
  });
  if (remRes === null || remRes.status !== 200) return;

  try {
    const parsed = JSON.parse(remRes.body.toString("utf8")) as { voters?: unknown; is_joint?: unknown };
    const newVoters = Array.isArray(parsed.voters)
      ? parsed.voters.filter((x): x is number => typeof x === "number")
      : [];
    if (newVoters.length !== 3 || newVoters.includes(victim.index) || parsed.is_joint === true) {
      return;
    }
    setActiveVoterIds(newVoters);
  } catch {
    return;
  }

  const survivors = currentVoters.filter((n) => n.index !== victim.index);
  if (!(await confirmVictimExitedAllShards(survivors, victim.index))) return;

  const wiped = await savescum.wipeRestart(victim.nodeId);
  if (!wiped) return;
  markReachable("raft_removed_node_wiped");

  if (!(await waitForNodeBoot(victim))) return;

  const addBody = Buffer.from(
    JSON.stringify({
      action: "add",
      node_id: victim.nodeId,
      endpoint: `${victim.host}:${victim.port}`,
    }),
    "utf8"
  );
  const addRes = await signedRawRequest({
    node: coordinator,
    method: "POST",
    path: "/_admin/cluster/members",
    body: addBody,
    extraHeaders: { "Content-Type": "application/json" },
    timeoutMs: 4000,
  });
  if (addRes === null || addRes.status !== 200) return;

  try {
    const parsed = JSON.parse(addRes.body.toString("utf8")) as { voters?: unknown; is_joint?: unknown };
    const joinedVoters = Array.isArray(parsed.voters)
      ? parsed.voters.filter((x): x is number => typeof x === "number")
      : [];
    const rejoinOk =
      joinedVoters.length === 4 &&
      joinedVoters.includes(victim.index) &&
      parsed.is_joint === false;
    assertAlways("raft_wiped_node_rejoin_valid", rejoinOk, undefined, oracleOpts(rejoinOk, () => ({ details: {
      node: coordinator.nodeId,
      wiped: victim.nodeId,
      parsed,
    } })));
    if (!rejoinOk) return;
    setActiveVoterIds(joinedVoters);
    wipeCompletedCount += 1;
    markReachable("raft_wiped_node_rejoined");
  } catch {
    return;
  }

  try {
    const got = await victim.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: SENTINEL_KEY }),
      { abortSignal: abortSignal(3000) }
    );
    const txt = (await got.Body?.transformToString()) ?? "";
    {
      const ok = txt === SENTINEL_BODY;
      assertAlways("s3_wiped_node_sentinel_intact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: victim.nodeId,
      got: txt,
    } })));
    }
    if (txt === SENTINEL_BODY) markReachable("s3_wiped_node_sentinel_ok");
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(wiped-sentinel)", victim, st, err);
    if (st === 404 && !isClockSkewError(err)) {
      assertAlways("s3_wiped_node_sentinel_intact", false, undefined, oracleOpts(false, () => ({ details: {
        node: victim.nodeId,
        reason: "Wiped & rejoined node returned 404 for SENTINEL_KEY!",
      } })));
    }
  }

  const golden = getCommittedGoldenEntries()[0];
  const otherPeer = nodes.find((n) => n.index !== victim.index && n.index !== coordinator.index);
  if (golden && otherPeer) {
    const partitioned = await savescum.fault(`partition ${otherPeer.nodeId}`);
    try {
      const got = await victim.client.send(
        new GetObjectCommand({
          Bucket: golden.bucket,
          Key: golden.key,
          ...(golden.versionId ? { VersionId: golden.versionId } : {}),
        }),
        { abortSignal: abortSignal(4000) }
      );
      const bytes = Buffer.from(await got.Body!.transformToByteArray());
      const intact =
        bytes.length === golden.size &&
        sha256Hex(bytes) === golden.sha256 &&
        (got.ETag ?? "") === golden.etag;
      assertAlways("s3_wiped_node_golden_intact", intact, undefined, oracleOpts(intact, () => ({ details: {
        node: victim.nodeId,
        partitionedPeer: otherPeer.nodeId,
        id: golden.id,
        gotLen: bytes.length,
        wantLen: golden.size,
      } })));
      if (intact) markReachable("s3_wiped_node_golden_served");
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(wiped-golden)", victim, st, err);
      if (st === 404 && !isClockSkewError(err)) {
        assertAlways("s3_wiped_node_golden_intact", false, undefined, oracleOpts(false, () => ({ details: {
          node: victim.nodeId,
          id: golden.id,
          reason: "Wiped & rejoined node returned 404 for committed golden object!",
        } })));
      }
    } finally {
      if (partitioned) {
        await savescum.fault("heal");
      }
    }
  }
}

export async function doMidStreamAbortAndKeepAliveCheck(): Promise<void> {
  protoSeq += 1;
  const seq = protoSeq;
  const targetNode = pickNode();
  const peerNode = pickNode(targetNode.index);

  const partialChunk = buildExactBytes(TRUNCATED_UPLOAD_PARTIAL_BYTES, 0xab000000 + seq);
  const abortTasks = Array.from({ length: TRUNCATED_UPLOAD_BURST_COUNT }, (_, idx) => {
    const path = `/${DATA_BUCKET}/abort-test/trunc-${seq}-${idx}.bin`;
    const hdrs = buildSigV4Headers({
      method: "PUT",
      path,
      hostHeader: targetNode.hostHeader,
      date: new Date(),
      unsignedPayload: true,
    });
    return rawTruncatedUpload({
      host: targetNode.host,
      port: targetNode.port,
      method: "PUT",
      target: path,
      headers: hdrs,
      declaredLength: TRUNCATED_UPLOAD_DECLARED_BYTES,
      partialBody: partialChunk,
      timeoutMs: 3000,
    });
  });
  const abortResults = await Promise.all(abortTasks);
  if (abortResults.some(Boolean)) {
    markReachable("http_midstream_abort_sent");
    await Bun.sleep(POST_ABORT_DRAIN_MS);

    const probeKey = `abort-test/probe-${seq}.bin`;
    const probeSize = POST_ABORT_STREAMING_PROBE_BYTES;
    const probeBody = buildExactBytes(probeSize, 0xab100000 + seq);
    const probeEtag = md5Etag(probeBody);
    const probeSha = sha256Hex(probeBody);
    try {
      const put = await targetNode.client.send(
        new PutObjectCommand({ Bucket: DATA_BUCKET, Key: probeKey, Body: probeBody }),
        { abortSignal: abortSignal(5000) }
      );
      const got = await peerNode.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: probeKey }),
        { abortSignal: abortSignal(5000) }
      );
      const gotBytes = Buffer.from(await got.Body!.transformToByteArray());
      const ok =
        put.ETag === probeEtag &&
        gotBytes.length === probeSize &&
        sha256Hex(gotBytes) === probeSha &&
        got.ETag === probeEtag;
      assertAlways("s3_midstream_abort_recovered_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: targetNode.nodeId,
        probeKey,
        putEtag: put.ETag ?? null,
        gotLen: gotBytes.length,
        gotEtag: got.ETag ?? null,
      } })));
      if (ok) markReachable("http_midstream_abort_recovered_ok");
      await targetNode.client.send(
        new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: probeKey }),
        { abortSignal: abortSignal(3000) }
      );
    } catch (err) {
      assertAllowedHttpStatus("PostAbortProbe", targetNode, httpStatusOf(err), err);
    }
  }

  const kaKey = `ka-test/obj-${seq}.txt`;
  const kaMissingKey = `ka-test/missing-${seq}.txt`;
  const kaBody = Buffer.from(`KEEPALIVE-FRAMING-PAYLOAD-${seq}-0123456789abcdef`, "utf8");
  const kaEtag = md5Etag(kaBody);
  const now = new Date();

  const kaSteps: KeepAliveStepRequest[] = [
    {
      method: "PUT",
      target: `/${DATA_BUCKET}/${kaKey}`,
      headers: buildSigV4Headers({
        method: "PUT",
        path: `/${DATA_BUCKET}/${kaKey}`,
        hostHeader: targetNode.hostHeader,
        body: kaBody,
        date: now,
      }),
      body: kaBody,
    },
    {
      method: "HEAD",
      target: `/${DATA_BUCKET}/${kaKey}`,
      headers: buildSigV4Headers({
        method: "HEAD",
        path: `/${DATA_BUCKET}/${kaKey}`,
        hostHeader: targetNode.hostHeader,
        date: now,
      }),
    },
    {
      method: "GET",
      target: `/${DATA_BUCKET}/${kaKey}`,
      headers: {
        ...buildSigV4Headers({
          method: "GET",
          path: `/${DATA_BUCKET}/${kaKey}`,
          hostHeader: targetNode.hostHeader,
          date: now,
        }),
        Range: "bytes=0-15",
      },
    },
    {
      method: "GET",
      target: `/${DATA_BUCKET}/${kaMissingKey}`,
      headers: buildSigV4Headers({
        method: "GET",
        path: `/${DATA_BUCKET}/${kaMissingKey}`,
        hostHeader: targetNode.hostHeader,
        date: now,
      }),
    },
    {
      method: "GET",
      target: `/${DATA_BUCKET}/${kaKey}`,
      headers: buildSigV4Headers({
        method: "GET",
        path: `/${DATA_BUCKET}/${kaKey}`,
        hostHeader: targetNode.hostHeader,
        date: now,
      }),
    },
  ];

  const kaOutcome = await rawKeepAliveSequence({
    host: targetNode.host,
    port: targetNode.port,
    requests: kaSteps,
    timeoutMs: 5000,
  });
  if (kaOutcome.kind === "framing_violation") {
    assertAlways("s3_http_keepalive_framing_valid", false, undefined, oracleOpts(false, () => ({ details: {
      node: targetNode.nodeId,
      kaKey,
      step: kaOutcome.step,
      reason: kaOutcome.reason,
      preview: kaOutcome.preview,
    } })));
  } else if (kaOutcome.kind === "ok" && kaOutcome.responses.length === 5) {
    assertAlways("s3_http_keepalive_framing_valid", true, undefined, oracleOpts(true, () => ({ details: {
      node: targetNode.nodeId,
      kaKey,
    } })));
    const kaRes = kaOutcome.responses;
    const [rPut, rHead, rRange, rMiss, rGet] = kaRes as [
      typeof kaRes[0],
      typeof kaRes[0],
      typeof kaRes[0],
      typeof kaRes[0],
      typeof kaRes[0],
    ];
    const anyTransient = kaRes.some(
      (r) =>
        r.status === 503 ||
        (r.status === 403 && r.body.toString("utf8").includes("RequestTimeTooSkewed"))
    );
    if (!anyTransient) {
      const ok =
        rPut.status === 200 &&
        rPut.headers["etag"] === kaEtag &&
        rHead.status === 200 &&
        rHead.headers["content-length"] === String(kaBody.length) &&
        rHead.body.length === 0 &&
        rRange.status === 206 &&
        rRange.body.equals(kaBody.subarray(0, 16)) &&
        rMiss.status === 404 &&
        rGet.status === 200 &&
        rGet.body.equals(kaBody) &&
        rGet.headers["etag"] === kaEtag;
      assertAlways("s3_http_keepalive_reuse_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: targetNode.nodeId,
        kaKey,
        statuses: kaRes.map((r) => r.status),
        headLen: rHead.headers["content-length"] ?? null,
        rangeLen: rRange.body.length,
        getLen: rGet.body.length,
        getEtag: rGet.headers["etag"] ?? null,
        wantEtag: kaEtag,
      } })));
      if (ok) markReachable("http_keepalive_reuse_ok");
    }
  }

  try {
    const delHdrs = buildSigV4Headers({
      method: "DELETE",
      path: `/${DATA_BUCKET}/${kaKey}`,
      hostHeader: targetNode.hostHeader,
      date: new Date(),
    });
    await rawHttpRequest({
      host: targetNode.host,
      port: targetNode.port,
      method: "DELETE",
      target: `/${DATA_BUCKET}/${kaKey}`,
      headers: delHdrs,
      timeoutMs: 2500,
    });
  } catch {}
}
