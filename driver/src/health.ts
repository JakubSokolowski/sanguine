import { CreateBucketCommand, ListBucketsCommand, PutObjectCommand } from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { assertAlways, assertAlwaysLte, markReachable, oracleOpts } from "./assertions";
import { DATA_BUCKET, SENTINEL_BODY, SENTINEL_KEY } from "./config";
import { nodes, type NodeTarget } from "./cluster";
import { abortSignal, httpStatusOf, rawHttpRequest } from "./http-raw";

export type ClusterHealthStatus = "healthy" | "degraded" | "unavailable";

export interface HealthzInfo {
  ok: boolean;
  clusterHealth?: ClusterHealthStatus;
  role?: string;
  leaderId?: number | null;
  term?: number;
  snapshotIndex?: number;
  snapshotsTaken?: number;
  snapshotsInstalled?: number;
  logLen?: number;
  blobCount?: number;
  liveBlobCount?: number;
  gcReclaimed?: number;
  repairedBlobs?: number;
  ecEncoded?: number;
  ecReconstructed?: number;
  ecShardsRepaired?: number;
  voterCount?: number;
  isJoint?: boolean;
  jointConfigsCommitted?: number;
  lifecycleExpired?: number;
  drivesTotal?: number;
  drivesHealthy?: number;
  drivesOffline?: number;
  driveFaults?: number;
}

export function parseClusterHealthHeader(raw: string | undefined): ClusterHealthStatus | undefined {
  if (raw === "healthy" || raw === "degraded" || raw === "unavailable") {
    return raw;
  }
  return undefined;
}

export function milestoneBucket(value: number, low: number, high: number): string {
  if (value <= 0) return "0";
  if (value < low) return `1_to_${low - 1}`;
  if (value < high) return `${low}_to_${high - 1}`;
  return `${high}_plus`;
}

export async function probeHealthz(node: NodeTarget, recordPostSetupAssertions = true): Promise<HealthzInfo> {
  try {
    const res = await rawHttpRequest({
      host: node.host,
      port: node.port,
      method: "GET",
      target: "/healthz",
      headers: { Host: node.hostHeader },
      timeoutMs: 800,
    });
    if (res === null) {
      return { ok: false };
    }
    if (recordPostSetupAssertions) {
      const no5xx = res.status < 500;
      assertAlways(
        "healthz_no_5xx",
        no5xx,
        undefined,
        oracleOpts(no5xx, () => ({
          message: `/healthz returned HTTP ${res.status} on ${node.nodeId}`,
          expected: "HTTP < 500",
          actual: `HTTP ${res.status}`,
          details: {
            node: node.nodeId,
            status: res.status,
          },
        }))
      );
    }
    if (res.status !== 200) {
      return { ok: false };
    }
    const rawBody = res.body.toString("utf8");
    let body: {
      status?: unknown;
      node_id?: unknown;
      role?: unknown;
      leader_id?: unknown;
      term?: unknown;
      snapshot_index?: unknown;
      snapshots_taken?: unknown;
      snapshots_installed?: unknown;
      log_len?: unknown;
      blob_count?: unknown;
      live_blob_count?: unknown;
      gc_reclaimed?: unknown;
      repaired_blobs?: unknown;
      ec_encoded?: unknown;
      ec_reconstructed?: unknown;
      ec_shards_repaired?: unknown;
      voter_count?: unknown;
      is_joint?: unknown;
      joint_configs_committed?: unknown;
      lifecycle_expired?: unknown;
      drives_total?: unknown;
      drives_healthy?: unknown;
      drives_offline?: unknown;
      drive_faults?: unknown;
    };
    try {
      body = JSON.parse(rawBody) as typeof body;
    } catch {
      if (recordPostSetupAssertions) {
        assertAlways(
          "healthz_response_valid",
          false,
          undefined,
          oracleOpts(false, () => ({
            message: `/healthz returned invalid JSON on ${node.nodeId}`,
            expected: "valid JSON with status='ok' and non-empty node_id",
            actual: "malformed JSON",
            details: {
              node: node.nodeId,
              bodyPreview: rawBody.slice(0, 200),
            },
          }))
        );
      }
      return { ok: false };
    }
    const valid =
      typeof body === "object" &&
      body !== null &&
      body.status === "ok" &&
      typeof body.node_id === "string" &&
      body.node_id.length > 0;
    if (recordPostSetupAssertions) {
      assertAlways(
        "healthz_response_valid",
        valid,
        undefined,
        oracleOpts(valid, () => ({
          message: `/healthz payload invalid on ${node.nodeId}`,
          expected: "status='ok' and non-empty node_id",
          actual: `status=${String(body?.status)} node_id=${String(body?.node_id)}`,
          details: {
            node: node.nodeId,
            body,
          },
        }))
      );
    }
    const clusterHealth = parseClusterHealthHeader(res.headers["x-sanguine-health"]);
    const rawLogLen = typeof body.log_len === "number" ? body.log_len : undefined;
    const rawBlobCount = typeof body.blob_count === "number" ? body.blob_count : undefined;
    const rawLiveBlobCount = typeof body.live_blob_count === "number" ? body.live_blob_count : undefined;
    const rawVoterCount = typeof body.voter_count === "number" ? body.voter_count : undefined;
    const info: HealthzInfo = {
      ok: valid,
      clusterHealth,
      role: typeof body.role === "string" ? body.role : undefined,
      leaderId: typeof body.leader_id === "number" ? body.leader_id : null,
      term: typeof body.term === "number" ? body.term : undefined,
      snapshotIndex: typeof body.snapshot_index === "number" ? body.snapshot_index : 0,
      snapshotsTaken: typeof body.snapshots_taken === "number" ? body.snapshots_taken : 0,
      snapshotsInstalled: typeof body.snapshots_installed === "number" ? body.snapshots_installed : 0,
      logLen: rawLogLen ?? 0,
      blobCount: rawBlobCount ?? 0,
      liveBlobCount: rawLiveBlobCount ?? 0,
      gcReclaimed: typeof body.gc_reclaimed === "number" ? body.gc_reclaimed : 0,
      repairedBlobs: typeof body.repaired_blobs === "number" ? body.repaired_blobs : 0,
      ecEncoded: typeof body.ec_encoded === "number" ? body.ec_encoded : 0,
      ecReconstructed: typeof body.ec_reconstructed === "number" ? body.ec_reconstructed : 0,
      ecShardsRepaired: typeof body.ec_shards_repaired === "number" ? body.ec_shards_repaired : 0,
      voterCount: rawVoterCount ?? 0,
      isJoint: typeof body.is_joint === "boolean" ? body.is_joint : false,
      jointConfigsCommitted:
        typeof body.joint_configs_committed === "number" ? body.joint_configs_committed : 0,
      lifecycleExpired:
        typeof body.lifecycle_expired === "number" ? body.lifecycle_expired : 0,
      drivesTotal: typeof body.drives_total === "number" ? body.drives_total : 0,
      drivesHealthy: typeof body.drives_healthy === "number" ? body.drives_healthy : 0,
      drivesOffline: typeof body.drives_offline === "number" ? body.drives_offline : 0,
      driveFaults: typeof body.drive_faults === "number" ? body.drive_faults : 0,
    };
    if (valid && recordPostSetupAssertions) {
      // Independent low-cardinality state-space signals for frontier scheduling.
      if (clusterHealth !== undefined) {
        savescum.explore("cluster_health", clusterHealth);
      }
      if ((info.voterCount ?? 0) > 0) {
        savescum.explore("voter_topology", `${info.voterCount}_${info.isJoint ? "joint" : "single"}`);
      }
      if ((info.drivesTotal ?? 0) > 0) {
        savescum.explore("drives_offline", String(Math.min(info.drivesOffline ?? 0, 2)));
      }
      savescum.explore("ec_recon_bucket", milestoneBucket(info.ecReconstructed ?? 0, 2, 6));
      savescum.explore("gc_reclaim_bucket", milestoneBucket(info.gcReclaimed ?? 0, 2, 10));
      savescum.explore("snap_inst_bucket", milestoneBucket(info.snapshotsInstalled ?? 0, 2, 4));

      if ((info.lifecycleExpired ?? 0) > 0) {
        markReachable("s3_lifecycle_sweeper_expired");
      }
      if ((info.ecEncoded ?? 0) > 0) {
        markReachable("ec_object_committed");
      }
      if ((info.ecReconstructed ?? 0) > 0) {
        markReachable("ec_shard_reconstructed");
      }
      if ((info.ecShardsRepaired ?? 0) > 0) {
        markReachable("ec_shard_repaired");
      }
      if ((info.jointConfigsCommitted ?? 0) > 0) {
        markReachable("raft_joint_config_committed");
      }
      if (rawVoterCount !== undefined) {
        const voterOk = rawVoterCount >= 1 && rawVoterCount <= 5;
        assertAlways(
          "raft_voter_count_valid",
          voterOk,
          undefined,
          oracleOpts(voterOk, () => ({
            message: `voter_count=${rawVoterCount} out of [1, 5] on ${node.nodeId}`,
            expected: "1 <= voterCount <= 5",
            actual: `voterCount=${rawVoterCount}`,
            details: { node: node.nodeId, voterCount: rawVoterCount },
          }))
        );
      }
      if ((info.snapshotIndex ?? 0) > 0 || (info.snapshotsTaken ?? 0) > 0) {
        markReachable("raft_snapshot_compacted");
        if (rawLogLen !== undefined) {
          assertAlwaysLte(
            "raft_log_bounded_after_compaction",
            rawLogLen,
            512,
            undefined,
            oracleOpts(rawLogLen <= 512, () => ({
              message: `log_len=${rawLogLen} exceeded 512 after compaction on ${node.nodeId}`,
              expected: "logLen <= 512",
              actual: `logLen=${rawLogLen}`,
              details: {
                node: node.nodeId,
                snapshotIndex: info.snapshotIndex,
                logLen: rawLogLen,
              },
            }))
          );
        }
      }
      if ((info.snapshotsInstalled ?? 0) > 0) {
        markReachable("raft_install_snapshot_applied");
      }
      if ((info.repairedBlobs ?? 0) > 0) {
        markReachable("blob_anti_entropy_repaired");
      }
      if ((info.gcReclaimed ?? 0) > 0) {
        markReachable("blob_gc_reclaimed");
      }
      if (rawBlobCount !== undefined && rawLiveBlobCount !== undefined) {
        const maxBlobs = rawLiveBlobCount + 256;
        assertAlwaysLte(
          "blob_count_bounded",
          rawBlobCount,
          maxBlobs,
          undefined,
          oracleOpts(rawBlobCount <= maxBlobs, () => ({
            message: `blob_count=${rawBlobCount} exceeded live_blob_count+256 (${maxBlobs}) on ${node.nodeId}`,
            expected: `blobCount <= ${maxBlobs}`,
            actual: `blobCount=${rawBlobCount}`,
            details: {
              node: node.nodeId,
              blobCount: rawBlobCount,
              liveBlobCount: rawLiveBlobCount,
              gcReclaimed: info.gcReclaimed,
            },
          }))
        );
      }
    }
    return info;
  } catch {
    return { ok: false };
  }
}

export async function waitForClusterReady(): Promise<void> {
  const initialVoters = nodes.slice(0, Math.min(3, nodes.length));
  console.log(
    `driver: waiting for ${nodes.length} sanguine nodes (${initialVoters.length} initial voters + ${nodes.length - initialVoters.length} standby): ${nodes
      .map((n) => n.endpoint)
      .join(", ")}`
  );
  for (let attempt = 1; attempt <= 300; attempt++) {
    const healths = await Promise.all(nodes.map((n) => probeHealthz(n, false)));
    const allOk = healths.every((h) => h.ok);
    const hasLeader = healths.slice(0, initialVoters.length).some((h) => h.role === "Leader");
    if (allOk && hasLeader) {
      let bucketReady = false;
      try {
        await initialVoters[0]!.client.send(
          new CreateBucketCommand({ Bucket: DATA_BUCKET }),
          { abortSignal: abortSignal(1500) }
        );
        bucketReady = true;
      } catch (err) {
        if (httpStatusOf(err) === 409) {
          bucketReady = true;
        }
      }
      if (bucketReady) {
        let sentinelReady = false;
        try {
          await initialVoters[0]!.client.send(
            new PutObjectCommand({
              Bucket: DATA_BUCKET,
              Key: SENTINEL_KEY,
              Body: SENTINEL_BODY,
              ContentType: "text/plain",
            }),
            { abortSignal: abortSignal(1500) }
          );
          sentinelReady = true;
        } catch {
          sentinelReady = false;
        }
        const listChecks = sentinelReady
          ? await Promise.all(
              initialVoters.map(async (node) => {
                try {
                  const res = await node.client.send(new ListBucketsCommand({}), {
                    abortSignal: abortSignal(1500),
                  });
                  return (res.Buckets ?? []).some((b) => b.Name === DATA_BUCKET);
                } catch {
                  return false;
                }
              })
            )
          : [false];
        if (listChecks.every(Boolean)) {
          console.log(
            `driver: all ${nodes.length} nodes healthy, Raft elected, SigV4 verified, and ${DATA_BUCKET} replicated after attempt=${attempt}`
          );
          return;
        }
      }
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for sanguine Raft cluster to become ready");
}
