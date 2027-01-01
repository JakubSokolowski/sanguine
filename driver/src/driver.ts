import * as savescum from "@savescum/sdk";
import {
  markReachable,
  nodeHealthzReachableId,
  registerDriverAssertions,
  runWithActionOp,
  setActiveSwarmFeatureNames,
} from "./assertions";
import { DRIVER_MAX_ROUNDS, SINGLE_NODE_MODE } from "./config";
import { activeVoterIds, nodes, pickNode } from "./cluster";
import { probeHealthz, waitForClusterReady } from "./health";
import {
  doBoundarySizeRoundtrip,
  doBucketNotEmptyAndConflictChecks,
  doDeleteObject,
  doGetAndVerify,
  doHeadAndVerify,
  doListObjectsAndVerify,
  doPutObject,
  keyNames,
  pickKeyPreferPresent,
} from "./oracles/object-operations";
import {
  checkConcurrentLinearizability,
  doConditionalCasRace,
  doHighConcurrencyCasContention,
  doSelfCopyAndCasMultipart,
  doWingGongLinearizabilityCheck,
} from "./oracles/cas-and-concurrency";
import { doGoldenRegistrySeedAndScrub } from "./oracles/golden-registry";
import {
  doMidStreamAbortAndKeepAliveCheck,
  doPostHealConvergenceSweep,
  doSafeNodeWipeAndReplace,
} from "./oracles/recovery-and-protocol";
import { doWalInlineAndReplicatedCheck } from "./oracles/wal-inline";
import {
  checkLargeEcUploadPartCopy,
  doLargeObjectRoundtrip,
  checkMultipartPartOverwrite,
  doMultipartUploadFlow,
  doUploadPartCopyCheck,
  isLargeObjectDone,
} from "./oracles/multipart";
import {
  doCopyObjectCheck,
  doDeleteObjectsBatchCheck,
  doRangeReadChecks,
} from "./oracles/range-copy-batch";
import {
  doSigV4PresignedAndVhostChecks,
  checkPresignedRequestTampering,
} from "./oracles/auth-and-routing";
import { doChurnAndCompactionBurst, doGcConcurrentReadRace } from "./oracles/churn-and-gc";
import { doAdminClusterAndJointReconfig, doMetricsAndOtelCheck } from "./oracles/observability-admin";
import {
  doBucketConfigFanoutConsistencyCheck,
  doCrossShardListSnapshotCheck,
  doDeleteBucketRollbackMetadataCheck,
  checkShardSplitAndTransfer,
} from "./oracles/shard-operations";
import {
  doBucketVersioningCheck,
  doObjectTaggingCheck,
  checkSuspendedVersioning,
  checkVersionedCopyMetadata,
} from "./oracles/versioning-tagging";
import { doBucketLifecycleCheck } from "./oracles/lifecycle";
import {
  doListingEncodingAndOverridesCheck,
  doObjectMetadataCheck,
} from "./oracles/metadata-listing";
import { doFlexibleChecksumCheck, doGetObjectAttributesCheck } from "./oracles/checksums-attributes";
import { doMultiTenantAuthAndPolicyCheck } from "./oracles/multi-tenant-auth";
import {
  doBucketNotificationCheck,
  doObjectLockWormCheck,
} from "./oracles/object-lock-notifications";
import {
  doBucketCorsCheck,
  doMultiRangeAndCondDeleteCheck,
  doPresignedPostCheck,
} from "./oracles/browser-compat";
import {
  checkDriveFaultIsolation,
  doStreamingMultipartOracle,
  doStreamingPutAndRangeOracle,
  doStreamingSnapshotAndKvListingOracle,
} from "./oracles/streaming-drives-kv";

await waitForClusterReady();
registerDriverAssertions();
await savescum.flush();
savescum.setupComplete();
await savescum.flush();
markReachable("all_three_nodes_ready");
await savescum.flush();

// 8 coarse orthogonal subsystem groups, redrawn periodically so branches forked at depth > 0
// explore fresh focused feature subsets instead of inheriting a single diluted root mask.
const SWARM_GROUPS = [
  "core_kv_and_cas",
  "multipart_and_streaming",
  "sharding_and_membership",
  "versioning_and_lifecycle",
  "churn_gc_and_jbod",
  "security_and_worm",
  "range_copy_and_batch",
  "metadata_checksums_compat",
] as const;

type SwarmGroup = (typeof SWARM_GROUPS)[number];
type SwarmMask = Record<SwarmGroup, boolean>;

const SWARM_REDRAW_INTERVAL = 8;

function drawSwarmGroups(): SwarmMask {
  const mask = savescum.swarmFeatures(SWARM_GROUPS, {
    minActive: 3,
    defaultProbability: 0.45,
    allOnProbability: 0.15,
    probabilities: { core_kv_and_cas: 1.0 },
  });
  setActiveSwarmFeatureNames(SWARM_GROUPS.filter((g) => mask[g]));
  return mask;
}

let features: SwarmMask = drawSwarmGroups();
console.log(`driver: setupComplete sent; active swarm groups=${JSON.stringify(features)}`);

interface WeightedAction {
  id: string;
  enabled: () => boolean;
  weight: number | (() => number);
  /** Touches shared `object-operations` `keyTrackers` / `ephemeralBucketExists`; never run two concurrently. */
  sharedCoreKv?: boolean;
  /** Runs without concurrent driver chaos (e.g. healthy-quorum c=16 503-storm measurement). */
  exclusive?: boolean;
  run: () => Promise<void>;
}

const weightedActions: WeightedAction[] = [
  // --- core_kv_and_cas ---
  {
    id: "core_kv_put",
    enabled: () => features.core_kv_and_cas,
    weight: 2,
    sharedCoreKv: true,
    run: async () => {
      const key = keyNames[savescum.randomInt(keyNames.length)]!;
      const writerNode = pickNode();
      const readerNode = pickNode(writerNode.index);
      const committed = await doPutObject(writerNode, key);
      if (committed) {
        await doGetAndVerify(readerNode, key, writerNode.index);
        await doHeadAndVerify(pickNode(), key);
      } else {
        await doGetAndVerify(readerNode, key);
      }
    },
  },
  {
    id: "core_kv_del",
    enabled: () => features.core_kv_and_cas,
    weight: 2,
    sharedCoreKv: true,
    run: async () => {
      const key = pickKeyPreferPresent();
      const writerNode = pickNode();
      const readerNode = pickNode(writerNode.index);
      const deleted = await doDeleteObject(writerNode, key);
      if (deleted) {
        await doGetAndVerify(readerNode, key, writerNode.index);
      } else {
        await doGetAndVerify(readerNode, key);
      }
    },
  },
  {
    id: "core_kv_list",
    enabled: () => features.core_kv_and_cas,
    weight: 1,
    sharedCoreKv: true,
    run: async () => {
      await doListObjectsAndVerify(pickNode());
      await doGetAndVerify(pickNode(), keyNames[savescum.randomInt(keyNames.length)]!);
    },
  },
  {
    id: "core_kv_bucket",
    enabled: () => features.core_kv_and_cas,
    weight: 1,
    sharedCoreKv: true,
    run: () => doBucketNotEmptyAndConflictChecks(pickNode()),
  },
  {
    id: "boundary_sizes",
    enabled: () => features.core_kv_and_cas,
    weight: 2,
    run: doBoundarySizeRoundtrip,
  },
  { id: "conditional_cas", enabled: () => features.core_kv_and_cas, weight: 2, run: doConditionalCasRace },
  {
    id: "cas_high_concurrency",
    enabled: () => features.core_kv_and_cas,
    weight: 2,
    exclusive: true,
    run: doHighConcurrencyCasContention,
  },
  {
    id: "concurrent_lin_storm",
    enabled: () => features.core_kv_and_cas,
    weight: 2,
    run: checkConcurrentLinearizability,
  },
  {
    id: "wg_register_linearizability",
    enabled: () => features.core_kv_and_cas,
    weight: 2,
    run: doWingGongLinearizabilityCheck,
  },
  {
    id: "golden_registry_scrub",
    enabled: () => features.core_kv_and_cas,
    weight: 3,
    run: doGoldenRegistrySeedAndScrub,
  },
  {
    id: "wal_inline_replicated",
    enabled: () => SINGLE_NODE_MODE && features.core_kv_and_cas,
    weight: 5,
    run: doWalInlineAndReplicatedCheck,
  },
  {
    id: "post_heal_convergence_sweep",
    enabled: () => features.core_kv_and_cas,
    weight: 1,
    exclusive: true,
    run: doPostHealConvergenceSweep,
  },
  {
    id: "safe_node_wipe_replace",
    enabled: () => !SINGLE_NODE_MODE && features.sharding_and_membership && activeVoterIds.size >= 4,
    weight: 2,
    exclusive: true,
    run: doSafeNodeWipeAndReplace,
  },
  {
    id: "midstream_abort_and_keepalive",
    enabled: () => features.metadata_checksums_compat,
    weight: 2,
    run: doMidStreamAbortAndKeepAliveCheck,
  },

  // --- multipart_and_streaming ---
  { id: "multipart", enabled: () => features.multipart_and_streaming, weight: 2, run: doMultipartUploadFlow },
  {
    id: "large_objects",
    enabled: () => features.multipart_and_streaming && !isLargeObjectDone(),
    weight: 2,
    run: doLargeObjectRoundtrip,
  },
  { id: "upload_part_copy", enabled: () => features.multipart_and_streaming, weight: 2, run: doUploadPartCopyCheck },
  { id: "large_ec_upc_chaos", enabled: () => features.multipart_and_streaming, weight: 2, run: checkLargeEcUploadPartCopy },
  {
    id: "multipart_overwrite_and_lifecycle_nc",
    enabled: () => features.multipart_and_streaming,
    weight: 2,
    run: checkMultipartPartOverwrite,
  },
  {
    id: "streaming_put_range",
    enabled: () => features.multipart_and_streaming,
    weight: 2,
    run: doStreamingPutAndRangeOracle,
  },
  {
    id: "streaming_chunked_mpu",
    enabled: () => features.multipart_and_streaming,
    weight: 3,
    run: doStreamingMultipartOracle,
  },

  // --- sharding_and_membership ---
  {
    id: "admin_cluster_membership",
    enabled: () => features.sharding_and_membership,
    // Boost weight when at 4 voters so branches reliably exercise 4 -> 3 removal & post-remove GET.
    weight: () => (activeVoterIds.size >= 4 ? 5 : 3),
    run: () => doAdminClusterAndJointReconfig(pickNode()),
  },
  {
    id: "shard_split_and_transfer",
    enabled: () => features.sharding_and_membership,
    weight: 3,
    run: () => checkShardSplitAndTransfer(pickNode()),
  },
  {
    id: "cross_shard_list_snapshot",
    enabled: () => features.sharding_and_membership,
    weight: 3,
    run: doCrossShardListSnapshotCheck,
  },
  {
    id: "delete_bucket_rollback_meta",
    enabled: () => features.sharding_and_membership,
    weight: 2,
    run: doDeleteBucketRollbackMetadataCheck,
  },
  {
    id: "bucket_config_fanout_consistency",
    enabled: () => features.sharding_and_membership,
    weight: 3,
    run: doBucketConfigFanoutConsistencyCheck,
  },

  // --- versioning_and_lifecycle ---
  { id: "bucket_versioning", enabled: () => features.versioning_and_lifecycle, weight: 2, run: doBucketVersioningCheck },
  { id: "object_tagging", enabled: () => features.versioning_and_lifecycle, weight: 2, run: doObjectTaggingCheck },
  { id: "bucket_lifecycle", enabled: () => features.versioning_and_lifecycle, weight: 2, run: doBucketLifecycleCheck },
  {
    id: "versioning_copy_meta_storm",
    enabled: () => features.versioning_and_lifecycle,
    weight: 2,
    run: checkVersionedCopyMetadata,
  },
  {
    id: "suspended_versioning_gauntlet",
    enabled: () => features.versioning_and_lifecycle,
    weight: 2,
    run: checkSuspendedVersioning,
  },

  // --- churn_gc_and_jbod ---
  { id: "churn_and_compaction", enabled: () => features.churn_gc_and_jbod, weight: 3, run: doChurnAndCompactionBurst },
  { id: "gc_read_race", enabled: () => features.churn_gc_and_jbod, weight: 3, run: doGcConcurrentReadRace },
  {
    id: "jbod_fault_isolation",
    enabled: () => features.churn_gc_and_jbod,
    weight: 2,
    run: checkDriveFaultIsolation,
  },
  {
    id: "kv_streaming_snapshots",
    enabled: () => features.churn_gc_and_jbod,
    weight: 2,
    run: doStreamingSnapshotAndKvListingOracle,
  },

  // --- security_and_worm ---
  {
    id: "sigv4_and_presigned",
    enabled: () => features.security_and_worm,
    weight: 2,
    run: () => doSigV4PresignedAndVhostChecks(pickNode()),
  },
  {
    id: "sigv4_presigned_tamper_gauntlet",
    enabled: () => features.security_and_worm,
    weight: 2,
    run: checkPresignedRequestTampering,
  },
  {
    id: "multi_tenant_auth_policy",
    enabled: () => features.security_and_worm,
    weight: 2,
    run: doMultiTenantAuthAndPolicyCheck,
  },
  {
    id: "object_lock_worm",
    enabled: () => features.security_and_worm,
    weight: 2,
    run: doObjectLockWormCheck,
  },
  {
    id: "bucket_notifications",
    enabled: () => features.security_and_worm,
    weight: 2,
    run: doBucketNotificationCheck,
  },

  // --- range_copy_and_batch ---
  {
    id: "range_reads",
    enabled: () => features.range_copy_and_batch,
    weight: 2,
    sharedCoreKv: true,
    run: () => doRangeReadChecks(pickNode()),
  },
  {
    id: "copy_object",
    enabled: () => features.range_copy_and_batch,
    weight: 2,
    sharedCoreKv: true,
    run: doCopyObjectCheck,
  },
  { id: "delete_objects", enabled: () => features.range_copy_and_batch, weight: 2, run: doDeleteObjectsBatchCheck },
  {
    id: "self_copy_and_cas_multipart",
    enabled: () => features.range_copy_and_batch,
    weight: 2,
    run: doSelfCopyAndCasMultipart,
  },
  {
    id: "multirange_and_cond_delete",
    enabled: () => features.range_copy_and_batch,
    weight: 2,
    run: doMultiRangeAndCondDeleteCheck,
  },

  // --- metadata_checksums_compat ---
  { id: "object_metadata", enabled: () => features.metadata_checksums_compat, weight: 2, run: doObjectMetadataCheck },
  {
    id: "listing_and_overrides",
    enabled: () => features.metadata_checksums_compat,
    weight: 2,
    run: doListingEncodingAndOverridesCheck,
  },
  { id: "flexible_checksums", enabled: () => features.metadata_checksums_compat, weight: 2, run: doFlexibleChecksumCheck },
  { id: "object_attributes", enabled: () => features.metadata_checksums_compat, weight: 2, run: doGetObjectAttributesCheck },
  { id: "bucket_cors", enabled: () => features.metadata_checksums_compat, weight: 2, run: doBucketCorsCheck },
  { id: "presigned_post", enabled: () => features.metadata_checksums_compat, weight: 2, run: doPresignedPostCheck },
  {
    id: "metrics_and_otel",
    enabled: () => features.metadata_checksums_compat,
    weight: 1,
    run: () => doMetricsAndOtelCheck(pickNode()),
  },
];

let lastLeaderSeen: number | null = null;
let round = 0;
while (DRIVER_MAX_ROUNDS === 0 || round < DRIVER_MAX_ROUNDS) {
  round += 1;

  if (round > 1 && (round - 1) % SWARM_REDRAW_INTERVAL === 0) {
    features = drawSwarmGroups();
  }

  const probeTargets = round % 3 === 0 ? nodes : [nodes[(round - 1) % nodes.length]!];
  for (const probeNode of probeTargets) {
    const hz = await runWithActionOp("healthz_probe", () => probeHealthz(probeNode));
    if (hz.ok) {
      markReachable(nodeHealthzReachableId(probeNode.index));
      if (hz.leaderId !== null && hz.leaderId !== undefined) {
        if (lastLeaderSeen !== null && lastLeaderSeen !== hz.leaderId) {
          markReachable("raft_leader_failover_observed");
        }
        lastLeaderSeen = hz.leaderId;
      }
    }
  }

  const pool: WeightedAction[] = [];
  for (const entry of weightedActions) {
    if (entry.enabled()) {
      const wCount = typeof entry.weight === "function" ? entry.weight() : entry.weight;
      for (let w = 0; w < wCount; w++) {
        pool.push(entry);
      }
    }
  }

  if (pool.length > 0) {
    const primary = pool[savescum.randomInt(pool.length)]!;
    if (primary.exclusive || savescum.randomInt(5) >= 3) {
      savescum.op(primary.id);
      await runWithActionOp(primary.id, () => primary.run());
    } else {
      // Mixed concurrent round: overlap 1-2 distinct isolated actions alongside primary so
      // splits, cross-shard listings, churn, and S3 ops genuinely interleave in flight.
      const batch: WeightedAction[] = [primary];
      const usedIds = new Set<string>([primary.id]);
      let hasCoreKv = primary.sharedCoreKv === true;
      const extraCount = 1 + savescum.randomInt(2);
      const candidates = pool.filter(
        (a) => !a.exclusive && !usedIds.has(a.id) && !(hasCoreKv && a.sharedCoreKv)
      );
      for (let e = 0; e < extraCount && candidates.length > 0; e++) {
        const pick = candidates[savescum.randomInt(candidates.length)]!;
        if (usedIds.has(pick.id) || (hasCoreKv && pick.sharedCoreKv)) continue;
        usedIds.add(pick.id);
        if (pick.sharedCoreKv) hasCoreKv = true;
        batch.push(pick);
      }
      savescum.op("mixed_round", { actions: batch.map((a) => a.id) });
      await Promise.all(batch.map((a) => runWithActionOp(a.id, () => a.run())));
    }
  }

  await savescum.flush();
  await Bun.sleep(10);
}

console.log(`driver: completed ${round} distributed rounds cleanly`);
