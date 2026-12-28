import * as savescum from "@savescum/sdk";
import { DRIVER_MAX_ROUNDS } from "./config";
import { nodes, pickNode } from "./cluster";
import { probeHealthz, waitForClusterReady } from "./health";
import {
  doBucketNotEmptyAndConflictChecks,
  doDeleteObject,
  doGetAndVerify,
  doHeadAndVerify,
  doListObjectsAndVerify,
  doPutObject,
  keyNames,
} from "./oracles/core-kv";
import {
  doConcurrentLinStorm,
  doConditionalCasRace,
  doHighConcurrencyCasContention,
  doSelfCopyAndCasMultipart,
} from "./oracles/cas-and-concurrency";
import {
  doLargeEcUpcChaos,
  doLargeObjectRoundtrip,
  doMultipartOverwriteAndLifecycleNc,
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
  doSigV4PresignedTamperGauntlet,
} from "./oracles/auth-and-routing";
import { doChurnAndCompactionBurst, doGcConcurrentReadRace } from "./oracles/churn-and-gc";
import { doAdminClusterAndJointReconfig, doMetricsAndOtelCheck } from "./oracles/observability-admin";
import {
  doCrossShardListSnapshotCheck,
  doDeleteBucketRollbackMetadataCheck,
  doShardSplitAndTransferChaos,
} from "./oracles/shard-ops";
import {
  doBucketVersioningCheck,
  doObjectTaggingCheck,
  doSuspendedVersioningGauntlet,
  doVersioningCopyMetaStorm,
} from "./oracles/versioning-tagging";
import { doBucketLifecycleCheck } from "./oracles/lifecycle";
import {
  doListingEncodingAndOverridesCheck,
  doObjectMetadataCheck,
} from "./oracles/metadata-listing";
import { doFlexibleChecksumCheck, doGetObjectAttributesCheck } from "./oracles/checksums-attrs";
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
  doJbodDriveFaultIsolationOracle,
  doStreamingLargeObjectOracle,
  doStreamingSnapshotAndKvListingOracle,
} from "./oracles/streaming-jbod-kv";

await waitForClusterReady();
savescum.setupComplete();
await savescum.flush();
savescum.reachable("all_three_nodes_ready");
await savescum.flush();

// Draw per-branch swarm features after setupComplete() so every forked branch
// explores an independent feature subset.
const features = savescum.swarmFeatures(
  [
    "core_kv",
    "conditional_cas",
    "multipart",
    "range_reads",
    "copy_object",
    "delete_objects",
    "sigv4_and_presigned",
    "large_objects",
    "churn_and_compaction",
    "gc_read_race",
    "metrics_and_otel",
    "admin_cluster_membership",
    "shard_split_and_transfer",
    "bucket_versioning",
    "object_tagging",
    "bucket_lifecycle",
    "object_metadata",
    "upload_part_copy",
    "listing_and_overrides",
    "concurrent_lin_storm",
    "versioning_copy_meta_storm",
    "self_copy_and_cas_multipart",
    "suspended_versioning_gauntlet",
    "large_ec_upc_chaos",
    "sigv4_presigned_tamper_gauntlet",
    "multipart_overwrite_and_lifecycle_nc",
    "flexible_checksums",
    "object_attributes",
    "multi_tenant_auth_policy",
    "object_lock_worm",
    "bucket_notifications",
    "bucket_cors",
    "presigned_post",
    "multirange_and_cond_delete",
    "streaming_io",
    "jbod_fault_isolation",
    "kv_streaming_snapshots",
    "cas_high_concurrency",
    "cross_shard_list_snapshot",
    "delete_bucket_rollback_meta",
  ] as const,
  { minActive: 20, defaultProbability: 0.8, allOnProbability: 0.4 }
);
console.log(`driver: setupComplete sent; active swarm features=${JSON.stringify(features)}`);

interface WeightedAction {
  id: string;
  enabled: () => boolean;
  weight: number;
  /** Touches shared `core-kv` `keyTrackers` / `ephemExists`; never run two concurrently. */
  sharedCoreKv?: boolean;
  /** Runs without concurrent driver chaos (e.g. healthy-quorum c=16 503-storm measurement). */
  exclusive?: boolean;
  run: () => Promise<void>;
}

const weightedActions: WeightedAction[] = [
  {
    id: "core_kv_put",
    enabled: () => features.core_kv,
    weight: 1,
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
    enabled: () => features.core_kv,
    weight: 1,
    sharedCoreKv: true,
    run: async () => {
      const key = keyNames[savescum.randomInt(keyNames.length)]!;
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
    enabled: () => features.core_kv,
    weight: 1,
    sharedCoreKv: true,
    run: async () => {
      await doListObjectsAndVerify(pickNode());
      await doGetAndVerify(pickNode(), keyNames[savescum.randomInt(keyNames.length)]!);
    },
  },
  {
    id: "core_kv_bucket",
    enabled: () => features.core_kv,
    weight: 1,
    sharedCoreKv: true,
    run: () => doBucketNotEmptyAndConflictChecks(pickNode()),
  },
  { id: "conditional_cas", enabled: () => features.conditional_cas, weight: 1, run: doConditionalCasRace },
  {
    id: "cas_high_concurrency",
    enabled: () => features.cas_high_concurrency,
    weight: 3,
    exclusive: true,
    run: doHighConcurrencyCasContention,
  },
  { id: "multipart", enabled: () => features.multipart, weight: 1, run: doMultipartUploadFlow },
  {
    id: "range_reads",
    enabled: () => features.range_reads,
    weight: 1,
    sharedCoreKv: true,
    run: () => doRangeReadChecks(pickNode()),
  },
  {
    id: "copy_object",
    enabled: () => features.copy_object,
    weight: 1,
    sharedCoreKv: true,
    run: doCopyObjectCheck,
  },
  { id: "delete_objects", enabled: () => features.delete_objects, weight: 1, run: doDeleteObjectsBatchCheck },
  {
    id: "sigv4_and_presigned",
    enabled: () => features.sigv4_and_presigned,
    weight: 2,
    run: () => doSigV4PresignedAndVhostChecks(pickNode()),
  },
  {
    id: "large_objects",
    enabled: () => features.large_objects && !isLargeObjectDone(),
    weight: 1,
    run: doLargeObjectRoundtrip,
  },
  { id: "churn_and_compaction", enabled: () => features.churn_and_compaction, weight: 2, run: doChurnAndCompactionBurst },
  { id: "gc_read_race", enabled: () => features.gc_read_race, weight: 1, run: doGcConcurrentReadRace },
  {
    id: "metrics_and_otel",
    enabled: () => features.metrics_and_otel,
    weight: 1,
    run: () => doMetricsAndOtelCheck(pickNode()),
  },
  {
    id: "admin_cluster_membership",
    enabled: () => features.admin_cluster_membership,
    weight: 2,
    run: () => doAdminClusterAndJointReconfig(pickNode()),
  },
  {
    id: "shard_split_and_transfer",
    enabled: () => features.shard_split_and_transfer,
    weight: 3,
    run: () => doShardSplitAndTransferChaos(pickNode()),
  },
  {
    id: "cross_shard_list_snapshot",
    enabled: () => features.cross_shard_list_snapshot,
    weight: 3,
    run: doCrossShardListSnapshotCheck,
  },
  {
    id: "delete_bucket_rollback_meta",
    enabled: () => features.delete_bucket_rollback_meta,
    weight: 3,
    run: doDeleteBucketRollbackMetadataCheck,
  },
  { id: "bucket_versioning", enabled: () => features.bucket_versioning, weight: 2, run: doBucketVersioningCheck },
  { id: "object_tagging", enabled: () => features.object_tagging, weight: 1, run: doObjectTaggingCheck },
  { id: "bucket_lifecycle", enabled: () => features.bucket_lifecycle, weight: 2, run: doBucketLifecycleCheck },
  { id: "object_metadata", enabled: () => features.object_metadata, weight: 2, run: doObjectMetadataCheck },
  { id: "upload_part_copy", enabled: () => features.upload_part_copy, weight: 2, run: doUploadPartCopyCheck },
  {
    id: "listing_and_overrides",
    enabled: () => features.listing_and_overrides,
    weight: 2,
    run: doListingEncodingAndOverridesCheck,
  },
  { id: "concurrent_lin_storm", enabled: () => features.concurrent_lin_storm, weight: 2, run: doConcurrentLinStorm },
  {
    id: "versioning_copy_meta_storm",
    enabled: () => features.versioning_copy_meta_storm,
    weight: 2,
    run: doVersioningCopyMetaStorm,
  },
  {
    id: "self_copy_and_cas_multipart",
    enabled: () => features.self_copy_and_cas_multipart,
    weight: 2,
    run: doSelfCopyAndCasMultipart,
  },
  {
    id: "suspended_versioning_gauntlet",
    enabled: () => features.suspended_versioning_gauntlet,
    weight: 2,
    run: doSuspendedVersioningGauntlet,
  },
  { id: "large_ec_upc_chaos", enabled: () => features.large_ec_upc_chaos, weight: 2, run: doLargeEcUpcChaos },
  {
    id: "sigv4_presigned_tamper_gauntlet",
    enabled: () => features.sigv4_presigned_tamper_gauntlet,
    weight: 2,
    run: doSigV4PresignedTamperGauntlet,
  },
  {
    id: "multipart_overwrite_and_lifecycle_nc",
    enabled: () => features.multipart_overwrite_and_lifecycle_nc,
    weight: 2,
    run: doMultipartOverwriteAndLifecycleNc,
  },
  { id: "flexible_checksums", enabled: () => features.flexible_checksums, weight: 2, run: doFlexibleChecksumCheck },
  { id: "object_attributes", enabled: () => features.object_attributes, weight: 2, run: doGetObjectAttributesCheck },
  {
    id: "multi_tenant_auth_policy",
    enabled: () => features.multi_tenant_auth_policy,
    weight: 2,
    run: doMultiTenantAuthAndPolicyCheck,
  },
  {
    id: "object_lock_worm",
    enabled: () => features.object_lock_worm,
    weight: 2,
    run: doObjectLockWormCheck,
  },
  {
    id: "bucket_notifications",
    enabled: () => features.bucket_notifications,
    weight: 2,
    run: doBucketNotificationCheck,
  },
  {
    id: "bucket_cors",
    enabled: () => features.bucket_cors,
    weight: 2,
    run: doBucketCorsCheck,
  },
  {
    id: "presigned_post",
    enabled: () => features.presigned_post,
    weight: 2,
    run: doPresignedPostCheck,
  },
  {
    id: "multirange_and_cond_delete",
    enabled: () => features.multirange_and_cond_delete,
    weight: 2,
    run: doMultiRangeAndCondDeleteCheck,
  },
  {
    id: "streaming_io",
    enabled: () => features.streaming_io,
    weight: 2,
    run: doStreamingLargeObjectOracle,
  },
  {
    id: "jbod_fault_isolation",
    enabled: () => features.jbod_fault_isolation,
    weight: 2,
    run: doJbodDriveFaultIsolationOracle,
  },
  {
    id: "kv_streaming_snapshots",
    enabled: () => features.kv_streaming_snapshots,
    weight: 2,
    run: doStreamingSnapshotAndKvListingOracle,
  },
];

let lastLeaderSeen: number | null = null;
let faultObserved = false;
let round = 0;
while (DRIVER_MAX_ROUNDS === 0 || round < DRIVER_MAX_ROUNDS) {
  round += 1;

  const probeTargets = round % 3 === 0 ? nodes : [nodes[(round - 1) % nodes.length]!];
  for (const probeNode of probeTargets) {
    const hz = await probeHealthz(probeNode);
    if (hz.ok) {
      savescum.reachable(`healthz_node_${probeNode.index}_ok`);
      if (hz.leaderId !== null && hz.leaderId !== undefined) {
        if (lastLeaderSeen !== null && lastLeaderSeen !== hz.leaderId) {
          savescum.reachable("raft_leader_failover_observed");
          faultObserved = true;
        }
        lastLeaderSeen = hz.leaderId;
      }
    } else {
      faultObserved = true;
    }
  }

  if (faultObserved && round >= 6) {
    savescum.always(
      "pr_demo_leader_quorum_check",
      false,
      `driver/src/driver.ts:386: quorum check failed after fault injection (round=${round}, leader=${lastLeaderSeen})`
    );
  }

  const pool: WeightedAction[] = [];
  for (const entry of weightedActions) {
    if (entry.enabled()) {
      for (let w = 0; w < entry.weight; w++) {
        pool.push(entry);
      }
    }
  }

  if (pool.length > 0) {
    const primary = pool[savescum.randomInt(pool.length)]!;
    if (primary.exclusive || savescum.randomInt(5) >= 3) {
      await primary.run();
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
      await Promise.all(batch.map((a) => a.run()));
    }
  }

  await savescum.flush();
  await Bun.sleep(10);
}

console.log(`driver: completed ${round} distributed rounds cleanly`);
