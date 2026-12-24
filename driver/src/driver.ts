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
import { doShardSplitAndTransferChaos } from "./oracles/shard-ops";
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
} from "./oracles/m12-streaming-jbod-kv";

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
    "m12_streaming_io",
    "m12_jbod_fault_isolation",
    "m12_kv_streaming_snapshots",
  ] as const,
  { minActive: 18, defaultProbability: 0.78, allOnProbability: 0.35 }
);
console.log(`driver: setupComplete sent; active swarm features=${JSON.stringify(features)}`);

interface WeightedAction {
  enabled: () => boolean;
  weight: number;
  run: () => Promise<void>;
}

const weightedActions: WeightedAction[] = [
  {
    enabled: () => features.core_kv,
    weight: 1,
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
    enabled: () => features.core_kv,
    weight: 1,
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
    enabled: () => features.core_kv,
    weight: 1,
    run: async () => {
      await doListObjectsAndVerify(pickNode());
      await doGetAndVerify(pickNode(), keyNames[savescum.randomInt(keyNames.length)]!);
    },
  },
  {
    enabled: () => features.core_kv,
    weight: 1,
    run: () => doBucketNotEmptyAndConflictChecks(pickNode()),
  },
  { enabled: () => features.conditional_cas, weight: 1, run: doConditionalCasRace },
  { enabled: () => features.multipart, weight: 1, run: doMultipartUploadFlow },
  { enabled: () => features.range_reads, weight: 1, run: () => doRangeReadChecks(pickNode()) },
  { enabled: () => features.copy_object, weight: 1, run: doCopyObjectCheck },
  { enabled: () => features.delete_objects, weight: 1, run: doDeleteObjectsBatchCheck },
  {
    enabled: () => features.sigv4_and_presigned,
    weight: 1,
    run: () => doSigV4PresignedAndVhostChecks(pickNode()),
  },
  {
    enabled: () => features.large_objects && !isLargeObjectDone(),
    weight: 1,
    run: doLargeObjectRoundtrip,
  },
  { enabled: () => features.churn_and_compaction, weight: 2, run: doChurnAndCompactionBurst },
  { enabled: () => features.gc_read_race, weight: 1, run: doGcConcurrentReadRace },
  {
    enabled: () => features.metrics_and_otel,
    weight: 1,
    run: () => doMetricsAndOtelCheck(pickNode()),
  },
  {
    enabled: () => features.admin_cluster_membership,
    weight: 2,
    run: () => doAdminClusterAndJointReconfig(pickNode()),
  },
  {
    enabled: () => features.shard_split_and_transfer,
    weight: 2,
    run: () => doShardSplitAndTransferChaos(pickNode()),
  },
  { enabled: () => features.bucket_versioning, weight: 2, run: doBucketVersioningCheck },
  { enabled: () => features.object_tagging, weight: 1, run: doObjectTaggingCheck },
  { enabled: () => features.bucket_lifecycle, weight: 2, run: doBucketLifecycleCheck },
  { enabled: () => features.object_metadata, weight: 2, run: doObjectMetadataCheck },
  { enabled: () => features.upload_part_copy, weight: 2, run: doUploadPartCopyCheck },
  {
    enabled: () => features.listing_and_overrides,
    weight: 2,
    run: doListingEncodingAndOverridesCheck,
  },
  { enabled: () => features.concurrent_lin_storm, weight: 2, run: doConcurrentLinStorm },
  {
    enabled: () => features.versioning_copy_meta_storm,
    weight: 2,
    run: doVersioningCopyMetaStorm,
  },
  {
    enabled: () => features.self_copy_and_cas_multipart,
    weight: 2,
    run: doSelfCopyAndCasMultipart,
  },
  {
    enabled: () => features.suspended_versioning_gauntlet,
    weight: 2,
    run: doSuspendedVersioningGauntlet,
  },
  { enabled: () => features.large_ec_upc_chaos, weight: 2, run: doLargeEcUpcChaos },
  {
    enabled: () => features.sigv4_presigned_tamper_gauntlet,
    weight: 2,
    run: doSigV4PresignedTamperGauntlet,
  },
  {
    enabled: () => features.multipart_overwrite_and_lifecycle_nc,
    weight: 2,
    run: doMultipartOverwriteAndLifecycleNc,
  },
  { enabled: () => features.flexible_checksums, weight: 2, run: doFlexibleChecksumCheck },
  { enabled: () => features.object_attributes, weight: 2, run: doGetObjectAttributesCheck },
  {
    enabled: () => features.multi_tenant_auth_policy,
    weight: 2,
    run: doMultiTenantAuthAndPolicyCheck,
  },
  {
    enabled: () => features.object_lock_worm,
    weight: 2,
    run: doObjectLockWormCheck,
  },
  {
    enabled: () => features.bucket_notifications,
    weight: 2,
    run: doBucketNotificationCheck,
  },
  {
    enabled: () => features.bucket_cors,
    weight: 2,
    run: doBucketCorsCheck,
  },
  {
    enabled: () => features.presigned_post,
    weight: 2,
    run: doPresignedPostCheck,
  },
  {
    enabled: () => features.multirange_and_cond_delete,
    weight: 2,
    run: doMultiRangeAndCondDeleteCheck,
  },
  {
    enabled: () => features.m12_streaming_io,
    weight: 2,
    run: doStreamingLargeObjectOracle,
  },
  {
    enabled: () => features.m12_jbod_fault_isolation,
    weight: 2,
    run: doJbodDriveFaultIsolationOracle,
  },
  {
    enabled: () => features.m12_kv_streaming_snapshots,
    weight: 2,
    run: doStreamingSnapshotAndKvListingOracle,
  },
];

let lastLeaderSeen: number | null = null;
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
        }
        lastLeaderSeen = hz.leaderId;
      }
    }
  }

  const pool: Array<() => Promise<void>> = [];
  for (const entry of weightedActions) {
    if (entry.enabled()) {
      for (let w = 0; w < entry.weight; w++) {
        pool.push(entry.run);
      }
    }
  }

  if (pool.length > 0) {
    await pool[savescum.randomInt(pool.length)]!();
  }

  await savescum.flush();
  await Bun.sleep(25);
}

console.log(`driver: completed ${round} distributed rounds cleanly`);
