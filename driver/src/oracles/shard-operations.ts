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
import {
  abortSignal,
  assertAllowedHttpStatus,
  httpStatusOf,
  isClockSkewError,
  rawHttpRequest,
  signedRawRequest,
  type RawHttpResult,
} from "../http-raw";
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

interface SplitWriteEvent {
  seq: number;
  invokeNs: number;
  completeNs: number;
  confirmed: boolean;
}

interface SplitReadEvent {
  nodeId: string;
  invokeNs: number;
  completeNs: number;
  observedSeq: number | null;
}

interface SeededSplitProbe {
  mutatedKey: string;
  initialWriteSequence: number;
  initialEtag: string;
  wroteMutatedKey: boolean;
  seedStartNs: number;
  seedDoneNs: number;
  untouchedCommittedKeys: Set<string>;
}

const HTTP_OK = 200;
const HTTP_NO_CONTENT = 204;
const HTTP_BAD_REQUEST = 400;
const HTTP_FORBIDDEN = 403;
const HTTP_NOT_FOUND = 404;
const HTTP_CONFLICT = 409;
const HTTP_SERVER_ERROR = 500;
const HTTP_SERVICE_UNAVAILABLE = 503;

const ADMIN_SHARDS_PATH = "/_admin/cluster/shards";
const MAX_SHARDS_FOR_ONLINE_SPLIT = 5;
const UNTOUCHED_SPLIT_PROBE_KEY_COUNT = 5;
const SPLIT_CONCURRENT_OVERWRITE_END = 4;
const SPLIT_CONCURRENT_READ_ITERATIONS = 5;
const SPLIT_CONCURRENT_LIST_ITERATIONS = 4;
const POST_SPLIT_ELECTION_RETRY_ATTEMPTS = 4;
const POST_SPLIT_ELECTION_RETRY_DELAY_MS = 180;
const MIN_NODES_FOR_SHARD_REBALANCE = 4;
const CAUSAL_CHAIN_KEY_COUNT = 8;
const CROSS_SHARD_LIST_ITERATIONS = 6;
const DELETE_BUCKET_RACE_KEY_COUNT = 6;
const ALL_SHARD_VERSIONING_PROBE_KEY_COUNT = 8;
const MIN_SHARDS_FOR_FANOUT_CHECK = 2;
const FANOUT_SEED_KEY_COUNT = 8;
const MIN_SEEDED_KEYS_FOR_FANOUT = 4;
const FANOUT_VERSIONING_PROBE_KEY_COUNT = 8;

let shardOpSeq = 0;
let crossShardListSeq = 0;
let rollbackBucketSeq = 0;
let configFanoutSeq = 0;

function isStrictlySortedUnique(keys: string[]): boolean {
  for (let i = 1; i < keys.length; i++) {
    if (keys[i - 1]! >= keys[i]!) {
      return false;
    }
  }
  return true;
}

function isValidVersionId(versionId: string | undefined): boolean {
  return typeof versionId === "string" && versionId.length > 0 && versionId !== "null";
}

async function postAdminShardAction(
  node: NodeTarget,
  payloadObject: Record<string, unknown>,
  timeoutMs: number
): Promise<RawHttpResult | null> {
  const payload = Buffer.from(JSON.stringify(payloadObject), "utf8");
  const headers = {
    ...buildSigV4Headers({
      method: "POST",
      path: ADMIN_SHARDS_PATH,
      hostHeader: node.hostHeader,
      body: payload,
      date: new Date(),
    }),
    "Content-Type": "application/json",
  };
  return rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "POST",
    target: ADMIN_SHARDS_PATH,
    headers,
    body: payload,
    timeoutMs,
  });
}

async function bestEffortDeleteVersionedBucket(
  node: NodeTarget,
  bucket: string
): Promise<void> {
  try {
    const listedVersions = await node.client.send(
      new ListObjectVersionsCommand({ Bucket: bucket }),
      { abortSignal: abortSignal(2000) }
    );
    for (const version of listedVersions.Versions ?? []) {
      if (version.Key) {
        await node.client.send(
          new DeleteObjectCommand({
            Bucket: bucket,
            Key: version.Key,
            VersionId: version.VersionId,
          }),
          { abortSignal: abortSignal(1500) }
        );
      }
    }
    for (const deleteMarker of listedVersions.DeleteMarkers ?? []) {
      if (deleteMarker.Key) {
        await node.client.send(
          new DeleteObjectCommand({
            Bucket: bucket,
            Key: deleteMarker.Key,
            VersionId: deleteMarker.VersionId,
          }),
          { abortSignal: abortSignal(1500) }
        );
      }
    }
    await node.client.send(new DeleteBucketCommand({ Bucket: bucket }), {
      abortSignal: abortSignal(2000),
    });
  } catch {
    return;
  }
}

export function validateShardCoverage(shards: ShardEntryJson[]): boolean {
  if (shards.length === 0) return false;
  const maxU64 = (1n << 64n) - 1n;
  let expect = 0n;
  const seen = new Set<number>();
  for (let i = 0; i < shards.length; i++) {
    const entry = shards[i]!;
    if (typeof entry.group_id !== "number" || seen.has(entry.group_id)) return false;
    seen.add(entry.group_id);
    if (typeof entry.start_hash !== "string" || typeof entry.end_hash !== "string") return false;
    let start: bigint;
    let end: bigint;
    try {
      start = BigInt(entry.start_hash);
      end = BigInt(entry.end_hash);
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

async function fetchAndValidateShardMap(
  node: NodeTarget
): Promise<{ epoch: number; shards: ShardEntryJson[] } | null> {
  const headers = buildSigV4Headers({
    method: "GET",
    path: ADMIN_SHARDS_PATH,
    hostHeader: node.hostHeader,
    date: new Date(),
  });
  const getResponse = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: ADMIN_SHARDS_PATH,
    headers,
    timeoutMs: 2500,
  });
  if (
    getResponse !== null &&
    getResponse.status !== HTTP_SERVICE_UNAVAILABLE &&
    getResponse.status !== HTTP_FORBIDDEN
  ) {
    const no5xx = getResponse.status < HTTP_SERVER_ERROR;
    assertAlways(
      "admin_shards_get_no_5xx",
      no5xx,
      undefined,
      oracleOpts(no5xx, () => ({
        expected: "HTTP < 500",
        actual: `HTTP ${getResponse.status}`,
        details: {
          node: node.nodeId,
          status: getResponse.status,
        },
      }))
    );
  }
  if (getResponse === null || getResponse.status !== HTTP_OK) {
    return null;
  }

  let parsed: ShardsResponseJson;
  try {
    parsed = JSON.parse(getResponse.body.toString("utf8")) as ShardsResponseJson;
    assertAlways("admin_shards_json_valid", true, undefined, oracleOpts(true, () => ({})));
  } catch {
    assertAlways(
      "admin_shards_json_valid",
      false,
      undefined,
      oracleOpts(false, () => ({
        expected: "valid JSON",
        actual: "malformed JSON",
        details: {
          node: node.nodeId,
          body: getResponse.body.toString("utf8").slice(0, 200),
        },
      }))
    );
    return null;
  }

  const shards = Array.isArray(parsed.shards) ? (parsed.shards as ShardEntryJson[]) : [];
  const epoch = typeof parsed.epoch === "number" ? parsed.epoch : 0;
  const coverageOk = epoch >= 1 && shards.length >= 1 && validateShardCoverage(shards);
  assertAlways(
    "shard_map_hash_coverage_exact",
    coverageOk,
    undefined,
    oracleOpts(coverageOk, () => ({
      details: {
        node: node.nodeId,
        epoch,
        shardCount: shards.length,
      },
    }))
  );
  if (!coverageOk) {
    return null;
  }
  markReachable("admin_shards_inspected");
  savescum.explore("shard_count", String(shards.length));
  savescum.maximize("shard_count", shards.length);
  return { epoch, shards };
}

async function seedSplitProbeKeys(
  node: NodeTarget,
  prefix: string,
  sequence: number
): Promise<SeededSplitProbe> {
  const mutatedKey = `${prefix}k0.txt`;
  const initialWriteSequence = sequence * 100 + 1;
  const initialBody = buildPayload(mutatedKey, initialWriteSequence, 4);
  const initialEtag = md5Etag(initialBody);
  let wroteMutatedKey = false;
  let seedDoneNs = 0;

  const untouchedCommittedKeys = new Set<string>();
  const seedStartNs = Bun.nanoseconds();
  try {
    await node.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: mutatedKey,
        Body: initialBody,
        ContentType: "text/plain",
      }),
      { abortSignal: abortSignal(2000) }
    );
    wroteMutatedKey = true;
    seedDoneNs = Bun.nanoseconds();
  } catch (err) {
    assertAllowedHttpStatus("PutObject(pre-split)", node, httpStatusOf(err), err);
  }

  await Promise.all(
    Array.from({ length: UNTOUCHED_SPLIT_PROBE_KEY_COUNT }, async (_, index) => {
      const untouchedKey = `${prefix}k${index + 1}.txt`;
      try {
        await node.client.send(
          new PutObjectCommand({
            Bucket: DATA_BUCKET,
            Key: untouchedKey,
            Body: buildPayload(untouchedKey, sequence * 100 + 10 + index, 3),
            ContentType: "text/plain",
          }),
          { abortSignal: abortSignal(2000) }
        );
        untouchedCommittedKeys.add(untouchedKey);
      } catch (err) {
        assertAllowedHttpStatus("PutObject(pre-split-untouched)", node, httpStatusOf(err), err);
      }
    })
  );

  return {
    mutatedKey,
    initialWriteSequence,
    initialEtag,
    wroteMutatedKey,
    seedStartNs,
    seedDoneNs,
    untouchedCommittedKeys,
  };
}

async function runOverlappingPeerShardSplit(
  primaryNode: NodeTarget,
  primaryGroupId: number,
  shards: ShardEntryJson[]
): Promise<RawHttpResult | null> {
  const otherShards = shards.filter((entry) => entry.group_id !== primaryGroupId);
  const shouldOverlapSplit =
    otherShards.length > 0 &&
    shards.length + 1 < MAX_SHARDS_FOR_ONLINE_SPLIT &&
    savescum.randomInt(2) === 0;
  if (!shouldOverlapSplit) {
    return null;
  }

  const otherGroupId = otherShards[savescum.randomInt(otherShards.length)]!.group_id as number;
  const peerNode = pickNode(primaryNode.index);
  const overlapResponse = await postAdminShardAction(
    peerNode,
    { action: "split", group_id: otherGroupId },
    4000
  );
  if (overlapResponse !== null && overlapResponse.status === HTTP_OK) {
    try {
      const after = JSON.parse(overlapResponse.body.toString("utf8")) as ShardsResponseJson;
      assertAlways("shard_overlap_split_json_valid", true, undefined, oracleOpts(true, () => ({})));
      const afterShards = Array.isArray(after.shards) ? (after.shards as ShardEntryJson[]) : [];
      const coverageValid = validateShardCoverage(afterShards);
      assertAlways(
        "shard_overlap_split_coverage_valid",
        coverageValid,
        undefined,
        oracleOpts(coverageValid, () => ({
          details: {
            node: peerNode.nodeId,
            otherGid: otherGroupId,
            afterShards,
          },
        }))
      );
      markReachable("shard_overlap_split_committed");
    } catch {
      assertAlways(
        "shard_overlap_split_json_valid",
        false,
        undefined,
        oracleOpts(false, () => ({
          expected: "valid JSON",
          actual: "malformed JSON",
          details: { node: peerNode.nodeId },
        }))
      );
    }
  }
  return overlapResponse;
}

async function raceExplicitDenyPolicyAgainstSplit(
  node: NodeTarget,
  sequence: number
): Promise<void> {
  const policyBucket = `sanguine-split-pol-${sequence}`;
  const policyKey = `secret-${sequence}.txt`;
  try {
    const createHeaders = buildSigV4Headers({
      method: "PUT",
      path: `/${policyBucket}`,
      hostHeader: node.hostHeader,
      date: new Date(),
    });
    const createResponse = await rawHttpRequest({
      host: node.host,
      port: node.port,
      method: "PUT",
      target: `/${policyBucket}`,
      headers: createHeaders,
      timeoutMs: 2500,
    });
    if (
      createResponse === null ||
      (createResponse.status !== HTTP_OK && createResponse.status !== HTTP_CONFLICT)
    ) {
      return;
    }

    const putBody = Buffer.from(`deny-check-${sequence}`, "utf8");
    const putHeaders = buildSigV4Headers({
      method: "PUT",
      path: `/${policyBucket}/${policyKey}`,
      hostHeader: node.hostHeader,
      body: putBody,
      date: new Date(),
    });
    const putResponse = await rawHttpRequest({
      host: node.host,
      port: node.port,
      method: "PUT",
      target: `/${policyBucket}/${policyKey}`,
      headers: putHeaders,
      body: putBody,
      timeoutMs: 2500,
    });
    if (putResponse === null || putResponse.status !== HTTP_OK) {
      return;
    }

    const policyBody = Buffer.from(
      JSON.stringify({
        Version: "2012-10-17",
        Statement: [
          {
            Sid: "AllowAll",
            Effect: "Allow",
            Principal: "*",
            Action: "s3:GetObject",
            Resource: `arn:aws:s3:::${policyBucket}/*`,
          },
          {
            Sid: "DenyKey",
            Effect: "Deny",
            Principal: "*",
            Action: "s3:GetObject",
            Resource: `arn:aws:s3:::${policyBucket}/${policyKey}`,
          },
        ],
      }),
      "utf8"
    );
    const policyNode = pickNode(node.index);
    const policyHeaders = buildSigV4Headers({
      method: "PUT",
      path: `/${policyBucket}`,
      query: "policy=",
      hostHeader: policyNode.hostHeader,
      body: policyBody,
      date: new Date(),
    });
    const putPolicyResponse = await rawHttpRequest({
      host: policyNode.host,
      port: policyNode.port,
      method: "PUT",
      target: `/${policyBucket}?policy=`,
      headers: policyHeaders,
      body: policyBody,
      timeoutMs: 3000,
    });
    if (putPolicyResponse !== null && putPolicyResponse.status === HTTP_NO_CONTENT) {
      const checkNode = pickNode(policyNode.index);
      const anonymousRead = await rawHttpRequest({
        host: checkNode.host,
        port: checkNode.port,
        method: "GET",
        target: `/${policyBucket}/${policyKey}`,
        headers: { Host: checkNode.hostHeader },
        timeoutMs: 2500,
      });
      if (anonymousRead !== null) {
        assertAllowedHttpStatus(
          "GetObject(split-policy-anon)",
          checkNode,
          anonymousRead.status,
          anonymousRead.body.toString("utf8")
        );
        if (anonymousRead.status !== HTTP_SERVICE_UNAVAILABLE) {
          const denied = anonymousRead.status === HTTP_FORBIDDEN;
          assertAlways(
            "s3_split_concurrent_policy_deny_enforced",
            denied,
            undefined,
            oracleOpts(denied, () => ({
              details: {
                node: checkNode.nodeId,
                polBucket: policyBucket,
                polKey: policyKey,
                status: anonymousRead.status,
              },
            }))
          );
          if (denied) markReachable("s3_split_concurrent_policy_deny_403");
        }
      }
    }
  } catch {
    return;
  }
}

async function runSplitConcurrentWrites(
  pool: NodeTarget[],
  fallbackNode: NodeTarget,
  mutatedKey: string,
  sequence: number,
  wroteMutatedKey: boolean,
  splitWrites: SplitWriteEvent[]
): Promise<void> {
  if (!wroteMutatedKey) return;
  for (let writeStep = 2; writeStep <= SPLIT_CONCURRENT_OVERWRITE_END; writeStep++) {
    const writerNode = pool[(writeStep + sequence) % pool.length] ?? fallbackNode;
    const writeSequence = sequence * 100 + writeStep;
    const writeBody = buildPayload(mutatedKey, writeSequence, 4 + writeStep);
    const writeEtag = md5Etag(writeBody);
    const invokeNs = Bun.nanoseconds();
    try {
      const putResult = await writerNode.client.send(
        new PutObjectCommand({ Bucket: DATA_BUCKET, Key: mutatedKey, Body: writeBody }),
        { abortSignal: abortSignal(2000) }
      );
      const completeNs = Bun.nanoseconds();
      const etagMatches = putResult.ETag === writeEtag;
      assertAlways(
        "s3_split_concurrent_put_etag",
        etagMatches,
        undefined,
        oracleOpts(etagMatches, () => ({
          details: {
            node: writerNode.nodeId,
            key: mutatedKey,
            got: putResult.ETag,
            expected: writeEtag,
          },
        }))
      );
      splitWrites.push({ seq: writeSequence, invokeNs, completeNs, confirmed: true });
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("PutObject(split-conc)", writerNode, status, err);
      if (status === undefined || status >= HTTP_SERVER_ERROR) {
        splitWrites.push({
          seq: writeSequence,
          invokeNs,
          completeNs: Bun.nanoseconds(),
          confirmed: false,
        });
      }
    }
  }
}

function runSplitConcurrentReads(
  readerNodes: NodeTarget[],
  mutatedKey: string,
  wroteMutatedKey: boolean,
  splitReads: SplitReadEvent[]
): Promise<void>[] {
  return readerNodes.map(async (readerNode) => {
    if (!wroteMutatedKey) return;
    for (let iteration = 0; iteration < SPLIT_CONCURRENT_READ_ITERATIONS; iteration++) {
      const invokeNs = Bun.nanoseconds();
      try {
        const getResult = await readerNode.client.send(
          new GetObjectCommand({ Bucket: DATA_BUCKET, Key: mutatedKey }),
          { abortSignal: abortSignal(2000) }
        );
        const body = (await getResult.Body?.transformToString()) ?? "";
        const completeNs = Bun.nanoseconds();
        const framed = verifyPayloadFraming(body, mutatedKey) && getResult.ETag === md5Etag(body);
        assertAlways(
          "s3_split_concurrent_no_torn_read",
          framed,
          undefined,
          oracleOpts(framed, () => ({
            details: {
              node: readerNode.nodeId,
              key: mutatedKey,
              gotEtag: getResult.ETag,
            },
          }))
        );
        const observedSeq = Number(body.split("|")[2] ?? "-1");
        splitReads.push({
          nodeId: readerNode.nodeId,
          invokeNs,
          completeNs,
          observedSeq,
        });
      } catch (err) {
        const status = httpStatusOf(err);
        assertAllowedHttpStatus("GetObject(split-conc)", readerNode, status, err);
        if (status === HTTP_NOT_FOUND) {
          splitReads.push({
            nodeId: readerNode.nodeId,
            invokeNs,
            completeNs: Bun.nanoseconds(),
            observedSeq: null,
          });
        }
      }
    }
  });
}

async function runSplitConcurrentListChecks(
  node: NodeTarget,
  prefix: string,
  untouchedCommittedKeys: Set<string>
): Promise<void> {
  const lister = pickNode(node.index);
  for (let iteration = 0; iteration < SPLIT_CONCURRENT_LIST_ITERATIONS; iteration++) {
    try {
      const listResponse = await lister.client.send(
        new ListObjectsV2Command({ Bucket: DATA_BUCKET, Prefix: prefix }),
        { abortSignal: abortSignal(2500) }
      );
      const keys = (listResponse.Contents ?? []).map((entry) => entry.Key ?? "");
      const strictlySorted = isStrictlySortedUnique(keys);
      assertAlways(
        "s3_split_concurrent_list_no_duplicates",
        strictlySorted,
        undefined,
        oracleOpts(strictlySorted, () => ({
          details: {
            node: lister.nodeId,
            prefix,
            keys,
          },
        }))
      );
      if (untouchedCommittedKeys.size > 0) {
        const keySet = new Set(keys);
        const missing = Array.from(untouchedCommittedKeys).filter((key) => !keySet.has(key));
        const allPresent = missing.length === 0;
        assertAlways(
          "s3_split_concurrent_list_untouched_present",
          allPresent,
          undefined,
          oracleOpts(allPresent, () => ({
            details: {
              node: lister.nodeId,
              prefix,
              missing,
              gotKeys: keys,
            },
          }))
        );
      }
      if (strictlySorted && untouchedCommittedKeys.size > 0) {
        markReachable("s3_split_concurrent_list_ok");
      }
    } catch (err) {
      assertAllowedHttpStatus("ListObjectsV2(split-conc)", lister, httpStatusOf(err), err);
    }
  }
}

function assertSplitReadLinearizability(
  mutatedKey: string,
  seedDoneNs: number,
  splitWrites: SplitWriteEvent[],
  splitReads: SplitReadEvent[]
): void {
  const writeBySequence = new Map(splitWrites.map((write) => [write.seq, write]));
  for (const read of splitReads) {
    if (read.observedSeq === null) {
      if (seedDoneNs < read.invokeNs) {
        assertAlways(
          "s3_split_concurrent_lin_get",
          false,
          undefined,
          oracleOpts(false, () => ({
            details: {
              key: mutatedKey,
              node: read.nodeId,
              reason: "Concurrent read during SplitShard returned 404 for committed key",
            },
          }))
        );
      }
      continue;
    }

    const observedWrite = writeBySequence.get(read.observedSeq);
    if (!observedWrite) {
      assertAlways(
        "s3_split_concurrent_lin_get",
        false,
        undefined,
        oracleOpts(false, () => ({
          details: {
            key: mutatedKey,
            node: read.nodeId,
            observedSeq: read.observedSeq,
            reason: "Concurrent read during SplitShard observed unknown sequence",
          },
        }))
      );
      continue;
    }

    const superseded =
      observedWrite.confirmed &&
      splitWrites.some(
        (laterWrite) =>
          laterWrite.confirmed &&
          laterWrite.seq !== observedWrite.seq &&
          laterWrite.invokeNs > observedWrite.completeNs &&
          laterWrite.completeNs < read.invokeNs
      );
    const linearizable = !superseded;
    assertAlways(
      "s3_split_concurrent_lin_get",
      linearizable,
      undefined,
      oracleOpts(linearizable, () => ({
        details: {
          key: mutatedKey,
          node: read.nodeId,
          observedSeq: read.observedSeq,
          obsW: observedWrite,
          readInvokeNs: read.invokeNs,
          reason: superseded ? "Stale read during SplitShard (fast-read race window!)" : "ok",
        },
      }))
    );
  }
}

function verifySplitResponseResult(
  node: NodeTarget,
  groupId: number,
  beforeEpoch: number,
  beforeShardCount: number,
  splitResponse: RawHttpResult | null
): void {
  if (
    splitResponse !== null &&
    splitResponse.status !== HTTP_CONFLICT &&
    splitResponse.status !== HTTP_SERVICE_UNAVAILABLE &&
    splitResponse.status !== HTTP_FORBIDDEN
  ) {
    const no5xx = splitResponse.status < HTTP_SERVER_ERROR;
    assertAlways(
      "admin_shards_split_no_5xx",
      no5xx,
      undefined,
      oracleOpts(no5xx, () => ({
        expected: "HTTP < 500",
        actual: `HTTP ${splitResponse.status}`,
        details: {
          node: node.nodeId,
          gid: groupId,
          status: splitResponse.status,
        },
      }))
    );
  }

  if (splitResponse !== null && splitResponse.status === HTTP_OK) {
    try {
      const after = JSON.parse(splitResponse.body.toString("utf8")) as ShardsResponseJson;
      const afterShards = Array.isArray(after.shards) ? (after.shards as ShardEntryJson[]) : [];
      const afterEpoch = typeof after.epoch === "number" ? after.epoch : 0;
      const splitOk =
        afterEpoch > beforeEpoch &&
        afterShards.length > beforeShardCount &&
        validateShardCoverage(afterShards);
      assertAlways(
        "shard_split_result_valid",
        splitOk,
        undefined,
        oracleOpts(splitOk, () => ({
          details: {
            node: node.nodeId,
            gid: groupId,
            beforeEpoch,
            afterEpoch,
            beforeCount: beforeShardCount,
            afterCount: afterShards.length,
          },
        }))
      );
      if (splitOk) {
        markReachable("multi_raft_shard_split_committed");
      }
    } catch {
      assertAlways(
        "shard_split_result_valid",
        false,
        undefined,
        oracleOpts(false, () => ({
          details: {
            node: node.nodeId,
            body: splitResponse.body.toString("utf8").slice(0, 200),
          },
        }))
      );
    }
  }
}

async function verifyPostSplitReadability(
  reader: NodeTarget,
  mutatedKey: string,
  initialEtag: string,
  wroteMutatedKey: boolean,
  splitWrites: SplitWriteEvent[]
): Promise<void> {
  try {
    const gotSentinel = await reader.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: SENTINEL_KEY }),
      { abortSignal: abortSignal(2500) }
    );
    assertAlways("s3_post_split_sentinel_durable", true, undefined, oracleOpts(true, () => ({})));
    const sentinelText = (await gotSentinel.Body?.transformToString()) ?? "";
    const sentinelIntact = sentinelText === SENTINEL_BODY;
    assertAlways(
      "s3_post_split_sentinel_intact",
      sentinelIntact,
      undefined,
      oracleOpts(sentinelIntact, () => ({
        details: {
          node: reader.nodeId,
          got: sentinelText,
        },
      }))
    );
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(post-split-sentinel)", reader, status, err);
    if (status === HTTP_NOT_FOUND) {
      assertAlways(
        "s3_post_split_sentinel_durable",
        false,
        undefined,
        oracleOpts(false, () => ({
          expected: "HTTP 200",
          actual: "HTTP 404",
          details: {
            node: reader.nodeId,
          },
        }))
      );
    }
  }

  if (!wroteMutatedKey) return;

  const validSequences = new Set(splitWrites.map((write) => write.seq));
  try {
    const gotMutated = await reader.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: mutatedKey }),
      { abortSignal: abortSignal(2500) }
    );
    assertAlways("s3_post_split_object_durable", true, undefined, oracleOpts(true, () => ({})));
    const body = (await gotMutated.Body?.transformToString()) ?? "";
    const observedSequence = Number(body.split("|")[2] ?? "-1");
    const intact =
      verifyPayloadFraming(body, mutatedKey) &&
      gotMutated.ETag === md5Etag(body) &&
      validSequences.has(observedSequence);
    assertAlways(
      "s3_post_split_object_intact",
      intact,
      undefined,
      oracleOpts(intact, () => ({
        details: {
          node: reader.nodeId,
          key: mutatedKey,
          obsSeq: observedSequence,
          gotEtag: gotMutated.ETag,
          preEtag: initialEtag,
        },
      }))
    );
    if (intact) {
      markReachable("s3_post_split_linearizable_read");
    }
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(post-split)", reader, status, err);
    if (status === HTTP_NOT_FOUND) {
      assertAlways(
        "s3_post_split_object_durable",
        false,
        undefined,
        oracleOpts(false, () => ({
          expected: "HTTP 200",
          actual: "HTTP 404",
          details: {
            node: reader.nodeId,
            key: mutatedKey,
          },
        }))
      );
    }
  }
}

async function verifyPostSplitListWithElectionRetry(
  reader: NodeTarget,
  prefix: string,
  mutatedKey: string,
  wroteMutatedKey: boolean
): Promise<void> {
  for (let attempt = 0; attempt < POST_SPLIT_ELECTION_RETRY_ATTEMPTS; attempt++) {
    try {
      const listResponse = await reader.client.send(
        new ListObjectsV2Command({ Bucket: DATA_BUCKET, Prefix: prefix }),
        { abortSignal: abortSignal(2500) }
      );
      if (wroteMutatedKey) {
        const found = (listResponse.Contents ?? []).some((entry) => entry.Key === mutatedKey);
        assertAlways(
          "s3_post_split_list_contains_key",
          found,
          undefined,
          oracleOpts(found, () => ({
            details: {
              node: reader.nodeId,
              key: mutatedKey,
              keys: (listResponse.Contents ?? []).map((entry) => entry.Key),
            },
          }))
        );
      }
      break;
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("ListObjectsV2(post-split)", reader, status, err);
      if (
        status === HTTP_SERVICE_UNAVAILABLE &&
        attempt + 1 < POST_SPLIT_ELECTION_RETRY_ATTEMPTS
      ) {
        await Bun.sleep(POST_SPLIT_ELECTION_RETRY_DELAY_MS);
        continue;
      }
      break;
    }
  }
}

async function exerciseOnlineShardSplit(
  node: NodeTarget,
  shards: ShardEntryJson[],
  epoch: number
): Promise<void> {
  const chosenShard = shards[savescum.randomInt(shards.length)]!;
  const groupId = chosenShard.group_id as number;
  const splitLeaderId = typeof chosenShard.leader_id === "number" ? chosenShard.leader_id : null;
  const sequence = ++shardOpSeq;
  const prefix = `split-probe/s${sequence}-`;

  const seeded = await seedSplitProbeKeys(node, prefix, sequence);
  const splitWrites: SplitWriteEvent[] = seeded.wroteMutatedKey
    ? [
        {
          seq: seeded.initialWriteSequence,
          invokeNs: seeded.seedStartNs,
          completeNs: seeded.seedDoneNs,
          confirmed: true,
        },
      ]
    : [];
  const splitReads: SplitReadEvent[] = [];
  const pool = activeNodes();
  const splitLeaderNode =
    (splitLeaderId !== null ? nodes.find((candidate) => candidate.index === splitLeaderId) : undefined) ??
    pickNode();

  const splitTask = postAdminShardAction(node, { action: "split", group_id: groupId }, 4000);
  const overlapSplitTask = runOverlappingPeerShardSplit(node, groupId, shards);
  const policyRaceTask = raceExplicitDenyPolicyAgainstSplit(node, sequence);
  const mutatingWriterTask = runSplitConcurrentWrites(
    pool,
    node,
    seeded.mutatedKey,
    sequence,
    seeded.wroteMutatedKey,
    splitWrites
  );
  const concurrentReaderTasks = runSplitConcurrentReads(
    [splitLeaderNode, pickNode(splitLeaderNode.index)],
    seeded.mutatedKey,
    seeded.wroteMutatedKey,
    splitReads
  );
  const concurrentListTask = runSplitConcurrentListChecks(
    node,
    prefix,
    seeded.untouchedCommittedKeys
  );

  const [splitResponse] = await Promise.all([
    splitTask,
    overlapSplitTask,
    policyRaceTask,
    mutatingWriterTask,
    ...concurrentReaderTasks,
    concurrentListTask,
  ]);

  if (seeded.wroteMutatedKey && splitReads.length > 0) {
    assertSplitReadLinearizability(seeded.mutatedKey, seeded.seedDoneNs, splitWrites, splitReads);
  }

  verifySplitResponseResult(node, groupId, epoch, shards.length, splitResponse);

  const reader = pickNode(node.index);
  await verifyPostSplitReadability(
    reader,
    seeded.mutatedKey,
    seeded.initialEtag,
    seeded.wroteMutatedKey,
    splitWrites
  );
  await verifyPostSplitListWithElectionRetry(
    reader,
    prefix,
    seeded.mutatedKey,
    seeded.wroteMutatedKey
  );
}

async function exerciseShardVoterRebalance(
  node: NodeTarget,
  childShards: ShardEntryJson[]
): Promise<void> {
  const chosenShard = childShards[savescum.randomInt(childShards.length)]!;
  const groupId = chosenShard.group_id as number;
  const allNodeIds = nodes.map((entry) => entry.index);
  const dropIndex = savescum.randomInt(allNodeIds.length);
  const targetVoters = allNodeIds.filter((_, index) => index !== dropIndex);
  const rebalanceResponse = await postAdminShardAction(
    node,
    { action: "rebalance", group_id: groupId, voters: targetVoters },
    3500
  );
  if (rebalanceResponse !== null && rebalanceResponse.status === HTTP_OK) {
    markReachable("multi_raft_shard_rebalance_committed");
  }
}

async function exerciseShardLeaderTransfer(
  node: NodeTarget,
  shards: ShardEntryJson[]
): Promise<void> {
  const chosenShard = shards[savescum.randomInt(shards.length)]!;
  const groupId = chosenShard.group_id as number;
  const currentLeader = typeof chosenShard.leader_id === "number" ? chosenShard.leader_id : null;
  const shardVoters: number[] = Array.isArray(chosenShard.voters)
    ? chosenShard.voters.filter((voter): voter is number => typeof voter === "number")
    : [...activeVoterIds];
  const candidates = shardVoters.filter((voter) => voter !== currentLeader);
  if (candidates.length === 0) return;

  const targetId = candidates[savescum.randomInt(candidates.length)]!;
  const transferResponse = await postAdminShardAction(
    node,
    { action: "transfer_leader", group_id: groupId, target_raft_id: targetId },
    3500
  );
  if (
    transferResponse !== null &&
    transferResponse.status !== HTTP_BAD_REQUEST &&
    transferResponse.status !== HTTP_CONFLICT &&
    transferResponse.status !== HTTP_SERVICE_UNAVAILABLE &&
    transferResponse.status !== HTTP_FORBIDDEN
  ) {
    const no5xx = transferResponse.status < HTTP_SERVER_ERROR;
    assertAlways(
      "admin_shards_transfer_no_5xx",
      no5xx,
      undefined,
      oracleOpts(no5xx, () => ({
        expected: "HTTP < 500",
        actual: `HTTP ${transferResponse.status}`,
        details: {
          node: node.nodeId,
          gid: groupId,
          targetId,
          status: transferResponse.status,
        },
      }))
    );
  }
  if (transferResponse === null || transferResponse.status !== HTTP_OK) {
    return;
  }

  markReachable("raft_leader_transfer_ok");
  const reader = nodes.find((candidate) => candidate.index === targetId) ?? pickNode();
  try {
    const got = await reader.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: SENTINEL_KEY }),
      { abortSignal: abortSignal(2000) }
    );
    assertAlways("s3_post_transfer_sentinel_durable", true, undefined, oracleOpts(true, () => ({})));
    const sentinelText = (await got.Body?.transformToString()) ?? "";
    const sentinelIntact = sentinelText === SENTINEL_BODY;
    assertAlways(
      "s3_post_transfer_sentinel_intact",
      sentinelIntact,
      undefined,
      oracleOpts(sentinelIntact, () => ({
        details: {
          node: reader.nodeId,
          gid: groupId,
          targetId,
          got: sentinelText,
        },
      }))
    );
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(post-transfer)", reader, status, err);
    if (status === HTTP_NOT_FOUND) {
      assertAlways(
        "s3_post_transfer_sentinel_durable",
        false,
        undefined,
        oracleOpts(false, () => ({
          expected: "HTTP 200",
          actual: "HTTP 404",
          details: {
            node: reader.nodeId,
            gid: groupId,
          },
        }))
      );
    }
  }
}

export async function checkShardSplitAndTransfer(node: NodeTarget): Promise<void> {
  const shardMap = await fetchAndValidateShardMap(node);
  if (shardMap === null) {
    return;
  }

  const { epoch, shards } = shardMap;
  const shouldSplit = shards.length < MAX_SHARDS_FOR_ONLINE_SPLIT && savescum.randomInt(2) === 0;
  if (shouldSplit) {
    await exerciseOnlineShardSplit(node, shards, epoch);
    return;
  }

  const childShards = shards.filter((entry) => typeof entry.group_id === "number" && entry.group_id > 0);
  if (
    childShards.length > 0 &&
    nodes.length >= MIN_NODES_FOR_SHARD_REBALANCE &&
    savescum.randomInt(2) === 0
  ) {
    await exerciseShardVoterRebalance(node, childShards);
    return;
  }

  await exerciseShardLeaderTransfer(node, shards);
}

function findCausalSnapshotViolation(
  keys: string[],
  observedKeys: string[],
  indicesCommittedBeforeInvocation: number[][]
): { seenKey: string; missingEarlierKey: string } | null {
  const presentSet = new Set(observedKeys);
  for (let laterIndex = 0; laterIndex < keys.length; laterIndex++) {
    if (!presentSet.has(keys[laterIndex]!)) continue;
    for (const earlierIndex of indicesCommittedBeforeInvocation[laterIndex]!) {
      if (!presentSet.has(keys[earlierIndex]!)) {
        return {
          seenKey: keys[laterIndex]!,
          missingEarlierKey: keys[earlierIndex]!,
        };
      }
    }
  }
  return null;
}

export async function doCrossShardListSnapshotCheck(): Promise<void> {
  crossShardListSeq += 1;
  const sequence = crossShardListSeq;
  const prefix = `xlist-${sequence}/`;
  const keys = Array.from({ length: CAUSAL_CHAIN_KEY_COUNT }, (_, i) => `${prefix}item-${i}.txt`);

  const indicesCommittedBeforeInvocation: number[][] = Array.from(
    { length: CAUSAL_CHAIN_KEY_COUNT },
    () => []
  );
  const confirmedKeyIndices: number[] = [];

  const sequentialCausalWriterTask = (async () => {
    const pool = activeNodes();
    for (let keyIndex = 0; keyIndex < CAUSAL_CHAIN_KEY_COUNT; keyIndex++) {
      indicesCommittedBeforeInvocation[keyIndex] = [...confirmedKeyIndices];
      const writerNode = pool[(keyIndex + sequence) % pool.length] ?? pickNode();
      const key = keys[keyIndex]!;
      try {
        await writerNode.client.send(
          new PutObjectCommand({
            Bucket: DATA_BUCKET,
            Key: key,
            Body: `xlist-val-${sequence}-${keyIndex}`,
            ContentType: "text/plain",
          }),
          { abortSignal: abortSignal(2000) }
        );
        confirmedKeyIndices.push(keyIndex);
      } catch (err) {
        assertAllowedHttpStatus("PutObject(xlist)", writerNode, httpStatusOf(err), err);
        break;
      }
    }
  })();

  const listerNodes = [pickNode(), pickNode()];
  const listerTasks = listerNodes.map(async (listerNode) => {
    for (let iteration = 0; iteration < CROSS_SHARD_LIST_ITERATIONS; iteration++) {
      try {
        const listResponse = await listerNode.client.send(
          new ListObjectsV2Command({ Bucket: DATA_BUCKET, Prefix: prefix, MaxKeys: 100 }),
          { abortSignal: abortSignal(2500) }
        );
        const gotKeys = (listResponse.Contents ?? []).map((entry) => entry.Key ?? "");
        const strictlySorted = isStrictlySortedUnique(gotKeys);
        assertAlways(
          "s3_cross_shard_list_no_duplicates",
          strictlySorted,
          undefined,
          oracleOpts(strictlySorted, () => ({
            details: {
              node: listerNode.nodeId,
              prefix,
              gotKeys,
            },
          }))
        );

        const causalViolation = findCausalSnapshotViolation(
          keys,
          gotKeys,
          indicesCommittedBeforeInvocation
        );
        const snapshotConsistent = causalViolation === null;
        assertAlways(
          "s3_cross_shard_list_causal_snapshot",
          snapshotConsistent,
          undefined,
          oracleOpts(snapshotConsistent, () => ({
            details: {
              node: listerNode.nodeId,
              prefix,
              gotKeys,
              causalViolation,
            },
          }))
        );
        if (
          gotKeys.length >= 2 &&
          gotKeys.length < CAUSAL_CHAIN_KEY_COUNT &&
          snapshotConsistent
        ) {
          markReachable("s3_cross_shard_list_mid_write_consistent");
        }
      } catch (err) {
        assertAllowedHttpStatus("ListObjectsV2(xlist)", listerNode, httpStatusOf(err), err);
      }
    }
  });

  await Promise.all([sequentialCausalWriterTask, ...listerTasks]);
}

async function createVersionedCorsBucket(node: NodeTarget, bucket: string): Promise<boolean> {
  try {
    await node.client.send(new CreateBucketCommand({ Bucket: bucket }), {
      abortSignal: abortSignal(2000),
    });
    await node.client.send(
      new PutBucketVersioningCommand({
        Bucket: bucket,
        VersioningConfiguration: { Status: "Enabled" },
      }),
      { abortSignal: abortSignal(2000) }
    );
    await node.client.send(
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
    return true;
  } catch (err) {
    assertAllowedHttpStatus("Setup(rb-bucket)", node, httpStatusOf(err), err);
    return false;
  }
}

async function raceDeleteBucketAgainstConcurrentPuts(
  primaryNode: NodeTarget,
  peerNode: NodeTarget,
  bucket: string
): Promise<{
  deleteSucceeded: boolean;
  deleteStatus: number | undefined;
  succeededPutCount: number;
}> {
  const raceKeys = Array.from({ length: DELETE_BUCKET_RACE_KEY_COUNT }, (_, i) => `race-${i}.txt`);
  let deleteStatus: number | undefined = undefined;
  let deleteSucceeded = false;

  const deleteTask = (async () => {
    try {
      await peerNode.client.send(new DeleteBucketCommand({ Bucket: bucket }), {
        abortSignal: abortSignal(2500),
      });
      deleteStatus = HTTP_NO_CONTENT;
      deleteSucceeded = true;
    } catch (err) {
      deleteStatus = httpStatusOf(err);
      assertAllowedHttpStatus("DeleteBucket(rb-race)", peerNode, deleteStatus, err);
    }
  })();

  const putTasks = raceKeys.map(async (key, index) => {
    const target = index % 2 === 0 ? primaryNode : peerNode;
    try {
      const response = await target.client.send(
        new PutObjectCommand({ Bucket: bucket, Key: key, Body: `rb-payload-${index}` }),
        { abortSignal: abortSignal(2000) }
      );
      return { ok: true as const, key, versionId: response.VersionId ?? null };
    } catch (err) {
      assertAllowedHttpStatus("PutObject(rb-race)", target, httpStatusOf(err), err);
      return { ok: false as const, key, versionId: null };
    }
  });

  const [, ...putResults] = await Promise.all([deleteTask, ...putTasks]);
  return {
    deleteSucceeded,
    deleteStatus,
    succeededPutCount: putResults.filter((result) => result.ok).length,
  };
}

async function verifyRolledBackBucketMetadataIntact(
  primaryNode: NodeTarget,
  peerNode: NodeTarget,
  bucket: string,
  rollbackSequence: number,
  deleteStatus: number | undefined
): Promise<void> {
  if (deleteStatus === HTTP_CONFLICT) {
    markReachable("s3_delete_bucket_rollback_race_409");
  }

  try {
    const versioning = await primaryNode.client.send(
      new GetBucketVersioningCommand({ Bucket: bucket }),
      { abortSignal: abortSignal(2000) }
    );
    const versioningEnabled = versioning.Status === "Enabled";
    assertAlways(
      "s3_delete_bucket_rollback_preserves_versioning",
      versioningEnabled,
      undefined,
      oracleOpts(versioningEnabled, () => ({
        details: {
          node: primaryNode.nodeId,
          bucket,
          deleteStatus,
          gotStatus: versioning.Status ?? null,
        },
      }))
    );
  } catch (err) {
    assertAllowedHttpStatus("GetBucketVersioning(rb-verify)", primaryNode, httpStatusOf(err), err);
  }

  try {
    const cors = await peerNode.client.send(new GetBucketCorsCommand({ Bucket: bucket }), {
      abortSignal: abortSignal(2000),
    });
    const hasRule = (cors.CORSRules ?? []).some((rule) =>
      (rule.AllowedOrigins ?? []).includes("https://rollback-check.example")
    );
    assertAlways(
      "s3_delete_bucket_rollback_preserves_cors",
      hasRule,
      undefined,
      oracleOpts(hasRule, () => ({
        details: {
          node: peerNode.nodeId,
          bucket,
          deleteStatus,
          rules: cors.CORSRules ?? [],
        },
      }))
    );
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("GetBucketCors(rb-verify)", peerNode, status, err);
    if (status === HTTP_NOT_FOUND && !isClockSkewError(err)) {
      assertAlways(
        "s3_delete_bucket_rollback_preserves_cors",
        false,
        undefined,
        oracleOpts(false, () => ({
          details: {
            node: peerNode.nodeId,
            bucket,
            deleteStatus,
            reason: "Bucket CORS lost (404) after failed DeleteBucket rollback",
          },
        }))
      );
    }
  }

  const probeKeys = Array.from(
    { length: ALL_SHARD_VERSIONING_PROBE_KEY_COUNT },
    (_, i) => `probe-shard-${rollbackSequence}-${i}.txt`
  );
  const probeResults = await Promise.all(
    probeKeys.map(async (probeKey, index) => {
      const target = nodes[index % nodes.length] ?? primaryNode;
      try {
        const putResult = await target.client.send(
          new PutObjectCommand({ Bucket: bucket, Key: probeKey, Body: `probe-${index}` }),
          { abortSignal: abortSignal(2000) }
        );
        const hasVersionId = isValidVersionId(putResult.VersionId);
        assertAlways(
          "s3_delete_bucket_rollback_shard_versioning_intact",
          hasVersionId,
          undefined,
          oracleOpts(hasVersionId, () => ({
            details: {
              node: target.nodeId,
              bucket,
              key: probeKey,
              deleteStatus,
              versionId: putResult.VersionId ?? null,
            },
          }))
        );
        return hasVersionId;
      } catch (err) {
        assertAllowedHttpStatus("PutObject(rb-probe)", target, httpStatusOf(err), err);
        return null;
      }
    })
  );
  if (probeResults.some((result) => result === true)) {
    markReachable("s3_delete_bucket_rollback_verified");
  }
}

export async function doDeleteBucketRollbackMetadataCheck(): Promise<void> {
  rollbackBucketSeq += 1;
  const rollbackSequence = rollbackBucketSeq;
  const bucket = `sanguine-rb-${rollbackSequence}`;
  const primaryNode = pickNode();
  const peerNode = pickNode(primaryNode.index);

  if (!(await createVersionedCorsBucket(primaryNode, bucket))) {
    return;
  }

  const raceResult = await raceDeleteBucketAgainstConcurrentPuts(primaryNode, peerNode, bucket);
  if (!raceResult.deleteSucceeded && raceResult.succeededPutCount > 0) {
    await verifyRolledBackBucketMetadataIntact(
      primaryNode,
      peerNode,
      bucket,
      rollbackSequence,
      raceResult.deleteStatus
    );
  }

  await bestEffortDeleteVersionedBucket(primaryNode, bucket);
}

async function fetchCurrentShardCount(node: NodeTarget): Promise<number | null> {
  const shardResponse = await signedRawRequest({
    node,
    method: "GET",
    path: ADMIN_SHARDS_PATH,
    timeoutMs: 2000,
  });
  if (shardResponse === null || shardResponse.status !== HTTP_OK) {
    return null;
  }
  try {
    const parsed = JSON.parse(shardResponse.body.toString("utf8")) as ShardsResponseJson;
    const shardList = Array.isArray(parsed.shards) ? parsed.shards : [];
    return shardList.length;
  } catch {
    return null;
  }
}

async function createFreshBucketWithoutRepairRetry(
  node: NodeTarget,
  bucket: string
): Promise<boolean> {
  const createResponse = await signedRawRequest({
    node,
    method: "PUT",
    path: `/${bucket}`,
    timeoutMs: 2500,
  });
  return createResponse !== null && createResponse.status === HTTP_OK;
}

async function seedObjectsAcrossNodes(
  primaryNode: NodeTarget,
  peerNode: NodeTarget,
  bucket: string,
  keys: string[],
  sequence: number
): Promise<string[]> {
  const seededKeys: string[] = [];
  await Promise.all(
    keys.map(async (key, index) => {
      const target = index % 2 === 0 ? primaryNode : peerNode;
      const putResponse = await signedRawRequest({
        node: target,
        method: "PUT",
        path: `/${bucket}/${key}`,
        body: Buffer.from(`fanout-seed-${sequence}-${index}`, "utf8"),
        timeoutMs: 2500,
      });
      if (putResponse !== null && putResponse.status === HTTP_OK) {
        seededKeys.push(key);
      }
    })
  );
  return seededKeys;
}

function buildAnonymousReadBucketPolicy(bucket: string, includeExplicitDeny: boolean): Buffer {
  const statements: Record<string, unknown>[] = [
    {
      Sid: "AllowAnonInitial",
      Effect: "Allow",
      Principal: "*",
      Action: "s3:GetObject",
      Resource: `arn:aws:s3:::${bucket}/*`,
    },
  ];
  if (includeExplicitDeny) {
    statements.push({
      Sid: "DenyAllAfterTighten",
      Effect: "Deny",
      Principal: "*",
      Action: "s3:GetObject",
      Resource: `arn:aws:s3:::${bucket}/*`,
    });
  }
  return Buffer.from(
    JSON.stringify({
      Version: "2012-10-17",
      Statement: statements,
    }),
    "utf8"
  );
}

async function verifyPolicyTighteningFanout(
  primaryNode: NodeTarget,
  peerNode: NodeTarget,
  bucket: string,
  seededKeys: string[],
  shardCount: number
): Promise<void> {
  const tightenResponse = await signedRawRequest({
    node: peerNode,
    method: "PUT",
    path: `/${bucket}`,
    query: "policy=",
    body: buildAnonymousReadBucketPolicy(bucket, true),
    timeoutMs: 2500,
  });
  if (tightenResponse === null) {
    return;
  }

  assertAllowedHttpStatus(
    "PutBucketPolicy(fanout-deny)",
    peerNode,
    tightenResponse.status,
    tightenResponse.body.toString("utf8")
  );
  if (tightenResponse.status === HTTP_SERVICE_UNAVAILABLE) {
    markReachable("bucket_config_policy_fanout_503_observed");
  }

  const policyHandlerCompleted =
    tightenResponse.status === HTTP_NO_CONTENT ||
    tightenResponse.status === HTTP_SERVICE_UNAVAILABLE;
  if (!policyHandlerCompleted) {
    return;
  }

  const getPolicyResponse = await signedRawRequest({
    node: primaryNode,
    method: "GET",
    path: `/${bucket}`,
    query: "policy=",
    timeoutMs: 2500,
  });
  if (
    getPolicyResponse === null ||
    getPolicyResponse.status !== HTTP_OK ||
    !getPolicyResponse.body.toString("utf8").includes("DenyAllAfterTighten")
  ) {
    return;
  }

  const pool = activeNodes();
  await Promise.all(
    seededKeys.map(async (key, index) => {
      const checkNode = pool[index % pool.length] ?? primaryNode;
      const anonymousRead = await rawHttpRequest({
        host: checkNode.host,
        port: checkNode.port,
        method: "GET",
        target: `/${bucket}/${key}`,
        headers: { Host: checkNode.hostHeader },
        timeoutMs: 2500,
      });
      if (anonymousRead !== null && anonymousRead.status !== HTTP_SERVICE_UNAVAILABLE) {
        const denied = anonymousRead.status === HTTP_FORBIDDEN;
        assertAlways(
          "s3_policy_fanout_deny_enforced",
          denied,
          undefined,
          oracleOpts(denied, () => ({
            details: {
              node: checkNode.nodeId,
              bucket,
              key,
              putPolicyStatus: tightenResponse.status,
              anonStatus: anonymousRead.status,
              shardCount,
            },
          }))
        );
        if (denied) markReachable("s3_policy_fanout_deny_ok");
      }
    })
  );
}

async function verifyVersioningEnableFanout(
  primaryNode: NodeTarget,
  peerNode: NodeTarget,
  bucket: string,
  sequence: number,
  shardCount: number
): Promise<void> {
  const versioningXml = Buffer.from(
    `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`,
    "utf8"
  );
  const putVersioningResponse = await signedRawRequest({
    node: primaryNode,
    method: "PUT",
    path: `/${bucket}`,
    query: "versioning=",
    body: versioningXml,
    timeoutMs: 2500,
  });
  if (putVersioningResponse === null) {
    return;
  }

  assertAllowedHttpStatus(
    "PutBucketVersioning(fanout)",
    primaryNode,
    putVersioningResponse.status,
    putVersioningResponse.body.toString("utf8")
  );
  if (putVersioningResponse.status === HTTP_SERVICE_UNAVAILABLE) {
    markReachable("bucket_config_versioning_fanout_503_observed");
  }

  const versioningHandlerCompleted =
    putVersioningResponse.status === HTTP_OK ||
    putVersioningResponse.status === HTTP_SERVICE_UNAVAILABLE;
  if (!versioningHandlerCompleted) {
    return;
  }

  const getVersioningResponse = await signedRawRequest({
    node: peerNode,
    method: "GET",
    path: `/${bucket}`,
    query: "versioning=",
    timeoutMs: 2500,
  });
  if (
    getVersioningResponse === null ||
    getVersioningResponse.status !== HTTP_OK ||
    !getVersioningResponse.body.toString("utf8").includes("<Status>Enabled</Status>")
  ) {
    return;
  }

  const pool = activeNodes();
  const versioningProbeKeys = Array.from(
    { length: FANOUT_VERSIONING_PROBE_KEY_COUNT },
    (_, i) => `fanout-ver-${sequence}-${i}.txt`
  );
  await Promise.all(
    versioningProbeKeys.map(async (probeKey, index) => {
      const target = pool[index % pool.length] ?? peerNode;
      const putResponse = await signedRawRequest({
        node: target,
        method: "PUT",
        path: `/${bucket}/${probeKey}`,
        body: Buffer.from(`fanout-ver-body-${index}`, "utf8"),
        timeoutMs: 2500,
      });
      if (putResponse !== null && putResponse.status === HTTP_OK) {
        const versionId = putResponse.headers["x-amz-version-id"] ?? "";
        const hasVersionId = isValidVersionId(versionId);
        assertAlways(
          "s3_versioning_fanout_enforced",
          hasVersionId,
          undefined,
          oracleOpts(hasVersionId, () => ({
            details: {
              node: target.nodeId,
              bucket,
              key: probeKey,
              putVerStatus: putVersioningResponse.status,
              versionId: versionId || null,
              shardCount,
            },
          }))
        );
        if (hasVersionId) markReachable("s3_versioning_fanout_ok");
      }
    })
  );
}

export async function doBucketConfigFanoutConsistencyCheck(): Promise<void> {
  const primaryNode = pickNode();
  const peerNode = pickNode(primaryNode.index);

  const shardCount = await fetchCurrentShardCount(primaryNode);
  if (shardCount === null || shardCount < MIN_SHARDS_FOR_FANOUT_CHECK) {
    return;
  }

  markReachable("bucket_config_multishard_fanout_probed");
  configFanoutSeq += 1;
  const sequence = configFanoutSeq;
  const bucket = `sanguine-fanout-${sequence}`;
  const keys = Array.from({ length: FANOUT_SEED_KEY_COUNT }, (_, i) => `fanout-k-${sequence}-${i}.txt`);

  if (!(await createFreshBucketWithoutRepairRetry(primaryNode, bucket))) {
    return;
  }

  const seededKeys = await seedObjectsAcrossNodes(primaryNode, peerNode, bucket, keys, sequence);
  if (seededKeys.length < MIN_SEEDED_KEYS_FOR_FANOUT) {
    return;
  }

  const installAllowPolicyResponse = await signedRawRequest({
    node: primaryNode,
    method: "PUT",
    path: `/${bucket}`,
    query: "policy=",
    body: buildAnonymousReadBucketPolicy(bucket, false),
    timeoutMs: 2500,
  });
  if (installAllowPolicyResponse === null || installAllowPolicyResponse.status !== HTTP_NO_CONTENT) {
    return;
  }

  await verifyPolicyTighteningFanout(primaryNode, peerNode, bucket, seededKeys, shardCount);
  await verifyVersioningEnableFanout(primaryNode, peerNode, bucket, sequence, shardCount);
  await bestEffortDeleteVersionedBucket(primaryNode, bucket);
}
