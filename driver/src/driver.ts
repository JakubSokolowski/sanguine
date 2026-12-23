import { createHash, createHmac } from "node:crypto";
import * as http from "node:http";
import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CopyObjectCommand,
  CreateBucketCommand,
  CreateMultipartUploadCommand,
  DeleteBucketCommand,
  DeleteBucketCorsCommand,
  DeleteObjectCommand,
  DeleteObjectsCommand,
  DeleteObjectTaggingCommand,
  GetBucketCorsCommand,
  GetBucketLifecycleConfigurationCommand,
  GetBucketVersioningCommand,
  GetObjectAttributesCommand,
  GetObjectCommand,
  GetObjectTaggingCommand,
  HeadBucketCommand,
  HeadObjectCommand,
  ListBucketsCommand,
  ListMultipartUploadsCommand,
  ListObjectsV2Command,
  ListObjectVersionsCommand,
  ListPartsCommand,
  PutBucketCorsCommand,
  PutBucketLifecycleConfigurationCommand,
  PutBucketVersioningCommand,
  PutObjectCommand,
  PutObjectTaggingCommand,
  S3Client,
  UploadPartCommand,
  UploadPartCopyCommand,
} from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";

interface NodeTarget {
  index: number;
  nodeId: string;
  endpoint: string;
  host: string;
  port: number;
  hostHeader: string;
  client: S3Client;
}

type KeyValState =
  | { kind: "absent" }
  | { kind: "present"; seq: number; payload: string; etag: string; size: number };

interface KeyTracker {
  confirmed: KeyValState;
  /**
   * Revision-pinned states from ambiguous (timed-out / 503 / TCP-reset) writes or deletes
   * that may still commit out-of-band after the client stopped waiting.
   */
  indeterminate: Map<string, KeyValState>;
  everConfirmedPut: boolean;
}

const rawEndpoints =
  process.env.SANGUINE_ENDPOINTS ??
  "http://sanguine-1:9000,http://sanguine-2:9000,http://sanguine-3:9000,http://sanguine-4:9000";

const ACCESS_KEY = process.env.SANGUINE_ACCESS_KEY ?? "sanguine-dev";
const SECRET_KEY = process.env.SANGUINE_SECRET_KEY ?? "sanguine-dev-secret";
const REGION = "us-east-1";

const DRIVER_MAX_ROUNDS = Number(process.env.DRIVER_MAX_ROUNDS ?? "0");
const REQUEST_TIMEOUT_MS = Number(process.env.DRIVER_TIMEOUT_MS ?? "2500");
const LARGE_TIMEOUT_MS = Number(process.env.DRIVER_LARGE_TIMEOUT_MS ?? "6000");

const DATA_BUCKET = "sanguine-data";
const EPHEM_BUCKET = "sanguine-ephem";
const VERSIONED_BUCKET = "sanguine-ver";
const LIFECYCLE_BUCKET = "sanguine-lc";
const SUSPENDED_BUCKET = "sanguine-susp";
const CORS_BUCKET = "sanguine-cors";
const SENTINEL_KEY = "sentinel/keep.txt";
const SENTINEL_BODY = "sanguine-data-bucket-guard";
const KEY_SLOTS = 8;

const endpoints = rawEndpoints
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter((s) => s.length > 0);

if (endpoints.length === 0) {
  throw new Error("SANGUINE_ENDPOINTS must contain at least one endpoint");
}

function makeClient(endpoint: string): S3Client {
  return new S3Client({
    endpoint,
    region: REGION,
    forcePathStyle: true,
    maxAttempts: 1,
    credentials: {
      accessKeyId: ACCESS_KEY,
      secretAccessKey: SECRET_KEY,
    },
    requestChecksumCalculation: "WHEN_REQUIRED",
    responseChecksumValidation: "WHEN_REQUIRED",
  });
}

const nodes: NodeTarget[] = endpoints.map((endpoint, idx) => {
  const u = new URL(endpoint);
  const port = u.port ? Number(u.port) : 80;
  return {
    index: idx + 1,
    nodeId: `sanguine-${idx + 1}`,
    endpoint,
    host: u.hostname,
    port,
    hostHeader: u.port ? `${u.hostname}:${u.port}` : u.hostname,
    client: makeClient(endpoint),
  };
});

function abortSignal(timeoutMs = REQUEST_TIMEOUT_MS): AbortSignal {
  return AbortSignal.timeout(timeoutMs);
}

function httpStatusOf(err: unknown): number | undefined {
  if (typeof err === "object" && err !== null && "$metadata" in err) {
    const meta = (err as { $metadata?: { httpStatusCode?: number } }).$metadata;
    return meta?.httpStatusCode;
  }
  return undefined;
}

function errorNameOf(err: unknown): string {
  if (typeof err === "object" && err !== null && "Code" in err) {
    const code = (err as { Code?: unknown }).Code;
    if (typeof code === "string" && code.length > 0) return code;
  }
  if (err instanceof Error) return err.name;
  return String(err);
}

function isClockSkewError(err: unknown): boolean {
  const st = httpStatusOf(err);
  if (st !== 403) return false;
  const name = errorNameOf(err);
  return name === "RequestTimeTooSkewed" || String(err).includes("RequestTimeTooSkewed");
}

function md5HexBuf(buf: Buffer): string {
  return createHash("md5").update(buf).digest("hex");
}

function md5Etag(payload: string | Buffer): string {
  const buf = typeof payload === "string" ? Buffer.from(payload, "utf8") : payload;
  return `"${md5HexBuf(buf)}"`;
}

function compositeEtag(partEtags: string[]): string {
  const raw = Buffer.concat(
    partEtags.map((et) => Buffer.from(et.replace(/^"|"$/g, ""), "hex"))
  );
  return `"${md5HexBuf(raw)}-${partEtags.length}"`;
}

function sha256Hex(data: string | Buffer): string {
  return createHash("sha256").update(data).digest("hex");
}

function sha256Raw(data: string | Buffer): Buffer {
  return createHash("sha256").update(data).digest();
}

function sha256Base64(data: string | Buffer): string {
  return sha256Raw(data).toString("base64");
}

const CRC32C_TABLE: Uint32Array = (() => {
  const tbl = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let j = 0; j < 8; j++) {
      c = (c & 1) !== 0 ? (c >>> 1) ^ 0x82f63b78 : c >>> 1;
    }
    tbl[i] = c >>> 0;
  }
  return tbl;
})();

function crc32cRaw(data: string | Buffer): Buffer {
  const buf = typeof data === "string" ? Buffer.from(data, "utf8") : data;
  let crc = 0xffffffff;
  for (let i = 0; i < buf.length; i++) {
    crc = (crc >>> 8) ^ CRC32C_TABLE[(crc ^ buf[i]!) & 0xff]!;
  }
  const out = Buffer.alloc(4);
  out.writeUInt32BE((crc ^ 0xffffffff) >>> 0, 0);
  return out;
}

function crc32cBase64(data: string | Buffer): string {
  return crc32cRaw(data).toString("base64");
}

function compositeSha256Base64(parts: Buffer[]): string {
  const concat = Buffer.concat(parts.map((p) => sha256Raw(p)));
  return `${sha256Raw(concat).toString("base64")}-${parts.length}`;
}

function hmacSha256(key: string | Buffer, data: string): Buffer {
  return createHmac("sha256", key).update(data, "utf8").digest();
}

function formatAmzDate(date: Date): { amzDate: string; dateStamp: string } {
  const iso = date.toISOString().replace(/[-:]/g, "").replace(/\.\d{3}Z$/, "Z");
  return { amzDate: iso, dateStamp: iso.slice(0, 8) };
}

function sigv4Encode(s: string, encodeSlash: boolean): string {
  let out = "";
  for (const b of Buffer.from(s, "utf8")) {
    const ch = String.fromCharCode(b);
    const unreserved =
      (b >= 0x41 && b <= 0x5a) ||
      (b >= 0x61 && b <= 0x7a) ||
      (b >= 0x30 && b <= 0x39) ||
      ch === "-" ||
      ch === "_" ||
      ch === "." ||
      ch === "~" ||
      (!encodeSlash && ch === "/");
    out += unreserved ? ch : `%${b.toString(16).toUpperCase().padStart(2, "0")}`;
  }
  return out;
}

function buildSigV4Headers(opts: {
  method: string;
  path: string;
  query?: string;
  hostHeader: string;
  body?: Buffer;
  date: Date;
  accessKey?: string;
  secretKey?: string;
}): Record<string, string> {
  const ak = opts.accessKey ?? ACCESS_KEY;
  const sk = opts.secretKey ?? SECRET_KEY;
  const body = opts.body ?? Buffer.alloc(0);
  const { amzDate, dateStamp } = formatAmzDate(opts.date);
  const payloadHash = sha256Hex(body);
  const canonUri = sigv4Encode(opts.path, false);
  const canonQuery = opts.query ?? "";
  const canonHdrs = `host:${opts.hostHeader}\nx-amz-content-sha256:${payloadHash}\nx-amz-date:${amzDate}\n`;
  const signedHdrs = "host;x-amz-content-sha256;x-amz-date";
  const canonReq = `${opts.method}\n${canonUri}\n${canonQuery}\n${canonHdrs}\n${signedHdrs}\n${payloadHash}`;
  const scope = `${dateStamp}/${REGION}/s3/aws4_request`;
  const sts = `AWS4-HMAC-SHA256\n${amzDate}\n${scope}\n${sha256Hex(canonReq)}`;
  const kDate = hmacSha256(`AWS4${sk}`, dateStamp);
  const kRegion = hmacSha256(kDate, REGION);
  const kService = hmacSha256(kRegion, "s3");
  const kSigning = hmacSha256(kService, "aws4_request");
  const sig = createHmac("sha256", kSigning).update(sts, "utf8").digest("hex");
  return {
    Host: opts.hostHeader,
    "x-amz-date": amzDate,
    "x-amz-content-sha256": payloadHash,
    Authorization: `AWS4-HMAC-SHA256 Credential=${ak}/${scope}, SignedHeaders=${signedHdrs}, Signature=${sig}`,
  };
}

function buildPresignedQuery(opts: {
  method: string;
  path: string;
  hostHeader: string;
  date: Date;
  expiresSec: number;
  extraParams?: Array<[string, string]>;
  accessKey?: string;
  secretKey?: string;
}): string {
  const ak = opts.accessKey ?? ACCESS_KEY;
  const sk = opts.secretKey ?? SECRET_KEY;
  const { amzDate, dateStamp } = formatAmzDate(opts.date);
  const scope = `${dateStamp}/${REGION}/s3/aws4_request`;
  const params: Array<[string, string]> = [
    ["X-Amz-Algorithm", "AWS4-HMAC-SHA256"],
    ["X-Amz-Credential", `${ak}/${scope}`],
    ["X-Amz-Date", amzDate],
    ["X-Amz-Expires", String(opts.expiresSec)],
    ["X-Amz-SignedHeaders", "host"],
    ...(opts.extraParams ?? []),
  ];
  params.sort((a, b) =>
    a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0
  );
  const canonQuery = params
    .map(([k, v]) => `${sigv4Encode(k, true)}=${sigv4Encode(v, true)}`)
    .join("&");
  const canonUri = sigv4Encode(opts.path, false);
  const canonReq = `${opts.method}\n${canonUri}\n${canonQuery}\nhost:${opts.hostHeader}\n\nhost\nUNSIGNED-PAYLOAD`;
  const sts = `AWS4-HMAC-SHA256\n${amzDate}\n${scope}\n${sha256Hex(canonReq)}`;
  const kDate = hmacSha256(`AWS4${sk}`, dateStamp);
  const kRegion = hmacSha256(kDate, REGION);
  const kService = hmacSha256(kRegion, "s3");
  const kSigning = hmacSha256(kService, "aws4_request");
  const sig = createHmac("sha256", kSigning).update(sts, "utf8").digest("hex");
  return `${canonQuery}&X-Amz-Signature=${sig}`;
}

interface RawHttpResult {
  status: number;
  headers: Record<string, string>;
  body: Buffer;
}

function rawHttpRequest(opts: {
  host: string;
  port: number;
  method: string;
  target: string;
  headers: Record<string, string>;
  body?: Buffer;
  timeoutMs?: number;
}): Promise<RawHttpResult | null> {
  return new Promise((resolve) => {
    const body = opts.body ?? Buffer.alloc(0);
    const req = http.request(
      {
        hostname: opts.host,
        port: opts.port,
        method: opts.method,
        path: opts.target,
        headers: {
          ...opts.headers,
          Connection: "close",
          "Content-Length": String(body.length),
        },
        timeout: opts.timeoutMs ?? REQUEST_TIMEOUT_MS,
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (c: Buffer) => chunks.push(c));
        res.on("end", () => {
          const outHdrs: Record<string, string> = {};
          for (const [k, v] of Object.entries(res.headers)) {
            if (typeof v === "string") outHdrs[k.toLowerCase()] = v;
            else if (Array.isArray(v)) outHdrs[k.toLowerCase()] = v.join(",");
          }
          resolve({
            status: res.statusCode ?? 0,
            headers: outHdrs,
            body: Buffer.concat(chunks),
          });
        });
        res.on("error", () => resolve(null));
      }
    );
    req.on("timeout", () => {
      req.destroy();
      resolve(null);
    });
    req.on("error", () => resolve(null));
    if (body.length > 0) req.write(body);
    req.end();
  });
}

function buildPayload(key: string, seq: number, repeat: number): string {
  const unit = `v${seq}:${key}`;
  const body = unit.repeat(repeat);
  const checksum = createHash("sha256").update(body, "utf8").digest("hex").slice(0, 16);
  return `SANG|${key}|${seq}|${body.length}|${checksum}|${body}|END`;
}

function verifyPayloadFraming(payload: string, expectedKey: string): boolean {
  if (!payload.startsWith("SANG|") || !payload.endsWith("|END")) {
    return false;
  }
  const inner = payload.slice(5, -4);
  const parts = inner.split("|");
  if (parts.length < 5) return false;
  const [key, seqRaw, lenRaw, checksum, ...rest] = parts;
  if (key !== expectedKey) return false;
  const body = rest.join("|");
  const expectedLen = Number(lenRaw);
  if (!Number.isFinite(expectedLen) || body.length !== expectedLen) return false;
  if (!/^\d+$/.test(seqRaw ?? "")) return false;
  const actualHash = createHash("sha256").update(body, "utf8").digest("hex").slice(0, 16);
  return actualHash === checksum;
}

function stateId(st: KeyValState): string {
  if (st.kind === "absent") return "absent";
  return `present:${st.seq}:${st.etag}`;
}

function isStateAllowed(tracker: KeyTracker, observed: KeyValState): boolean {
  if (stateId(tracker.confirmed) === stateId(observed)) {
    return true;
  }
  return tracker.indeterminate.has(stateId(observed));
}

function allowedSummary(tracker: KeyTracker): string[] {
  const out = [stateId(tracker.confirmed)];
  for (const id of tracker.indeterminate.keys()) {
    if (!out.includes(id)) out.push(id);
  }
  return out;
}

function assertAllowedHttpStatus(op: string, node: NodeTarget, status: number | undefined, err: unknown): void {
  if (status === undefined) return;
  if (isClockSkewError(err)) {
    savescum.reachable("s3_sigv4_clock_skew_403");
    return;
  }
  savescum.always("s3_no_unexpected_5xx", status < 500 || status === 503, {
    op,
    node: node.nodeId,
    status,
    error: errorNameOf(err),
  });
}

interface HealthzInfo {
  ok: boolean;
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
}

async function probeHealthz(node: NodeTarget, recordPostSetupAssertions = true): Promise<HealthzInfo> {
  try {
    const res = await fetch(`${node.endpoint}/healthz`, {
      method: "GET",
      headers: { connection: "close" },
      signal: abortSignal(800),
    });
    if (res.status !== 200) {
      if (recordPostSetupAssertions) {
        savescum.always("healthz_no_5xx", res.status < 500, {
          node: node.nodeId,
          status: res.status,
        });
      }
      return { ok: false };
    }
    const body = (await res.json()) as {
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
    };
    const valid =
      body.status === "ok" &&
      typeof body.node_id === "string" &&
      body.node_id.length > 0;
    if (recordPostSetupAssertions) {
      savescum.always("healthz_response_valid", valid, {
        node: node.nodeId,
        body,
      });
    }
    const info: HealthzInfo = {
      ok: valid,
      role: typeof body.role === "string" ? body.role : undefined,
      leaderId: typeof body.leader_id === "number" ? body.leader_id : null,
      term: typeof body.term === "number" ? body.term : undefined,
      snapshotIndex: typeof body.snapshot_index === "number" ? body.snapshot_index : 0,
      snapshotsTaken: typeof body.snapshots_taken === "number" ? body.snapshots_taken : 0,
      snapshotsInstalled: typeof body.snapshots_installed === "number" ? body.snapshots_installed : 0,
      logLen: typeof body.log_len === "number" ? body.log_len : 0,
      blobCount: typeof body.blob_count === "number" ? body.blob_count : 0,
      liveBlobCount: typeof body.live_blob_count === "number" ? body.live_blob_count : 0,
      gcReclaimed: typeof body.gc_reclaimed === "number" ? body.gc_reclaimed : 0,
      repairedBlobs: typeof body.repaired_blobs === "number" ? body.repaired_blobs : 0,
      ecEncoded: typeof body.ec_encoded === "number" ? body.ec_encoded : 0,
      ecReconstructed: typeof body.ec_reconstructed === "number" ? body.ec_reconstructed : 0,
      ecShardsRepaired: typeof body.ec_shards_repaired === "number" ? body.ec_shards_repaired : 0,
      voterCount: typeof body.voter_count === "number" ? body.voter_count : 0,
      isJoint: typeof body.is_joint === "boolean" ? body.is_joint : false,
      jointConfigsCommitted:
        typeof body.joint_configs_committed === "number" ? body.joint_configs_committed : 0,
      lifecycleExpired:
        typeof body.lifecycle_expired === "number" ? body.lifecycle_expired : 0,
    };
    if (valid && recordPostSetupAssertions) {
      if ((info.lifecycleExpired ?? 0) > 0) {
        savescum.reachable("s3_lifecycle_sweeper_expired");
      }
      if ((info.ecEncoded ?? 0) > 0) {
        savescum.reachable("ec_object_committed");
      }
      if ((info.ecReconstructed ?? 0) > 0) {
        savescum.reachable("ec_shard_reconstructed");
      }
      if ((info.ecShardsRepaired ?? 0) > 0) {
        savescum.reachable("ec_shard_repaired");
      }
      if ((info.jointConfigsCommitted ?? 0) > 0) {
        savescum.reachable("raft_joint_config_committed");
      }
      if ((info.voterCount ?? 0) > 0) {
        savescum.always(
          "raft_voter_count_valid",
          (info.voterCount ?? 0) >= 1 && (info.voterCount ?? 0) <= 5,
          { node: node.nodeId, voterCount: info.voterCount }
        );
      }
      if ((info.snapshotIndex ?? 0) > 0 || (info.snapshotsTaken ?? 0) > 0) {
        savescum.reachable("raft_snapshot_compacted");
        savescum.always("raft_log_bounded_after_compaction", (info.logLen ?? 0) <= 512, {
          node: node.nodeId,
          snapshotIndex: info.snapshotIndex,
          logLen: info.logLen,
        });
      }
      if ((info.snapshotsInstalled ?? 0) > 0) {
        savescum.reachable("raft_install_snapshot_applied");
      }
      if ((info.repairedBlobs ?? 0) > 0) {
        savescum.reachable("blob_anti_entropy_repaired");
      }
      if ((info.gcReclaimed ?? 0) > 0) {
        savescum.reachable("blob_gc_reclaimed");
      }
      if (info.blobCount !== undefined && info.liveBlobCount !== undefined) {
        savescum.always("blob_count_bounded", info.blobCount <= info.liveBlobCount + 256, {
          node: node.nodeId,
          blobCount: info.blobCount,
          liveBlobCount: info.liveBlobCount,
          gcReclaimed: info.gcReclaimed,
        });
      }
    }
    return info;
  } catch {
    return { ok: false };
  }
}

async function waitForClusterReady(): Promise<void> {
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

// Per-key linearizable model with indeterminate-set tracking.
const keyTrackers = new Map<string, KeyTracker>();
const keyNames: string[] = [];
for (let i = 0; i < KEY_SLOTS; i++) {
  const k = `obj/k${i}.dat`;
  keyNames.push(k);
  keyTrackers.set(k, {
    confirmed: { kind: "absent" },
    indeterminate: new Map(),
    everConfirmedPut: false,
  });
}

let writeSeq = 0;
let casSeq = 0;
let mpuSeq = 0;
let copySeq = 0;
let batchSeq = 0;
let churnSeq = 0;
let gcRaceSeq = 0;
let verSeq = 0;
let tagSeq = 0;
let lcSeq = 0;
let metaSeq = 0;
let upcSeq = 0;
let listEncSeq = 0;
let concStormSeq = 0;
let verUpcSeq = 0;
let selfCopySeq = 0;
let suspSeq = 0;
let largeUpcDone = false;
let mpuOvSeq = 0;
let presignAdvSeq = 0;
let ckSeq = 0;
let attrSeq = 0;
let m9CorsReady = false;
let m9Seq = 0;
let largeDone = false;
let verBucketReady = false;
let lcBucketReady = false;
let suspBucketReady = false;
let lcPending: { expKey: string; keepKey: string; ncKey: string; ncV1: string; ncV2: string; ncV2Body: string } | null = null;
let ephemExists: "absent" | "present" | "indeterminate" = "absent";
let lastLeaderSeen: number | null = null;
// Tracks active Raft voters (starts as {1, 2, 3}; expands/rotates live across {1, 2, 3, 4}!).
let activeVoterIds = new Set<number>(nodes.slice(0, Math.min(3, nodes.length)).map((n) => n.index));

function activeNodes(): NodeTarget[] {
  const act = nodes.filter((n) => activeVoterIds.has(n.index));
  return act.length > 0 ? act : nodes;
}

function pickNode(excludeIndex?: number): NodeTarget {
  const pool = activeNodes();
  if (excludeIndex !== undefined && pool.length > 1) {
    const candidates = pool.filter((n) => n.index !== excludeIndex);
    return candidates[savescum.randomInt(candidates.length)]!;
  }
  return pool[savescum.randomInt(pool.length)]!;
}

async function doPutObject(node: NodeTarget, key: string): Promise<boolean> {
  const tracker = keyTrackers.get(key)!;
  writeSeq += 1;
  const seq = writeSeq;
  const repeat = 4 + savescum.randomInt(24);
  const payload = buildPayload(key, seq, repeat);
  const expectedEtag = md5Etag(payload);
  const targetState: KeyValState = {
    kind: "present",
    seq,
    payload,
    etag: expectedEtag,
    size: Buffer.byteLength(payload, "utf8"),
  };

  try {
    const res = await node.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        Body: payload,
        ContentType: "application/octet-stream",
      }),
      { abortSignal: abortSignal() }
    );
    const gotEtag = res.ETag ?? "";
    savescum.always("s3_put_etag_valid", gotEtag === expectedEtag, {
      node: node.nodeId,
      key,
      expectedEtag,
      gotEtag,
    });
    const wasOverwrite = tracker.confirmed.kind === "present";
    tracker.confirmed = targetState;
    tracker.everConfirmedPut = true;
    savescum.reachable("s3_put_committed");
    if (wasOverwrite) {
      savescum.reachable("s3_overwrite_committed");
    }
    return true;
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("PutObject", node, status, err);
    if (status === undefined || status >= 500) {
      tracker.indeterminate.set(stateId(targetState), targetState);
    } else if (!isClockSkewError(err)) {
      savescum.always("s3_put_data_bucket_exists", status !== 404, {
        node: node.nodeId,
        key,
        status,
        error: errorNameOf(err),
      });
    }
    return false;
  }
}

async function doGetAndVerify(node: NodeTarget, key: string, afterWriterNodeIdx?: number): Promise<void> {
  const tracker = keyTrackers.get(key)!;
  try {
    const res = await node.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const body = (await res.Body?.transformToString()) ?? "";
    const gotEtag = res.ETag ?? "";
    const computedEtag = md5Etag(body);

    const framedOk = verifyPayloadFraming(body, key);
    const etagOk = gotEtag === computedEtag;
    savescum.always("s3_atomic_no_torn_read", framedOk && etagOk, {
      node: node.nodeId,
      key,
      framedOk,
      etagOk,
      gotEtag,
      computedEtag,
      bodyPreview: body.slice(0, 120),
    });

    const seqNum = Number(body.split("|")[2] ?? "-1");
    const observed: KeyValState = {
      kind: "present",
      seq: seqNum,
      payload: body,
      etag: computedEtag,
      size: Buffer.byteLength(body, "utf8"),
    };

    const allowed = isStateAllowed(tracker, observed);
    if (!allowed && tracker.confirmed.kind === "absent" && tracker.indeterminate.size === 0) {
      savescum.always("s3_no_delete_resurrection", false, {
        node: node.nodeId,
        key,
        observed: stateId(observed),
        confirmed: stateId(tracker.confirmed),
      });
    }
    savescum.always("s3_linearizable_get", allowed, {
      node: node.nodeId,
      key,
      observed: stateId(observed),
      allowed: allowedSummary(tracker),
    });

    if (allowed && stateId(observed) !== stateId(tracker.confirmed)) {
      tracker.indeterminate.delete(stateId(observed));
      tracker.confirmed = observed;
    }

    if (allowed) {
      savescum.reachable(`s3_node_${node.index}_served`);
      if (afterWriterNodeIdx !== undefined && afterWriterNodeIdx !== node.index) {
        savescum.reachable("s3_cross_node_linearizable_get");
      }
    }
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject", node, status, err);
    if (status === 404) {
      const observed: KeyValState = { kind: "absent" };
      const allowed = isStateAllowed(tracker, observed);
      if (!allowed && tracker.confirmed.kind === "present") {
        savescum.always("s3_durable_get", false, {
          node: node.nodeId,
          key,
          confirmed: stateId(tracker.confirmed),
          allowed: allowedSummary(tracker),
        });
      }
      savescum.always("s3_linearizable_get", allowed, {
        node: node.nodeId,
        key,
        observed: "absent(404)",
        allowed: allowedSummary(tracker),
      });
      if (allowed && tracker.confirmed.kind !== "absent") {
        tracker.indeterminate.delete("absent");
        tracker.confirmed = observed;
      }
      if (allowed && tracker.everConfirmedPut) {
        savescum.reachable("s3_delete_verified_404");
      }
    }
  }
}

async function doHeadAndVerify(node: NodeTarget, key: string): Promise<void> {
  const tracker = keyTrackers.get(key)!;
  try {
    const res = await node.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const gotEtag = res.ETag ?? "";
    const gotLen = res.ContentLength ?? -1;
    const matchesPresent =
      (tracker.confirmed.kind === "present" &&
        tracker.confirmed.etag === gotEtag &&
        tracker.confirmed.size === gotLen) ||
      Array.from(tracker.indeterminate.values()).some(
        (st) => st.kind === "present" && st.etag === gotEtag && st.size === gotLen
      );
    savescum.always("s3_linearizable_head_object", matchesPresent, {
      node: node.nodeId,
      key,
      gotEtag,
      gotLen,
      allowed: allowedSummary(tracker),
    });
    if (matchesPresent) {
      savescum.reachable("s3_head_object_ok");
    }
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("HeadObject", node, status, err);
    if (status === 404) {
      const allowed = isStateAllowed(tracker, { kind: "absent" });
      savescum.always("s3_linearizable_head_object", allowed, {
        node: node.nodeId,
        key,
        observed: "absent(404)",
        allowed: allowedSummary(tracker),
      });
    }
  }
}

async function doDeleteObject(node: NodeTarget, key: string): Promise<boolean> {
  const tracker = keyTrackers.get(key)!;
  try {
    await node.client.send(
      new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    tracker.confirmed = { kind: "absent" };
    savescum.reachable("s3_delete_committed");
    return true;
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("DeleteObject", node, status, err);
    if (status === undefined || status >= 500) {
      tracker.indeterminate.set("absent", { kind: "absent" });
    }
    return false;
  }
}

async function doListObjectsAndVerify(node: NodeTarget): Promise<void> {
  try {
    const res = await node.client.send(
      new ListObjectsV2Command({ Bucket: DATA_BUCKET, Prefix: "obj/", MaxKeys: 100 }),
      { abortSignal: abortSignal() }
    );
    const items = res.Contents ?? [];
    const keys = items.map((c) => c.Key ?? "");

    let sorted = true;
    for (let i = 1; i < keys.length; i++) {
      if (keys[i - 1]! >= keys[i]!) {
        sorted = false;
        break;
      }
    }
    savescum.always("s3_list_v2_sorted_and_named", res.Name === DATA_BUCKET && sorted, {
      node: node.nodeId,
      name: res.Name ?? null,
      keys,
    });

    const listedByKey = new Map(items.map((c) => [c.Key ?? "", c]));

    for (const [k, tracker] of keyTrackers.entries()) {
      if (tracker.indeterminate.size > 0) continue;
      const entry = listedByKey.get(k);
      if (tracker.confirmed.kind === "present") {
        const ok =
          entry !== undefined &&
          entry.ETag === tracker.confirmed.etag &&
          entry.Size === tracker.confirmed.size;
        savescum.always("s3_list_v2_consistent", ok, {
          node: node.nodeId,
          key: k,
          expected: stateId(tracker.confirmed),
          expectedSize: tracker.confirmed.size,
          gotEntry: entry ? { key: entry.Key, etag: entry.ETag, size: entry.Size } : null,
        });
      } else {
        savescum.always("s3_list_v2_consistent", entry === undefined, {
          node: node.nodeId,
          key: k,
          expected: "absent",
          gotEntry: entry ? { key: entry.Key, etag: entry.ETag, size: entry.Size } : null,
        });
      }
    }
    savescum.reachable("s3_list_v2_ok");
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("ListObjectsV2", node, status, err);
    if (!isClockSkewError(err)) {
      savescum.always("s3_list_data_bucket_exists", status !== 404, {
        node: node.nodeId,
        status,
      });
    }
  }
}

async function doBucketNotEmptyAndConflictChecks(node: NodeTarget): Promise<void> {
  try {
    await node.client.send(new CreateBucketCommand({ Bucket: DATA_BUCKET }), {
      abortSignal: abortSignal(),
    });
    savescum.always("s3_create_existing_bucket_returns_409", false, {
      node: node.nodeId,
      bucket: DATA_BUCKET,
    });
  } catch (err) {
    const status = httpStatusOf(err);
    assertAllowedHttpStatus("CreateBucket(dup)", node, status, err);
    if (status === 409) {
      savescum.reachable("s3_create_bucket_409_handled");
    }
  }

  const hasCleanKey = Array.from(keyTrackers.values()).some(
    (t) => t.confirmed.kind === "present" && t.indeterminate.size === 0
  );
  if (hasCleanKey) {
    try {
      await node.client.send(new DeleteBucketCommand({ Bucket: DATA_BUCKET }), {
        abortSignal: abortSignal(),
      });
      savescum.always("s3_bucket_not_empty_enforced", false, {
        node: node.nodeId,
        bucket: DATA_BUCKET,
        reason: "DeleteBucket succeeded on non-empty bucket!",
      });
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("DeleteBucket(non-empty)", node, status, err);
      if (status !== undefined && status !== 503 && !isClockSkewError(err)) {
        savescum.always("s3_bucket_not_empty_enforced", status === 409, {
          node: node.nodeId,
          bucket: DATA_BUCKET,
          status,
          error: errorNameOf(err),
        });
        if (status === 409) {
          savescum.reachable("s3_bucket_not_empty_409");
        }
      }
    }
  }

  const b = EPHEM_BUCKET;
  if (ephemExists === "absent") {
    try {
      await node.client.send(new CreateBucketCommand({ Bucket: b }), { abortSignal: abortSignal() });
      ephemExists = "present";
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("CreateBucket(ephem)", node, status, err);
      if (status === 409) {
        ephemExists = "present";
      } else if (status === undefined || status >= 500) {
        ephemExists = "indeterminate";
      }
      return;
    }
  } else if (ephemExists === "indeterminate") {
    try {
      await node.client.send(new HeadBucketCommand({ Bucket: b }), { abortSignal: abortSignal() });
      ephemExists = "present";
    } catch (err) {
      const status = httpStatusOf(err);
      if (status === 404) ephemExists = "absent";
      return;
    }
  }

  if (ephemExists === "present") {
    const guardKey = `guard-${writeSeq + 1}.txt`;
    const putOk = await (async () => {
      try {
        await node.client.send(
          new PutObjectCommand({ Bucket: b, Key: guardKey, Body: "hold-bucket", ContentType: "text/plain" }),
          { abortSignal: abortSignal() }
        );
        return true;
      } catch (err) {
        assertAllowedHttpStatus("PutObject(ephem)", node, httpStatusOf(err), err);
        return false;
      }
    })();

    if (putOk) {
      try {
        await node.client.send(new DeleteBucketCommand({ Bucket: b }), { abortSignal: abortSignal() });
        savescum.always("s3_ephem_bucket_not_empty_enforced", false, {
          node: node.nodeId,
          bucket: b,
        });
      } catch (err) {
        const status = httpStatusOf(err);
        assertAllowedHttpStatus("DeleteBucket(ephem-nonempty)", node, status, err);
        if (status === 409) {
          savescum.reachable("s3_bucket_not_empty_409");
        }
      }

      try {
        await node.client.send(new DeleteObjectCommand({ Bucket: b, Key: guardKey }), {
          abortSignal: abortSignal(),
        });
        await node.client.send(new DeleteBucketCommand({ Bucket: b }), {
          abortSignal: abortSignal(),
        });
        ephemExists = "absent";
        savescum.reachable("s3_bucket_lifecycle_complete");
      } catch (err) {
        const status = httpStatusOf(err);
        assertAllowedHttpStatus("Cleanup(ephem)", node, status, err);
        if (status === 404) {
          ephemExists = "absent";
        } else if (status === undefined || status >= 500) {
          ephemExists = "indeterminate";
        }
      }
    }
  }
}

// ============================================================================
// Milestone 3 Oracles: Conditional CAS, Multipart, Range, Copy, DeleteObjects,
// SigV4/Presigned/Vhost, and Large >1 MiB Objects
// ============================================================================

async function doConditionalCasRace(): Promise<void> {
  casSeq += 1;
  const key = `cas/race-${casSeq}.dat`;

  // Fire 3 concurrent If-None-Match: * PUTs across ALL 3 nodes simultaneously!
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
  // Linearizable CAS invariant: AT MOST ONE concurrent If-None-Match:* writer can ever win!
  savescum.always("s3_cas_if_none_match_unique_winner", winners.length <= 1, {
    key,
    winnerCount: winners.length,
    winners: winners.map((w) => w.node.nodeId),
  });

  for (const a of attempts) {
    if (a.kind === "lost" && a.status === 412) {
      savescum.reachable("s3_cas_if_none_match_412");
    }
  }

  if (winners.length === 1) {
    const win = winners[0]!;
    savescum.reachable("s3_cas_if_none_match_won");
    const reader = pickNode(win.node.index);

    // 1. Verify cross-node GET returns the exact winner payload (never a loser).
    try {
      const got = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
        { abortSignal: abortSignal() }
      );
      const body = (await got.Body?.transformToString()) ?? "";
      savescum.always("s3_cas_winner_read_exact", body === win.payload && got.ETag === win.etag, {
        key,
        reader: reader.nodeId,
        expected: win.payload,
        got: body,
      });
    } catch (err) {
      assertAllowedHttpStatus("GetObject(cas)", reader, httpStatusOf(err), err);
    }

    // 2. Conditional GET with matching If-None-Match MUST return 304 NotModified!
    try {
      await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key, IfNoneMatch: win.etag }),
        { abortSignal: abortSignal() }
      );
      savescum.always("s3_conditional_get_304", false, {
        key,
        reader: reader.nodeId,
        reason: "GET with matching If-None-Match returned 200 instead of 304",
      });
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(IfNoneMatch)", reader, status, err);
      if (status === 304) {
        savescum.reachable("s3_conditional_get_304_ok");
      } else if (status !== undefined && status !== 503 && !isClockSkewError(err)) {
        savescum.always("s3_conditional_get_304", false, {
          key,
          reader: reader.nodeId,
          status,
        });
      }
    }

    // 3. Conditional PUT with wrong If-Match MUST return 412 PreconditionFailed!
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
      savescum.always("s3_cas_if_match_rejects_mismatch", false, {
        key,
        node: writer2.nodeId,
      });
    } catch (err) {
      const status = httpStatusOf(err);
      assertAllowedHttpStatus("PutObject(IfMatch-bad)", writer2, status, err);
      if (status === 412) {
        savescum.reachable("s3_cas_if_match_412");
      }
    }

    // 4. Conditional PUT with matching If-Match succeeds!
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
      savescum.always("s3_cas_if_match_update_etag", res2.ETag === md5Etag(v2Body), {
        key,
        got: res2.ETag,
        expected: md5Etag(v2Body),
      });
      savescum.reachable("s3_cas_if_match_ok");
    } catch (err) {
      assertAllowedHttpStatus("PutObject(IfMatch-good)", writer2, httpStatusOf(err), err);
    }
  }
}

async function doMultipartUploadFlow(): Promise<void> {
  mpuSeq += 1;
  const key = `mpu/obj-${mpuSeq}.bin`;
  const abortKey = `mpu/abort-${mpuSeq}.bin`;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const n3 = activeNodes().find((n) => n.index !== n1.index && n.index !== n2.index) ?? n1;

  // 1. Full Create -> UploadPart x2 (across different nodes) -> ListParts -> ListMultipartUploads -> Complete -> Get + Cross-Part Range.
  let uploadId: string | undefined;
  try {
    const initRes = await n1.client.send(
      new CreateMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        ContentType: "application/octet-stream",
      }),
      { abortSignal: abortSignal() }
    );
    uploadId = initRes.UploadId;
  } catch (err) {
    assertAllowedHttpStatus("CreateMultipartUpload", n1, httpStatusOf(err), err);
    return;
  }
  if (!uploadId) return;

  const part1Buf = Buffer.from(`P1-${mpuSeq}-`.repeat(512), "utf8");
  const part2Buf = Buffer.from(`P2-${mpuSeq}-`.repeat(512), "utf8");
  let etag1: string | undefined;
  let etag2: string | undefined;

  try {
    const r1 = await n2.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uploadId,
        PartNumber: 1,
        Body: part1Buf,
      }),
      { abortSignal: abortSignal() }
    );
    etag1 = r1.ETag;
    savescum.always("s3_multipart_part1_etag", etag1 === md5Etag(part1Buf), {
      node: n2.nodeId,
      etag1,
      expected: md5Etag(part1Buf),
    });
  } catch (err) {
    assertAllowedHttpStatus("UploadPart(1)", n2, httpStatusOf(err), err);
    return;
  }

  try {
    const r2 = await n3.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uploadId,
        PartNumber: 2,
        Body: part2Buf,
      }),
      { abortSignal: abortSignal() }
    );
    etag2 = r2.ETag;
    savescum.always("s3_multipart_part2_etag", etag2 === md5Etag(part2Buf), {
      node: n3.nodeId,
      etag2,
      expected: md5Etag(part2Buf),
    });
  } catch (err) {
    assertAllowedHttpStatus("UploadPart(2)", n3, httpStatusOf(err), err);
    return;
  }

  if (!etag1 || !etag2) return;

  // Before CompleteMultipartUpload, key MUST NOT be visible!
  try {
    await n1.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_multipart_uncommitted_invisible", false, {
      node: n1.nodeId,
      key,
      reason: "Uncommitted multipart object was visible before CompleteMultipartUpload",
    });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(mpu-before)", n1, st, err);
  }

  // ListParts + ListMultipartUploads checks.
  try {
    const lp = await n1.client.send(
      new ListPartsCommand({ Bucket: DATA_BUCKET, Key: key, UploadId: uploadId }),
      { abortSignal: abortSignal() }
    );
    const pnums = (lp.Parts ?? []).map((p) => p.PartNumber);
    savescum.always("s3_multipart_list_parts_ok", pnums.length === 2 && pnums[0] === 1 && pnums[1] === 2, {
      node: n1.nodeId,
      pnums,
    });
    savescum.reachable("s3_multipart_list_parts");
  } catch (err) {
    assertAllowedHttpStatus("ListParts", n1, httpStatusOf(err), err);
  }

  try {
    const lu = await n2.client.send(
      new ListMultipartUploadsCommand({ Bucket: DATA_BUCKET, Prefix: "mpu/" }),
      { abortSignal: abortSignal() }
    );
    const found = (lu.Uploads ?? []).some((u) => u.UploadId === uploadId && u.Key === key);
    savescum.always("s3_multipart_list_uploads_contains_active", found, {
      node: n2.nodeId,
      uploadId,
    });
    if (found) savescum.reachable("s3_multipart_list_uploads");
  } catch (err) {
    assertAllowedHttpStatus("ListMultipartUploads", n2, httpStatusOf(err), err);
  }

  // CompleteMultipartUpload on n3.
  const expectedComposite = compositeEtag([etag1, etag2]);
  try {
    const comp = await n3.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uploadId,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: etag1 },
            { PartNumber: 2, ETag: etag2 },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_multipart_composite_etag_valid", comp.ETag === expectedComposite, {
      node: n3.nodeId,
      got: comp.ETag,
      expected: expectedComposite,
    });
    savescum.reachable("s3_multipart_completed");
  } catch (err) {
    assertAllowedHttpStatus("CompleteMultipartUpload", n3, httpStatusOf(err), err);
    return;
  }

  // Verify full GET and cross-part Range GET on other nodes!
  const fullExpected = Buffer.concat([part1Buf, part2Buf]);
  try {
    const got = await n1.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const gotBytes = Buffer.from(await got.Body!.transformToByteArray());
    savescum.always(
      "s3_multipart_get_exact",
      gotBytes.equals(fullExpected) && got.ETag === expectedComposite,
      { node: n1.nodeId, key, gotLen: gotBytes.length, expectedLen: fullExpected.length }
    );
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(mpu-after)", n1, st, err);
    if (st === 404) {
      savescum.always("s3_multipart_durable_after_complete", false, { node: n1.nodeId, key });
    }
  }

  const boundaryStart = Math.max(0, part1Buf.length - 64);
  const boundaryEnd = Math.min(fullExpected.length - 1, part1Buf.length + 63);
  try {
    const rngRes = await n2.client.send(
      new GetObjectCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        Range: `bytes=${boundaryStart}-${boundaryEnd}`,
      }),
      { abortSignal: abortSignal() }
    );
    const slice = Buffer.from(await rngRes.Body!.transformToByteArray());
    const wantSlice = fullExpected.subarray(boundaryStart, boundaryEnd + 1);
    savescum.always("s3_multipart_range_cross_part", slice.equals(wantSlice), {
      node: n2.nodeId,
      key,
      gotLen: slice.length,
      wantLen: wantSlice.length,
    });
    if (slice.equals(wantSlice)) savescum.reachable("s3_multipart_range_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObject(mpu-range)", n2, httpStatusOf(err), err);
  }

  // 2. AbortMultipartUpload flow.
  try {
    const abInit = await n2.client.send(
      new CreateMultipartUploadCommand({ Bucket: DATA_BUCKET, Key: abortKey }),
      { abortSignal: abortSignal() }
    );
    if (abInit.UploadId) {
      await n1.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: abortKey,
          UploadId: abInit.UploadId,
          PartNumber: 1,
          Body: Buffer.from("aborted-part-bytes"),
        }),
        { abortSignal: abortSignal() }
      );
      await n3.client.send(
        new AbortMultipartUploadCommand({
          Bucket: DATA_BUCKET,
          Key: abortKey,
          UploadId: abInit.UploadId,
        }),
        { abortSignal: abortSignal() }
      );
      savescum.reachable("s3_multipart_aborted");
    }
  } catch (err) {
    assertAllowedHttpStatus("AbortMultipartUpload", n3, httpStatusOf(err), err);
  }
}

async function doRangeReadChecks(node: NodeTarget): Promise<void> {
  // Pick any clean confirmed present key (no indeterminate mutations), or fall back to sentinel.
  let targetKey = SENTINEL_KEY;
  let targetPayload = SENTINEL_BODY;
  for (const [k, t] of keyTrackers.entries()) {
    if (t.confirmed.kind === "present" && t.indeterminate.size === 0) {
      targetKey = k;
      targetPayload = t.confirmed.payload;
      break;
    }
  }
  const buf = Buffer.from(targetPayload, "utf8");
  const endPos = Math.min(15, buf.length - 1);

  try {
    const res = await node.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: targetKey, Range: `bytes=0-${endPos}` }),
      { abortSignal: abortSignal() }
    );
    const got = Buffer.from(await res.Body!.transformToByteArray());
    const expected = buf.subarray(0, endPos + 1);
    const expectedCr = `bytes 0-${endPos}/${buf.length}`;
    savescum.always(
      "s3_range_206_exact",
      got.equals(expected) && res.ContentRange === expectedCr,
      { node: node.nodeId, key: targetKey, gotCr: res.ContentRange, expectedCr }
    );
    savescum.reachable("s3_range_206_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObject(Range-206)", node, httpStatusOf(err), err);
  }

  // Unsatisfiable range MUST return 416 InvalidRange!
  try {
    await node.client.send(
      new GetObjectCommand({
        Bucket: DATA_BUCKET,
        Key: targetKey,
        Range: `bytes=${buf.length + 100}-${buf.length + 200}`,
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_range_416_enforced", false, {
      node: node.nodeId,
      key: targetKey,
      reason: "Out-of-bounds Range returned 200/206 instead of 416",
    });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(Range-416)", node, st, err);
    if (st === 416) {
      savescum.reachable("s3_range_416_ok");
    }
  }
}

async function doCopyObjectCheck(): Promise<void> {
  let srcKey = SENTINEL_KEY;
  let srcBody = SENTINEL_BODY;
  let srcEtag = md5Etag(SENTINEL_BODY);
  for (const [k, t] of keyTrackers.entries()) {
    if (t.confirmed.kind === "present" && t.indeterminate.size === 0) {
      srcKey = k;
      srcBody = t.confirmed.payload;
      srcEtag = t.confirmed.etag;
      break;
    }
  }
  copySeq += 1;
  const dstKey = `copy/c-${copySeq}.dat`;
  const writer = pickNode();
  const reader = pickNode(writer.index);

  try {
    const cp = await writer.client.send(
      new CopyObjectCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        CopySource: `${DATA_BUCKET}/${srcKey}`,
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_copy_object_etag", cp.CopyObjectResult?.ETag === srcEtag, {
      node: writer.nodeId,
      dstKey,
      got: cp.CopyObjectResult?.ETag,
      expected: srcEtag,
    });
    savescum.reachable("s3_copy_object_ok");
  } catch (err) {
    assertAllowedHttpStatus("CopyObject", writer, httpStatusOf(err), err);
    return;
  }

  try {
    const got = await reader.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey }),
      { abortSignal: abortSignal() }
    );
    const body = (await got.Body?.transformToString()) ?? "";
    savescum.always("s3_copy_object_exact", body === srcBody && got.ETag === srcEtag, {
      node: reader.nodeId,
      dstKey,
      gotEtag: got.ETag,
      expectedEtag: srcEtag,
    });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(copy)", reader, st, err);
    if (st === 404) {
      savescum.always("s3_copy_object_durable", false, { node: reader.nodeId, dstKey });
    }
  }
}

async function doDeleteObjectsBatchCheck(): Promise<void> {
  batchSeq += 1;
  const k1 = `batch/b-${batchSeq}-1.txt`;
  const k2 = `batch/b-${batchSeq}-2.txt`;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  try {
    await n1.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: k1, Body: "batch-1" }),
      { abortSignal: abortSignal() }
    );
    await n1.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: k2, Body: "batch-2" }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(batch-setup)", n1, httpStatusOf(err), err);
    return;
  }

  try {
    const del = await n2.client.send(
      new DeleteObjectsCommand({
        Bucket: DATA_BUCKET,
        Delete: { Objects: [{ Key: k1 }, { Key: k2 }] },
      }),
      { abortSignal: abortSignal() }
    );
    const delKeys = new Set((del.Deleted ?? []).map((d) => d.Key));
    const ok = delKeys.has(k1) && delKeys.has(k2) && (del.Errors ?? []).length === 0;
    savescum.always("s3_delete_objects_response_ok", ok, {
      node: n2.nodeId,
      deleted: Array.from(delKeys),
      errors: del.Errors ?? [],
    });
    if (ok) savescum.reachable("s3_delete_objects_ok");
  } catch (err) {
    assertAllowedHttpStatus("DeleteObjects", n2, httpStatusOf(err), err);
    return;
  }

  // Verify deleted keys return 404 on another node.
  const n3 = pickNode(n2.index);
  for (const k of [k1, k2]) {
    try {
      await n3.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: k }),
        { abortSignal: abortSignal() }
      );
      savescum.always("s3_delete_objects_no_resurrection", false, {
        node: n3.nodeId,
        key: k,
      });
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(after-batch-del)", n3, st, err);
    }
  }
}

async function doSigV4PresignedAndVhostChecks(node: NodeTarget): Promise<void> {
  const path = `/${DATA_BUCKET}/${SENTINEL_KEY}`;

  // 1. Invalid SigV4 signature MUST be rejected with 403 SignatureDoesNotMatch (NEVER 2xx!).
  const badHdrs = buildSigV4Headers({
    method: "GET",
    path,
    hostHeader: node.hostHeader,
    date: new Date(),
    secretKey: "definitely-wrong-secret-key",
  });
  const badRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: path,
    headers: badHdrs,
  });
  if (badRes !== null && badRes.status !== 503) {
    savescum.always("s3_sigv4_rejects_bad_signature", badRes.status === 403, {
      node: node.nodeId,
      status: badRes.status,
    });
    if (badRes.status === 403) savescum.reachable("s3_sigv4_bad_sig_403");
  }

  // 2. Deliberately skewed timestamp (year 2020) MUST be rejected with 403 RequestTimeTooSkewed!
  const oldDate = new Date("2020-01-01T00:00:00Z");
  const skewHdrs = buildSigV4Headers({
    method: "GET",
    path,
    hostHeader: node.hostHeader,
    date: oldDate,
  });
  const skewRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: path,
    headers: skewHdrs,
  });
  if (skewRes !== null && skewRes.status !== 503) {
    const txt = skewRes.body.toString("utf8");
    savescum.always(
      "s3_sigv4_rejects_skewed_time",
      skewRes.status === 403 && txt.includes("RequestTimeTooSkewed"),
      { node: node.nodeId, status: skewRes.status, body: txt.slice(0, 120) }
    );
    if (skewRes.status === 403) savescum.reachable("s3_sigv4_clock_skew_403");
  }

  // 3. Valid presigned GET URL -> 200 with exact sentinel body (or 403 if node clock jumped!).
  const pq = buildPresignedQuery({
    method: "GET",
    path,
    hostHeader: node.hostHeader,
    date: new Date(),
    expiresSec: 120,
  });
  const preRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: `${path}?${pq}`,
    headers: { Host: node.hostHeader },
  });
  if (preRes !== null && preRes.status === 200) {
    const body = preRes.body.toString("utf8");
    savescum.always("s3_presigned_get_exact", body === SENTINEL_BODY, {
      node: node.nodeId,
      got: body,
    });
    if (body === SENTINEL_BODY) savescum.reachable("s3_presigned_get_ok");
  }

  // 4. Expired presigned GET URL -> MUST return 403 (never 200!).
  const expQ = buildPresignedQuery({
    method: "GET",
    path,
    hostHeader: node.hostHeader,
    date: oldDate,
    expiresSec: 60,
  });
  const expRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: `${path}?${expQ}`,
    headers: { Host: node.hostHeader },
  });
  if (expRes !== null && expRes.status !== 503) {
    savescum.always("s3_presigned_expired_rejected", expRes.status === 403, {
      node: node.nodeId,
      status: expRes.status,
    });
    if (expRes.status === 403) savescum.reachable("s3_presigned_expired_403");
  }

  // 5. Virtual-hosted-style GET (`Host: sanguine-data.s3.localhost:9000`, path `/sentinel/keep.txt`).
  const vhostHeader = `${DATA_BUCKET}.s3.localhost:${node.port}`;
  const vpath = `/${SENTINEL_KEY}`;
  const vhHdrs = buildSigV4Headers({
    method: "GET",
    path: vpath,
    hostHeader: vhostHeader,
    date: new Date(),
  });
  const vhRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: vpath,
    headers: vhHdrs,
  });
  if (vhRes !== null && vhRes.status === 200) {
    const body = vhRes.body.toString("utf8");
    savescum.always("s3_vhost_routing_ok", body === SENTINEL_BODY, {
      node: node.nodeId,
      got: body,
    });
    if (body === SENTINEL_BODY) savescum.reachable("s3_vhost_get_ok");
  }
}

async function doLargeObjectRoundtrip(): Promise<void> {
  if (largeDone) return;
  const key = "large/big.bin";
  // 1.1 MiB payload (> 1 MiB) with deterministic content.
  const chunk = Buffer.from("SANGUINE-LARGE-1MIB-BLOCK-0123456789abcdef\n", "utf8");
  const repeats = Math.ceil(1_150_000 / chunk.length);
  const payload = Buffer.concat(Array.from({ length: repeats }, () => chunk)).subarray(0, 1_150_000);
  const expectedEtag = md5Etag(payload);
  const expectedSha = sha256Hex(payload);

  const writer = pickNode();
  const reader = pickNode(writer.index);

  try {
    const put = await writer.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        Body: payload,
        ContentType: "application/octet-stream",
      }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    savescum.always("s3_large_put_etag", put.ETag === expectedEtag, {
      node: writer.nodeId,
      got: put.ETag,
      expected: expectedEtag,
    });
  } catch (err) {
    assertAllowedHttpStatus("PutObject(large)", writer, httpStatusOf(err), err);
    return;
  }

  try {
    const got = await reader.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    const bytes = Buffer.from(await got.Body!.transformToByteArray());
    const ok = bytes.length === payload.length && sha256Hex(bytes) === expectedSha;
    savescum.always("s3_large_object_roundtrip", ok, {
      node: reader.nodeId,
      gotLen: bytes.length,
      expectedLen: payload.length,
    });
    if (ok) {
      largeDone = true;
      savescum.reachable("s3_large_object_ok");
    }
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(large)", reader, st, err);
    if (st === 404) {
      savescum.always("s3_large_object_durable", false, { node: reader.nodeId, key });
    }
  }
}

// ============================================================================
// Milestone 4 Oracles: Heavy Churn / Raft Compaction, InstallSnapshot Catch-up,
// Background Anti-Entropy Repair, and Two-Phase GC vs Concurrent Read Races
// ============================================================================

async function doChurnAndCompactionBurst(): Promise<void> {
  const writer = pickNode();
  const burstOps = 10 + savescum.randomInt(6);
  let lastKey = "churn/c0.dat";
  let lastPayload = "";
  let lastEtag = "";
  let lastCommitted = false;

  for (let i = 0; i < burstOps; i++) {
    churnSeq += 1;
    const key = `churn/c${i % 2}.dat`;
    const payload = buildPayload(key, churnSeq, 2 + (churnSeq % 4));
    const expectedEtag = md5Etag(payload);
    try {
      const res = await writer.client.send(
        new PutObjectCommand({
          Bucket: DATA_BUCKET,
          Key: key,
          Body: payload,
          ContentType: "application/octet-stream",
        }),
        { abortSignal: abortSignal() }
      );
      savescum.always("s3_churn_put_etag_valid", (res.ETag ?? "") === expectedEtag, {
        node: writer.nodeId,
        key,
        got: res.ETag,
        expected: expectedEtag,
      });
      lastKey = key;
      lastPayload = payload;
      lastEtag = expectedEtag;
      lastCommitted = true;
    } catch (err) {
      assertAllowedHttpStatus("PutObject(churn)", writer, httpStatusOf(err), err);
      break;
    }
  }

  // Delete the alternate scratch key and abort a multipart upload to generate orphan blobs for GC.
  const delKey = lastKey === "churn/c0.dat" ? "churn/c1.dat" : "churn/c0.dat";
  try {
    await writer.client.send(
      new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: delKey }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("DeleteObject(churn)", writer, httpStatusOf(err), err);
  }

  try {
    const abKey = `churn/aborted-${churnSeq}.bin`;
    const init = await writer.client.send(
      new CreateMultipartUploadCommand({ Bucket: DATA_BUCKET, Key: abKey }),
      { abortSignal: abortSignal() }
    );
    if (init.UploadId) {
      await writer.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: abKey,
          UploadId: init.UploadId,
          PartNumber: 1,
          Body: Buffer.from(`churn-aborted-part-${churnSeq}`),
        }),
        { abortSignal: abortSignal() }
      );
      await writer.client.send(
        new AbortMultipartUploadCommand({
          Bucket: DATA_BUCKET,
          Key: abKey,
          UploadId: init.UploadId,
        }),
        { abortSignal: abortSignal() }
      );
    }
  } catch (err) {
    assertAllowedHttpStatus("AbortMultipart(churn)", writer, httpStatusOf(err), err);
  }

  // Verify the surviving scratch key on a DIFFERENT node (exercises cross-node read + snapshot/repair integrity).
  if (lastCommitted) {
    const reader = pickNode(writer.index);
    try {
      const got = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: lastKey }),
        { abortSignal: abortSignal() }
      );
      const body = (await got.Body?.transformToString()) ?? "";
      savescum.always(
        "s3_churn_surviving_key_exact",
        body === lastPayload && got.ETag === lastEtag,
        { node: reader.nodeId, key: lastKey, gotEtag: got.ETag, expectedEtag: lastEtag }
      );
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(churn)", reader, st, err);
      if (st === 404) {
        savescum.always("s3_churn_surviving_key_durable", false, {
          node: reader.nodeId,
          key: lastKey,
        });
      }
    }
  }
}

async function doGcConcurrentReadRace(): Promise<void> {
  gcRaceSeq += 1;
  const key = `gcrace/k-${gcRaceSeq}.dat`;
  const v1 = buildPayload(key, gcRaceSeq * 10 + 1, 16);
  const v2 = buildPayload(key, gcRaceSeq * 10 + 2, 16);
  const etag1 = md5Etag(v1);
  const etag2 = md5Etag(v2);

  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const n3 = activeNodes().find((n) => n.index !== n1.index && n.index !== n2.index) ?? n1;

  try {
    await n1.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: v1 }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(gcrace-v1)", n1, httpStatusOf(err), err);
    return;
  }

  // Race concurrent reads on n2 & n3 against an immediate overwrite (v2) + delete on n1!
  // Any read returning 200 MUST return intact v1 or v2 (never torn/corrupt/500).
  const readOne = async (reader: NodeTarget): Promise<boolean> => {
    try {
      const got = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
        { abortSignal: abortSignal() }
      );
      const body = (await got.Body?.transformToString()) ?? "";
      const validV1 = body === v1 && got.ETag === etag1;
      const validV2 = body === v2 && got.ETag === etag2;
      savescum.always("s3_gc_read_race_intact", validV1 || validV2, {
        node: reader.nodeId,
        key,
        gotEtag: got.ETag,
        etag1,
        etag2,
      });
      return validV1 || validV2;
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(gcrace)", reader, st, err);
      return st === 404;
    }
  };

  const mutator = async (): Promise<void> => {
    try {
      await n1.client.send(
        new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: v2 }),
        { abortSignal: abortSignal() }
      );
      await n1.client.send(
        new DeleteObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
        { abortSignal: abortSignal() }
      );
    } catch (err) {
      assertAllowedHttpStatus("Mutate(gcrace)", n1, httpStatusOf(err), err);
    }
  };

  const [r2Ok, r3Ok] = await Promise.all([readOne(n2), readOne(n3), mutator()]);
  if (r2Ok && r3Ok) {
    savescum.reachable("gc_concurrent_read_race_ok");
  }
}

// ============================================================================
// Milestone 5 Oracles: Prometheus /metrics, OTel traceparent, EC & Dynamic Membership
// ============================================================================

async function doMetricsAndOtelCheck(node: NodeTarget): Promise<void> {
  // 1. Scrape Prometheus text exposition on GET /metrics.
  try {
    const res = await fetch(`${node.endpoint}/metrics`, {
      method: "GET",
      headers: { connection: "close" },
      signal: abortSignal(1200),
    });
    if (res.status === 200) {
      const text = await res.text();
      const valid =
        text.includes("# HELP") &&
        text.includes("# TYPE") &&
        text.includes("sanguine_http_requests_total") &&
        text.includes("sanguine_raft_term") &&
        text.includes("sanguine_raft_voters") &&
        text.includes("sanguine_ec_objects_encoded_total") &&
        text.includes("sanguine_ec_shards_reconstructed_total") &&
        text.includes("sanguine_blob_gc_reclaimed_total");
      savescum.always("metrics_endpoint_valid", valid, {
        node: node.nodeId,
        len: text.length,
        preview: text.slice(0, 240),
      });
      if (valid) {
        savescum.reachable("metrics_endpoint_scraped");
      }
    } else {
      savescum.always("metrics_no_5xx", res.status < 500, {
        node: node.nodeId,
        status: res.status,
      });
    }
  } catch {
    // Transient network fault or node crash during scrape.
  }

  // 2. Verify W3C OTel traceparent propagation across S3 requests & leader forwarding.
  const traceId = "4bf92f3577b34da6a3ce929d0e0e4736";
  const parentSpan = "00f067aa0ba902b7";
  const incomingTp = `00-${traceId}-${parentSpan}-01`;
  const path = `/${DATA_BUCKET}/${SENTINEL_KEY}`;
  const hdrs = {
    ...buildSigV4Headers({
      method: "GET",
      path,
      hostHeader: node.hostHeader,
      date: new Date(),
    }),
    traceparent: incomingTp,
  };
  const tpRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: path,
    headers: hdrs,
  });
  if (tpRes !== null && tpRes.status === 200) {
    const outTp = tpRes.headers["traceparent"] ?? "";
    const parts = outTp.split("-");
    const ok =
      parts.length === 4 &&
      parts[0] === "00" &&
      parts[1] === traceId &&
      parts[2] !== parentSpan &&
      (parts[2]?.length ?? 0) === 16;
    savescum.always("otel_traceparent_propagated", ok, {
      node: node.nodeId,
      incomingTp,
      outTp,
    });
    if (ok) {
      savescum.reachable("otel_traceparent_ok");
    }
  }
}

async function doAdminClusterAndJointReconfig(node: NodeTarget): Promise<void> {
  // 1. Inspect GET /_admin/cluster (SigV4 authenticated) to read live Raft voter set & leader.
  const getHdrs = buildSigV4Headers({
    method: "GET",
    path: "/_admin/cluster",
    hostHeader: node.hostHeader,
    date: new Date(),
  });
  const getRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: "/_admin/cluster",
    headers: getHdrs,
  });

  let curVoters: number[] | null = null;
  let curLeaderId: number | null = null;
  let isJoint = false;

  if (getRes !== null && getRes.status === 200) {
    try {
      const parsed = JSON.parse(getRes.body.toString("utf8")) as {
        voters?: unknown;
        is_joint?: unknown;
        leader_id?: unknown;
        storage_mode?: unknown;
        joint_configs_committed?: unknown;
      };
      const votersArr = Array.isArray(parsed.voters)
        ? parsed.voters.filter((x): x is number => typeof x === "number")
        : [];
      const votersOk = votersArr.length >= 3 && votersArr.length <= nodes.length;
      const modeOk = parsed.storage_mode === "ec-2+1";
      savescum.always("admin_cluster_json_valid", votersOk && modeOk, {
        node: node.nodeId,
        parsed,
      });
      if (votersOk && modeOk) {
        savescum.reachable("admin_cluster_inspected");
        curVoters = votersArr;
        isJoint = parsed.is_joint === true;
        curLeaderId = typeof parsed.leader_id === "number" ? parsed.leader_id : null;
        if (!isJoint) {
          activeVoterIds = new Set(votersArr);
        }
      }
      if (typeof parsed.joint_configs_committed === "number" && parsed.joint_configs_committed > 0) {
        savescum.reachable("raft_joint_config_committed");
      }
    } catch {
      savescum.always("admin_cluster_json_valid", false, {
        node: node.nodeId,
        body: getRes.body.toString("utf8").slice(0, 200),
      });
    }
  }

  if (curVoters === null || isJoint || nodes.length < 4) {
    return;
  }

  // 2. Jepsen-style live membership chaos via POST /_admin/cluster/members:
  //    - When at 3 voters: ADD the 4th standby node (3 -> 4), then immediately serve linearizable
  //      S3 traffic directly through the newly joined node!
  //    - When at 4 voters: REMOVE either the current Raft leader (50%: tests live leader self-removal
  //      & step-down!) or a follower (50%: tests live follower removal!) back to 3 voters (4 -> 3),
  //      then verify surviving voters continue serving linearizably without data loss!
  if (curVoters.length === 3) {
    const standby = nodes.find((n) => !curVoters!.includes(n.index));
    if (!standby) return;

    const payload = {
      action: "add",
      node_id: standby.nodeId,
      endpoint: `${standby.host}:${standby.port}`,
    };
    const body = Buffer.from(JSON.stringify(payload), "utf8");
    const postHdrs = {
      ...buildSigV4Headers({
        method: "POST",
        path: "/_admin/cluster/members",
        hostHeader: node.hostHeader,
        body,
        date: new Date(),
      }),
      "Content-Type": "application/json",
    };
    const postRes = await rawHttpRequest({
      host: node.host,
      port: node.port,
      method: "POST",
      target: "/_admin/cluster/members",
      headers: postHdrs,
      body,
      timeoutMs: 4000,
    });
    if (postRes !== null) {
      if (postRes.status === 200) {
        try {
          const parsed = JSON.parse(postRes.body.toString("utf8")) as {
            voters?: unknown;
            is_joint?: unknown;
            joint_configs_committed?: unknown;
          };
          const newVoters = Array.isArray(parsed.voters)
            ? parsed.voters.filter((x): x is number => typeof x === "number")
            : [];
          const ok =
            newVoters.length === 4 &&
            newVoters.includes(standby.index) &&
            parsed.is_joint === false &&
            typeof parsed.joint_configs_committed === "number" &&
            parsed.joint_configs_committed >= 1;
          savescum.always("raft_member_add_valid", ok, {
            node: node.nodeId,
            added: standby.nodeId,
            parsed,
          });
          if (ok) {
            activeVoterIds = new Set(newVoters);
            savescum.reachable("raft_member_added");
            savescum.reachable("raft_joint_config_committed");
            if (standby.index === 4) {
              savescum.reachable("raft_node_4_joined");
            }
            // Immediately read sentinel through the newly joined member to prove linearizable catch-up!
            try {
              const got = await standby.client.send(
                new GetObjectCommand({ Bucket: DATA_BUCKET, Key: SENTINEL_KEY }),
                { abortSignal: abortSignal() }
              );
              const txt = (await got.Body?.transformToString()) ?? "";
              savescum.always("s3_joined_node_linearizable_get", txt === SENTINEL_BODY, {
                node: standby.nodeId,
                got: txt,
              });
              if (txt === SENTINEL_BODY) {
                savescum.reachable("s3_joined_member_served");
                savescum.reachable(`s3_node_${standby.index}_served`);
              }
            } catch (err) {
              const st = httpStatusOf(err);
              assertAllowedHttpStatus("GetObject(joined-node)", standby, st, err);
              if (st === 404) {
                savescum.always("s3_joined_node_durable", false, {
                  node: standby.nodeId,
                  key: SENTINEL_KEY,
                });
              }
            }
          }
        } catch {
          savescum.always("raft_member_add_valid", false, {
            node: node.nodeId,
            body: postRes.body.toString("utf8").slice(0, 200),
          });
        }
      } else if (postRes.status !== 409 && postRes.status !== 503 && postRes.status !== 403) {
        savescum.always("admin_members_no_unexpected_error", postRes.status < 500, {
          node: node.nodeId,
          op: "add",
          status: postRes.status,
        });
      }
    }
  } else if (curVoters.length === 4) {
    // 50% remove the current Raft leader (live leader step-down!), 50% remove a follower!
    const removeLeader = curLeaderId !== null && curVoters.includes(curLeaderId) && savescum.randomInt(2) === 0;
    const victimId = removeLeader
      ? curLeaderId!
      : curVoters.filter((id) => id !== curLeaderId)[
          savescum.randomInt(Math.max(1, curVoters.filter((id) => id !== curLeaderId).length))
        ] ?? curVoters[curVoters.length - 1]!;
    const victim = nodes.find((n) => n.index === victimId);
    if (!victim) return;

    const targetNode =
      nodes.find((n) => curVoters!.includes(n.index) && n.index !== victimId) ?? node;

    const payload = { action: "remove", node_id: victim.nodeId };
    const body = Buffer.from(JSON.stringify(payload), "utf8");
    const postHdrs = {
      ...buildSigV4Headers({
        method: "POST",
        path: "/_admin/cluster/members",
        hostHeader: targetNode.hostHeader,
        body,
        date: new Date(),
      }),
      "Content-Type": "application/json",
    };
    const postRes = await rawHttpRequest({
      host: targetNode.host,
      port: targetNode.port,
      method: "POST",
      target: "/_admin/cluster/members",
      headers: postHdrs,
      body,
      timeoutMs: 4000,
    });
    if (postRes !== null) {
      if (postRes.status === 200) {
        try {
          const parsed = JSON.parse(postRes.body.toString("utf8")) as {
            voters?: unknown;
            is_joint?: unknown;
            joint_configs_committed?: unknown;
          };
          const newVoters = Array.isArray(parsed.voters)
            ? parsed.voters.filter((x): x is number => typeof x === "number")
            : [];
          const ok =
            newVoters.length === 3 &&
            !newVoters.includes(victimId) &&
            parsed.is_joint === false &&
            typeof parsed.joint_configs_committed === "number" &&
            parsed.joint_configs_committed >= 1;
          savescum.always("raft_member_remove_valid", ok, {
            node: targetNode.nodeId,
            removed: victim.nodeId,
            removeLeader,
            parsed,
          });
          if (ok) {
            activeVoterIds = new Set(newVoters);
            savescum.reachable("raft_member_removed");
            savescum.reachable("raft_joint_config_committed");
            if (removeLeader) {
              savescum.reachable("raft_leader_removed_stepdown");
            }
            // Verify surviving cluster continues serving linearizable S3 reads intact!
            const survivor = nodes.find((n) => newVoters.includes(n.index));
            if (survivor) {
              try {
                const got = await survivor.client.send(
                  new GetObjectCommand({ Bucket: DATA_BUCKET, Key: SENTINEL_KEY }),
                  { abortSignal: abortSignal() }
                );
                const txt = (await got.Body?.transformToString()) ?? "";
                savescum.always("s3_post_remove_linearizable_get", txt === SENTINEL_BODY, {
                  node: survivor.nodeId,
                  removed: victim.nodeId,
                  got: txt,
                });
                if (txt === SENTINEL_BODY) {
                  savescum.reachable("s3_post_remove_served");
                }
              } catch (err) {
                const st = httpStatusOf(err);
                assertAllowedHttpStatus("GetObject(post-remove)", survivor, st, err);
                if (st === 404) {
                  savescum.always("s3_post_remove_durable", false, {
                    node: survivor.nodeId,
                    removed: victim.nodeId,
                  });
                }
              }
            }
          }
        } catch {
          savescum.always("raft_member_remove_valid", false, {
            node: targetNode.nodeId,
            body: postRes.body.toString("utf8").slice(0, 200),
          });
        }
      } else if (postRes.status !== 409 && postRes.status !== 503 && postRes.status !== 403) {
        savescum.always("admin_members_no_unexpected_error", postRes.status < 500, {
          node: targetNode.nodeId,
          op: "remove",
          status: postRes.status,
        });
      }
    }
  }
}

// ============================================================================
// Milestone 6 Oracles: Bucket Versioning, Delete Markers, Object Tagging,
// and Raft-Replicated Bucket Lifecycle Expiration + GC Reclamation
// ============================================================================

async function ensureVersionedBucket(node: NodeTarget): Promise<boolean> {
  if (verBucketReady) return true;
  try {
    await node.client.send(new CreateBucketCommand({ Bucket: VERSIONED_BUCKET }), {
      abortSignal: abortSignal(),
    });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("CreateBucket(ver)", node, st, err);
    if (st !== 409) return false;
  }
  try {
    await node.client.send(
      new PutBucketVersioningCommand({
        Bucket: VERSIONED_BUCKET,
        VersioningConfiguration: { Status: "Enabled" },
      }),
      { abortSignal: abortSignal() }
    );
    const gv = await node.client.send(
      new GetBucketVersioningCommand({ Bucket: VERSIONED_BUCKET }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_versioning_status_enabled", gv.Status === "Enabled", {
      node: node.nodeId,
      status: gv.Status ?? null,
    });
    if (gv.Status === "Enabled") {
      verBucketReady = true;
      savescum.reachable("s3_versioning_enabled_ok");
      return true;
    }
    return false;
  } catch (err) {
    assertAllowedHttpStatus("Put/GetBucketVersioning", node, httpStatusOf(err), err);
    return false;
  }
}

async function doBucketVersioningCheck(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  if (!(await ensureVersionedBucket(n1))) return;

  verSeq += 1;
  const key = `ver/obj-${verSeq}.dat`;
  const body1 = buildPayload(key, verSeq * 10 + 1, 6);
  const body2 = buildPayload(key, verSeq * 10 + 2, 10);

  let v1: string | undefined;
  let v2: string | undefined;
  try {
    const p1 = await n1.client.send(
      new PutObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key, Body: body1 }),
      { abortSignal: abortSignal() }
    );
    v1 = p1.VersionId;
  } catch (err) {
    assertAllowedHttpStatus("PutObject(ver-v1)", n1, httpStatusOf(err), err);
    return;
  }
  if (!v1 || v1 === "null") {
    savescum.always("s3_versioning_generates_version_id", false, { node: n1.nodeId, key, v1: v1 ?? null });
    return;
  }

  try {
    const p2 = await n2.client.send(
      new PutObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key, Body: body2 }),
      { abortSignal: abortSignal() }
    );
    v2 = p2.VersionId;
  } catch (err) {
    assertAllowedHttpStatus("PutObject(ver-v2)", n2, httpStatusOf(err), err);
    return;
  }
  if (!v2 || v2 === "null") return;

  savescum.always("s3_versioning_distinct_ids", v1 !== v2, { key, v1, v2 });
  savescum.reachable("s3_versioning_put_ok");

  // Cross-node GET of noncurrent v1 and current v2.
  const n3 = pickNode(n2.index);
  try {
    const g1 = await n3.client.send(
      new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key, VersionId: v1 }),
      { abortSignal: abortSignal() }
    );
    const t1 = (await g1.Body?.transformToString()) ?? "";
    savescum.always("s3_versioning_get_exact", t1 === body1 && g1.VersionId === v1, {
      node: n3.nodeId,
      key,
      wantVid: v1,
      gotVid: g1.VersionId ?? null,
    });
    if (t1 === body1) savescum.reachable("s3_versioning_noncurrent_read_ok");
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(ver-v1)", n3, st, err);
    if (st === 404) {
      savescum.always("s3_versioning_noncurrent_durable", false, { node: n3.nodeId, key, v1 });
    }
  }

  // Delete without VersionId -> inserts Delete Marker!
  let dmVid: string | undefined;
  try {
    const dRes = await n1.client.send(
      new DeleteObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    dmVid = dRes.VersionId;
    savescum.always("s3_versioning_delete_creates_marker", dRes.DeleteMarker === true && !!dmVid, {
      node: n1.nodeId,
      key,
      deleteMarker: dRes.DeleteMarker ?? null,
      dmVid: dmVid ?? null,
    });
    if (dRes.DeleteMarker === true && dmVid) {
      savescum.reachable("s3_versioning_delete_marker_created");
    }
  } catch (err) {
    assertAllowedHttpStatus("DeleteObject(ver-dm)", n1, httpStatusOf(err), err);
    return;
  }
  if (!dmVid) return;

  // GET without VersionId MUST return 404 NoSuchKey while Delete Marker is latest!
  try {
    await n2.client.send(
      new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_versioning_dm_hides_key", false, {
      node: n2.nodeId,
      key,
      reason: "GET succeeded even though current version is a Delete Marker",
    });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(ver-dm-404)", n2, st, err);
    if (st === 404) {
      savescum.reachable("s3_versioning_dm_404_ok");
    }
  }

  // ListObjectVersions must include v1, v2, and the Delete Marker!
  try {
    const lv = await n2.client.send(
      new ListObjectVersionsCommand({ Bucket: VERSIONED_BUCKET, Prefix: key }),
      { abortSignal: abortSignal() }
    );
    const hasV1 = (lv.Versions ?? []).some((x) => x.Key === key && x.VersionId === v1);
    const hasV2 = (lv.Versions ?? []).some((x) => x.Key === key && x.VersionId === v2);
    const hasDm = (lv.DeleteMarkers ?? []).some((x) => x.Key === key && x.VersionId === dmVid && x.IsLatest === true);
    savescum.always("s3_versioning_list_contains_all", hasV1 && hasV2 && hasDm, {
      node: n2.nodeId,
      key,
      hasV1,
      hasV2,
      hasDm,
    });
    if (hasV1 && hasV2 && hasDm) {
      savescum.reachable("s3_versioning_list_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("ListObjectVersions", n2, httpStatusOf(err), err);
  }

  // DeleteBucket on non-empty versioned bucket MUST fail with 409!
  try {
    await n1.client.send(new DeleteBucketCommand({ Bucket: VERSIONED_BUCKET }), {
      abortSignal: abortSignal(),
    });
    savescum.always("s3_versioning_bucket_not_empty_enforced", false, { node: n1.nodeId });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("DeleteBucket(ver-nonempty)", n1, st, err);
    if (st === 409) {
      savescum.reachable("s3_versioning_bucket_not_empty_409");
    }
  }

  // Permanently delete the Delete Marker -> MUST restore v2 as current immediately!
  try {
    await n3.client.send(
      new DeleteObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key, VersionId: dmVid }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("DeleteObject(ver-remove-dm)", n3, httpStatusOf(err), err);
    return;
  }

  try {
    const gRestored = await n1.client.send(
      new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const txt = (await gRestored.Body?.transformToString()) ?? "";
    const ok = txt === body2 && gRestored.VersionId === v2;
    savescum.always("s3_versioning_dm_restore_exact", ok, {
      node: n1.nodeId,
      key,
      gotVid: gRestored.VersionId ?? null,
      wantVid: v2,
    });
    if (ok) savescum.reachable("s3_versioning_dm_restored_ok");
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("GetObject(ver-restored)", n1, st, err);
    if (st === 404) {
      savescum.always("s3_versioning_dm_restore_durable", false, { node: n1.nodeId, key, v2 });
    }
  }
}

async function doObjectTaggingCheck(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const useVersioned = await ensureVersionedBucket(n1);
  const bucket = useVersioned ? VERSIONED_BUCKET : DATA_BUCKET;

  tagSeq += 1;
  const key = `tags/obj-${tagSeq}.txt`;
  let vid: string | undefined;

  try {
    const put = await n1.client.send(
      new PutObjectCommand({
        Bucket: bucket,
        Key: key,
        Body: `tagged-payload-${tagSeq}`,
        Tagging: "env=chaos&tier=hot",
      }),
      { abortSignal: abortSignal() }
    );
    vid = put.VersionId;
  } catch (err) {
    assertAllowedHttpStatus("PutObject(tagging)", n1, httpStatusOf(err), err);
    return;
  }

  // Verify GetObjectTagging & HeadObject x-amz-tagging-count on a different node.
  try {
    const gt = await n2.client.send(
      new GetObjectTaggingCommand({ Bucket: bucket, Key: key, VersionId: vid }),
      { abortSignal: abortSignal() }
    );
    const map = new Map((gt.TagSet ?? []).map((t) => [t.Key ?? "", t.Value ?? ""]));
    const ok = map.size === 2 && map.get("env") === "chaos" && map.get("tier") === "hot";
    savescum.always("s3_tagging_roundtrip_exact", ok, {
      node: n2.nodeId,
      key,
      tags: gt.TagSet ?? [],
    });
    if (ok) savescum.reachable("s3_tagging_put_get_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObjectTagging", n2, httpStatusOf(err), err);
  }

  // Update tags via PutObjectTagging.
  try {
    await n2.client.send(
      new PutObjectTaggingCommand({
        Bucket: bucket,
        Key: key,
        VersionId: vid,
        Tagging: { TagSet: [{ Key: "env", Value: "updated" }] },
      }),
      { abortSignal: abortSignal() }
    );
    const gt2 = await n1.client.send(
      new GetObjectTaggingCommand({ Bucket: bucket, Key: key, VersionId: vid }),
      { abortSignal: abortSignal() }
    );
    const ok =
      (gt2.TagSet ?? []).length === 1 &&
      gt2.TagSet?.[0]?.Key === "env" &&
      gt2.TagSet?.[0]?.Value === "updated";
    savescum.always("s3_tagging_update_exact", ok, {
      node: n1.nodeId,
      key,
      tags: gt2.TagSet ?? [],
    });
    if (ok) savescum.reachable("s3_tagging_updated_ok");
  } catch (err) {
    assertAllowedHttpStatus("PutObjectTagging", n2, httpStatusOf(err), err);
  }

  // >10 tags MUST be rejected with 400 InvalidTag!
  try {
    await n1.client.send(
      new PutObjectTaggingCommand({
        Bucket: bucket,
        Key: key,
        VersionId: vid,
        Tagging: {
          TagSet: Array.from({ length: 11 }, (_, idx) => ({ Key: `k${idx}`, Value: `v${idx}` })),
        },
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_tagging_invalid_rejected", false, { node: n1.nodeId, key });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("PutObjectTagging(invalid)", n1, st, err);
    if (st === 400) savescum.reachable("s3_tagging_invalid_400_ok");
  }

  // DeleteObjectTagging clears tags cleanly.
  try {
    await n1.client.send(
      new DeleteObjectTaggingCommand({ Bucket: bucket, Key: key, VersionId: vid }),
      { abortSignal: abortSignal() }
    );
    const gt3 = await n2.client.send(
      new GetObjectTaggingCommand({ Bucket: bucket, Key: key, VersionId: vid }),
      { abortSignal: abortSignal() }
    );
    const ok = (gt3.TagSet ?? []).length === 0;
    savescum.always("s3_tagging_delete_exact", ok, {
      node: n2.nodeId,
      key,
      tags: gt3.TagSet ?? [],
    });
    if (ok) savescum.reachable("s3_tagging_deleted_ok");
  } catch (err) {
    assertAllowedHttpStatus("DeleteObjectTagging", n1, httpStatusOf(err), err);
  }
}

async function ensureLifecycleBucket(node: NodeTarget): Promise<boolean> {
  if (lcBucketReady) return true;
  try {
    await node.client.send(new CreateBucketCommand({ Bucket: LIFECYCLE_BUCKET }), {
      abortSignal: abortSignal(),
    });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("CreateBucket(lc)", node, st, err);
    if (st !== 409) return false;
  }
  try {
    await node.client.send(
      new PutBucketVersioningCommand({
        Bucket: LIFECYCLE_BUCKET,
        VersioningConfiguration: { Status: "Enabled" },
      }),
      { abortSignal: abortSignal() }
    );
    await node.client.send(
      new PutBucketLifecycleConfigurationCommand({
        Bucket: LIFECYCLE_BUCKET,
        LifecycleConfiguration: {
          Rules: [
            {
              ID: "expire-tagged-past-date",
              Status: "Enabled",
              Filter: {
                And: {
                  Prefix: "exp/",
                  Tags: [{ Key: "ttl", Value: "now" }],
                },
              },
              Expiration: { Date: new Date("2020-01-01T00:00:00Z") },
            },
            {
              ID: "expire-noncurrent-fast",
              Status: "Enabled",
              Filter: { Prefix: "nc/" },
              NoncurrentVersionExpiration: { NoncurrentDays: 1 },
            },
            {
              ID: "abort-mpu-fast",
              Status: "Enabled",
              Filter: { Prefix: "mpu/" },
              AbortIncompleteMultipartUpload: { DaysAfterInitiation: 1 },
            },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    const glc = await node.client.send(
      new GetBucketLifecycleConfigurationCommand({ Bucket: LIFECYCLE_BUCKET }),
      { abortSignal: abortSignal() }
    );
    const ok = (glc.Rules ?? []).length === 3;
    savescum.always("s3_lifecycle_config_roundtrip", ok, {
      node: node.nodeId,
      ruleCount: (glc.Rules ?? []).length,
    });
    if (ok) {
      lcBucketReady = true;
      savescum.reachable("s3_lifecycle_config_ok");
      return true;
    }
    return false;
  } catch (err) {
    assertAllowedHttpStatus("Put/GetBucketLifecycle", node, httpStatusOf(err), err);
    return false;
  }
}

async function doBucketLifecycleCheck(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  if (!(await ensureLifecycleBucket(n1))) return;

  // If we have pending objects from an earlier round, verify expiration & preservation!
  if (lcPending !== null) {
    const p = lcPending;
    let expGone = false;
    let ncV1Gone = false;

    try {
      await n2.client.send(
        new GetObjectCommand({ Bucket: LIFECYCLE_BUCKET, Key: p.expKey }),
        { abortSignal: abortSignal() }
      );
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(lc-exp)", n2, st, err);
      if (st === 404) {
        expGone = true;
        savescum.reachable("s3_lifecycle_current_expired_ok");
      }
    }

    // Non-matching tagged keeper MUST NEVER be expired by the tag-filtered rule!
    try {
      const gk = await n1.client.send(
        new GetObjectCommand({ Bucket: LIFECYCLE_BUCKET, Key: p.keepKey }),
        { abortSignal: abortSignal() }
      );
      const kt = (await gk.Body?.transformToString()) ?? "";
      savescum.always("s3_lifecycle_keeper_preserved", kt.startsWith("keep-"), {
        node: n1.nodeId,
        key: p.keepKey,
      });
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(lc-keep)", n1, st, err);
      if (st === 404) {
        savescum.always("s3_lifecycle_keeper_preserved", false, {
          node: n1.nodeId,
          key: p.keepKey,
          reason: "Non-matching keeper object was wrongly expired!",
        });
      }
    }

    // Check noncurrent version expiration & latest version preservation.
    try {
      await n2.client.send(
        new GetObjectCommand({ Bucket: LIFECYCLE_BUCKET, Key: p.ncKey, VersionId: p.ncV1 }),
        { abortSignal: abortSignal() }
      );
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(lc-nc-v1)", n2, st, err);
      if (st === 404) {
        ncV1Gone = true;
        savescum.reachable("s3_lifecycle_noncurrent_expired_ok");
      }
    }

    try {
      const gl = await n1.client.send(
        new GetObjectCommand({ Bucket: LIFECYCLE_BUCKET, Key: p.ncKey }),
        { abortSignal: abortSignal() }
      );
      const lt = (await gl.Body?.transformToString()) ?? "";
      savescum.always("s3_lifecycle_noncurrent_preserved_latest", lt === p.ncV2Body && gl.VersionId === p.ncV2, {
        node: n1.nodeId,
        key: p.ncKey,
        gotVid: gl.VersionId ?? null,
        wantVid: p.ncV2,
      });
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(lc-nc-latest)", n1, st, err);
      if (st === 404) {
        savescum.always("s3_lifecycle_noncurrent_preserved_latest", false, {
          node: n1.nodeId,
          key: p.ncKey,
        });
      }
    }

    if (expGone && ncV1Gone) {
      lcPending = null;
    }
    return;
  }

  // Otherwise seed a fresh lifecycle batch (tagged expirable + non-matching keeper + 2-version nc key + incomplete mpu).
  lcSeq += 1;
  const expKey = `exp/item-${lcSeq}.txt`;
  const keepKey = `exp/keep-${lcSeq}.txt`;
  const ncKey = `nc/ver-${lcSeq}.txt`;
  const ncV2Body = `nc-v2-latest-${lcSeq}`;

  try {
    await n1.client.send(
      new PutObjectCommand({ Bucket: LIFECYCLE_BUCKET, Key: expKey, Body: `expire-${lcSeq}`, Tagging: "ttl=now" }),
      { abortSignal: abortSignal() }
    );
    await n1.client.send(
      new PutObjectCommand({ Bucket: LIFECYCLE_BUCKET, Key: keepKey, Body: `keep-${lcSeq}`, Tagging: "ttl=forever" }),
      { abortSignal: abortSignal() }
    );
    const p1 = await n1.client.send(
      new PutObjectCommand({ Bucket: LIFECYCLE_BUCKET, Key: ncKey, Body: `nc-v1-old-${lcSeq}` }),
      { abortSignal: abortSignal() }
    );
    const p2 = await n2.client.send(
      new PutObjectCommand({ Bucket: LIFECYCLE_BUCKET, Key: ncKey, Body: ncV2Body }),
      { abortSignal: abortSignal() }
    );
    await n1.client.send(
      new CreateMultipartUploadCommand({ Bucket: LIFECYCLE_BUCKET, Key: `mpu/stale-${lcSeq}.bin` }),
      { abortSignal: abortSignal() }
    );
    if (p1.VersionId && p2.VersionId) {
      lcPending = { expKey, keepKey, ncKey, ncV1: p1.VersionId, ncV2: p2.VersionId, ncV2Body };
    }
  } catch (err) {
    assertAllowedHttpStatus("Seed(lifecycle)", n1, httpStatusOf(err), err);
  }
}

// ============================================================================
// Milestone 7 Oracles: Custom User Metadata (x-amz-meta-*) & HTTP Headers,
// UploadPartCopy + ?partNumber=N Reads, Listing encoding-type=url / fetch-owner
// & Response Header Overrides
// ============================================================================

async function doObjectMetadataCheck(): Promise<void> {
  metaSeq += 1;
  const srcKey = `m7meta/src-${metaSeq}.txt`;
  const copyKeepKey = `m7meta/keep-${metaSeq}.txt`;
  const copyReplKey = `m7meta/repl-${metaSeq}.txt`;
  const body = `m7-metadata-payload-${metaSeq}`;
  const mtimeVal = `${1767225600 + metaSeq}.25`;
  const md5B64 = createHash("md5").update(body, "utf8").digest("base64");

  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const n3 = activeNodes().find((n) => n.index !== n1.index && n.index !== n2.index) ?? n1;

  try {
    await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: srcKey,
        Body: body,
        ContentType: "text/plain",
        CacheControl: "public, max-age=1800",
        ContentDisposition: 'inline; filename="orig.txt"',
        ContentLanguage: "en-US",
        Metadata: {
          mtime: mtimeVal,
          md5chksum: md5B64,
          stage: "m7",
        },
      }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(m7-meta)", n1, httpStatusOf(err), err);
    return;
  }

  // Verify HeadObject & GetObject on a different node preserve all x-amz-meta-* & HTTP headers!
  try {
    const hd = await n2.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: srcKey }),
      { abortSignal: abortSignal() }
    );
    const headOk =
      hd.CacheControl === "public, max-age=1800" &&
      hd.ContentDisposition === 'inline; filename="orig.txt"' &&
      hd.ContentLanguage === "en-US" &&
      hd.Metadata?.mtime === mtimeVal &&
      hd.Metadata?.md5chksum === md5B64 &&
      hd.Metadata?.stage === "m7";
    savescum.always("s3_m7_metadata_head_exact", headOk, {
      node: n2.nodeId,
      srcKey,
      cacheControl: hd.CacheControl,
      contentDisposition: hd.ContentDisposition,
      contentLanguage: hd.ContentLanguage,
      metadata: hd.Metadata ?? {},
    });
    if (headOk) savescum.reachable("s3_m7_metadata_roundtrip_ok");
  } catch (err) {
    assertAllowedHttpStatus("HeadObject(m7-meta)", n2, httpStatusOf(err), err);
  }

  try {
    const gt = await n3.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: srcKey }),
      { abortSignal: abortSignal() }
    );
    const txt = (await gt.Body?.transformToString()) ?? "";
    const getOk =
      txt === body &&
      gt.CacheControl === "public, max-age=1800" &&
      gt.Metadata?.mtime === mtimeVal &&
      gt.Metadata?.md5chksum === md5B64;
    savescum.always("s3_m7_metadata_get_exact", getOk, {
      node: n3.nodeId,
      srcKey,
      metadata: gt.Metadata ?? {},
    });
  } catch (err) {
    assertAllowedHttpStatus("GetObject(m7-meta)", n3, httpStatusOf(err), err);
  }

  // CopyObject COPY directive preserves all metadata & HTTP headers.
  try {
    await n2.client.send(
      new CopyObjectCommand({
        Bucket: DATA_BUCKET,
        Key: copyKeepKey,
        CopySource: `${DATA_BUCKET}/${srcKey}`,
      }),
      { abortSignal: abortSignal() }
    );
    const hdKeep = await n3.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: copyKeepKey }),
      { abortSignal: abortSignal() }
    );
    const keepOk =
      hdKeep.CacheControl === "public, max-age=1800" &&
      hdKeep.Metadata?.mtime === mtimeVal &&
      hdKeep.Metadata?.stage === "m7";
    savescum.always("s3_m7_copy_preserves_metadata", keepOk, {
      node: n3.nodeId,
      copyKeepKey,
      cacheControl: hdKeep.CacheControl,
      metadata: hdKeep.Metadata ?? {},
    });
    if (keepOk) savescum.reachable("s3_m7_copy_metadata_preserved_ok");
  } catch (err) {
    assertAllowedHttpStatus("CopyObject(m7-keep)", n2, httpStatusOf(err), err);
  }

  // CopyObject REPLACE directive replaces HTTP headers & user metadata cleanly.
  try {
    await n3.client.send(
      new CopyObjectCommand({
        Bucket: DATA_BUCKET,
        Key: copyReplKey,
        CopySource: `${DATA_BUCKET}/${srcKey}`,
        MetadataDirective: "REPLACE",
        ContentType: "application/json",
        CacheControl: "no-cache",
        Metadata: { replaced: "yes" },
      }),
      { abortSignal: abortSignal() }
    );
    const hdRepl = await n1.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: copyReplKey }),
      { abortSignal: abortSignal() }
    );
    const replOk =
      hdRepl.ContentType === "application/json" &&
      hdRepl.CacheControl === "no-cache" &&
      hdRepl.Metadata?.replaced === "yes" &&
      hdRepl.Metadata?.stage === undefined;
    savescum.always("s3_m7_copy_replaces_metadata", replOk, {
      node: n1.nodeId,
      copyReplKey,
      contentType: hdRepl.ContentType,
      cacheControl: hdRepl.CacheControl,
      metadata: hdRepl.Metadata ?? {},
    });
    if (replOk) savescum.reachable("s3_m7_copy_metadata_replaced_ok");
  } catch (err) {
    assertAllowedHttpStatus("CopyObject(m7-replace)", n3, httpStatusOf(err), err);
  }

  // >2 KiB user metadata MUST be rejected with 400 MetadataTooLarge.
  try {
    await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: `m7meta/toobig-${metaSeq}.txt`,
        Body: "x",
        Metadata: { huge: "Z".repeat(2050) },
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_m7_metadata_too_large_rejected", false, { node: n1.nodeId });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("PutObject(m7-toobig)", n1, st, err);
    if (st === 400) savescum.reachable("s3_m7_metadata_too_large_400_ok");
  }
}

async function doUploadPartCopyCheck(): Promise<void> {
  upcSeq += 1;
  const srcKey = `m7upc/src-${upcSeq}.bin`;
  const dstKey = `m7upc/dst-${upcSeq}.bin`;
  const part1Size = 6144;
  const part2Size = 6144;
  const totalSize = part1Size + part2Size;
  const unit = Buffer.from(`UPC-${upcSeq}-0123456789abcdef`, "utf8");
  const repeats = Math.ceil(totalSize / unit.length);
  const srcBuf = Buffer.concat(Array.from({ length: repeats }, () => unit)).subarray(0, totalSize);
  const p1Expected = srcBuf.subarray(0, part1Size);
  const p2Expected = srcBuf.subarray(part1Size, totalSize);

  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const n3 = activeNodes().find((n) => n.index !== n1.index && n.index !== n2.index) ?? n1;

  try {
    await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: srcKey,
        Body: srcBuf,
        ContentType: "application/octet-stream",
      }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(m7-upc-src)", n1, httpStatusOf(err), err);
    return;
  }

  let uploadId: string | undefined;
  try {
    const init = await n2.client.send(
      new CreateMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        ContentType: "application/octet-stream",
        Metadata: { origin: "upload-part-copy" },
      }),
      { abortSignal: abortSignal() }
    );
    uploadId = init.UploadId;
  } catch (err) {
    assertAllowedHttpStatus("CreateMultipartUpload(m7-upc)", n2, httpStatusOf(err), err);
    return;
  }
  if (!uploadId) return;

  let et1: string | undefined;
  let et2: string | undefined;
  try {
    const c1 = await n3.client.send(
      new UploadPartCopyCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        UploadId: uploadId,
        PartNumber: 1,
        CopySource: `${DATA_BUCKET}/${srcKey}`,
        CopySourceRange: `bytes=0-${part1Size - 1}`,
      }),
      { abortSignal: abortSignal() }
    );
    et1 = c1.CopyPartResult?.ETag;
  } catch (err) {
    assertAllowedHttpStatus("UploadPartCopy(1)", n3, httpStatusOf(err), err);
    return;
  }

  try {
    const c2 = await n1.client.send(
      new UploadPartCopyCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        UploadId: uploadId,
        PartNumber: 2,
        CopySource: `${DATA_BUCKET}/${srcKey}`,
        CopySourceRange: `bytes=${part1Size}-${totalSize - 1}`,
      }),
      { abortSignal: abortSignal() }
    );
    et2 = c2.CopyPartResult?.ETag;
  } catch (err) {
    assertAllowedHttpStatus("UploadPartCopy(2)", n1, httpStatusOf(err), err);
    return;
  }
  if (!et1 || !et2) return;

  const expectedComposite = compositeEtag([et1, et2]);
  try {
    const comp = await n2.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        UploadId: uploadId,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: et1 },
            { PartNumber: 2, ETag: et2 },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_m7_upc_complete_etag", comp.ETag === expectedComposite, {
      node: n2.nodeId,
      got: comp.ETag,
      expected: expectedComposite,
    });
    if (comp.ETag === expectedComposite) {
      savescum.reachable("s3_m7_upload_part_copy_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("CompleteMultipartUpload(m7-upc)", n2, httpStatusOf(err), err);
    return;
  }

  // Verify full assembled GET + preserved CreateMultipartUpload metadata on n3!
  try {
    const got = await n3.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey }),
      { abortSignal: abortSignal() }
    );
    const bytes = Buffer.from(await got.Body!.transformToByteArray());
    const ok =
      bytes.equals(srcBuf) &&
      got.ETag === expectedComposite &&
      got.Metadata?.origin === "upload-part-copy";
    savescum.always("s3_m7_upc_get_exact", ok, {
      node: n3.nodeId,
      dstKey,
      gotLen: bytes.length,
      expectedLen: srcBuf.length,
      metadata: got.Metadata ?? {},
    });
  } catch (err) {
    assertAllowedHttpStatus("GetObject(m7-upc)", n3, httpStatusOf(err), err);
  }

  // Verify ?partNumber=1 GET on n1 and ?partNumber=2 HEAD on n2!
  try {
    const gp1 = await n1.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey, PartNumber: 1 }),
      { abortSignal: abortSignal() }
    );
    const p1Bytes = Buffer.from(await gp1.Body!.transformToByteArray());
    const ok = p1Bytes.equals(p1Expected) && gp1.PartsCount === 2;
    savescum.always("s3_m7_part_number_get_exact", ok, {
      node: n1.nodeId,
      dstKey,
      gotLen: p1Bytes.length,
      wantLen: p1Expected.length,
      partsCount: gp1.PartsCount ?? null,
    });
    if (ok) savescum.reachable("s3_m7_part_number_read_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObject(m7-partNumber=1)", n1, httpStatusOf(err), err);
  }

  try {
    const hp2 = await n2.client.send(
      new HeadObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey, PartNumber: 2 }),
      { abortSignal: abortSignal() }
    );
    const ok = hp2.ContentLength === p2Expected.length && hp2.PartsCount === 2;
    savescum.always("s3_m7_part_number_head_exact", ok, {
      node: n2.nodeId,
      dstKey,
      contentLength: hp2.ContentLength ?? null,
      partsCount: hp2.PartsCount ?? null,
    });
  } catch (err) {
    assertAllowedHttpStatus("HeadObject(m7-partNumber=2)", n2, httpStatusOf(err), err);
  }
}

async function doListingEncodingAndOverridesCheck(): Promise<void> {
  listEncSeq += 1;
  const specialKey = `m7list/item ${listEncSeq}+plus.txt`;
  const body = `m7-override-body-${listEncSeq}`;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  try {
    await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: specialKey,
        Body: body,
        ContentType: "text/plain",
      }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(m7-list)", n1, httpStatusOf(err), err);
    return;
  }

  // 1. Verify raw XML encoding-type=url & fetch-owner=true via SigV4 on a different node!
  const listQuery = "encoding-type=url&fetch-owner=true&list-type=2&prefix=m7list%2F";
  const listPath = `/${DATA_BUCKET}`;
  const listHdrs = buildSigV4Headers({
    method: "GET",
    path: listPath,
    query: listQuery,
    hostHeader: n2.hostHeader,
    date: new Date(),
  });
  const listRes = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "GET",
    target: `${listPath}?${listQuery}`,
    headers: listHdrs,
  });
  if (listRes !== null && listRes.status === 200) {
    const xml = listRes.body.toString("utf8");
    const encodedKey = `m7list/item%20${listEncSeq}%2Bplus.txt`;
    const encOk = xml.includes("<EncodingType>url</EncodingType>") && xml.includes(`<Key>${encodedKey}</Key>`);
    const ownerOk = xml.includes("<Owner><ID>sanguine</ID><DisplayName>sanguine</DisplayName></Owner>");
    savescum.always("s3_m7_encoding_type_url_xml_valid", encOk, {
      node: n2.nodeId,
      encodedKey,
      preview: xml.slice(0, 400),
    });
    savescum.always("s3_m7_fetch_owner_valid", ownerOk, {
      node: n2.nodeId,
      preview: xml.slice(0, 400),
    });
    if (encOk) savescum.reachable("s3_m7_encoding_type_url_ok");
    if (ownerOk) savescum.reachable("s3_m7_fetch_owner_ok");
  }

  // 2. Verify GetObject response header overrides (?response-content-disposition, etc.) via SDK!
  try {
    const ov = await n2.client.send(
      new GetObjectCommand({
        Bucket: DATA_BUCKET,
        Key: specialKey,
        ResponseContentType: "application/pdf",
        ResponseContentDisposition: 'attachment; filename="custom.pdf"',
        ResponseCacheControl: "no-store",
      }),
      { abortSignal: abortSignal() }
    );
    const txt = (await ov.Body?.transformToString()) ?? "";
    const ok =
      txt === body &&
      ov.ContentType === "application/pdf" &&
      ov.ContentDisposition === 'attachment; filename="custom.pdf"' &&
      ov.CacheControl === "no-store";
    savescum.always("s3_m7_response_overrides_exact", ok, {
      node: n2.nodeId,
      specialKey,
      contentType: ov.ContentType,
      contentDisposition: ov.ContentDisposition,
      cacheControl: ov.CacheControl,
    });
    if (ok) savescum.reachable("s3_m7_response_overrides_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObject(m7-overrides)", n2, httpStatusOf(err), err);
  }
}

// ============================================================================
// Adversarial Torture Suite: Concurrent Real-Time Linearizability Storm,
// Cross-Version UploadPartCopy + DeleteMarker Races, Self-Copy & Multipart CAS,
// Suspended Versioning Null Gauntlet, 2.2 MiB EC UploadPartCopy Chaos,
// SigV4 Presigned Override Tamper & Part-Overwrite / Bad-Complete Checks
// ============================================================================

interface LinWriteEvent {
  seq: number;
  etag: string;
  invokeMs: number;
  completeMs: number;
  confirmed: boolean;
}

interface LinReadEvent {
  nodeId: string;
  invokeMs: number;
  completeMs: number;
  observedSeq: number | null; // null = 404
  observedEtag: string | null;
}

async function doConcurrentLinStorm(): Promise<void> {
  concStormSeq += 1;
  const key = `adv-lin/hot-${concStormSeq}.dat`;
  const pool = activeNodes();
  const baseSeq = concStormSeq * 100;

  // Phase 1: Seed initial committed value v1 on a random node so we have a known baseline.
  // Use monotonic `Bun.nanoseconds()` (CLOCK_MONOTONIC) so system `clock_jump` / `clock_skew`
  // faults cannot invert happens-before intervals in the real-time linearizability oracle.
  const seedNode = pickNode();
  const v1Seq = baseSeq + 1;
  const v1Body = buildPayload(key, v1Seq, 6);
  const v1Etag = md5Etag(v1Body);
  const t0 = Bun.nanoseconds();
  try {
    const r = await seedNode.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: v1Body }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_adv_conc_put_etag", r.ETag === v1Etag, {
      node: seedNode.nodeId,
      key,
      got: r.ETag,
      expected: v1Etag,
    });
  } catch (err) {
    assertAllowedHttpStatus("PutObject(adv-lin-seed)", seedNode, httpStatusOf(err), err);
    return;
  }
  const tSeedDone = Bun.nanoseconds();

  const writes: LinWriteEvent[] = [
    { seq: v1Seq, etag: v1Etag, invokeMs: t0, completeMs: tSeedDone, confirmed: true },
  ];
  const reads: LinReadEvent[] = [];

  // Phase 2: Fire 5 CONCURRENT overlapping writers & readers across ALL active nodes!
  // Writers write monotonic strictly distinct sequences (baseSeq+2, baseSeq+3, baseSeq+4),
  // followed by a second wave of readers starting STRICTLY AFTER the concurrent wave finishes.
  const wave1Tasks: Array<Promise<void>> = [];
  for (let wi = 0; wi < 3; wi++) {
    const wNode = pool[wi % pool.length]!;
    const seq = baseSeq + 2 + wi;
    const payload = buildPayload(key, seq, 5 + wi * 3);
    const etag = md5Etag(payload);
    wave1Tasks.push(
      (async () => {
        const inv = Bun.nanoseconds();
        try {
          const res = await wNode.client.send(
            new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: payload }),
            { abortSignal: abortSignal() }
          );
          const done = Bun.nanoseconds();
          savescum.always("s3_adv_conc_put_etag", res.ETag === etag, {
            node: wNode.nodeId,
            key,
            got: res.ETag,
            expected: etag,
          });
          writes.push({ seq, etag, invokeMs: inv, completeMs: done, confirmed: true });
        } catch (err) {
          const st = httpStatusOf(err);
          assertAllowedHttpStatus("PutObject(adv-lin-conc)", wNode, st, err);
          if (st === undefined || st >= 500) {
            writes.push({ seq, etag, invokeMs: inv, completeMs: Bun.nanoseconds(), confirmed: false });
          }
        }
      })()
    );
  }
  for (let ri = 0; ri < 3; ri++) {
    const rNode = pool[(ri + 1) % pool.length]!;
    wave1Tasks.push(
      (async () => {
        const inv = Bun.nanoseconds();
        try {
          const got = await rNode.client.send(
            new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
            { abortSignal: abortSignal() }
          );
          const body = (await got.Body?.transformToString()) ?? "";
          const done = Bun.nanoseconds();
          const framed = verifyPayloadFraming(body, key) && got.ETag === md5Etag(body);
          savescum.always("s3_adv_conc_no_torn_read", framed, {
            node: rNode.nodeId,
            key,
            gotEtag: got.ETag,
          });
          const seqNum = Number(body.split("|")[2] ?? "-1");
          reads.push({
            nodeId: rNode.nodeId,
            invokeMs: inv,
            completeMs: done,
            observedSeq: seqNum,
            observedEtag: got.ETag ?? null,
          });
        } catch (err) {
          const st = httpStatusOf(err);
          assertAllowedHttpStatus("GetObject(adv-lin-conc)", rNode, st, err);
          if (st === 404) {
            reads.push({
              nodeId: rNode.nodeId,
              invokeMs: inv,
              completeMs: Bun.nanoseconds(),
              observedSeq: null,
              observedEtag: null,
            });
          }
        }
      })()
    );
  }
  await Promise.all(wave1Tasks);

  // Phase 3: Write a final post-wave value vFinal STRICTLY AFTER wave 1 completes,
  // then fire parallel reads on ALL active nodes — NONE may observe ANY pre-vFinal value!
  const finalWriter = pickNode();
  const finalSeq = baseSeq + 10;
  const finalBody = buildPayload(key, finalSeq, 8);
  const finalEtag = md5Etag(finalBody);
  const invFinal = Bun.nanoseconds();
  let finalCommitted = false;
  try {
    const r = await finalWriter.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: finalBody }),
      { abortSignal: abortSignal() }
    );
    const doneFinal = Bun.nanoseconds();
    savescum.always("s3_adv_conc_put_etag", r.ETag === finalEtag, {
      node: finalWriter.nodeId,
      key,
      got: r.ETag,
      expected: finalEtag,
    });
    writes.push({
      seq: finalSeq,
      etag: finalEtag,
      invokeMs: invFinal,
      completeMs: doneFinal,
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
        invokeMs: invFinal,
        completeMs: Bun.nanoseconds(),
        confirmed: false,
      });
    }
  }

  if (finalCommitted) {
    await Promise.all(
      pool.map(async (rNode) => {
        const inv = Bun.nanoseconds();
        try {
          const got = await rNode.client.send(
            new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
            { abortSignal: abortSignal() }
          );
          const body = (await got.Body?.transformToString()) ?? "";
          const done = Bun.nanoseconds();
          const framed = verifyPayloadFraming(body, key) && got.ETag === md5Etag(body);
          savescum.always("s3_adv_conc_no_torn_read", framed, {
            node: rNode.nodeId,
            key,
            gotEtag: got.ETag,
          });
          const seqNum = Number(body.split("|")[2] ?? "-1");
          reads.push({
            nodeId: rNode.nodeId,
            invokeMs: inv,
            completeMs: done,
            observedSeq: seqNum,
            observedEtag: got.ETag ?? null,
          });
        } catch (err) {
          const st = httpStatusOf(err);
          assertAllowedHttpStatus("GetObject(adv-lin-post)", rNode, st, err);
          if (st === 404) {
            reads.push({
              nodeId: rNode.nodeId,
              invokeMs: inv,
              completeMs: Bun.nanoseconds(),
              observedSeq: null,
              observedEtag: null,
            });
          }
        }
      })
    );
  }

  // Real-time linearizability check:
  // For every read R:
  //  1) Because v1 completed before R was invoked, R MUST NEVER return 404 (absent)!
  //  2) R's observed write W must exist in `writes` and must have been invoked before R completed.
  //  3) There cannot exist any confirmed write W2 that completed strictly BEFORE R was invoked AND
  //     was invoked strictly AFTER W completed (real-time stale-read impossibility!).
  const writeBySeq = new Map(writes.map((w) => [w.seq, w]));
  let allLinOk = true;
  for (const r of reads) {
    if (r.observedSeq === null) {
      // A confirmed write (v1) completed strictly before all wave1/wave3 reads started!
      if (tSeedDone < r.invokeMs) {
        allLinOk = false;
        savescum.always("s3_adv_conc_lin_realtime", false, {
          key,
          node: r.nodeId,
          reason: "Read returned 404 after confirmed PutObject completed!",
        });
      }
      continue;
    }
    const obsW = writeBySeq.get(r.observedSeq);
    if (!obsW) {
      allLinOk = false;
      savescum.always("s3_adv_conc_lin_realtime", false, {
        key,
        node: r.nodeId,
        reason: "Read returned unknown seq never written!",
        observedSeq: r.observedSeq,
      });
      continue;
    }
    // Check if obsW was strictly superseded by a confirmed write W2 before R was even invoked!
    const superseded = writes.some(
      (w2) =>
        w2.confirmed &&
        w2.seq !== obsW.seq &&
        w2.invokeMs > obsW.completeMs &&
        w2.completeMs < r.invokeMs
    );
    if (superseded) {
      allLinOk = false;
      savescum.always("s3_adv_conc_lin_realtime", false, {
        key,
        node: r.nodeId,
        observedSeq: r.observedSeq,
        obsW,
        readInvokeMs: r.invokeMs,
        reason: "Stale read: observed write was strictly overwritten before read started!",
      });
    } else {
      savescum.always("s3_adv_conc_lin_realtime", true, { key, node: r.nodeId });
    }
  }

  if (allLinOk && reads.length >= 2) {
    savescum.reachable("s3_adv_conc_storm_ok");
    if (finalCommitted && new Set(reads.map((r) => r.nodeId)).size >= 2) {
      savescum.reachable("s3_adv_conc_multinode_overlap_ok");
    }
  }
}

async function doVersioningCopyMetaStorm(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const n3 = activeNodes().find((n) => n.index !== n1.index && n.index !== n2.index) ?? n1;
  if (!(await ensureVersionedBucket(n1))) return;

  verUpcSeq += 1;
  const srcKey = `adv-ver/src-${verUpcSeq}.bin`;
  const dstKey = `adv-ver/assembled-${verUpcSeq}.bin`;
  const v1Buf = Buffer.from(`V1-${verUpcSeq}-`.repeat(512), "utf8").subarray(0, 4096);
  const v2Buf = Buffer.from(`V2-${verUpcSeq}-`.repeat(512), "utf8").subarray(0, 4096);
  const v3Buf = Buffer.from(`V3-${verUpcSeq}-`.repeat(512), "utf8").subarray(0, 4096);

  let v1Id: string | undefined;
  let v2Id: string | undefined;
  try {
    const p1 = await n1.client.send(
      new PutObjectCommand({
        Bucket: VERSIONED_BUCKET,
        Key: srcKey,
        Body: v1Buf,
        Metadata: { gen: "v1", run: String(verUpcSeq) },
        Tagging: "gen=v1",
      }),
      { abortSignal: abortSignal() }
    );
    v1Id = p1.VersionId;
    const p2 = await n2.client.send(
      new PutObjectCommand({
        Bucket: VERSIONED_BUCKET,
        Key: srcKey,
        Body: v2Buf,
        Metadata: { gen: "v2", run: String(verUpcSeq) },
        Tagging: "gen=v2",
      }),
      { abortSignal: abortSignal() }
    );
    v2Id = p2.VersionId;
  } catch (err) {
    assertAllowedHttpStatus("PutObject(adv-ver-setup)", n1, httpStatusOf(err), err);
    return;
  }
  if (!v1Id || !v2Id) return;

  let uploadId: string | undefined;
  try {
    const init = await n3.client.send(
      new CreateMultipartUploadCommand({
        Bucket: VERSIONED_BUCKET,
        Key: dstKey,
        Metadata: { assembled: "cross-version" },
      }),
      { abortSignal: abortSignal() }
    );
    uploadId = init.UploadId;
  } catch (err) {
    assertAllowedHttpStatus("CreateMultipartUpload(adv-ver-upc)", n3, httpStatusOf(err), err);
    return;
  }
  if (!uploadId) return;

  // CONCURRENTLY run 3 cross-version UploadPartCopy calls (v1[0..2047], v2[1024..4095], v1[2048..4095])
  // WHILE inserting a Delete Marker on `srcKey`!
  const [c1Res, c2Res, c3Res, dmRes] = await Promise.all([
    n1.client
      .send(
        new UploadPartCopyCommand({
          Bucket: VERSIONED_BUCKET,
          Key: dstKey,
          UploadId: uploadId,
          PartNumber: 1,
          CopySource: `${VERSIONED_BUCKET}/${srcKey}?versionId=${v1Id}`,
          CopySourceRange: "bytes=0-2047",
        }),
        { abortSignal: abortSignal() }
      )
      .catch((err) => {
        assertAllowedHttpStatus("UploadPartCopy(adv-ver-1)", n1, httpStatusOf(err), err);
        return null;
      }),
    n2.client
      .send(
        new UploadPartCopyCommand({
          Bucket: VERSIONED_BUCKET,
          Key: dstKey,
          UploadId: uploadId,
          PartNumber: 2,
          CopySource: `${VERSIONED_BUCKET}/${srcKey}?versionId=${v2Id}`,
          CopySourceRange: "bytes=1024-4095",
        }),
        { abortSignal: abortSignal() }
      )
      .catch((err) => {
        assertAllowedHttpStatus("UploadPartCopy(adv-ver-2)", n2, httpStatusOf(err), err);
        return null;
      }),
    n3.client
      .send(
        new UploadPartCopyCommand({
          Bucket: VERSIONED_BUCKET,
          Key: dstKey,
          UploadId: uploadId,
          PartNumber: 3,
          CopySource: `${VERSIONED_BUCKET}/${srcKey}?versionId=${v1Id}`,
          CopySourceRange: "bytes=2048-4095",
        }),
        { abortSignal: abortSignal() }
      )
      .catch((err) => {
        assertAllowedHttpStatus("UploadPartCopy(adv-ver-3)", n3, httpStatusOf(err), err);
        return null;
      }),
    n2.client
      .send(new DeleteObjectCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey }), {
        abortSignal: abortSignal(),
      })
      .catch((err) => {
        assertAllowedHttpStatus("DeleteObject(adv-ver-dm)", n2, httpStatusOf(err), err);
        return null;
      }),
  ]);

  const et1 = c1Res?.CopyPartResult?.ETag;
  const et2 = c2Res?.CopyPartResult?.ETag;
  const et3 = c3Res?.CopyPartResult?.ETag;
  if (et1 && et2 && et3) {
    try {
      await n1.client.send(
        new CompleteMultipartUploadCommand({
          Bucket: VERSIONED_BUCKET,
          Key: dstKey,
          UploadId: uploadId,
          MultipartUpload: {
            Parts: [
              { PartNumber: 1, ETag: et1 },
              { PartNumber: 2, ETag: et2 },
              { PartNumber: 3, ETag: et3 },
            ],
          },
        }),
        { abortSignal: abortSignal() }
      );
      const wantP1 = v1Buf.subarray(0, 2048);
      const wantP2 = v2Buf.subarray(1024, 4096);
      const wantP3 = v1Buf.subarray(2048, 4096);
      const wantFull = Buffer.concat([wantP1, wantP2, wantP3]);

      const fullGot = await n2.client.send(
        new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: dstKey }),
        { abortSignal: abortSignal() }
      );
      const fullBytes = Buffer.from(await fullGot.Body!.transformToByteArray());
      const fullOk = fullBytes.equals(wantFull) && fullGot.Metadata?.assembled === "cross-version";
      savescum.always("s3_adv_ver_upc_assembled_exact", fullOk, {
        node: n2.nodeId,
        dstKey,
        gotLen: fullBytes.length,
        wantLen: wantFull.length,
      });

      const p2Got = await n3.client.send(
        new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: dstKey, PartNumber: 2 }),
        { abortSignal: abortSignal() }
      );
      const p2Bytes = Buffer.from(await p2Got.Body!.transformToByteArray());
      const p3Head = await n1.client.send(
        new HeadObjectCommand({ Bucket: VERSIONED_BUCKET, Key: dstKey, PartNumber: 3 }),
        { abortSignal: abortSignal() }
      );
      const partsOk =
        p2Bytes.equals(wantP2) &&
        p2Got.PartsCount === 3 &&
        p3Head.ContentLength === wantP3.length &&
        p3Head.PartsCount === 3;
      savescum.always("s3_adv_ver_upc_parts_exact", partsOk, {
        node: n3.nodeId,
        dstKey,
        p2Len: p2Bytes.length,
        p2PartsCount: p2Got.PartsCount ?? null,
        p3Len: p3Head.ContentLength ?? null,
        p3PartsCount: p3Head.PartsCount ?? null,
      });
      if (fullOk && partsOk) {
        savescum.reachable("s3_adv_ver_upc_cross_version_ok");
      }
    } catch (err) {
      assertAllowedHttpStatus("Complete/Get(adv-ver-upc)", n1, httpStatusOf(err), err);
    }
  }

  // Write v3 on top of Delete Marker (or restore) and verify strict per-version isolation of body, metadata & tags!
  try {
    const p3 = await n3.client.send(
      new PutObjectCommand({
        Bucket: VERSIONED_BUCKET,
        Key: srcKey,
        Body: v3Buf,
        Metadata: { gen: "v3", run: String(verUpcSeq) },
        Tagging: "gen=v3",
      }),
      { abortSignal: abortSignal() }
    );
    const v3Id = p3.VersionId;
    if (v3Id) {
      const [g1, g2, g3, t1, t2] = await Promise.all([
        n1.client.send(new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey, VersionId: v1Id }), { abortSignal: abortSignal() }),
        n2.client.send(new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey, VersionId: v2Id }), { abortSignal: abortSignal() }),
        n3.client.send(new GetObjectCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey, VersionId: v3Id }), { abortSignal: abortSignal() }),
        n2.client.send(new GetObjectTaggingCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey, VersionId: v1Id }), { abortSignal: abortSignal() }),
        n3.client.send(new GetObjectTaggingCommand({ Bucket: VERSIONED_BUCKET, Key: srcKey, VersionId: v2Id }), { abortSignal: abortSignal() }),
      ]);
      const b1 = Buffer.from(await g1.Body!.transformToByteArray());
      const b2 = Buffer.from(await g2.Body!.transformToByteArray());
      const b3 = Buffer.from(await g3.Body!.transformToByteArray());
      const isoOk =
        b1.equals(v1Buf) &&
        b2.equals(v2Buf) &&
        b3.equals(v3Buf) &&
        g1.Metadata?.gen === "v1" &&
        g2.Metadata?.gen === "v2" &&
        g3.Metadata?.gen === "v3" &&
        t1.TagSet?.[0]?.Value === "v1" &&
        t2.TagSet?.[0]?.Value === "v2";
      savescum.always("s3_adv_ver_isolation_exact", isoOk, {
        srcKey,
        dmCreated: !!dmRes?.DeleteMarker,
        m1: g1.Metadata,
        m2: g2.Metadata,
        m3: g3.Metadata,
      });
      if (isoOk) savescum.reachable("s3_adv_ver_isolation_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("Verify(adv-ver-isolation)", n3, httpStatusOf(err), err);
  }
}

async function doSelfCopyAndCasMultipart(): Promise<void> {
  selfCopySeq += 1;
  const selfKey = `adv-self/obj-${selfCopySeq}.txt`;
  const casMpuKey = `adv-cas-mpu/race-${selfCopySeq}.bin`;
  const body = `self-copy-payload-${selfCopySeq}`;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  // 1. In-place self-CopyObject (src == dst) with MetadataDirective=REPLACE + TaggingDirective=REPLACE + CopySourceIfMatch!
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
      savescum.always("s3_adv_self_copy_replace_exact", ok, {
        selfKey,
        contentType: got.ContentType,
        cacheControl: got.CacheControl,
        metadata: got.Metadata,
        tags: tags.TagSet,
      });
      if (ok) savescum.reachable("s3_adv_self_copy_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("SelfCopy(adv)", n2, httpStatusOf(err), err);
  }

  // 2. 3-way concurrent CompleteMultipartUpload with IfNoneMatch: "*" across active nodes -> AT MOST ONE winner!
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
  savescum.always("s3_adv_cas_mpu_unique_winner", winners.length <= 1, {
    casMpuKey,
    winnerCount: winners.length,
    winners: winners.map((w) => w.item.node.nodeId),
  });
  for (const o of outcomes) {
    if (o.kind === "lost" && o.status === 412) {
      savescum.reachable("s3_adv_cas_mpu_412");
    }
  }
  if (winners.length === 1) {
    savescum.reachable("s3_adv_cas_mpu_won");
    const win = winners[0]!;
    const reader = pickNode(win.item.node.index);
    try {
      const got = await reader.client.send(
        new GetObjectCommand({ Bucket: DATA_BUCKET, Key: casMpuKey }),
        { abortSignal: abortSignal() }
      );
      const bytes = Buffer.from(await got.Body!.transformToByteArray());
      savescum.always("s3_adv_cas_mpu_winner_exact", bytes.equals(win.item.partBody), {
        node: reader.nodeId,
        casMpuKey,
      });
    } catch (err) {
      assertAllowedHttpStatus("GetObject(adv-cas-mpu)", reader, httpStatusOf(err), err);
    }
  }
}

async function ensureSuspendedBucket(node: NodeTarget): Promise<boolean> {
  if (suspBucketReady) return true;
  try {
    await node.client.send(new CreateBucketCommand({ Bucket: SUSPENDED_BUCKET }), {
      abortSignal: abortSignal(),
    });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("CreateBucket(susp)", node, st, err);
    if (st !== 409) return false;
  }
  suspBucketReady = true;
  return true;
}

async function doSuspendedVersioningGauntlet(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  if (!(await ensureSuspendedBucket(n1))) return;

  suspSeq += 1;
  const key = `susp/k ${suspSeq}+x.txt`;
  const v1Body = `enabled-v1-${suspSeq}`;
  const nullBody1 = `suspended-null-1-${suspSeq}`;
  const nullBody2 = `suspended-null-2-${suspSeq}`;

  try {
    // 1. Enabled -> write v1
    await n1.client.send(
      new PutBucketVersioningCommand({
        Bucket: SUSPENDED_BUCKET,
        VersioningConfiguration: { Status: "Enabled" },
      }),
      { abortSignal: abortSignal() }
    );
    const p1 = await n1.client.send(
      new PutObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key, Body: v1Body }),
      { abortSignal: abortSignal() }
    );
    const v1Id = p1.VersionId;
    if (!v1Id || v1Id === "null") return;

    // 2. Suspend -> write "null" twice (second null replaces first null, MUST keep v1 intact!)
    await n2.client.send(
      new PutBucketVersioningCommand({
        Bucket: SUSPENDED_BUCKET,
        VersioningConfiguration: { Status: "Suspended" },
      }),
      { abortSignal: abortSignal() }
    );
    await n2.client.send(
      new PutObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key, Body: nullBody1 }),
      { abortSignal: abortSignal() }
    );
    await n1.client.send(
      new PutObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key, Body: nullBody2 }),
      { abortSignal: abortSignal() }
    );

    const [gCur, gV1] = await Promise.all([
      n2.client.send(new GetObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key }), { abortSignal: abortSignal() }),
      n1.client.send(new GetObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key, VersionId: v1Id }), { abortSignal: abortSignal() }),
    ]);
    const curTxt = (await gCur.Body?.transformToString()) ?? "";
    const v1Txt = (await gV1.Body?.transformToString()) ?? "";
    const nullOk = curTxt === nullBody2 && gCur.VersionId === "null" && v1Txt === v1Body;
    savescum.always("s3_adv_susp_null_replaces_null_keeps_v1", nullOk, {
      key,
      curVid: gCur.VersionId,
      v1Id,
    });

    // 3. Delete without VersionId while Suspended -> creates "null" Delete Marker, MUST still keep v1!
    const del = await n2.client.send(
      new DeleteObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const gV1After = await n1.client.send(
      new GetObjectCommand({ Bucket: SUSPENDED_BUCKET, Key: key, VersionId: v1Id }),
      { abortSignal: abortSignal() }
    );
    const v1AfterTxt = (await gV1After.Body?.transformToString()) ?? "";
    const dmOk = del.DeleteMarker === true && del.VersionId === "null" && v1AfterTxt === v1Body;
    savescum.always("s3_adv_susp_dm_null_keeps_v1", dmOk, {
      key,
      delDm: del.DeleteMarker,
      delVid: del.VersionId,
    });
    if (nullOk && dmOk) savescum.reachable("s3_adv_susp_versioning_ok");

    // 4. Full max-keys=1 pagination stitch of ListObjectVersions with encoding-type=url!
    let keyMarker: string | undefined;
    let vidMarker: string | undefined;
    let foundV1 = false;
    let foundNullDm = false;
    for (let page = 0; page < 8; page++) {
      const lv = await n2.client.send(
        new ListObjectVersionsCommand({
          Bucket: SUSPENDED_BUCKET,
          Prefix: key,
          MaxKeys: 1,
          EncodingType: "url",
          KeyMarker: keyMarker,
          VersionIdMarker: vidMarker,
        }),
        { abortSignal: abortSignal() }
      );
      for (const v of lv.Versions ?? []) {
        if (v.VersionId === v1Id) foundV1 = true;
      }
      for (const dm of lv.DeleteMarkers ?? []) {
        if (dm.VersionId === "null" && dm.IsLatest) foundNullDm = true;
      }
      if (!lv.IsTruncated) break;
      keyMarker = lv.NextKeyMarker ? decodeURIComponent(lv.NextKeyMarker) : undefined;
      vidMarker = lv.NextVersionIdMarker;
    }
    const pagOk = foundV1 && foundNullDm;
    savescum.always("s3_adv_susp_list_versions_paginated_exact", pagOk, {
      key,
      foundV1,
      foundNullDm,
    });
    if (pagOk) savescum.reachable("s3_adv_susp_list_paginated_ok");
  } catch (err) {
    assertAllowedHttpStatus("SuspendedGauntlet(adv)", n1, httpStatusOf(err), err);
  }
}

async function doLargeEcUpcChaos(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const n3 = activeNodes().find((n) => n.index !== n1.index && n.index !== n2.index) ?? n1;

  // Always check Content-MD5 mismatch rejection -> 400 BadDigest!
  const badMd5Path = `/${DATA_BUCKET}/adv-badmd5.txt`;
  const badMd5Body = Buffer.from("actual-body-bytes", "utf8");
  const wrongMd5B64 = createHash("md5").update("different-bytes", "utf8").digest("base64");
  const md5Hdrs = {
    ...buildSigV4Headers({
      method: "PUT",
      path: badMd5Path,
      hostHeader: n1.hostHeader,
      body: badMd5Body,
      date: new Date(),
    }),
    "Content-MD5": wrongMd5B64,
  };
  const md5Res = await rawHttpRequest({
    host: n1.host,
    port: n1.port,
    method: "PUT",
    target: badMd5Path,
    headers: md5Hdrs,
    body: badMd5Body,
  });
  if (md5Res !== null && md5Res.status !== 503 && md5Res.status !== 403) {
    const txt = md5Res.body.toString("utf8");
    const ok = md5Res.status === 400 && txt.includes("BadDigest");
    savescum.always("s3_adv_bad_md5_rejected", ok, {
      node: n1.nodeId,
      status: md5Res.status,
      body: txt.slice(0, 120),
    });
    if (ok) savescum.reachable("s3_adv_bad_md5_400_ok");
  }

  if (largeUpcDone) return;

  // Upload a 2.2 MiB 3-part EC multipart source object across 3 nodes, then server-side copy via
  // 3-part non-aligned UploadPartCopy!
  const srcKey = "adv-large/src-2m.bin";
  const dstKey = "adv-large/upc-2m.bin";
  const p1Size = 750_000;
  const p2Size = 750_000;
  const p3Size = 750_000;
  const totalSize = p1Size + p2Size + p3Size;
  const seedChunk = Buffer.from("SANGUINE-ADV-2MIB-EC-UPC-0123456789abcdef\n", "utf8");
  const fullBuf = Buffer.concat(
    Array.from({ length: Math.ceil(totalSize / seedChunk.length) }, () => seedChunk)
  ).subarray(0, totalSize);
  const wantSha = sha256Hex(fullBuf);

  try {
    const initSrc = await n1.client.send(
      new CreateMultipartUploadCommand({ Bucket: DATA_BUCKET, Key: srcKey }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    if (!initSrc.UploadId) return;
    const [sp1, sp2, sp3] = await Promise.all([
      n1.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: srcKey,
          UploadId: initSrc.UploadId,
          PartNumber: 1,
          Body: fullBuf.subarray(0, p1Size),
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
      n2.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: srcKey,
          UploadId: initSrc.UploadId,
          PartNumber: 2,
          Body: fullBuf.subarray(p1Size, p1Size + p2Size),
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
      n3.client.send(
        new UploadPartCommand({
          Bucket: DATA_BUCKET,
          Key: srcKey,
          UploadId: initSrc.UploadId,
          PartNumber: 3,
          Body: fullBuf.subarray(p1Size + p2Size, totalSize),
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
    ]);
    if (!sp1.ETag || !sp2.ETag || !sp3.ETag) return;
    await n2.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: srcKey,
        UploadId: initSrc.UploadId,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: sp1.ETag },
            { PartNumber: 2, ETag: sp2.ETag },
            { PartNumber: 3, ETag: sp3.ETag },
          ],
        },
      }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );

    // Non-aligned 3-part UploadPartCopy: [0..699999], [700000..1599999], [1600000..totalSize-1]
    // (each part spans source part boundaries, exercising multi-part EC reconstruction + slicing!)
    const initDst = await n3.client.send(
      new CreateMultipartUploadCommand({ Bucket: DATA_BUCKET, Key: dstKey }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    if (!initDst.UploadId) return;
    const [cp1, cp2, cp3] = await Promise.all([
      n2.client.send(
        new UploadPartCopyCommand({
          Bucket: DATA_BUCKET,
          Key: dstKey,
          UploadId: initDst.UploadId,
          PartNumber: 1,
          CopySource: `${DATA_BUCKET}/${srcKey}`,
          CopySourceRange: "bytes=0-699999",
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
      n3.client.send(
        new UploadPartCopyCommand({
          Bucket: DATA_BUCKET,
          Key: dstKey,
          UploadId: initDst.UploadId,
          PartNumber: 2,
          CopySource: `${DATA_BUCKET}/${srcKey}`,
          CopySourceRange: "bytes=700000-1599999",
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
      n1.client.send(
        new UploadPartCopyCommand({
          Bucket: DATA_BUCKET,
          Key: dstKey,
          UploadId: initDst.UploadId,
          PartNumber: 3,
          CopySource: `${DATA_BUCKET}/${srcKey}`,
          CopySourceRange: `bytes=1600000-${totalSize - 1}`,
        }),
        { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
      ),
    ]);
    const e1 = cp1.CopyPartResult?.ETag;
    const e2 = cp2.CopyPartResult?.ETag;
    const e3 = cp3.CopyPartResult?.ETag;
    if (!e1 || !e2 || !e3) return;
    await n1.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: dstKey,
        UploadId: initDst.UploadId,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: e1 },
            { PartNumber: 2, ETag: e2 },
            { PartNumber: 3, ETag: e3 },
          ],
        },
      }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );

    // Verify full SHA-256, ?partNumber=2 slice, and cross-part Range [699900..700099]!
    const gotFull = await n3.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    const fullBytes = Buffer.from(await gotFull.Body!.transformToByteArray());
    const shaOk = fullBytes.length === totalSize && sha256Hex(fullBytes) === wantSha;
    savescum.always("s3_adv_large_upc_sha256_exact", shaOk, {
      node: n3.nodeId,
      gotLen: fullBytes.length,
      wantLen: totalSize,
    });

    const gotP2 = await n2.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey, PartNumber: 2 }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    const p2Bytes = Buffer.from(await gotP2.Body!.transformToByteArray());
    const p2Ok = p2Bytes.equals(fullBuf.subarray(700_000, 1_600_000)) && gotP2.PartsCount === 3;
    savescum.always("s3_adv_large_upc_part2_exact", p2Ok, {
      node: n2.nodeId,
      gotLen: p2Bytes.length,
      partsCount: gotP2.PartsCount ?? null,
    });

    const gotRng = await n1.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: dstKey, Range: "bytes=699900-700099" }),
      { abortSignal: abortSignal(LARGE_TIMEOUT_MS) }
    );
    const rngBytes = Buffer.from(await gotRng.Body!.transformToByteArray());
    const rngOk = rngBytes.equals(fullBuf.subarray(699_900, 700_100));
    savescum.always("s3_adv_large_upc_cross_range_exact", rngOk, {
      node: n1.nodeId,
      gotLen: rngBytes.length,
    });

    if (shaOk && p2Ok && rngOk) {
      largeUpcDone = true;
      savescum.reachable("s3_adv_large_upc_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("LargeEcUpc(adv)", n1, httpStatusOf(err), err);
  }
}

async function doSigV4PresignedTamperGauntlet(): Promise<void> {
  presignAdvSeq += 1;
  const rawKey = `adv-pre/doc ${presignAdvSeq}+a&b.txt`;
  const body = `presigned-override-body-${presignAdvSeq}`;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  try {
    await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: rawKey,
        Body: body,
        ContentType: "text/plain",
      }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(adv-presign)", n1, httpStatusOf(err), err);
    return;
  }

  const encodedPath = `/${DATA_BUCKET}/${sigv4Encode(rawKey, false)}`;
  const validQuery = buildPresignedQuery({
    method: "GET",
    path: encodedPath,
    hostHeader: n2.hostHeader,
    date: new Date(),
    expiresSec: 180,
    extraParams: [
      ["response-content-disposition", 'attachment; filename="safe.bin"'],
      ["response-cache-control", "no-cache"],
      ["response-content-type", "application/octet-stream"],
    ],
  });

  const okRes = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "GET",
    target: `${encodedPath}?${validQuery}`,
    headers: { Host: n2.hostHeader },
  });
  if (okRes !== null && okRes.status === 200) {
    const txt = okRes.body.toString("utf8");
    const ok =
      txt === body &&
      okRes.headers["content-disposition"] === 'attachment; filename="safe.bin"' &&
      okRes.headers["cache-control"] === "no-cache" &&
      okRes.headers["content-type"] === "application/octet-stream";
    savescum.always("s3_adv_presign_override_exact", ok, {
      node: n2.nodeId,
      headers: okRes.headers,
    });
    if (ok) savescum.reachable("s3_adv_presign_override_ok");
  }

  // Tamper the signed response-content-disposition query parameter -> MUST be rejected with 403!
  const tamperedQuery = validQuery.replace("safe.bin", "evil.bin");
  const badRes = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "GET",
    target: `${encodedPath}?${tamperedQuery}`,
    headers: { Host: n2.hostHeader },
  });
  if (badRes !== null && badRes.status !== 503) {
    const ok = badRes.status === 403;
    savescum.always("s3_adv_presign_tamper_rejected", ok, {
      node: n2.nodeId,
      status: badRes.status,
    });
    if (ok) savescum.reachable("s3_adv_presign_tamper_403_ok");
  }
}

async function doMultipartOverwriteAndLifecycleNc(): Promise<void> {
  mpuOvSeq += 1;
  const key = `adv-mpu-ov/k-${mpuOvSeq}.bin`;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  const p1Old = Buffer.from(`OLD-P1-${mpuOvSeq}-`.repeat(128), "utf8");
  const p1New = Buffer.from(`NEW-P1-${mpuOvSeq}-`.repeat(192), "utf8");
  const p2 = Buffer.from(`PART-2-${mpuOvSeq}-`.repeat(160), "utf8");

  let uid: string | undefined;
  let et1Old: string | undefined;
  let et1New: string | undefined;
  let et2: string | undefined;
  try {
    const init = await n1.client.send(
      new CreateMultipartUploadCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    uid = init.UploadId;
    if (!uid) return;
    // Upload part 2 first, then part 1, then OVERWRITE part 1 with different bytes/ETag!
    et2 = (
      await n2.client.send(
        new UploadPartCommand({ Bucket: DATA_BUCKET, Key: key, UploadId: uid, PartNumber: 2, Body: p2 }),
        { abortSignal: abortSignal() }
      )
    ).ETag;
    et1Old = (
      await n1.client.send(
        new UploadPartCommand({ Bucket: DATA_BUCKET, Key: key, UploadId: uid, PartNumber: 1, Body: p1Old }),
        { abortSignal: abortSignal() }
      )
    ).ETag;
    et1New = (
      await n2.client.send(
        new UploadPartCommand({ Bucket: DATA_BUCKET, Key: key, UploadId: uid, PartNumber: 1, Body: p1New }),
        { abortSignal: abortSignal() }
      )
    ).ETag;
  } catch (err) {
    assertAllowedHttpStatus("UploadPart(adv-ov)", n1, httpStatusOf(err), err);
    return;
  }
  if (!uid || !et1Old || !et1New || !et2) return;

  // 1. Complete with STALE part 1 ETag MUST fail with 400 InvalidPart!
  try {
    await n1.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uid,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: et1Old },
            { PartNumber: 2, ETag: et2 },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_adv_mpu_stale_etag_rejected", false, { node: n1.nodeId, key });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("CompleteMultipart(stale-etag)", n1, st, err);
    if (st === 400) savescum.reachable("s3_adv_mpu_stale_etag_400_ok");
  }

  // 2. Complete with OUT-OF-ORDER parts [2, 1] MUST fail with 400 InvalidPartOrder!
  try {
    await n2.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uid,
        MultipartUpload: {
          Parts: [
            { PartNumber: 2, ETag: et2 },
            { PartNumber: 1, ETag: et1New },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_adv_mpu_bad_order_rejected", false, { node: n2.nodeId, key });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("CompleteMultipart(bad-order)", n2, st, err);
    if (st === 400) savescum.reachable("s3_adv_mpu_bad_order_400_ok");
  }

  // 3. Complete with NEW part 1 + part 2 MUST succeed and assemble `p1New || p2`!
  try {
    await n1.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: key,
        UploadId: uid,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: et1New },
            { PartNumber: 2, ETag: et2 },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    const got = await n2.client.send(
      new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }),
      { abortSignal: abortSignal() }
    );
    const bytes = Buffer.from(await got.Body!.transformToByteArray());
    const want = Buffer.concat([p1New, p2]);
    const ok = bytes.equals(want);
    savescum.always("s3_adv_mpu_overwrite_assembled_exact", ok, {
      node: n2.nodeId,
      key,
      gotLen: bytes.length,
      wantLen: want.length,
    });
    if (ok) savescum.reachable("s3_adv_mpu_overwrite_ok");
  } catch (err) {
    assertAllowedHttpStatus("Complete/Get(adv-ov)", n1, httpStatusOf(err), err);
  }
}

// ============================================================================
// Milestone 8 Oracles: End-to-End S3 Checksums (CRC32C, SHA-256, Composite
// Multipart, Signed aws-chunked Trailers) & GetObjectAttributes (?attributes)
// ============================================================================

async function doFlexibleChecksumCheck(): Promise<void> {
  ckSeq += 1;
  const singleKey = `m8ck/single-${ckSeq}.dat`;
  const trailerKey = `m8ck/trailer-${ckSeq}.dat`;
  const mpuKey = `m8ck/mpu-${ckSeq}.bin`;
  const payload = Buffer.from(`m8-checksum-payload-${ckSeq}-123456789`, "utf8");
  const wantCrc32c = crc32cBase64(payload);

  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const n3 = activeNodes().find((n) => n.index !== n1.index && n.index !== n2.index) ?? n1;

  // 1. Single-part PutObject with CRC32C -> HeadObject & GetObject (ChecksumMode: ENABLED) on peers!
  try {
    const putRes = await n1.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: singleKey,
        Body: payload,
        ContentType: "application/octet-stream",
        ChecksumAlgorithm: "CRC32C",
        ChecksumCRC32C: wantCrc32c,
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_m8_put_crc32c_exact", putRes.ChecksumCRC32C === wantCrc32c, {
      node: n1.nodeId,
      singleKey,
      got: putRes.ChecksumCRC32C ?? null,
      want: wantCrc32c,
    });
    if (putRes.ChecksumCRC32C === wantCrc32c) {
      savescum.reachable("s3_m8_put_checksum_ok");
    }
  } catch (err) {
    assertAllowedHttpStatus("PutObject(m8-crc32c)", n1, httpStatusOf(err), err);
    return;
  }

  try {
    const hd = await n2.client.send(
      new HeadObjectCommand({
        Bucket: DATA_BUCKET,
        Key: singleKey,
        ChecksumMode: "ENABLED",
      }),
      { abortSignal: abortSignal() }
    );
    const ok = hd.ChecksumCRC32C === wantCrc32c;
    savescum.always("s3_m8_head_checksum_enabled_exact", ok, {
      node: n2.nodeId,
      singleKey,
      got: hd.ChecksumCRC32C ?? null,
      want: wantCrc32c,
    });
    if (ok) savescum.reachable("s3_m8_head_checksum_enabled_ok");
  } catch (err) {
    assertAllowedHttpStatus("HeadObject(m8-crc32c)", n2, httpStatusOf(err), err);
  }

  try {
    const gt = await n3.client.send(
      new GetObjectCommand({
        Bucket: DATA_BUCKET,
        Key: singleKey,
        ChecksumMode: "ENABLED",
      }),
      { abortSignal: abortSignal() }
    );
    const gotBytes = Buffer.from(await gt.Body!.transformToByteArray());
    const ok = gotBytes.equals(payload) && gt.ChecksumCRC32C === wantCrc32c;
    savescum.always("s3_m8_get_checksum_enabled_exact", ok, {
      node: n3.nodeId,
      singleKey,
      got: gt.ChecksumCRC32C ?? null,
      want: wantCrc32c,
      gotLen: gotBytes.length,
    });
  } catch (err) {
    assertAllowedHttpStatus("GetObject(m8-crc32c)", n3, httpStatusOf(err), err);
  }

  // 2. Corrupt checksum MUST be rejected with 400 BadDigest!
  try {
    await n2.client.send(
      new PutObjectCommand({
        Bucket: DATA_BUCKET,
        Key: `m8ck/bad-${ckSeq}.dat`,
        Body: payload,
        ChecksumAlgorithm: "CRC32C",
        ChecksumCRC32C: "AAAAAA==",
      }),
      { abortSignal: abortSignal() }
    );
    savescum.always("s3_m8_bad_digest_rejected", false, {
      node: n2.nodeId,
      reason: "PutObject accepted mismatched CRC32C checksum!",
    });
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("PutObject(m8-baddigest)", n2, st, err);
    if (st === 400) {
      savescum.reachable("s3_m8_bad_digest_400_ok");
    }
  }

  // 3. Signed STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER upload (tests aws-chunked trailer HMAC & forwarding!)
  const trailerPath = `/${DATA_BUCKET}/${trailerKey}`;
  const trDate = new Date();
  const { amzDate, dateStamp } = formatAmzDate(trDate);
  const scope = `${dateStamp}/${REGION}/s3/aws4_request`;
  const modeHdr = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";
  const canonHdrs =
    `content-encoding:aws-chunked\n` +
    `host:${n2.hostHeader}\n` +
    `x-amz-content-sha256:${modeHdr}\n` +
    `x-amz-date:${amzDate}\n` +
    `x-amz-decoded-content-length:${payload.length}\n` +
    `x-amz-trailer:x-amz-checksum-crc32c\n`;
  const signedHdrs =
    "content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-trailer";
  const canonReq = `PUT\n${sigv4Encode(trailerPath, false)}\n\n${canonHdrs}\n${signedHdrs}\n${modeHdr}`;
  const sts = `AWS4-HMAC-SHA256\n${amzDate}\n${scope}\n${sha256Hex(canonReq)}`;
  const kDate = hmacSha256(`AWS4${SECRET_KEY}`, dateStamp);
  const kRegion = hmacSha256(kDate, REGION);
  const kService = hmacSha256(kRegion, "s3");
  const kSigning = hmacSha256(kService, "aws4_request");
  const seedSig = createHmac("sha256", kSigning).update(sts, "utf8").digest("hex");
  const emptyHash = sha256Hex(Buffer.alloc(0));
  const c1Sts = `AWS4-HMAC-SHA256-PAYLOAD\n${amzDate}\n${scope}\n${seedSig}\n${emptyHash}\n${sha256Hex(payload)}`;
  const c1Sig = createHmac("sha256", kSigning).update(c1Sts, "utf8").digest("hex");
  const c0Sts = `AWS4-HMAC-SHA256-PAYLOAD\n${amzDate}\n${scope}\n${c1Sig}\n${emptyHash}\n${emptyHash}`;
  const c0Sig = createHmac("sha256", kSigning).update(c0Sts, "utf8").digest("hex");
  const trSts = `AWS4-HMAC-SHA256-TRAILER\n${amzDate}\n${scope}\n${c0Sig}\n${sha256Hex(`x-amz-checksum-crc32c:${wantCrc32c}\n`)}`;
  const trSig = createHmac("sha256", kSigning).update(trSts, "utf8").digest("hex");
  const wireBody = Buffer.concat([
    Buffer.from(`${payload.length.toString(16)};chunk-signature=${c1Sig}\r\n`, "utf8"),
    payload,
    Buffer.from(
      `\r\n0;chunk-signature=${c0Sig}\r\nx-amz-checksum-crc32c:${wantCrc32c}\r\nx-amz-trailer-signature:${trSig}\r\n\r\n`,
      "utf8"
    ),
  ]);
  const trRes = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "PUT",
    target: trailerPath,
    headers: {
      Host: n2.hostHeader,
      "Content-Encoding": "aws-chunked",
      "x-amz-date": amzDate,
      "x-amz-content-sha256": modeHdr,
      "x-amz-decoded-content-length": String(payload.length),
      "x-amz-trailer": "x-amz-checksum-crc32c",
      Authorization: `AWS4-HMAC-SHA256 Credential=${ACCESS_KEY}/${scope}, SignedHeaders=${signedHdrs}, Signature=${seedSig}`,
    },
    body: wireBody,
  });
  if (trRes !== null && trRes.status === 200) {
    const trOk = trRes.headers["x-amz-checksum-crc32c"] === wantCrc32c;
    savescum.always("s3_m8_aws_chunked_trailer_put_exact", trOk, {
      node: n2.nodeId,
      trailerKey,
      got: trRes.headers["x-amz-checksum-crc32c"] ?? null,
      want: wantCrc32c,
    });
    if (trOk) savescum.reachable("s3_m8_aws_chunked_trailer_ok");
  }

  // 4. Multipart Upload with SHA256 Composite Checksum!
  const p1 = Buffer.from(`M8-MPU-P1-${ckSeq}-`.repeat(256), "utf8");
  const p2 = Buffer.from(`M8-MPU-P2-${ckSeq}-`.repeat(256), "utf8");
  const p1Sha = sha256Base64(p1);
  const p2Sha = sha256Base64(p2);
  const wantCompSha = compositeSha256Base64([p1, p2]);

  let uid: string | undefined;
  try {
    const init = await n1.client.send(
      new CreateMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        ChecksumAlgorithm: "SHA256",
      }),
      { abortSignal: abortSignal() }
    );
    uid = init.UploadId;
  } catch (err) {
    assertAllowedHttpStatus("CreateMultipartUpload(m8-sha256)", n1, httpStatusOf(err), err);
    return;
  }
  if (!uid) return;

  let et1: string | undefined;
  let et2: string | undefined;
  try {
    const u1 = await n2.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        PartNumber: 1,
        Body: p1,
        ChecksumAlgorithm: "SHA256",
        ChecksumSHA256: p1Sha,
      }),
      { abortSignal: abortSignal() }
    );
    et1 = u1.ETag;
    const u2 = await n3.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        PartNumber: 2,
        Body: p2,
        ChecksumAlgorithm: "SHA256",
        ChecksumSHA256: p2Sha,
      }),
      { abortSignal: abortSignal() }
    );
    et2 = u2.ETag;
  } catch (err) {
    assertAllowedHttpStatus("UploadPart(m8-sha256)", n2, httpStatusOf(err), err);
    return;
  }
  if (!et1 || !et2) return;

  try {
    const comp = await n1.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        ChecksumSHA256: wantCompSha,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: et1, ChecksumSHA256: p1Sha },
            { PartNumber: 2, ETag: et2, ChecksumSHA256: p2Sha },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    const compOk = comp.ChecksumSHA256 === wantCompSha;
    savescum.always("s3_m8_multipart_composite_checksum_exact", compOk, {
      node: n1.nodeId,
      mpuKey,
      got: comp.ChecksumSHA256 ?? null,
      want: wantCompSha,
    });
    if (compOk) savescum.reachable("s3_m8_multipart_composite_checksum_ok");
  } catch (err) {
    assertAllowedHttpStatus("CompleteMultipartUpload(m8-sha256)", n1, httpStatusOf(err), err);
  }
}

async function doGetObjectAttributesCheck(): Promise<void> {
  attrSeq += 1;
  const mpuKey = `m8attr/mpu-${attrSeq}.bin`;
  const p1 = Buffer.from(`M8-ATTR-P1-${attrSeq}-`.repeat(128), "utf8");
  const p2 = Buffer.from(`M8-ATTR-P2-${attrSeq}-`.repeat(192), "utf8");
  const p1Sha = sha256Base64(p1);
  const p2Sha = sha256Base64(p2);
  const wantCompSha = compositeSha256Base64([p1, p2]);
  const wantCompBase = wantCompSha.slice(0, wantCompSha.lastIndexOf("-"));

  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const n3 = activeNodes().find((n) => n.index !== n1.index && n.index !== n2.index) ?? n1;

  let uid: string | undefined;
  let et1: string | undefined;
  let et2: string | undefined;
  let compEtag: string | undefined;
  try {
    const init = await n1.client.send(
      new CreateMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        ChecksumAlgorithm: "SHA256",
      }),
      { abortSignal: abortSignal() }
    );
    uid = init.UploadId;
    if (!uid) return;
    const u1 = await n2.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        PartNumber: 1,
        Body: p1,
        ChecksumAlgorithm: "SHA256",
        ChecksumSHA256: p1Sha,
      }),
      { abortSignal: abortSignal() }
    );
    const u2 = await n3.client.send(
      new UploadPartCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        PartNumber: 2,
        Body: p2,
        ChecksumAlgorithm: "SHA256",
        ChecksumSHA256: p2Sha,
      }),
      { abortSignal: abortSignal() }
    );
    et1 = u1.ETag;
    et2 = u2.ETag;
    if (!et1 || !et2) return;
    const comp = await n2.client.send(
      new CompleteMultipartUploadCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        UploadId: uid,
        MultipartUpload: {
          Parts: [
            { PartNumber: 1, ETag: et1, ChecksumSHA256: p1Sha },
            { PartNumber: 2, ETag: et2, ChecksumSHA256: p2Sha },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
    compEtag = comp.ETag;
  } catch (err) {
    assertAllowedHttpStatus("Setup(m8-attributes)", n1, httpStatusOf(err), err);
    return;
  }
  if (!compEtag) return;
  const unquotedEtag = compEtag.replace(/^"|"$/g, "");

  // Page 1 of GetObjectAttributes (MaxParts=1) on n3!
  try {
    const attr1 = await n3.client.send(
      new GetObjectAttributesCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        ObjectAttributes: ["ETag", "Checksum", "ObjectParts", "StorageClass", "ObjectSize"],
        MaxParts: 1,
      }),
      { abortSignal: abortSignal() }
    );
    const p1Ok =
      attr1.ETag === unquotedEtag &&
      attr1.Checksum?.ChecksumSHA256 === wantCompBase &&
      attr1.Checksum?.ChecksumType === "COMPOSITE" &&
      attr1.StorageClass === "STANDARD" &&
      attr1.ObjectSize === p1.length + p2.length &&
      attr1.ObjectParts?.TotalPartsCount === 2 &&
      attr1.ObjectParts?.IsTruncated === true &&
      attr1.ObjectParts?.Parts?.length === 1 &&
      attr1.ObjectParts?.Parts?.[0]?.PartNumber === 1 &&
      attr1.ObjectParts?.Parts?.[0]?.ChecksumSHA256 === p1Sha;
    savescum.always("s3_m8_get_object_attributes_page1_exact", p1Ok, {
      node: n3.nodeId,
      mpuKey,
      etag: attr1.ETag ?? null,
      wantEtag: unquotedEtag,
      checksum: attr1.Checksum ?? null,
      parts: attr1.ObjectParts ?? null,
      objectSize: attr1.ObjectSize ?? null,
    });
    if (p1Ok) savescum.reachable("s3_m8_get_object_attributes_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObjectAttributes(page1)", n3, httpStatusOf(err), err);
    return;
  }

  // Page 2 of GetObjectAttributes (PartNumberMarker="1") on n1!
  try {
    const attr2 = await n1.client.send(
      new GetObjectAttributesCommand({
        Bucket: DATA_BUCKET,
        Key: mpuKey,
        ObjectAttributes: ["ObjectParts"],
        MaxParts: 1,
        PartNumberMarker: "1",
      }),
      { abortSignal: abortSignal() }
    );
    const p2Ok =
      attr2.ObjectParts?.TotalPartsCount === 2 &&
      attr2.ObjectParts?.IsTruncated === false &&
      attr2.ObjectParts?.Parts?.length === 1 &&
      attr2.ObjectParts?.Parts?.[0]?.PartNumber === 2 &&
      attr2.ObjectParts?.Parts?.[0]?.Size === p2.length &&
      attr2.ObjectParts?.Parts?.[0]?.ChecksumSHA256 === p2Sha;
    savescum.always("s3_m8_get_object_attributes_page2_exact", p2Ok, {
      node: n1.nodeId,
      mpuKey,
      parts: attr2.ObjectParts ?? null,
    });
    if (p2Ok) savescum.reachable("s3_m8_get_object_attributes_paginated_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetObjectAttributes(page2)", n1, httpStatusOf(err), err);
  }
}

// ============================================================================
// Milestone 9 Oracles: Bucket CORS + OPTIONS Preflight, Browser Presigned POST,
// Multi-Range (`multipart/byteranges`) & Conditional `DeleteObject`
// ============================================================================

async function ensureCorsBucket(node: NodeTarget): Promise<boolean> {
  if (m9CorsReady) return true;
  try {
    await node.client.send(new CreateBucketCommand({ Bucket: CORS_BUCKET }), {
      abortSignal: abortSignal(),
    });
    m9CorsReady = true;
    return true;
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus("CreateBucket(m9-cors)", node, st, err);
    if (st === 409) {
      m9CorsReady = true;
      return true;
    }
    return false;
  }
}

async function doBucketCorsCheck(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const n3 = activeNodes().find((n) => n.index !== n1.index && n.index !== n2.index) ?? n1;
  if (!(await ensureCorsBucket(n1))) return;

  m9Seq += 1;
  const objKey = `cors/item-${m9Seq}.txt`;

  // 1. PutBucketCors via n1 & GetBucketCors via n2
  try {
    await n1.client.send(
      new PutBucketCorsCommand({
        Bucket: CORS_BUCKET,
        CORSConfiguration: {
          CORSRules: [
            {
              ID: "m9-swarm-rule",
              AllowedOrigins: ["https://*.sanguine.test"],
              AllowedMethods: ["GET", "HEAD", "PUT", "POST"],
              AllowedHeaders: ["Content-Type", "x-amz-*"],
              ExposeHeaders: ["ETag", "x-amz-request-id"],
              MaxAgeSeconds: 1800,
            },
          ],
        },
      }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutBucketCors(m9)", n1, httpStatusOf(err), err);
    return;
  }

  try {
    const gotCors = await n2.client.send(new GetBucketCorsCommand({ Bucket: CORS_BUCKET }), {
      abortSignal: abortSignal(),
    });
    const r0 = gotCors.CORSRules?.[0];
    const ok =
      gotCors.CORSRules?.length === 1 &&
      r0?.ID === "m9-swarm-rule" &&
      r0?.MaxAgeSeconds === 1800 &&
      (r0?.AllowedOrigins ?? []).includes("https://*.sanguine.test");
    savescum.always("s3_m9_cors_get_exact", ok, {
      node: n2.nodeId,
      rules: gotCors.CORSRules ?? null,
    });
    if (ok) savescum.reachable("s3_m9_cors_put_get_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetBucketCors(m9)", n2, httpStatusOf(err), err);
    return;
  }

  // 2. Unauthenticated OPTIONS preflight (allowed & disallowed) across nodes!
  const optOk = await rawHttpRequest({
    host: n3.host,
    port: n3.port,
    method: "OPTIONS",
    target: `/${CORS_BUCKET}/${objKey}`,
    headers: {
      Host: n3.hostHeader,
      Origin: "https://web.sanguine.test",
      "Access-Control-Request-Method": "PUT",
      "Access-Control-Request-Headers": "content-type, X-Amz-Meta-App",
    },
  });
  if (optOk !== null && optOk.status === 200) {
    const hdrsOk =
      optOk.headers["access-control-allow-origin"] === "https://web.sanguine.test" &&
      (optOk.headers["access-control-allow-methods"] ?? "").includes("PUT") &&
      optOk.headers["access-control-allow-headers"] === "content-type, X-Amz-Meta-App" &&
      optOk.headers["access-control-expose-headers"] === "ETag, x-amz-request-id" &&
      optOk.headers["access-control-max-age"] === "1800" &&
      optOk.headers["vary"] === "Origin, Access-Control-Request-Headers, Access-Control-Request-Method";
    savescum.always("s3_m9_cors_preflight_headers_exact", hdrsOk, {
      node: n3.nodeId,
      headers: optOk.headers,
    });
    if (hdrsOk) savescum.reachable("s3_m9_cors_preflight_200_ok");
  }

  const optDeny = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "OPTIONS",
    target: `/${CORS_BUCKET}/${objKey}`,
    headers: {
      Host: n2.hostHeader,
      Origin: "https://evil.invalid",
      "Access-Control-Request-Method": "GET",
    },
  });
  if (optDeny !== null && optDeny.status !== 503) {
    savescum.always("s3_m9_cors_disallowed_origin_rejected", optDeny.status === 403, {
      node: n2.nodeId,
      status: optDeny.status,
    });
    if (optDeny.status === 403) savescum.reachable("s3_m9_cors_preflight_403_ok");
  }

  // 3. Put an object & perform a live GET with `Origin` through a peer node!
  try {
    await n1.client.send(
      new PutObjectCommand({ Bucket: CORS_BUCKET, Key: objKey, Body: "cors-live-payload" }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(m9-cors)", n1, httpStatusOf(err), err);
    return;
  }

  const livePath = `/${CORS_BUCKET}/${objKey}`;
  const liveHdrs = {
    ...buildSigV4Headers({
      method: "GET",
      path: livePath,
      hostHeader: n2.hostHeader,
      date: new Date(),
    }),
    Origin: "https://web.sanguine.test",
  };
  const liveRes = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "GET",
    target: livePath,
    headers: liveHdrs,
  });
  if (liveRes !== null && liveRes.status === 200) {
    const liveOk =
      liveRes.body.toString("utf8") === "cors-live-payload" &&
      liveRes.headers["access-control-allow-origin"] === "https://web.sanguine.test" &&
      liveRes.headers["access-control-expose-headers"] === "ETag, x-amz-request-id" &&
      liveRes.headers["vary"] === "Origin";
    savescum.always("s3_m9_cors_live_headers_exact", liveOk, {
      node: n2.nodeId,
      headers: liveRes.headers,
    });
    if (liveOk) savescum.reachable("s3_m9_cors_live_headers_ok");
  }

  // Exercise DeleteBucketCors occasionally (cleanly followed by next round's PutBucketCors)
  if (m9Seq % 3 === 0) {
    try {
      await n3.client.send(new DeleteBucketCorsCommand({ Bucket: CORS_BUCKET }), {
        abortSignal: abortSignal(),
      });
    } catch (err) {
      assertAllowedHttpStatus("DeleteBucketCors(m9)", n3, httpStatusOf(err), err);
    }
  }
}

function buildPresignedPostMultipart(opts: {
  bucket: string;
  keyTemplate: string;
  filename: string;
  fileBytes: Buffer;
  expiration: string;
  extraFields?: Array<[string, string]>;
  extraConds?: Array<unknown>;
  unsignedFields?: Array<[string, string]>;
  tamperSig?: boolean;
}): { contentType: string; body: Buffer } {
  const { amzDate, dateStamp } = formatAmzDate(new Date());
  const scope = `${dateStamp}/${REGION}/s3/aws4_request`;
  const cred = `${ACCESS_KEY}/${scope}`;
  const keyPrefix = opts.keyTemplate.split("${filename}")[0] ?? "";
  const conditions: Array<unknown> = [
    { bucket: opts.bucket },
    ["starts-with", "$key", keyPrefix],
    { "x-amz-algorithm": "AWS4-HMAC-SHA256" },
    { "x-amz-credential": cred },
    { "x-amz-date": amzDate },
    ...(opts.extraConds ?? []),
  ];
  const policyJson = JSON.stringify({ expiration: opts.expiration, conditions });
  const policyB64 = Buffer.from(policyJson, "utf8").toString("base64");
  const kDate = hmacSha256(`AWS4${SECRET_KEY}`, dateStamp);
  const kRegion = hmacSha256(kDate, REGION);
  const kService = hmacSha256(kRegion, "s3");
  const kSigning = hmacSha256(kService, "aws4_request");
  let sig = createHmac("sha256", kSigning).update(policyB64, "utf8").digest("hex");
  if (opts.tamperSig) {
    sig = (sig.startsWith("0") ? "1" : "0") + sig.slice(1);
  }
  const boundary = `----SanguineDriverPost${m9Seq}`;
  const fields: Array<[string, string]> = [
    ["key", opts.keyTemplate],
    ["X-Amz-Algorithm", "AWS4-HMAC-SHA256"],
    ["X-Amz-Credential", cred],
    ["X-Amz-Date", amzDate],
    ["Policy", policyB64],
    ["X-Amz-Signature", sig],
    ...(opts.extraFields ?? []),
    ...(opts.unsignedFields ?? []),
  ];
  const chunks: Buffer[] = [];
  for (const [k, v] of fields) {
    chunks.push(
      Buffer.from(`--${boundary}\r\nContent-Disposition: form-data; name="${k}"\r\n\r\n${v}\r\n`, "utf8")
    );
  }
  chunks.push(
    Buffer.from(
      `--${boundary}\r\nContent-Disposition: form-data; name="file"; filename="${opts.filename}"\r\nContent-Type: application/octet-stream\r\n\r\n`,
      "utf8"
    )
  );
  chunks.push(opts.fileBytes);
  chunks.push(Buffer.from(`\r\n--${boundary}--\r\n`, "utf8"));
  return {
    contentType: `multipart/form-data; boundary=${boundary}`,
    body: Buffer.concat(chunks),
  };
}

async function doPresignedPostCheck(): Promise<void> {
  m9Seq += 1;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const payload = Buffer.from(`m9-post-payload-${m9Seq}-0123456789`, "utf8");
  const wantEtag = md5Etag(payload);
  const fname = `upload-${m9Seq}.bin`;
  const resolvedKey = `m9post/${fname}`;

  // 1. Valid 201 Created Presigned POST with ${filename} + x-amz-meta-* + content-length-range
  const validForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: "m9post/${filename}",
    filename: fname,
    fileBytes: payload,
    expiration: "2035-01-01T00:00:00Z",
    extraFields: [
      ["Content-Type", "text/plain"],
      ["x-amz-meta-src", "m9-driver"],
      ["success_action_status", "201"],
    ],
    extraConds: [
      { "Content-Type": "text/plain" },
      ["eq", "$x-amz-meta-src", "m9-driver"],
      { success_action_status: "201" },
      ["content-length-range", 5, 256],
    ],
  });
  const res201 = await rawHttpRequest({
    host: n1.host,
    port: n1.port,
    method: "POST",
    target: `/${DATA_BUCKET}`,
    headers: { Host: n1.hostHeader, "Content-Type": validForm.contentType },
    body: validForm.body,
  });
  if (res201 !== null && res201.status === 201) {
    const xml = res201.body.toString("utf8");
    const ok201 =
      xml.includes(`<Bucket>${DATA_BUCKET}</Bucket>`) &&
      xml.includes(`<Key>${resolvedKey}</Key>`) &&
      res201.headers["etag"] === wantEtag;
    savescum.always("s3_m9_post_201_exact", ok201, {
      node: n1.nodeId,
      resolvedKey,
      etag: res201.headers["etag"] ?? null,
      wantEtag,
      xmlPreview: xml.slice(0, 200),
    });
    if (ok201) {
      savescum.reachable("s3_m9_post_201_ok");
      // Cross-node GET verification
      try {
        const got = await n2.client.send(
          new GetObjectCommand({ Bucket: DATA_BUCKET, Key: resolvedKey }),
          { abortSignal: abortSignal() }
        );
        const bytes = Buffer.from(await got.Body!.transformToByteArray());
        const getOk =
          bytes.equals(payload) &&
          got.ETag === wantEtag &&
          got.Metadata?.["src"] === "m9-driver";
        savescum.always("s3_m9_post_get_exact", getOk, {
          node: n2.nodeId,
          resolvedKey,
          gotMeta: got.Metadata ?? null,
        });
      } catch (err) {
        assertAllowedHttpStatus("GetObject(m9-post)", n2, httpStatusOf(err), err);
      }
    }
  }

  // 2. Valid 303 See Other redirect
  const redirForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: `m9post/redir-${m9Seq}.txt`,
    filename: "r.txt",
    fileBytes: Buffer.from("redir-data", "utf8"),
    expiration: "2035-01-01T00:00:00Z",
    extraFields: [["success_action_redirect", "https://cb.sanguine.test/ok"]],
    extraConds: [{ success_action_redirect: "https://cb.sanguine.test/ok" }],
  });
  const res303 = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "POST",
    target: `/${DATA_BUCKET}`,
    headers: { Host: n2.hostHeader, "Content-Type": redirForm.contentType },
    body: redirForm.body,
  });
  if (res303 !== null && res303.status === 303) {
    const loc = res303.headers["location"] ?? "";
    const ok303 =
      loc.startsWith("https://cb.sanguine.test/ok?bucket=") &&
      loc.includes(`key=m9post%2Fredir-${m9Seq}.txt`);
    savescum.always("s3_m9_post_303_redirect_exact", ok303, {
      node: n2.nodeId,
      location: loc,
    });
    if (ok303) savescum.reachable("s3_m9_post_303_ok");
  }

  // 3. Adversarial Presigned POST rejections: expired (403), tampered sig (403), unsigned field (403), oversize (400)
  const expForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: `m9post/exp-${m9Seq}.txt`,
    filename: "e.txt",
    fileBytes: payload,
    expiration: "2020-01-01T00:00:00Z",
  });
  const resExp = await rawHttpRequest({
    host: n1.host,
    port: n1.port,
    method: "POST",
    target: `/${DATA_BUCKET}`,
    headers: { Host: n1.hostHeader, "Content-Type": expForm.contentType },
    body: expForm.body,
  });
  if (resExp !== null && resExp.status !== 503) {
    savescum.always("s3_m9_post_expired_rejected", resExp.status === 403, {
      node: n1.nodeId,
      status: resExp.status,
    });
    if (resExp.status === 403) savescum.reachable("s3_m9_post_expired_403_ok");
  }

  const tmpForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: `m9post/tmp-${m9Seq}.txt`,
    filename: "t.txt",
    fileBytes: payload,
    expiration: "2035-01-01T00:00:00Z",
    tamperSig: true,
  });
  const resTmp = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "POST",
    target: `/${DATA_BUCKET}`,
    headers: { Host: n2.hostHeader, "Content-Type": tmpForm.contentType },
    body: tmpForm.body,
  });
  if (resTmp !== null && resTmp.status !== 503) {
    savescum.always("s3_m9_post_tampered_rejected", resTmp.status === 403, {
      node: n2.nodeId,
      status: resTmp.status,
    });
    if (resTmp.status === 403) savescum.reachable("s3_m9_post_tampered_403_ok");
  }

  const unsForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: `m9post/uns-${m9Seq}.txt`,
    filename: "u.txt",
    fileBytes: payload,
    expiration: "2035-01-01T00:00:00Z",
    unsignedFields: [["x-amz-meta-injected", "evil"]],
  });
  const resUns = await rawHttpRequest({
    host: n1.host,
    port: n1.port,
    method: "POST",
    target: `/${DATA_BUCKET}`,
    headers: { Host: n1.hostHeader, "Content-Type": unsForm.contentType },
    body: unsForm.body,
  });
  if (resUns !== null && resUns.status !== 503) {
    savescum.always("s3_m9_post_unsigned_field_rejected", resUns.status === 403, {
      node: n1.nodeId,
      status: resUns.status,
    });
    if (resUns.status === 403) savescum.reachable("s3_m9_post_unsigned_403_ok");
  }

  const bigForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: `m9post/big-${m9Seq}.txt`,
    filename: "b.txt",
    fileBytes: payload,
    expiration: "2035-01-01T00:00:00Z",
    extraConds: [["content-length-range", 1, 8]],
  });
  const resBig = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "POST",
    target: `/${DATA_BUCKET}`,
    headers: { Host: n2.hostHeader, "Content-Type": bigForm.contentType },
    body: bigForm.body,
  });
  if (resBig !== null && resBig.status !== 503) {
    savescum.always("s3_m9_post_oversize_rejected", resBig.status === 400, {
      node: n2.nodeId,
      status: resBig.status,
    });
    if (resBig.status === 400) savescum.reachable("s3_m9_post_oversize_400_ok");
  }
}

async function doMultiRangeAndCondDeleteCheck(): Promise<void> {
  m9Seq += 1;
  const key = `m9mr/obj-${m9Seq}.dat`;
  const payload = Buffer.from(`0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ-m9-${m9Seq}`, "utf8");
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const n3 = activeNodes().find((n) => n.index !== n1.index && n.index !== n2.index) ?? n1;

  let objEtag: string | undefined;
  try {
    const put = await n1.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: payload, ContentType: "text/plain" }),
      { abortSignal: abortSignal() }
    );
    objEtag = put.ETag;
  } catch (err) {
    assertAllowedHttpStatus("PutObject(m9-mr)", n1, httpStatusOf(err), err);
    return;
  }
  if (!objEtag) return;

  // 1. Multi-Range (`Range: bytes=0-4, 10-14, -5`) -> 206 multipart/byteranges via peer n2!
  const mrPath = `/${DATA_BUCKET}/${key}`;
  const mrHdrs = {
    ...buildSigV4Headers({
      method: "GET",
      path: mrPath,
      hostHeader: n2.hostHeader,
      date: new Date(),
    }),
    Range: "bytes=0-4, 10-14, -5",
  };
  const mrRes = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "GET",
    target: mrPath,
    headers: mrHdrs,
  });
  if (mrRes !== null && mrRes.status === 206) {
    const ct = mrRes.headers["content-type"] ?? "";
    const hasPrefix = ct.startsWith("multipart/byteranges; boundary=");
    const bnd = hasPrefix ? ct.slice("multipart/byteranges; boundary=".length).trim() : "";
    const txt = mrRes.body.toString("utf8");
    const okMr =
      hasPrefix &&
      bnd.length > 0 &&
      mrRes.headers["content-range"] === undefined &&
      txt.includes(`Content-Range: bytes 0-4/${payload.length}\r\n\r\n${payload.subarray(0, 5).toString("utf8")}\r\n`) &&
      txt.includes(`Content-Range: bytes 10-14/${payload.length}\r\n\r\n${payload.subarray(10, 15).toString("utf8")}\r\n`) &&
      txt.includes(
        `Content-Range: bytes ${payload.length - 5}-${payload.length - 1}/${payload.length}\r\n\r\n${payload.subarray(payload.length - 5).toString("utf8")}\r\n`
      );
    savescum.always("s3_m9_multirange_206_exact", okMr, {
      node: n2.nodeId,
      key,
      ct,
      preview: txt.slice(0, 320),
    });
    if (okMr) savescum.reachable("s3_m9_multirange_206_ok");
  }

  // 2. Capture exact Last-Modified via HEAD on n3, then test conditional DeleteObject!
  const hdHdrs = buildSigV4Headers({
    method: "HEAD",
    path: mrPath,
    hostHeader: n3.hostHeader,
    date: new Date(),
  });
  const hdRes = await rawHttpRequest({
    host: n3.host,
    port: n3.port,
    method: "HEAD",
    target: mrPath,
    headers: hdHdrs,
  });
  if (hdRes === null || hdRes.status !== 200) return;
  const lmHdr = hdRes.headers["last-modified"];
  if (!lmHdr) return;

  // Mismatched x-amz-if-match-size -> MUST return 412 (never 204)!
  const badDelHdrs = {
    ...buildSigV4Headers({
      method: "DELETE",
      path: mrPath,
      hostHeader: n2.hostHeader,
      date: new Date(),
    }),
    "x-amz-if-match-size": String(payload.length + 1),
  };
  const badDelRes = await rawHttpRequest({
    host: n2.host,
    port: n2.port,
    method: "DELETE",
    target: mrPath,
    headers: badDelHdrs,
  });
  if (badDelRes !== null && badDelRes.status !== 503 && badDelRes.status !== 403) {
    savescum.always("s3_m9_cond_delete_mismatch_rejected", badDelRes.status === 412, {
      node: n2.nodeId,
      key,
      status: badDelRes.status,
    });
    if (badDelRes.status === 412) savescum.reachable("s3_m9_cond_delete_412_ok");
  }

  // Matching If-Match + x-amz-if-match-size + x-amz-if-match-last-modified-time -> 204!
  const okDelHdrs = {
    ...buildSigV4Headers({
      method: "DELETE",
      path: mrPath,
      hostHeader: n3.hostHeader,
      date: new Date(),
    }),
    "If-Match": objEtag,
    "x-amz-if-match-size": String(payload.length),
    "x-amz-if-match-last-modified-time": lmHdr,
  };
  const okDelRes = await rawHttpRequest({
    host: n3.host,
    port: n3.port,
    method: "DELETE",
    target: mrPath,
    headers: okDelHdrs,
  });
  if (okDelRes !== null && okDelRes.status === 204) {
    savescum.reachable("s3_m9_cond_delete_204_ok");
    // Verify object is genuinely deleted across peer n1!
    try {
      await n1.client.send(new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }), {
        abortSignal: abortSignal(),
      });
      savescum.always("s3_m9_cond_delete_match_deleted", false, {
        node: n1.nodeId,
        key,
        reason: "GET succeeded after conditional DeleteObject returned 204",
      });
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(m9-after-cond-del)", n1, st, err);
      if (st === 404) {
        savescum.always("s3_m9_cond_delete_match_deleted", true, { node: n1.nodeId, key });
      }
    }
  }
}

// ============================================================================
// Main Driver Entrypoint with Swarm Feature Subsetting
// ============================================================================

await waitForClusterReady();
savescum.setupComplete();
await savescum.flush();
savescum.reachable("all_three_nodes_ready");
await savescum.flush();

// Draw per-branch swarm features AFTER setupComplete() so every forked Savescum branch
// explores an independent feature combination (instead of freezing one draw in the snapshot).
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
    "bucket_cors",
    "presigned_post",
    "multirange_and_cond_delete",
  ] as const,
  { minActive: 18, defaultProbability: 0.78, allOnProbability: 0.35 }
);
console.log(
  `driver: setupComplete sent; active adversarial M0-M9 swarm features=${JSON.stringify(features)}`
);

let round = 0;
while (DRIVER_MAX_ROUNDS === 0 || round < DRIVER_MAX_ROUNDS) {
  round += 1;

  // 1. Healthz telemetry across nodes (tracks leader failover, snapshots, anti-entropy, and GC).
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

  // 2. Build weighted action pool from active swarm features.
  const actions: Array<() => Promise<void>> = [];

  if (features.core_kv) {
    actions.push(async () => {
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
    });
    actions.push(async () => {
      const key = keyNames[savescum.randomInt(keyNames.length)]!;
      const writerNode = pickNode();
      const readerNode = pickNode(writerNode.index);
      const deleted = await doDeleteObject(writerNode, key);
      if (deleted) {
        await doGetAndVerify(readerNode, key, writerNode.index);
      } else {
        await doGetAndVerify(readerNode, key);
      }
    });
    actions.push(async () => {
      await doListObjectsAndVerify(pickNode());
      await doGetAndVerify(pickNode(), keyNames[savescum.randomInt(keyNames.length)]!);
    });
    actions.push(async () => {
      await doBucketNotEmptyAndConflictChecks(pickNode());
    });
  }

  if (features.conditional_cas) {
    actions.push(async () => doConditionalCasRace());
  }
  if (features.multipart) {
    actions.push(async () => doMultipartUploadFlow());
  }
  if (features.range_reads) {
    actions.push(async () => doRangeReadChecks(pickNode()));
  }
  if (features.copy_object) {
    actions.push(async () => doCopyObjectCheck());
  }
  if (features.delete_objects) {
    actions.push(async () => doDeleteObjectsBatchCheck());
  }
  if (features.sigv4_and_presigned) {
    actions.push(async () => doSigV4PresignedAndVhostChecks(pickNode()));
  }
  if (features.large_objects && !largeDone) {
    actions.push(async () => doLargeObjectRoundtrip());
  }
  if (features.churn_and_compaction) {
    actions.push(async () => doChurnAndCompactionBurst());
    actions.push(async () => doChurnAndCompactionBurst());
  }
  if (features.gc_read_race) {
    actions.push(async () => doGcConcurrentReadRace());
  }
  if (features.metrics_and_otel) {
    actions.push(async () => doMetricsAndOtelCheck(pickNode()));
  }
  if (features.admin_cluster_membership) {
    actions.push(async () => doAdminClusterAndJointReconfig(pickNode()));
    actions.push(async () => doAdminClusterAndJointReconfig(pickNode()));
  }
  if (features.bucket_versioning) {
    actions.push(async () => doBucketVersioningCheck());
    actions.push(async () => doBucketVersioningCheck());
  }
  if (features.object_tagging) {
    actions.push(async () => doObjectTaggingCheck());
  }
  if (features.bucket_lifecycle) {
    actions.push(async () => doBucketLifecycleCheck());
    actions.push(async () => doBucketLifecycleCheck());
  }
  if (features.object_metadata) {
    actions.push(async () => doObjectMetadataCheck());
    actions.push(async () => doObjectMetadataCheck());
  }
  if (features.upload_part_copy) {
    actions.push(async () => doUploadPartCopyCheck());
    actions.push(async () => doUploadPartCopyCheck());
  }
  if (features.listing_and_overrides) {
    actions.push(async () => doListingEncodingAndOverridesCheck());
    actions.push(async () => doListingEncodingAndOverridesCheck());
  }
  if (features.concurrent_lin_storm) {
    actions.push(async () => doConcurrentLinStorm());
    actions.push(async () => doConcurrentLinStorm());
  }
  if (features.versioning_copy_meta_storm) {
    actions.push(async () => doVersioningCopyMetaStorm());
    actions.push(async () => doVersioningCopyMetaStorm());
  }
  if (features.self_copy_and_cas_multipart) {
    actions.push(async () => doSelfCopyAndCasMultipart());
    actions.push(async () => doSelfCopyAndCasMultipart());
  }
  if (features.suspended_versioning_gauntlet) {
    actions.push(async () => doSuspendedVersioningGauntlet());
    actions.push(async () => doSuspendedVersioningGauntlet());
  }
  if (features.large_ec_upc_chaos) {
    actions.push(async () => doLargeEcUpcChaos());
    actions.push(async () => doLargeEcUpcChaos());
  }
  if (features.sigv4_presigned_tamper_gauntlet) {
    actions.push(async () => doSigV4PresignedTamperGauntlet());
    actions.push(async () => doSigV4PresignedTamperGauntlet());
  }
  if (features.multipart_overwrite_and_lifecycle_nc) {
    actions.push(async () => doMultipartOverwriteAndLifecycleNc());
    actions.push(async () => doMultipartOverwriteAndLifecycleNc());
  }
  if (features.flexible_checksums) {
    actions.push(async () => doFlexibleChecksumCheck());
    actions.push(async () => doFlexibleChecksumCheck());
  }
  if (features.object_attributes) {
    actions.push(async () => doGetObjectAttributesCheck());
    actions.push(async () => doGetObjectAttributesCheck());
  }
  if (features.bucket_cors) {
    actions.push(async () => doBucketCorsCheck());
    actions.push(async () => doBucketCorsCheck());
  }
  if (features.presigned_post) {
    actions.push(async () => doPresignedPostCheck());
    actions.push(async () => doPresignedPostCheck());
  }
  if (features.multirange_and_cond_delete) {
    actions.push(async () => doMultiRangeAndCondDeleteCheck());
    actions.push(async () => doMultiRangeAndCondDeleteCheck());
  }

  if (actions.length > 0) {
    const chosen = actions[savescum.randomInt(actions.length)]!;
    await chosen();
  }

  await savescum.flush();
  await Bun.sleep(25);
}

console.log(`driver: completed ${round} distributed M9 rounds cleanly`);
