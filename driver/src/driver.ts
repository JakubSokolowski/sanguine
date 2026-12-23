import {
  CreateBucketCommand,
  DeleteObjectCommand,
  GetObjectCommand,
  HeadBucketCommand,
  ListBucketsCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";

interface NodeTarget {
  index: number;
  nodeId: string;
  endpoint: string;
  client: S3Client;
}

const rawEndpoints =
  process.env.SANGUINE_ENDPOINTS ??
  "http://sanguine-1:9000,http://sanguine-2:9000,http://sanguine-3:9000";

const DRIVER_MAX_ROUNDS = Number(process.env.DRIVER_MAX_ROUNDS ?? "0");
const REQUEST_TIMEOUT_MS = Number(process.env.DRIVER_TIMEOUT_MS ?? "1500");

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
    region: "us-east-1",
    forcePathStyle: true,
    maxAttempts: 1,
    credentials: {
      accessKeyId: "sanguine-dev",
      secretAccessKey: "sanguine-dev-secret",
    },
    requestChecksumCalculation: "WHEN_REQUIRED",
    responseChecksumValidation: "WHEN_REQUIRED",
  });
}

const nodes: NodeTarget[] = endpoints.map((endpoint, idx) => ({
  index: idx + 1,
  nodeId: `sanguine-${idx + 1}`,
  endpoint,
  client: makeClient(endpoint),
}));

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
  if (err instanceof Error) return err.name;
  return String(err);
}

async function probeHealthz(node: NodeTarget): Promise<boolean> {
  try {
    const res = await fetch(`${node.endpoint}/healthz`, {
      method: "GET",
      headers: { connection: "close" },
      signal: abortSignal(800),
    });
    if (res.status !== 200) {
      savescum.always("healthz_no_5xx", res.status < 500, {
        node: node.nodeId,
        status: res.status,
      });
      return false;
    }
    const body = (await res.json()) as {
      status?: unknown;
      node_id?: unknown;
    };
    const valid =
      body.status === "ok" &&
      typeof body.node_id === "string" &&
      body.node_id.length > 0;
    savescum.always("healthz_response_valid", valid, {
      node: node.nodeId,
      body,
    });
    return valid;
  } catch {
    return false;
  }
}

async function waitForAllNodes(): Promise<void> {
  console.log(
    `driver: waiting for ${nodes.length} sanguine nodes: ${nodes.map((n) => n.endpoint).join(", ")}`
  );
  for (let attempt = 1; attempt <= 240; attempt++) {
    const statuses = await Promise.all(nodes.map((n) => probeHealthz(n)));
    if (statuses.every(Boolean)) {
      // Warm S3 ListBuckets on all 3 nodes before setupComplete.
      const s3Ready = await Promise.all(
        nodes.map(async (node) => {
          try {
            const res = await node.client.send(new ListBucketsCommand({}), {
              abortSignal: abortSignal(1000),
            });
            return Array.isArray(res.Buckets ?? []);
          } catch {
            return false;
          }
        })
      );
      if (s3Ready.every(Boolean)) {
        console.log(
          `driver: all ${nodes.length} sanguine nodes healthy and S3-ready after attempt=${attempt}`
        );
        return;
      }
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for all sanguine nodes to become ready");
}

async function exerciseNode(node: NodeTarget, seq: number): Promise<void> {
  const bucket = `smoke-${node.nodeId}`;
  const key = `m0/obj-${seq}-${savescum.randomU32().toString(16)}.txt`;
  const payload = `sanguine-m0:${node.nodeId}:${seq}`;

  // 1. Healthz check (only assert on delivered HTTP responses; transport errors are expected under faults).
  const healthy = await probeHealthz(node);
  if (healthy) {
    savescum.reachable(`healthz_node_${node.index}_ok`);
  }

  // 2. ListBuckets via @aws-sdk/client-s3.
  try {
    const listRes = await node.client.send(new ListBucketsCommand({}), {
      abortSignal: abortSignal(),
    });
    const ok = Array.isArray(listRes.Buckets ?? []);
    savescum.always("s3_list_buckets_valid", ok, {
      node: node.nodeId,
      bucketCount: listRes.Buckets?.length ?? -1,
    });
    if (ok) {
      savescum.reachable(`s3_node_${node.index}_served`);
    }
  } catch (err) {
    const status = httpStatusOf(err);
    if (status !== undefined) {
      savescum.always("s3_no_unexpected_5xx", status < 500, {
        op: "ListBuckets",
        node: node.nodeId,
        status,
        error: errorNameOf(err),
      });
    }
    return;
  }

  // 3. CreateBucket (idempotent in M0 stub).
  try {
    await node.client.send(new CreateBucketCommand({ Bucket: bucket }), {
      abortSignal: abortSignal(),
    });
  } catch (err) {
    const status = httpStatusOf(err);
    if (status !== undefined && status !== 409) {
      savescum.always("s3_no_unexpected_5xx", status < 500, {
        op: "CreateBucket",
        node: node.nodeId,
        bucket,
        status,
        error: errorNameOf(err),
      });
    }
    return;
  }

  // 4. HeadBucket.
  try {
    await node.client.send(new HeadBucketCommand({ Bucket: bucket }), {
      abortSignal: abortSignal(),
    });
    savescum.reachable(`s3_node_${node.index}_head_bucket_ok`);
  } catch (err) {
    const status = httpStatusOf(err);
    if (status !== undefined && status !== 404) {
      savescum.always("s3_no_unexpected_5xx", status < 500, {
        op: "HeadBucket",
        node: node.nodeId,
        bucket,
        status,
        error: errorNameOf(err),
      });
    }
    return;
  }

  // 5. PutObject.
  try {
    const putRes = await node.client.send(
      new PutObjectCommand({
        Bucket: bucket,
        Key: key,
        Body: payload,
        ContentType: "text/plain",
      }),
      { abortSignal: abortSignal() }
    );
    const hasEtag = typeof putRes.ETag === "string" && putRes.ETag.length > 0;
    savescum.always("s3_put_returns_etag", hasEtag, {
      node: node.nodeId,
      bucket,
      key,
      etag: putRes.ETag ?? null,
    });
  } catch (err) {
    const status = httpStatusOf(err);
    if (status !== undefined && status !== 404) {
      savescum.always("s3_no_unexpected_5xx", status < 500, {
        op: "PutObject",
        node: node.nodeId,
        bucket,
        key,
        status,
        error: errorNameOf(err),
      });
    }
    return;
  }

  // 6. GetObject — verify payload integrity whenever HTTP 200 is returned.
  //    (404 is allowed in M0 after an abrupt node restart because persistence is M2.)
  try {
    const getRes = await node.client.send(
      new GetObjectCommand({ Bucket: bucket, Key: key }),
      { abortSignal: abortSignal() }
    );
    const got = (await getRes.Body?.transformToString()) ?? "";
    const exactMatch = got === payload;
    savescum.always("s3_get_payload_intact", exactMatch, {
      node: node.nodeId,
      bucket,
      key,
      expected: payload,
      got,
    });
    if (exactMatch) {
      savescum.reachable("s3_object_roundtrip_ok");
    }
  } catch (err) {
    const status = httpStatusOf(err);
    if (status !== undefined && status !== 404) {
      savescum.always("s3_no_unexpected_5xx", status < 500, {
        op: "GetObject",
        node: node.nodeId,
        bucket,
        key,
        status,
        error: errorNameOf(err),
      });
    }
  }

  // 7. ListObjectsV2.
  try {
    const listObjRes = await node.client.send(
      new ListObjectsV2Command({ Bucket: bucket, Prefix: "m0/" }),
      { abortSignal: abortSignal() }
    );
    savescum.always(
      "s3_list_objects_valid",
      listObjRes.Name === bucket,
      {
        node: node.nodeId,
        bucket,
        gotName: listObjRes.Name ?? null,
      }
    );
  } catch (err) {
    const status = httpStatusOf(err);
    if (status !== undefined && status !== 404) {
      savescum.always("s3_no_unexpected_5xx", status < 500, {
        op: "ListObjectsV2",
        node: node.nodeId,
        bucket,
        status,
        error: errorNameOf(err),
      });
    }
  }

  // 8. DeleteObject cleanup so memory stays bounded during long fault runs.
  try {
    await node.client.send(
      new DeleteObjectCommand({ Bucket: bucket, Key: key }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    const status = httpStatusOf(err);
    if (status !== undefined && status !== 404) {
      savescum.always("s3_no_unexpected_5xx", status < 500, {
        op: "DeleteObject",
        node: node.nodeId,
        bucket,
        key,
        status,
        error: errorNameOf(err),
      });
    }
  }
}

await waitForAllNodes();
savescum.setupComplete();
await savescum.flush();
savescum.reachable("all_three_nodes_ready");
await savescum.flush();
console.log("driver: setupComplete sent; starting 3-node S3 walking-skeleton loop");

let round = 0;
while (DRIVER_MAX_ROUNDS === 0 || round < DRIVER_MAX_ROUNDS) {
  round += 1;
  // Exercise all 3 nodes each round in deterministic PRNG-shuffled or round-robin order.
  const startIdx = savescum.randomInt(nodes.length);
  for (let offset = 0; offset < nodes.length; offset++) {
    const node = nodes[(startIdx + offset) % nodes.length]!;
    await exerciseNode(node, round);
  }
  await savescum.flush();
  await Bun.sleep(50);
}

console.log(`driver: completed ${round} rounds cleanly`);
