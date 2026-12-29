import { CreateBucketCommand, S3Client } from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { ACCESS_KEY, REGION, SECRET_KEY, endpoints } from "./config";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf, RawNetHttpHandler } from "./http-raw";

export interface NodeTarget {
  index: number;
  nodeId: string;
  endpoint: string;
  host: string;
  port: number;
  hostHeader: string;
  client: S3Client;
}

export function makeClient(endpoint: string): S3Client {
  return new S3Client({
    endpoint,
    region: REGION,
    forcePathStyle: true,
    maxAttempts: 1,
    requestHandler: new RawNetHttpHandler(),
    credentials: {
      accessKeyId: ACCESS_KEY,
      secretAccessKey: SECRET_KEY,
    },
    requestChecksumCalculation: "WHEN_REQUIRED",
    responseChecksumValidation: "WHEN_REQUIRED",
  });
}

export const nodes: NodeTarget[] = endpoints.map((endpoint, idx) => {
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

export let activeVoterIds = new Set<number>(
  nodes.slice(0, Math.min(3, nodes.length)).map((n) => n.index)
);

export function setActiveVoterIds(ids: number[]): void {
  activeVoterIds = new Set(ids);
}

export function activeNodes(): NodeTarget[] {
  const active = nodes.filter((n) => activeVoterIds.has(n.index));
  return active.length > 0 ? active : nodes;
}

export function pickNode(excludeIndex?: number): NodeTarget {
  const pool = activeNodes();
  const candidates =
    excludeIndex !== undefined && pool.length > 1
      ? pool.filter((n) => n.index !== excludeIndex)
      : pool;
  return candidates[savescum.randomInt(candidates.length)]!;
}

export function pickThreeNodes(): [NodeTarget, NodeTarget, NodeTarget] {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const n3 = activeNodes().find((n) => n.index !== n1.index && n.index !== n2.index) ?? n1;
  return [n1, n2, n3];
}

export async function ensureBucketCreated(
  node: NodeTarget,
  bucket: string,
  label: string
): Promise<boolean> {
  try {
    await node.client.send(new CreateBucketCommand({ Bucket: bucket }), {
      abortSignal: abortSignal(),
    });
    return true;
  } catch (err) {
    const st = httpStatusOf(err);
    assertAllowedHttpStatus(`CreateBucket(${label})`, node, st, err);
    return st === 409;
  }
}
