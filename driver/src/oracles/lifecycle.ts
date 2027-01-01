import {
  CreateMultipartUploadCommand,
  GetBucketLifecycleConfigurationCommand,
  GetObjectCommand,
  PutBucketLifecycleConfigurationCommand,
  PutBucketVersioningCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { LIFECYCLE_BUCKET } from "../config";
import { ensureBucketCreated, pickNode, type NodeTarget } from "../cluster";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf } from "../http-raw";

let lcSeq = 0;
let lcBucketReady = false;
let lcPending: {
  expKey: string;
  keepKey: string;
  ncKey: string;
  ncV1: string;
  ncV2: string;
  ncV2Body: string;
} | null = null;

async function ensureLifecycleBucket(node: NodeTarget): Promise<boolean> {
  if (lcBucketReady) return true;
  if (!(await ensureBucketCreated(node, LIFECYCLE_BUCKET, "lc"))) return false;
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
    assertAlways("s3_lifecycle_config_roundtrip", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: node.nodeId,
      ruleCount: (glc.Rules ?? []).length,
    } })));
    if (ok) {
      lcBucketReady = true;
      markReachable("s3_lifecycle_config_ok");
      return true;
    }
    return false;
  } catch (err) {
    assertAllowedHttpStatus("Put/GetBucketLifecycle", node, httpStatusOf(err), err);
    return false;
  }
}

export async function doBucketLifecycleCheck(): Promise<void> {
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  if (!(await ensureLifecycleBucket(n1))) return;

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
        markReachable("s3_lifecycle_current_expired_ok");
      }
    }

    try {
      const gk = await n1.client.send(
        new GetObjectCommand({ Bucket: LIFECYCLE_BUCKET, Key: p.keepKey }),
        { abortSignal: abortSignal() }
      );
      const kt = (await gk.Body?.transformToString()) ?? "";
      {
        const ok = kt.startsWith("keep-");
        assertAlways("s3_lifecycle_keeper_preserved", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: n1.nodeId,
        key: p.keepKey,
      } })));
      }
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(lc-keep)", n1, st, err);
      if (st === 404) {
        assertAlways("s3_lifecycle_keeper_preserved", false, undefined, oracleOpts(false, () => ({ details: {
          node: n1.nodeId,
          key: p.keepKey,
          reason: "Non-matching keeper object was wrongly expired!",
        } })));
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
        markReachable("s3_lifecycle_noncurrent_expired_ok");
      }
    }

    try {
      const gl = await n1.client.send(
        new GetObjectCommand({ Bucket: LIFECYCLE_BUCKET, Key: p.ncKey }),
        { abortSignal: abortSignal() }
      );
      const lt = (await gl.Body?.transformToString()) ?? "";
      {
        const ok = lt === p.ncV2Body && gl.VersionId === p.ncV2;
        assertAlways("s3_lifecycle_noncurrent_preserved_latest", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: n1.nodeId,
        key: p.ncKey,
        gotVid: gl.VersionId ?? null,
        wantVid: p.ncV2,
      } })));
      }
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(lc-nc-latest)", n1, st, err);
      if (st === 404) {
        assertAlways("s3_lifecycle_noncurrent_preserved_latest", false, undefined, oracleOpts(false, () => ({ details: {
          node: n1.nodeId,
          key: p.ncKey,
        } })));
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
