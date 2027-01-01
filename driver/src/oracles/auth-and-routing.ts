import { PutObjectCommand } from "@aws-sdk/client-s3";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { DATA_BUCKET, SENTINEL_BODY, SENTINEL_KEY } from "../config";
import { pickNode, type NodeTarget } from "../cluster";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf, rawHttpRequest } from "../http-raw";
import { buildPresignedQuery, buildSigV4Headers, sigv4Encode } from "../sigv4";

let presignAdvSeq = 0;

export async function doSigV4PresignedAndVhostChecks(node: NodeTarget): Promise<void> {
  const path = `/${DATA_BUCKET}/${SENTINEL_KEY}`;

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
    {
      const ok = badRes.status === 403;
      assertAlways("s3_sigv4_rejects_bad_signature", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: node.nodeId,
      status: badRes.status,
    } })));
    }
    if (badRes.status === 403) markReachable("s3_sigv4_bad_sig_403");
  }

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
    {
      const ok = skewRes.status === 403 && txt.includes("RequestTimeTooSkewed");
      assertAlways("s3_sigv4_rejects_skewed_time", ok, undefined, oracleOpts(ok, () => ({ details: { node: node.nodeId, status: skewRes.status, body: txt.slice(0, 120) } })));
    }
    if (skewRes.status === 403) markReachable("s3_sigv4_clock_skew_403");
  }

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
    {
      const ok = body === SENTINEL_BODY;
      assertAlways("s3_presigned_get_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: node.nodeId,
      got: body,
    } })));
    }
    if (body === SENTINEL_BODY) markReachable("s3_presigned_get_ok");
  }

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
    {
      const ok = expRes.status === 403;
      assertAlways("s3_presigned_expired_rejected", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: node.nodeId,
      status: expRes.status,
    } })));
    }
    if (expRes.status === 403) markReachable("s3_presigned_expired_403");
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
    {
      const ok = body === SENTINEL_BODY;
      assertAlways("s3_vhost_routing_ok", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: node.nodeId,
      got: body,
    } })));
    }
    if (body === SENTINEL_BODY) markReachable("s3_vhost_get_ok");
  }

  // 6. Adversarial SigV4 completeness: valid HMAC signature omitting `host` from SignedHeaders
  //    MUST be rejected with 403.
  const noHostHdrs = buildSigV4Headers({
    method: "GET",
    path,
    hostHeader: node.hostHeader,
    date: new Date(),
    omitFromSignedHeaders: ["host"],
  });
  const noHostRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: path,
    headers: noHostHdrs,
  });
  if (noHostRes !== null && noHostRes.status !== 503) {
    const txt = noHostRes.body.toString("utf8");
    if (!txt.includes("RequestTimeTooSkewed")) {
      {
        const ok = noHostRes.status === 403;
        assertAlways("s3_sigv4_requires_host_signed", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: node.nodeId,
        status: noHostRes.status,
        body: txt.slice(0, 120),
      } })));
      }
      if (noHostRes.status === 403) markReachable("s3_sigv4_unsigned_host_403");
    }
  }

  // 7. Adversarial SigV4 completeness: valid HMAC signature with an unsigned `x-amz-*` header
  //    injected on the wire (omitted from SignedHeaders) MUST be rejected with 403.
  const unsignedAmzHdrs = buildSigV4Headers({
    method: "GET",
    path,
    hostHeader: node.hostHeader,
    date: new Date(),
    extraHeaders: { "x-amz-meta-injected": "unsigned-evil" },
    omitFromSignedHeaders: ["x-amz-meta-injected"],
  });
  const unsignedAmzRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: path,
    headers: unsignedAmzHdrs,
  });
  if (unsignedAmzRes !== null && unsignedAmzRes.status !== 503) {
    const txt = unsignedAmzRes.body.toString("utf8");
    if (!txt.includes("RequestTimeTooSkewed")) {
      {
        const ok = unsignedAmzRes.status === 403;
        assertAlways("s3_sigv4_requires_amz_headers_signed", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: node.nodeId,
        status: unsignedAmzRes.status,
        body: txt.slice(0, 120),
      } })));
      }
      if (unsignedAmzRes.status === 403) markReachable("s3_sigv4_unsigned_amz_403");
    }
  }
}

export async function checkPresignedRequestTampering(): Promise<void> {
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
    assertAlways("s3_adv_presign_override_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      headers: okRes.headers,
    } })));
    if (ok) markReachable("s3_adv_presign_override_ok");
  }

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
    assertAlways("s3_adv_presign_tamper_rejected", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      status: badRes.status,
    } })));
    if (ok) markReachable("s3_adv_presign_tamper_403_ok");
  }
}
