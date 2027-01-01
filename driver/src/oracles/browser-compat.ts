import {
  DeleteBucketCorsCommand,
  GetBucketCorsCommand,
  GetObjectCommand,
  PutBucketCorsCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { ACCESS_KEY, CORS_BUCKET, DATA_BUCKET, REGION, SECRET_KEY } from "../config";
import { ensureBucketCreated, pickNode, pickThreeNodes, type NodeTarget } from "../cluster";
import { hmacSha256Hex, md5Etag } from "../crypto";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf, rawHttpRequest } from "../http-raw";
import { buildSigV4Headers, deriveSigningKey, formatAmzDate } from "../sigv4";

let corsBucketReady = false;
let browserSeq = 0;

async function ensureCorsBucket(node: NodeTarget): Promise<boolean> {
  if (corsBucketReady) return true;
  if (!(await ensureBucketCreated(node, CORS_BUCKET, "cors"))) return false;
  corsBucketReady = true;
  return true;
}

export async function doBucketCorsCheck(): Promise<void> {
  const [n1, n2, n3] = pickThreeNodes();
  if (!(await ensureCorsBucket(n1))) return;

  browserSeq += 1;
  const objKey = `cors/item-${browserSeq}.txt`;

  try {
    await n1.client.send(
      new PutBucketCorsCommand({
        Bucket: CORS_BUCKET,
        CORSConfiguration: {
          CORSRules: [
            {
              ID: "browser-swarm-rule",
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
    assertAllowedHttpStatus("PutBucketCors", n1, httpStatusOf(err), err);
    return;
  }

  try {
    const gotCors = await n2.client.send(new GetBucketCorsCommand({ Bucket: CORS_BUCKET }), {
      abortSignal: abortSignal(),
    });
    const r0 = gotCors.CORSRules?.[0];
    const ok =
      gotCors.CORSRules?.length === 1 &&
      r0?.ID === "browser-swarm-rule" &&
      r0?.MaxAgeSeconds === 1800 &&
      (r0?.AllowedOrigins ?? []).includes("https://*.sanguine.test");
    assertAlways("s3_cors_get_exact", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      rules: gotCors.CORSRules ?? null,
    } })));
    if (ok) markReachable("s3_cors_put_get_ok");
  } catch (err) {
    assertAllowedHttpStatus("GetBucketCors", n2, httpStatusOf(err), err);
    return;
  }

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
    assertAlways("s3_cors_preflight_headers_exact", hdrsOk, undefined, oracleOpts(hdrsOk, () => ({ details: {
      node: n3.nodeId,
      headers: optOk.headers,
    } })));
    if (hdrsOk) markReachable("s3_cors_preflight_200_ok");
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
    {
      const ok = optDeny.status === 403;
      assertAlways("s3_cors_disallowed_origin_rejected", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      status: optDeny.status,
    } })));
    }
    if (optDeny.status === 403) markReachable("s3_cors_preflight_403_ok");
  }

  try {
    await n1.client.send(
      new PutObjectCommand({ Bucket: CORS_BUCKET, Key: objKey, Body: "cors-live-payload" }),
      { abortSignal: abortSignal() }
    );
  } catch (err) {
    assertAllowedHttpStatus("PutObject(cors)", n1, httpStatusOf(err), err);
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
    assertAlways("s3_cors_live_headers_exact", liveOk, undefined, oracleOpts(liveOk, () => ({ details: {
      node: n2.nodeId,
      headers: liveRes.headers,
    } })));
    if (liveOk) markReachable("s3_cors_live_headers_ok");
  }

  if (browserSeq % 3 === 0) {
    try {
      await n3.client.send(new DeleteBucketCorsCommand({ Bucket: CORS_BUCKET }), {
        abortSignal: abortSignal(),
      });
    } catch (err) {
      assertAllowedHttpStatus("DeleteBucketCors", n3, httpStatusOf(err), err);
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
  const kSigning = deriveSigningKey(SECRET_KEY, dateStamp, REGION);
  let sig = hmacSha256Hex(kSigning, policyB64);
  if (opts.tamperSig) {
    sig = (sig.startsWith("0") ? "1" : "0") + sig.slice(1);
  }
  const boundary = `----SanguineDriverPost${browserSeq}`;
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

export async function doPresignedPostCheck(): Promise<void> {
  const seq = ++browserSeq;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const payload = Buffer.from(`post-payload-${seq}-0123456789`, "utf8");
  const wantEtag = md5Etag(payload);
  const fname = `upload-${seq}.bin`;
  const resolvedKey = `post/${fname}`;

  const validForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: "post/${filename}",
    filename: fname,
    fileBytes: payload,
    expiration: "2035-01-01T00:00:00Z",
    extraFields: [
      ["Content-Type", "text/plain"],
      ["x-amz-meta-src", "browser-driver"],
      ["success_action_status", "201"],
    ],
    extraConds: [
      { "Content-Type": "text/plain" },
      ["eq", "$x-amz-meta-src", "browser-driver"],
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
    assertAlways("s3_post_201_exact", ok201, undefined, oracleOpts(ok201, () => ({ details: {
      node: n1.nodeId,
      resolvedKey,
      etag: res201.headers["etag"] ?? null,
      wantEtag,
      xmlPreview: xml.slice(0, 200),
    } })));
    if (ok201) {
      markReachable("s3_post_201_ok");
      try {
        const got = await n2.client.send(
          new GetObjectCommand({ Bucket: DATA_BUCKET, Key: resolvedKey }),
          { abortSignal: abortSignal() }
        );
        const bytes = Buffer.from(await got.Body!.transformToByteArray());
        const getOk =
          bytes.equals(payload) &&
          got.ETag === wantEtag &&
          got.Metadata?.["src"] === "browser-driver";
        assertAlways("s3_post_get_exact", getOk, undefined, oracleOpts(getOk, () => ({ details: {
          node: n2.nodeId,
          resolvedKey,
          gotMeta: got.Metadata ?? null,
        } })));
      } catch (err) {
        assertAllowedHttpStatus("GetObject(post)", n2, httpStatusOf(err), err);
      }
    }
  }

  const redirForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: `post/redir-${seq}.txt`,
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
      loc.includes(`key=post%2Fredir-${seq}.txt`);
    assertAlways("s3_post_303_redirect_exact", ok303, undefined, oracleOpts(ok303, () => ({ details: {
      node: n2.nodeId,
      location: loc,
    } })));
    if (ok303) markReachable("s3_post_303_ok");
  }

  const expForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: `post/exp-${seq}.txt`,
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
    {
      const ok = resExp.status === 403;
      assertAlways("s3_post_expired_rejected", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n1.nodeId,
      status: resExp.status,
    } })));
    }
    if (resExp.status === 403) markReachable("s3_post_expired_403_ok");
  }

  const tmpForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: `post/tmp-${seq}.txt`,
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
    {
      const ok = resTmp.status === 403;
      assertAlways("s3_post_tampered_rejected", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      status: resTmp.status,
    } })));
    }
    if (resTmp.status === 403) markReachable("s3_post_tampered_403_ok");
  }

  const unsForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: `post/uns-${seq}.txt`,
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
    {
      const ok = resUns.status === 403;
      assertAlways("s3_post_unsigned_field_rejected", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n1.nodeId,
      status: resUns.status,
    } })));
    }
    if (resUns.status === 403) markReachable("s3_post_unsigned_403_ok");
  }

  const bigForm = buildPresignedPostMultipart({
    bucket: DATA_BUCKET,
    keyTemplate: `post/big-${seq}.txt`,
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
    {
      const ok = resBig.status === 400;
      assertAlways("s3_post_oversize_rejected", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      status: resBig.status,
    } })));
    }
    if (resBig.status === 400) markReachable("s3_post_oversize_400_ok");
  }
}

export async function doMultiRangeAndCondDeleteCheck(): Promise<void> {
  browserSeq += 1;
  const key = `multirange/obj-${browserSeq}.dat`;
  const payload = Buffer.from(`0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ-mr-${browserSeq}`, "utf8");
  const [n1, n2, n3] = pickThreeNodes();

  let objEtag: string | undefined;
  try {
    const put = await n1.client.send(
      new PutObjectCommand({ Bucket: DATA_BUCKET, Key: key, Body: payload, ContentType: "text/plain" }),
      { abortSignal: abortSignal() }
    );
    objEtag = put.ETag;
  } catch (err) {
    assertAllowedHttpStatus("PutObject(multirange)", n1, httpStatusOf(err), err);
    return;
  }
  if (!objEtag) return;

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
    assertAlways("s3_multirange_206_exact", okMr, undefined, oracleOpts(okMr, () => ({ details: {
      node: n2.nodeId,
      key,
      ct,
      preview: txt.slice(0, 320),
    } })));
    if (okMr) markReachable("s3_multirange_206_ok");
  }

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
    {
      const ok = badDelRes.status === 412;
      assertAlways("s3_cond_delete_mismatch_rejected", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: n2.nodeId,
      key,
      status: badDelRes.status,
    } })));
    }
    if (badDelRes.status === 412) markReachable("s3_cond_delete_412_ok");
  }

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
    markReachable("s3_cond_delete_204_ok");
    try {
      await n1.client.send(new GetObjectCommand({ Bucket: DATA_BUCKET, Key: key }), {
        abortSignal: abortSignal(),
      });
      assertAlways("s3_cond_delete_match_deleted", false, undefined, oracleOpts(false, () => ({ details: {
        node: n1.nodeId,
        key,
        reason: "GET succeeded after conditional DeleteObject returned 204",
      } })));
    } catch (err) {
      const st = httpStatusOf(err);
      assertAllowedHttpStatus("GetObject(after-cond-del)", n1, st, err);
      if (st === 404) {
        assertAlways("s3_cond_delete_match_deleted", true, undefined, oracleOpts(true, () => ({ details: { node: n1.nodeId, key } })));
      }
    }
  }
}
