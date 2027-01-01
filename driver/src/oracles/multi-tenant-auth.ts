import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { pickNode, type NodeTarget } from "../cluster";
import { assertAllowedHttpStatus, rawHttpRequest, signedRawRequest } from "../http-raw";

const AUTH_POLICY_BUCKET = "sanguine-auth-policy";
const HTTP_OK = 200;
const HTTP_NO_CONTENT = 204;
const HTTP_FORBIDDEN = 403;
const HTTP_CONFLICT = 409;
const HTTP_SERVICE_UNAVAILABLE = 503;

let authPolicySeq = 0;

async function ensureBucketExists(node: NodeTarget, bucket: string): Promise<boolean> {
  const createResponse = await signedRawRequest({
    node,
    method: "PUT",
    path: `/${bucket}`,
  });
  return (
    createResponse !== null &&
    (createResponse.status === HTTP_OK || createResponse.status === HTTP_CONFLICT)
  );
}

async function verifyBucketTaggingRoundTrip(
  writerNode: NodeTarget,
  readerNode: NodeTarget,
  roundSequence: number
): Promise<void> {
  const taggingXml = Buffer.from(
    `<Tagging><TagSet><Tag><Key>round</Key><Value>r${roundSequence}</Value></Tag></TagSet></Tagging>`,
    "utf8"
  );
  const putTagResponse = await signedRawRequest({
    node: writerNode,
    method: "PUT",
    path: `/${AUTH_POLICY_BUCKET}`,
    query: "tagging=",
    body: taggingXml,
  });
  if (putTagResponse === null || putTagResponse.status !== HTTP_NO_CONTENT) {
    return;
  }

  const getTagResponse = await signedRawRequest({
    node: readerNode,
    method: "GET",
    path: `/${AUTH_POLICY_BUCKET}`,
    query: "tagging=",
  });
  if (getTagResponse !== null && getTagResponse.status === HTTP_OK) {
    const ok = getTagResponse.body.toString("utf8").includes(`<Value>r${roundSequence}</Value>`);
    assertAlways(
      "s3_auth_bucket_tagging_roundtrip",
      ok,
      undefined,
      oracleOpts(ok, () => ({
        details: {
          node: readerNode.nodeId,
          seq: roundSequence,
        },
      }))
    );
    if (ok) markReachable("s3_auth_bucket_tagging_ok");
  }
}

function buildPublicReadWithExplicitDenyPolicy(bucket: string, deniedKey: string): Buffer {
  return Buffer.from(
    JSON.stringify({
      Version: "2012-10-17",
      Statement: [
        {
          Sid: "AnonReadPub",
          Effect: "Allow",
          Principal: "*",
          Action: "s3:GetObject",
          Resource: `arn:aws:s3:::${bucket}/pub/*`,
        },
        {
          Sid: "ExplicitDeny",
          Effect: "Deny",
          Principal: "*",
          Action: "s3:GetObject",
          Resource: `arn:aws:s3:::${bucket}/${deniedKey}`,
        },
      ],
    }),
    "utf8"
  );
}

async function verifyBucketPolicyPublicReadAndExplicitDeny(
  writerNode: NodeTarget,
  peerNode: NodeTarget,
  roundSequence: number
): Promise<boolean> {
  const publicKey = `pub/item-${roundSequence}.txt`;
  const deniedKey = `pub/denied.txt`;
  const publicBodyText = `public-data-${roundSequence}`;

  const putPublicResponse = await signedRawRequest({
    node: writerNode,
    method: "PUT",
    path: `/${AUTH_POLICY_BUCKET}/${publicKey}`,
    body: Buffer.from(publicBodyText, "utf8"),
  });
  const putDeniedResponse = await signedRawRequest({
    node: writerNode,
    method: "PUT",
    path: `/${AUTH_POLICY_BUCKET}/${deniedKey}`,
    body: Buffer.from("secret-denied", "utf8"),
  });
  if (
    putPublicResponse === null ||
    putPublicResponse.status !== HTTP_OK ||
    putDeniedResponse === null ||
    putDeniedResponse.status !== HTTP_OK
  ) {
    return false;
  }

  const putPolicyResponse = await signedRawRequest({
    node: writerNode,
    method: "PUT",
    path: `/${AUTH_POLICY_BUCKET}`,
    query: "policy=",
    body: buildPublicReadWithExplicitDenyPolicy(AUTH_POLICY_BUCKET, deniedKey),
  });
  if (putPolicyResponse === null || putPolicyResponse.status !== HTTP_NO_CONTENT) {
    return true;
  }

  const anonymousAllowedRead = await rawHttpRequest({
    host: peerNode.host,
    port: peerNode.port,
    method: "GET",
    target: `/${AUTH_POLICY_BUCKET}/${publicKey}`,
    headers: { Host: peerNode.hostHeader },
  });
  if (anonymousAllowedRead !== null && anonymousAllowedRead.status === HTTP_OK) {
    const ok = anonymousAllowedRead.body.toString("utf8") === publicBodyText;
    assertAlways(
      "s3_auth_policy_public_read_exact",
      ok,
      undefined,
      oracleOpts(ok, () => ({ details: { node: peerNode.nodeId } }))
    );
    if (ok) markReachable("s3_auth_policy_public_read_ok");
  }

  const anonymousDeniedRead = await rawHttpRequest({
    host: peerNode.host,
    port: peerNode.port,
    method: "GET",
    target: `/${AUTH_POLICY_BUCKET}/${deniedKey}`,
    headers: { Host: peerNode.hostHeader },
  });
  if (anonymousDeniedRead !== null) {
    assertAllowedHttpStatus(
      "GetObject(auth-anon-deny)",
      peerNode,
      anonymousDeniedRead.status,
      anonymousDeniedRead.body.toString("utf8")
    );
    if (anonymousDeniedRead.status !== HTTP_SERVICE_UNAVAILABLE) {
      const ok = anonymousDeniedRead.status === HTTP_FORBIDDEN;
      assertAlways(
        "s3_auth_policy_explicit_deny_enforced",
        ok,
        undefined,
        oracleOpts(ok, () => ({
          details: {
            node: peerNode.nodeId,
            status: anonymousDeniedRead.status,
          },
        }))
      );
      if (ok) markReachable("s3_auth_policy_explicit_deny_403");
    }
  }
  return true;
}

async function verifyOnlineSecretRotation(
  adminNode: NodeTarget,
  peerNode: NodeTarget,
  accessKey: string,
  initialSecretKey: string,
  rotatedSecretKey: string,
  sessionToken: string,
  scopedObjectPath: string
): Promise<void> {
  const rotateBody = Buffer.from(
    JSON.stringify({
      action: "rotate",
      access_key: accessKey,
      secret_key: rotatedSecretKey,
    }),
    "utf8"
  );
  const rotateResponse = await signedRawRequest({
    node: adminNode,
    method: "POST",
    path: "/_admin/credentials",
    body: rotateBody,
  });
  if (rotateResponse === null || rotateResponse.status !== HTTP_OK) {
    return;
  }

  const previousSecretRead = await signedRawRequest({
    node: peerNode,
    method: "GET",
    path: scopedObjectPath,
    accessKey,
    secretKey: initialSecretKey,
    sessionToken,
  });
  if (previousSecretRead !== null) {
    assertAllowedHttpStatus(
      "GetObject(auth-rotated-old)",
      peerNode,
      previousSecretRead.status,
      previousSecretRead.body.toString("utf8")
    );
    if (previousSecretRead.status !== HTTP_SERVICE_UNAVAILABLE) {
      const ok = previousSecretRead.status === HTTP_FORBIDDEN;
      assertAlways(
        "s3_auth_rotated_old_secret_rejected",
        ok,
        undefined,
        oracleOpts(ok, () => ({
          details: {
            node: peerNode.nodeId,
            status: previousSecretRead.status,
          },
        }))
      );
      if (ok) markReachable("s3_auth_rotated_old_secret_403");
    }
  }

  const rotatedSecretRead = await signedRawRequest({
    node: peerNode,
    method: "GET",
    path: scopedObjectPath,
    accessKey,
    secretKey: rotatedSecretKey,
    sessionToken,
  });
  if (rotatedSecretRead !== null && rotatedSecretRead.status === HTTP_OK) {
    markReachable("s3_auth_rotated_new_secret_ok");
  }
}

async function revokeTemporaryCredential(
  adminNode: NodeTarget,
  accessKey: string
): Promise<void> {
  const deleteResponse = await signedRawRequest({
    node: adminNode,
    method: "DELETE",
    path: `/_admin/credentials/${accessKey}`,
  });
  if (deleteResponse !== null && deleteResponse.status === HTTP_OK) {
    markReachable("s3_auth_credential_revoked_ok");
  }
}

async function verifyScopedCredentialLifecycle(
  adminNode: NodeTarget,
  peerNode: NodeTarget,
  roundSequence: number
): Promise<boolean> {
  const accessKey = `ak-dst-${roundSequence}`;
  const initialSecretKey = `sk-dst-v1-${roundSequence}`;
  const rotatedSecretKey = `sk-dst-v2-${roundSequence}`;
  const sessionToken = `tok-dst-${roundSequence}`;
  const allowedPrefix = `t-${roundSequence}/`;
  const scopedObjectPath = `/${AUTH_POLICY_BUCKET}/${allowedPrefix}ok.txt`;

  const createBody = Buffer.from(
    JSON.stringify({
      action: "create",
      access_key: accessKey,
      secret_key: initialSecretKey,
      session_token: sessionToken,
      role: "read_write",
      allowed_buckets: [AUTH_POLICY_BUCKET],
      allowed_prefixes: [allowedPrefix],
    }),
    "utf8"
  );
  const createResponse = await signedRawRequest({
    node: adminNode,
    method: "POST",
    path: "/_admin/credentials",
    body: createBody,
  });
  if (createResponse === null || createResponse.status !== HTTP_OK) {
    return false;
  }

  const inPrefixPut = await signedRawRequest({
    node: peerNode,
    method: "PUT",
    path: scopedObjectPath,
    body: Buffer.from("scoped-ok", "utf8"),
    accessKey,
    secretKey: initialSecretKey,
    sessionToken,
  });
  if (inPrefixPut !== null && inPrefixPut.status === HTTP_OK) {
    markReachable("s3_auth_scoped_sts_put_ok");
  }

  const outOfPrefixPut = await signedRawRequest({
    node: peerNode,
    method: "PUT",
    path: `/${AUTH_POLICY_BUCKET}/other/escape.txt`,
    body: Buffer.from("nope", "utf8"),
    accessKey,
    secretKey: initialSecretKey,
    sessionToken,
  });
  if (outOfPrefixPut !== null) {
    assertAllowedHttpStatus(
      "PutObject(auth-prefix-escape)",
      peerNode,
      outOfPrefixPut.status,
      outOfPrefixPut.body.toString("utf8")
    );
    if (outOfPrefixPut.status !== HTTP_SERVICE_UNAVAILABLE) {
      const ok = outOfPrefixPut.status === HTTP_FORBIDDEN;
      assertAlways(
        "s3_auth_scoped_prefix_isolation",
        ok,
        undefined,
        oracleOpts(ok, () => ({
          details: {
            node: peerNode.nodeId,
            status: outOfPrefixPut.status,
          },
        }))
      );
      if (ok) markReachable("s3_auth_scoped_prefix_denied_403");
    }
  }

  await verifyOnlineSecretRotation(
    adminNode,
    peerNode,
    accessKey,
    initialSecretKey,
    rotatedSecretKey,
    sessionToken,
    scopedObjectPath
  );
  await revokeTemporaryCredential(adminNode, accessKey);
  return true;
}

async function verifyBucketAclXml(readerNode: NodeTarget): Promise<void> {
  const aclResponse = await signedRawRequest({
    node: readerNode,
    method: "GET",
    path: `/${AUTH_POLICY_BUCKET}`,
    query: "acl=",
  });
  if (aclResponse !== null && aclResponse.status === HTTP_OK) {
    const ok = aclResponse.body.toString("utf8").includes("AccessControlPolicy");
    assertAlways(
      "s3_auth_bucket_acl_xml_valid",
      ok,
      undefined,
      oracleOpts(ok, () => ({ details: { node: readerNode.nodeId } }))
    );
    if (ok) markReachable("s3_auth_bucket_acl_ok");
  }
}

export async function doMultiTenantAuthAndPolicyCheck(): Promise<void> {
  authPolicySeq += 1;
  const roundSequence = authPolicySeq;
  const primaryNode = pickNode();
  const peerNode = pickNode(primaryNode.index);

  if (!(await ensureBucketExists(primaryNode, AUTH_POLICY_BUCKET))) {
    return;
  }

  await verifyBucketTaggingRoundTrip(primaryNode, peerNode, roundSequence);
  if (!(await verifyBucketPolicyPublicReadAndExplicitDeny(primaryNode, peerNode, roundSequence))) {
    return;
  }
  if (!(await verifyScopedCredentialLifecycle(primaryNode, peerNode, roundSequence))) {
    return;
  }
  await verifyBucketAclXml(peerNode);
}
