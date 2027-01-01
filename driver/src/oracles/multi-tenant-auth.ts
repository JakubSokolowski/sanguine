import { assertAlways, markReachable, oracleOpts } from "../assertions";
import { pickNode } from "../cluster";
import { assertAllowedHttpStatus, rawHttpRequest, signedRawRequest } from "../http-raw";

const AUTH_POLICY_BUCKET = "sanguine-auth-policy";
let authPolicySeq = 0;

export async function doMultiTenantAuthAndPolicyCheck(): Promise<void> {
  authPolicySeq += 1;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  // Ensure auth-policy bucket exists.
  const mk = await signedRawRequest({ node: n1, method: "PUT", path: `/${AUTH_POLICY_BUCKET}` });
  if (mk === null || (mk.status !== 200 && mk.status !== 409)) {
    return;
  }

  // 1. Bucket tagging round-trip (?tagging).
  const tagXml = Buffer.from(
    `<Tagging><TagSet><Tag><Key>round</Key><Value>r${authPolicySeq}</Value></Tag></TagSet></Tagging>`,
    "utf8"
  );
  const putTag = await signedRawRequest({
    node: n1,
    method: "PUT",
    path: `/${AUTH_POLICY_BUCKET}`,
    query: "tagging=",
    body: tagXml,
  });
  if (putTag !== null && putTag.status === 204) {
    const getTag = await signedRawRequest({
      node: n2,
      method: "GET",
      path: `/${AUTH_POLICY_BUCKET}`,
      query: "tagging=",
    });
    if (getTag !== null && getTag.status === 200) {
      const ok = getTag.body.toString("utf8").includes(`<Value>r${authPolicySeq}</Value>`);
      assertAlways("s3_auth_bucket_tagging_roundtrip", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: n2.nodeId,
        seq: authPolicySeq,
      } })));
      if (ok) markReachable("s3_auth_bucket_tagging_ok");
    }
  }

  // 2. Bucket Policy: public-read on pub/* + explicit Deny on pub/denied.txt.
  const pubKey = `pub/item-${authPolicySeq}.txt`;
  const deniedKey = `pub/denied.txt`;
  const pubBody = Buffer.from(`public-data-${authPolicySeq}`, "utf8");
  const putPub = await signedRawRequest({
    node: n1,
    method: "PUT",
    path: `/${AUTH_POLICY_BUCKET}/${pubKey}`,
    body: pubBody,
  });
  const putDenied = await signedRawRequest({
    node: n1,
    method: "PUT",
    path: `/${AUTH_POLICY_BUCKET}/${deniedKey}`,
    body: Buffer.from("secret-denied", "utf8"),
  });
  if (putPub === null || putPub.status !== 200 || putDenied === null || putDenied.status !== 200) {
    return;
  }

  const polBody = Buffer.from(
    JSON.stringify({
      Version: "2012-10-17",
      Statement: [
        {
          Sid: "AnonReadPub",
          Effect: "Allow",
          Principal: "*",
          Action: "s3:GetObject",
          Resource: `arn:aws:s3:::${AUTH_POLICY_BUCKET}/pub/*`,
        },
        {
          Sid: "ExplicitDeny",
          Effect: "Deny",
          Principal: "*",
          Action: "s3:GetObject",
          Resource: `arn:aws:s3:::${AUTH_POLICY_BUCKET}/pub/denied.txt`,
        },
      ],
    }),
    "utf8"
  );
  const putPol = await signedRawRequest({
    node: n1,
    method: "PUT",
    path: `/${AUTH_POLICY_BUCKET}`,
    query: "policy=",
    body: polBody,
  });
  if (putPol !== null && putPol.status === 204) {
    // Anonymous GET on allowed pubKey succeeds on peer n2.
    const anonOk = await rawHttpRequest({
      host: n2.host,
      port: n2.port,
      method: "GET",
      target: `/${AUTH_POLICY_BUCKET}/${pubKey}`,
      headers: { Host: n2.hostHeader },
    });
    if (anonOk !== null && anonOk.status === 200) {
      const ok = anonOk.body.toString("utf8") === `public-data-${authPolicySeq}`;
      assertAlways("s3_auth_policy_public_read_exact", ok, undefined, oracleOpts(ok, () => ({ details: { node: n2.nodeId } })));
      if (ok) markReachable("s3_auth_policy_public_read_ok");
    }

    // Anonymous GET on explicitly denied key MUST be 403 (never 200).
    const anonDeny = await rawHttpRequest({
      host: n2.host,
      port: n2.port,
      method: "GET",
      target: `/${AUTH_POLICY_BUCKET}/${deniedKey}`,
      headers: { Host: n2.hostHeader },
    });
    if (anonDeny !== null) {
      assertAllowedHttpStatus("GetObject(auth-anon-deny)", n2, anonDeny.status, anonDeny.body.toString("utf8"));
      if (anonDeny.status !== 503) {
        const ok = anonDeny.status === 403;
        assertAlways("s3_auth_policy_explicit_deny_enforced", ok, undefined, oracleOpts(ok, () => ({ details: {
          node: n2.nodeId,
          status: anonDeny.status,
        } })));
        if (ok) markReachable("s3_auth_policy_explicit_deny_403");
      }
    }
  }

  // 3. Multi-credential create, prefix isolation, online rotation, and revoke.
  const ak = `ak-dst-${authPolicySeq}`;
  const sk1 = `sk-dst-v1-${authPolicySeq}`;
  const sk2 = `sk-dst-v2-${authPolicySeq}`;
  const tok1 = `tok-dst-${authPolicySeq}`;
  const createBody = Buffer.from(
    JSON.stringify({
      action: "create",
      access_key: ak,
      secret_key: sk1,
      session_token: tok1,
      role: "read_write",
      allowed_buckets: [AUTH_POLICY_BUCKET],
      allowed_prefixes: [`t-${authPolicySeq}/`],
    }),
    "utf8"
  );
  const cRes = await signedRawRequest({
    node: n1,
    method: "POST",
    path: "/_admin/credentials",
    body: createBody,
  });
  if (cRes === null || cRes.status !== 200) {
    return;
  }

  // Scoped key can write inside its prefix via n2 with session token.
  const okPut = await signedRawRequest({
    node: n2,
    method: "PUT",
    path: `/${AUTH_POLICY_BUCKET}/t-${authPolicySeq}/ok.txt`,
    body: Buffer.from("scoped-ok", "utf8"),
    accessKey: ak,
    secretKey: sk1,
    sessionToken: tok1,
  });
  if (okPut !== null && okPut.status === 200) {
    markReachable("s3_auth_scoped_sts_put_ok");
  }

  // Scoped key MUST be denied outside its prefix.
  const escPut = await signedRawRequest({
    node: n2,
    method: "PUT",
    path: `/${AUTH_POLICY_BUCKET}/other/escape.txt`,
    body: Buffer.from("nope", "utf8"),
    accessKey: ak,
    secretKey: sk1,
    sessionToken: tok1,
  });
  if (escPut !== null) {
    assertAllowedHttpStatus("PutObject(auth-prefix-escape)", n2, escPut.status, escPut.body.toString("utf8"));
    if (escPut.status !== 503) {
      const ok = escPut.status === 403;
      assertAlways("s3_auth_scoped_prefix_isolation", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: n2.nodeId,
        status: escPut.status,
      } })));
      if (ok) markReachable("s3_auth_scoped_prefix_denied_403");
    }
  }

  // Rotate secret online -> old secret fails 403, new secret works.
  const rotBody = Buffer.from(
    JSON.stringify({
      action: "rotate",
      access_key: ak,
      secret_key: sk2,
    }),
    "utf8"
  );
  const rRes = await signedRawRequest({
    node: n1,
    method: "POST",
    path: "/_admin/credentials",
    body: rotBody,
  });
  if (rRes !== null && rRes.status === 200) {
    const oldGet = await signedRawRequest({
      node: n2,
      method: "GET",
      path: `/${AUTH_POLICY_BUCKET}/t-${authPolicySeq}/ok.txt`,
      accessKey: ak,
      secretKey: sk1,
      sessionToken: tok1,
    });
    if (oldGet !== null) {
      assertAllowedHttpStatus("GetObject(auth-rotated-old)", n2, oldGet.status, oldGet.body.toString("utf8"));
      if (oldGet.status !== 503) {
        const ok = oldGet.status === 403;
        assertAlways("s3_auth_rotated_old_secret_rejected", ok, undefined, oracleOpts(ok, () => ({ details: {
          node: n2.nodeId,
          status: oldGet.status,
        } })));
        if (ok) markReachable("s3_auth_rotated_old_secret_403");
      }
    }
    const newGet = await signedRawRequest({
      node: n2,
      method: "GET",
      path: `/${AUTH_POLICY_BUCKET}/t-${authPolicySeq}/ok.txt`,
      accessKey: ak,
      secretKey: sk2,
      sessionToken: tok1,
    });
    if (newGet !== null && newGet.status === 200) {
      markReachable("s3_auth_rotated_new_secret_ok");
    }
  }

  // Revoke key cleanly so credentials map stays bounded across long soaks.
  const delRes = await signedRawRequest({
    node: n1,
    method: "DELETE",
    path: `/_admin/credentials/${ak}`,
  });
  if (delRes !== null && delRes.status === 200) {
    markReachable("s3_auth_credential_revoked_ok");
  }

  // 4. Bucket ACL check (?acl).
  const aclGet = await signedRawRequest({
    node: n2,
    method: "GET",
    path: `/${AUTH_POLICY_BUCKET}`,
    query: "acl=",
  });
  if (aclGet !== null && aclGet.status === 200) {
    const ok = aclGet.body.toString("utf8").includes("AccessControlPolicy");
    assertAlways("s3_auth_bucket_acl_xml_valid", ok, undefined, oracleOpts(ok, () => ({ details: { node: n2.nodeId } })));
    if (ok) markReachable("s3_auth_bucket_acl_ok");
  }
}
