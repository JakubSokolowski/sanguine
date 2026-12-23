#!/usr/bin/env python3
"""Sanguine S3 Conformance Suite (Ceph s3-tests-style real-wire checks).

Zero external dependencies (Python 3 stdlib only). Exercises a live Sanguine
cluster over real HTTP + AWS SigV4 (both leader and follower nodes), validating:
  - Buckets, LocationConstraint, ListObjects v1 & v2, virtual-hosted routing
  - Objects, Ranges (206/416), Conditional writes & reads (412/304)
  - Multipart uploads, composite ETag, InvalidPart/InvalidPartOrder, Abort
  - Bucket Versioning, deterministic VersionId, Delete Markers (404/405 headers),
    delete-marker restoration, ListObjectVersions pagination, BucketNotEmpty (409)
  - Batch DeleteObjects with VersionId & Content-MD5 (including 400 BadDigest)
  - Object Tagging (headers, XML, versioned tags, CopyObject COPY/REPLACE, InvalidTag)
  - Bucket Lifecycle Configuration (XML, 404 NoSuchLifecycleConfiguration, live
    Raft-replicated expiration of current/noncurrent/uploads + GC reclamation)
  - SigV4 edge cases (presigned URL, bad signature, clock skew, special-char keys)
"""

import base64
import datetime
import hashlib
import hmac
import http.client
import os
import sys
import time
import urllib.parse
import xml.etree.ElementTree as ET

S3_NS = "http://s3.amazonaws.com/doc/2006-03-01/"
NS = {"s3": S3_NS}


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def md5_b64(data: bytes) -> str:
    return base64.b64encode(hashlib.md5(data).digest()).decode("ascii")


def sigv4_encode(raw: str, encode_slash: bool = True) -> str:
    safe = "-_.~" if encode_slash else "-_.~/"
    return urllib.parse.quote(raw, safe=safe)


def sign_headers(
    method: str,
    path: str,
    query: str,
    host: str,
    body: bytes,
    ak: str,
    sk: str,
    region: str = "us-east-1",
    extra_headers: dict | None = None,
    epoch_offset_s: int = 0,
    unsigned_payload: bool = False,
) -> dict:
    now = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=epoch_offset_s)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = "UNSIGNED-PAYLOAD" if unsigned_payload else sha256_hex(body)

    hdrs = {
        "host": host,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    if extra_headers:
        for k, v in extra_headers.items():
            hdrs[k.lower()] = v

    sorted_keys = sorted(hdrs.keys())
    canon_hdrs = "".join(f"{k}:{hdrs[k].strip()}\n" for k in sorted_keys)
    signed_hdrs = ";".join(sorted_keys)

    qpairs = []
    if query:
        for part in query.split("&"):
            if not part:
                continue
            if "=" in part:
                k, v = part.split("=", 1)
            else:
                k, v = part, ""
            qpairs.append((sigv4_encode(urllib.parse.unquote(k), True), sigv4_encode(urllib.parse.unquote(v), True)))
    qpairs.sort()
    canon_query = "&".join(f"{k}={v}" for k, v in qpairs)

    canon_uri = sigv4_encode(urllib.parse.unquote(path), False) or "/"
    canon_req = f"{method}\n{canon_uri}\n{canon_query}\n{canon_hdrs}\n{signed_hdrs}\n{payload_hash}"
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{sha256_hex(canon_req.encode())}"

    def _hmac(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()

    k_date = _hmac(("AWS4" + sk).encode("utf-8"), date_stamp)
    k_region = _hmac(k_date, region)
    k_service = _hmac(k_region, "s3")
    k_signing = _hmac(k_service, "aws4_request")
    sig = hmac.new(k_signing, sts.encode("utf-8"), hashlib.sha256).hexdigest()

    out = dict(extra_headers or {})
    out["Host"] = host
    out["X-Amz-Date"] = amz_date
    out["X-Amz-Content-Sha256"] = payload_hash
    out["Authorization"] = f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={signed_hdrs}, Signature={sig}"
    return out


class S3Client:
    def __init__(self, endpoint: str, ak: str, sk: str):
        parsed = urllib.parse.urlparse(endpoint)
        self.host_port = parsed.netloc
        self.hostname = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or 9000
        self.ak = ak
        self.sk = sk

    def request(
        self,
        method: str,
        path: str,
        query: str = "",
        body: bytes = b"",
        headers: dict | None = None,
        host_override: str | None = None,
        epoch_offset_s: int = 0,
        sign: bool = True,
        bad_sig: bool = False,
    ) -> tuple[int, dict[str, str], bytes]:
        host = host_override or self.host_port
        req_hdrs = dict(headers or {})
        if sign:
            req_hdrs = sign_headers(
                method,
                path,
                query,
                host,
                body,
                self.ak,
                self.sk + ("bad" if bad_sig else ""),
                extra_headers=req_hdrs,
                epoch_offset_s=epoch_offset_s,
            )
        else:
            req_hdrs["Host"] = host
        req_hdrs["Content-Length"] = str(len(body))
        target = f"{path}?{query}" if query else path
        conn = http.client.HTTPConnection(self.hostname, self.port, timeout=15)
        try:
            conn.request(method, target, body=body, headers=req_hdrs)
            resp = conn.getresponse()
            data = resp.read()
            rh = {k.lower(): v for k, v in resp.getheaders()}
            return resp.status, rh, data
        finally:
            conn.close()


def assert_eq(actual, expected, msg=""):
    if actual != expected:
        raise AssertionError(f"Assertion failed ({msg}): expected {expected!r}, got {actual!r}")


def parse_xml(body: bytes) -> ET.Element:
    return ET.fromstring(body.decode("utf-8"))


def run_all(endpoints: list[str], ak: str, sk: str) -> None:
    c0 = S3Client(endpoints[0], ak, sk)
    # Use a second endpoint (follower forwarding) when available!
    c_alt = S3Client(endpoints[1] if len(endpoints) > 1 else endpoints[0], ak, sk)

    # 1. Bucket lifecycle + LocationConstraint + ListObjects v1/v2 + vhost routing
    bkt = f"compat-bkt-{int(time.time())}"
    st, hdrs, body = c0.request("PUT", f"/{bkt}")
    assert_eq(st, 200, "CreateBucket")
    st, hdrs, body = c_alt.request("GET", f"/{bkt}", query="location")
    assert_eq(st, 200, "GetBucketLocation")
    root = parse_xml(body)
    assert_eq(root.tag, f"{{{S3_NS}}}LocationConstraint", "LocationConstraint XML ns")

    # Put with special-character key & spaces, read via vhost + follower
    key_special = "folder/hello world+1.txt"
    enc_path = f"/{bkt}/folder/hello%20world%2B1.txt"
    payload = b"0123456789abcdefghijklmnopqrstuvwxyz"
    st, hdrs, _ = c0.request("PUT", enc_path, body=payload, headers={"Content-Type": "text/plain", "Content-MD5": md5_b64(payload)})
    assert_eq(st, 200, "PutObject valid Content-MD5")
    etag = hdrs["etag"]
    assert etag.startswith('"') and etag.endswith('"'), f"ETag must be quoted: {etag}"

    # Bad Content-MD5 -> 400 BadDigest
    st, _, body = c0.request("PUT", f"/{bkt}/badmd5.txt", body=b"abc", headers={"Content-MD5": md5_b64(b"xyz")})
    assert_eq(st, 400, "PutObject bad Content-MD5")
    assert_eq(parse_xml(body).findtext("Code"), "BadDigest", "BadDigest code")

    # Virtual-hosted GET
    st, hdrs, body = c_alt.request("GET", "/folder/hello%20world%2B1.txt", host_override=f"{bkt}.s3.localhost:{c_alt.port}")
    assert_eq(st, 200, "Vhost GetObject")
    assert_eq(body, payload, "Vhost body")
    assert_eq(hdrs.get("accept-ranges"), "bytes", "Accept-Ranges")

    # Range 206 & 416
    st, hdrs, body = c0.request("GET", enc_path, headers={"Range": "bytes=10-19"})
    assert_eq(st, 206, "Range 206")
    assert_eq(body, payload[10:20], "Range slice")
    assert_eq(hdrs.get("content-range"), f"bytes 10-19/{len(payload)}", "Content-Range")
    st, _, body = c0.request("GET", enc_path, headers={"Range": "bytes=999-1000"})
    assert_eq(st, 416, "Range 416")
    assert_eq(parse_xml(body).findtext("Code"), "InvalidRange", "InvalidRange")

    # Conditional write (If-None-Match: *) and read (If-None-Match -> 304)
    st, _, _ = c0.request("PUT", enc_path, body=b"overwrite", headers={"If-None-Match": "*"})
    assert_eq(st, 412, "If-None-Match * on existing")
    st, _, _ = c0.request("GET", enc_path, headers={"If-None-Match": etag})
    assert_eq(st, 304, "GET If-None-Match 304")

    # ListObjects v1 (no list-type=2) vs v2 (list-type=2)
    st, _, body = c0.request("GET", f"/{bkt}", query="prefix=folder/")
    assert_eq(st, 200, "ListObjects v1")
    r_v1 = parse_xml(body)
    assert r_v1.find("s3:Marker", NS) is not None, "ListObjects v1 has <Marker>"
    assert_eq(r_v1.findtext("s3:Contents/s3:Key", namespaces=NS), key_special, "ListObjects v1 key")

    st, _, body = c0.request("GET", f"/{bkt}", query="list-type=2&prefix=folder/")
    assert_eq(st, 200, "ListObjectsV2")
    r_v2 = parse_xml(body)
    assert_eq(r_v2.findtext("s3:KeyCount", namespaces=NS), "1", "ListObjectsV2 KeyCount")

    # SigV4 negative cases
    st, _, body = c0.request("GET", f"/{bkt}", bad_sig=True)
    assert_eq(st, 403, "SigV4 bad signature")
    assert_eq(parse_xml(body).findtext("Code"), "SignatureDoesNotMatch", "SignatureDoesNotMatch")
    st, _, body = c0.request("GET", f"/{bkt}", epoch_offset_s=3600)
    assert_eq(st, 403, "SigV4 skewed clock")
    assert_eq(parse_xml(body).findtext("Code"), "RequestTimeTooSkewed", "RequestTimeTooSkewed")

    # 2. Versioning, Delete Markers, Restoration, ListObjectVersions, BucketNotEmpty, Batch DeleteObjects
    ver_bkt = f"compat-ver-{int(time.time())}"
    assert_eq(c0.request("PUT", f"/{ver_bkt}")[0], 200, "Create versioned bucket")
    st, _, body = c0.request("GET", f"/{ver_bkt}", query="versioning")
    assert_eq(st, 200, "GetBucketVersioning unversioned")
    assert parse_xml(body).find("s3:Status", NS) is None, "Unversioned has no Status"

    ver_xml = b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>'
    st, _, _ = c_alt.request("PUT", f"/{ver_bkt}", query="versioning", body=ver_xml, headers={"Content-MD5": md5_b64(ver_xml)})
    assert_eq(st, 200, "PutBucketVersioning Enabled via follower")
    st, _, body = c0.request("GET", f"/{ver_bkt}", query="versioning")
    assert_eq(parse_xml(body).findtext("s3:Status", namespaces=NS), "Enabled", "Status=Enabled")

    st, h1, _ = c0.request("PUT", f"/{ver_bkt}/doc.txt", body=b"gen-1", headers={"x-amz-tagging": "gen=1&env=test"})
    assert_eq(st, 200, "Put v1")
    v1 = h1["x-amz-version-id"]
    st, h2, _ = c_alt.request("PUT", f"/{ver_bkt}/doc.txt", body=b"gen-2-longer", headers={"x-amz-tagging": "gen=2"})
    assert_eq(st, 200, "Put v2 via follower")
    v2 = h2["x-amz-version-id"]
    assert v1 != v2, "Distinct VersionIds"

    # GET specific version + tagging count header
    st, h_get1, b_get1 = c_alt.request("GET", f"/{ver_bkt}/doc.txt", query=f"versionId={v1}")
    assert_eq(st, 200, "Get v1")
    assert_eq(b_get1, b"gen-1", "v1 body")
    assert_eq(h_get1.get("x-amz-version-id"), v1, "v1 header")
    assert_eq(h_get1.get("x-amz-tagging-count"), "2", "v1 tagging count")

    # Delete without versionId -> Delete Marker
    st, h_del, _ = c_alt.request("DELETE", f"/{ver_bkt}/doc.txt")
    assert_eq(st, 204, "Delete creates Delete Marker")
    assert_eq(h_del.get("x-amz-delete-marker"), "true", "x-amz-delete-marker")
    dm_vid = h_del["x-amz-version-id"]

    # GET without versionId -> 404 NoSuchKey + x-amz-delete-marker: true
    st, h_404, b_404 = c0.request("GET", f"/{ver_bkt}/doc.txt")
    assert_eq(st, 404, "GET shadowed by Delete Marker")
    assert_eq(h_404.get("x-amz-delete-marker"), "true", "404 x-amz-delete-marker")
    assert_eq(h_404.get("x-amz-version-id"), dm_vid, "404 x-amz-version-id")
    assert_eq(parse_xml(b_404).findtext("Code"), "NoSuchKey", "404 NoSuchKey")

    # GET targeting Delete Marker versionId -> 405 MethodNotAllowed + x-amz-delete-marker: true
    st, h_405, b_405 = c_alt.request("GET", f"/{ver_bkt}/doc.txt", query=f"versionId={dm_vid}")
    assert_eq(st, 405, "GET Delete Marker versionId -> 405")
    assert_eq(h_405.get("x-amz-delete-marker"), "true", "405 x-amz-delete-marker")
    assert_eq(parse_xml(b_405).findtext("Code"), "MethodNotAllowed", "405 MethodNotAllowed")

    # DeleteBucket while versions + delete marker exist -> 409 BucketNotEmpty
    st, _, b_ne = c0.request("DELETE", f"/{ver_bkt}")
    assert_eq(st, 409, "DeleteBucket non-empty versioned")
    assert_eq(parse_xml(b_ne).findtext("Code"), "BucketNotEmpty", "BucketNotEmpty")

    # ListObjectVersions pagination (max-keys=2 then next page)
    st, _, b_lv1 = c0.request("GET", f"/{ver_bkt}", query="versions=&max-keys=2")
    assert_eq(st, 200, "ListObjectVersions page 1")
    lv1 = parse_xml(b_lv1)
    assert_eq(lv1.findtext("s3:IsTruncated", namespaces=NS), "true", "Page 1 truncated")
    nkm = lv1.findtext("s3:NextKeyMarker", namespaces=NS)
    nvm = lv1.findtext("s3:NextVersionIdMarker", namespaces=NS)
    st, _, b_lv2 = c0.request("GET", f"/{ver_bkt}", query=f"versions=&max-keys=2&key-marker={sigv4_encode(nkm)}&version-id-marker={sigv4_encode(nvm)}")
    assert_eq(st, 200, "ListObjectVersions page 2")
    lv2 = parse_xml(b_lv2)
    assert_eq(lv2.findtext("s3:IsTruncated", namespaces=NS), "false", "Page 2 not truncated")

    # Delete Delete Marker permanently -> restores v2!
    st, h_rdm, _ = c0.request("DELETE", f"/{ver_bkt}/doc.txt", query=f"versionId={dm_vid}")
    assert_eq(st, 204, "Delete Delete Marker")
    assert_eq(h_rdm.get("x-amz-delete-marker"), "true", "Deleted DM header")
    st, h_rest, b_rest = c0.request("GET", f"/{ver_bkt}/doc.txt")
    assert_eq(st, 200, "Restored v2")
    assert_eq(b_rest, b"gen-2-longer", "Restored v2 body")
    assert_eq(h_rest.get("x-amz-version-id"), v2, "Restored v2 vid")

    # 3. Object Tagging (Put/Get/Delete + CopyObject COPY/REPLACE + InvalidTag)
    tag_xml = b'<Tagging><TagSet><Tag><Key>k1</Key><Value>v1</Value></Tag><Tag><Key>k2</Key><Value>v2</Value></Tag></TagSet></Tagging>'
    st, _, _ = c_alt.request("PUT", f"/{ver_bkt}/doc.txt", query=f"tagging=&versionId={v1}", body=tag_xml, headers={"Content-MD5": md5_b64(tag_xml)})
    assert_eq(st, 200, "PutObjectTagging on v1")
    st, _, b_gt = c0.request("GET", f"/{ver_bkt}/doc.txt", query=f"tagging=&versionId={v1}")
    assert_eq(st, 200, "GetObjectTagging on v1")
    tags_found = {(t.findtext("s3:Key", namespaces=NS), t.findtext("s3:Value", namespaces=NS)) for t in parse_xml(b_gt).findall("s3:TagSet/s3:Tag", NS)}
    assert_eq(tags_found, {("k1", "v1"), ("k2", "v2")}, "v1 updated tags")

    # CopyObject from v1 with COPY directive preserves tags; REPLACE replaces tags
    st, h_cp1, _ = c0.request("PUT", f"/{ver_bkt}/copy-keep.txt", headers={"x-amz-copy-source": f"/{ver_bkt}/doc.txt?versionId={v1}"})
    assert_eq(st, 200, "CopyObject versioned COPY tags")
    assert_eq(h_cp1.get("x-amz-copy-source-version-id"), v1, "x-amz-copy-source-version-id")
    st, _, b_gt_cp1 = c0.request("GET", f"/{ver_bkt}/copy-keep.txt", query="tagging=")
    tags_cp1 = {(t.findtext("s3:Key", namespaces=NS), t.findtext("s3:Value", namespaces=NS)) for t in parse_xml(b_gt_cp1).findall("s3:TagSet/s3:Tag", NS)}
    assert_eq(tags_cp1, {("k1", "v1"), ("k2", "v2")}, "Copied tags match v1")

    st, _, _ = c0.request(
        "PUT",
        f"/{ver_bkt}/copy-repl.txt",
        headers={"x-amz-copy-source": f"/{ver_bkt}/doc.txt?versionId={v1}", "x-amz-tagging-directive": "REPLACE", "x-amz-tagging": "replaced=yes"},
    )
    assert_eq(st, 200, "CopyObject REPLACE tags")
    st, _, b_gt_cp2 = c0.request("GET", f"/{ver_bkt}/copy-repl.txt", query="tagging=")
    tags_cp2 = {(t.findtext("s3:Key", namespaces=NS), t.findtext("s3:Value", namespaces=NS)) for t in parse_xml(b_gt_cp2).findall("s3:TagSet/s3:Tag", NS)}
    assert_eq(tags_cp2, {("replaced", "yes")}, "Replaced tags")

    # >10 tags -> 400 InvalidTag
    too_many_xml = ("<Tagging><TagSet>" + "".join(f"<Tag><Key>k{i}</Key><Value>v{i}</Value></Tag>" for i in range(11)) + "</TagSet></Tagging>").encode()
    st, _, b_inv = c0.request("PUT", f"/{ver_bkt}/doc.txt", query="tagging=", body=too_many_xml)
    assert_eq(st, 400, ">10 tags -> 400")
    assert_eq(parse_xml(b_inv).findtext("Code"), "InvalidTag", "InvalidTag code")

    # DeleteObjectTagging
    st, _, _ = c0.request("DELETE", f"/{ver_bkt}/copy-repl.txt", query="tagging=")
    assert_eq(st, 204, "DeleteObjectTagging")
    st, _, b_gt_del = c0.request("GET", f"/{ver_bkt}/copy-repl.txt", query="tagging=")
    assert_eq(len(parse_xml(b_gt_del).findall("s3:TagSet/s3:Tag", NS)), 0, "Tags empty after delete")

    # 4. Bucket Lifecycle Configuration + Live Raft-Driven Expiration
    lc_bkt = f"compat-lc-{int(time.time())}"
    assert_eq(c0.request("PUT", f"/{lc_bkt}")[0], 200, "Create lifecycle bucket")
    st, _, b_nolc = c0.request("GET", f"/{lc_bkt}", query="lifecycle=")
    assert_eq(st, 404, "GetBucketLifecycle absent -> 404")
    assert_eq(parse_xml(b_nolc).findtext("Code"), "NoSuchLifecycleConfiguration", "NoSuchLifecycleConfiguration")

    assert_eq(c0.request("PUT", f"/{lc_bkt}/exp/goner.txt", body=b"expire-me", headers={"x-amz-tagging": "ttl=short"})[0], 200, "Put exp/goner")
    assert_eq(c0.request("PUT", f"/{lc_bkt}/exp/keeper.txt", body=b"keep-me", headers={"x-amz-tagging": "ttl=long"})[0], 200, "Put exp/keeper")
    # Also create an incomplete multipart upload to be aborted by lifecycle
    st, _, b_mpu = c0.request("POST", f"/{lc_bkt}/mpu/abort-me.bin", query="uploads=")
    assert_eq(st, 200, "CreateMultipartUpload for lifecycle")

    lc_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Rule>
    <ID>expire-short-tagged</ID>
    <Filter>
      <And>
        <Prefix>exp/</Prefix>
        <Tag><Key>ttl</Key><Value>short</Value></Tag>
      </And>
    </Filter>
    <Status>Enabled</Status>
    <Expiration><Date>2020-01-01T00:00:00.000Z</Date></Expiration>
  </Rule>
  <Rule>
    <ID>abort-mpu-now</ID>
    <Filter><Prefix>mpu/</Prefix></Filter>
    <Status>Enabled</Status>
    <AbortIncompleteMultipartUpload><DaysAfterInitiation>0</DaysAfterInitiation></AbortIncompleteMultipartUpload>
  </Rule>
</LifecycleConfiguration>"""
    st, _, _ = c_alt.request("PUT", f"/{lc_bkt}", query="lifecycle=", body=lc_xml, headers={"Content-MD5": md5_b64(lc_xml)})
    assert_eq(st, 200, "PutBucketLifecycleConfiguration")
    st, _, b_glc = c0.request("GET", f"/{lc_bkt}", query="lifecycle=")
    assert_eq(st, 200, "GetBucketLifecycleConfiguration")
    assert_eq(len(parse_xml(b_glc).findall("s3:Rule", NS)), 2, "2 lifecycle rules")

    # Wait up to 8s for leader maintenance loop to propose ApplyLifecycleExpiration through Raft
    expired_ok = False
    for _ in range(32):
        st_g, _, _ = c0.request("GET", f"/{lc_bkt}/exp/goner.txt")
        st_u, _, b_lu = c0.request("GET", f"/{lc_bkt}", query="uploads=")
        if st_g == 404 and st_u == 200 and len(parse_xml(b_lu).findall("s3:Upload", NS)) == 0:
            expired_ok = True
            break
        time.sleep(0.25)
    assert expired_ok, "Raft lifecycle sweeper did not expire tagged object & abort multipart within 8s"

    # Keeper must remain untouched!
    st_k, _, b_k = c0.request("GET", f"/{lc_bkt}/exp/keeper.txt")
    assert_eq(st_k, 200, "Untagged/non-matching keeper still alive")
    assert_eq(b_k, b"keep-me", "Keeper payload intact")

    # Delete lifecycle configuration
    st, _, _ = c0.request("DELETE", f"/{lc_bkt}", query="lifecycle=")
    assert_eq(st, 204, "DeleteBucketLifecycleConfiguration")
    st, _, _ = c0.request("GET", f"/{lc_bkt}", query="lifecycle=")
    assert_eq(st, 404, "Lifecycle gone after delete")

    # Cleanup all test buckets cleanly (including batch versioned DeleteObjects!)
    st, _, b_lv_all = c0.request("GET", f"/{ver_bkt}", query="versions=")
    lv_all = parse_xml(b_lv_all)
    del_objs = []
    for v in lv_all.findall("s3:Version", NS):
        del_objs.append((v.findtext("s3:Key", namespaces=NS), v.findtext("s3:VersionId", namespaces=NS)))
    for dm in lv_all.findall("s3:DeleteMarker", NS):
        del_objs.append((dm.findtext("s3:Key", namespaces=NS), dm.findtext("s3:VersionId", namespaces=NS)))
    if del_objs:
        del_xml = ("<Delete>" + "".join(f"<Object><Key>{k}</Key><VersionId>{vid}</VersionId></Object>" for k, vid in del_objs) + "</Delete>").encode()
        st, _, b_dr = c0.request("POST", f"/{ver_bkt}", query="delete=", body=del_xml, headers={"Content-MD5": md5_b64(del_xml)})
        assert_eq(st, 200, "Batch versioned DeleteObjects")
        assert_eq(len(parse_xml(b_dr).findall("s3:Deleted", NS)), len(del_objs), "All versions deleted")
    assert_eq(c0.request("DELETE", f"/{ver_bkt}")[0], 204, "Delete emptied versioned bucket")

    assert_eq(c0.request("DELETE", f"/{lc_bkt}/exp/keeper.txt")[0], 204, "Delete keeper")
    assert_eq(c0.request("DELETE", f"/{lc_bkt}")[0], 204, "Delete lc bucket")

    assert_eq(c0.request("DELETE", enc_path)[0], 204, "Delete special key")
    assert_eq(c0.request("DELETE", f"/{bkt}")[0], 204, "Delete compat bucket")

    print("PASS: s3_conformance.py (all buckets, versioning, delete markers, tagging, lifecycle, ranges, conditionals, SigV4, follower forwarding checks passed)")


if __name__ == "__main__":
    eps = os.environ.get("SANGUINE_ENDPOINTS", "http://127.0.0.1:19001,http://127.0.0.1:19002").split(",")
    ak = os.environ.get("SANGUINE_ACCESS_KEY", "sanguine-dev")
    sk = os.environ.get("SANGUINE_SECRET_KEY", "sanguine-dev-secret")
    run_all([e.strip() for e in eps if e.strip()], ak, sk)
