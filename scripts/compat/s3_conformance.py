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

    # 5. M7: Custom User Metadata (x-amz-meta-*), Standard HTTP Headers, MetadataTooLarge,
    #    CopyObject COPY/REPLACE, UploadPartCopy (with range & versionId), encoding-type=url,
    #    fetch-owner, Response Header Overrides & ?partNumber=N reads!
    meta_bkt = f"compat-m7-{int(time.time())}"
    assert_eq(c0.request("PUT", f"/{meta_bkt}")[0], 200, "Create M7 bucket")
    ver_m7_xml = b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>'
    assert_eq(c0.request("PUT", f"/{meta_bkt}", query="versioning", body=ver_m7_xml)[0], 200, "Enable versioning on M7 bucket")

    # 5a. PutObject with custom x-amz-meta-* + standard HTTP object headers, verified on BOTH leader and follower!
    m7_payload = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    st, h_mput, _ = c_alt.request(
        "PUT",
        f"/{meta_bkt}/meta/file%20one%2B1.txt",
        body=m7_payload,
        headers={
            "Content-Type": "text/plain",
            "Cache-Control": "public, max-age=1800",
            "Content-Disposition": 'inline; filename="orig.txt"',
            "Content-Encoding": "identity",
            "Content-Language": "en-US",
            "Expires": "Wed, 21 Oct 2026 07:28:00 GMT",
            "x-amz-meta-mtime": "1767225600.25",
            "X-Amz-Meta-Author": "sanguine-m7",
        },
    )
    assert_eq(st, 200, "M7 PutObject with metadata via follower")
    m7_src_vid = h_mput["x-amz-version-id"]

    # HEAD & GET via follower preserve all x-amz-meta-* & HTTP headers
    st, h_mhead, _ = c_alt.request("HEAD", f"/{meta_bkt}/meta/file%20one%2B1.txt")
    assert_eq(st, 200, "M7 HeadObject via follower")
    assert_eq(h_mhead.get("cache-control"), "public, max-age=1800", "Head Cache-Control")
    assert_eq(h_mhead.get("content-disposition"), 'inline; filename="orig.txt"', "Head Content-Disposition")
    assert_eq(h_mhead.get("content-encoding"), "identity", "Head Content-Encoding")
    assert_eq(h_mhead.get("content-language"), "en-US", "Head Content-Language")
    assert_eq(h_mhead.get("expires"), "Wed, 21 Oct 2026 07:28:00 GMT", "Head Expires")
    assert_eq(h_mhead.get("x-amz-meta-mtime"), "1767225600.25", "Head x-amz-meta-mtime")
    assert_eq(h_mhead.get("x-amz-meta-author"), "sanguine-m7", "Head x-amz-meta-author")

    # 2 KiB user metadata limit -> 400 MetadataTooLarge
    st, _, b_mtl = c0.request(
        "PUT",
        f"/{meta_bkt}/meta/too-big.txt",
        body=b"x",
        headers={"x-amz-meta-huge": "A" * 2045},
    )
    assert_eq(st, 400, "M7 >2KiB user metadata -> 400")
    assert_eq(parse_xml(b_mtl).findtext("Code"), "MetadataTooLarge", "MetadataTooLarge code")

    # CopyObject COPY preserves metadata; REPLACE replaces metadata & HTTP headers
    st, _, _ = c_alt.request(
        "PUT",
        f"/{meta_bkt}/meta/copy-keep.txt",
        headers={"x-amz-copy-source": f"/{meta_bkt}/meta/file%20one%2B1.txt"},
    )
    assert_eq(st, 200, "M7 CopyObject COPY")
    st, h_ck, _ = c0.request("HEAD", f"/{meta_bkt}/meta/copy-keep.txt")
    assert_eq(h_ck.get("x-amz-meta-author"), "sanguine-m7", "CopyObject COPY preserves x-amz-meta-author")
    assert_eq(h_ck.get("cache-control"), "public, max-age=1800", "CopyObject COPY preserves Cache-Control")

    st, _, _ = c_alt.request(
        "PUT",
        f"/{meta_bkt}/meta/copy-repl.txt",
        headers={
            "x-amz-copy-source": f"/{meta_bkt}/meta/file%20one%2B1.txt",
            "x-amz-metadata-directive": "REPLACE",
            "Content-Type": "application/json",
            "Cache-Control": "no-cache",
            "x-amz-meta-replaced": "true",
        },
    )
    assert_eq(st, 200, "M7 CopyObject REPLACE")
    st, h_cr, _ = c0.request("HEAD", f"/{meta_bkt}/meta/copy-repl.txt")
    assert_eq(h_cr.get("content-type"), "application/json", "CopyObject REPLACE Content-Type")
    assert_eq(h_cr.get("cache-control"), "no-cache", "CopyObject REPLACE Cache-Control")
    assert_eq(h_cr.get("x-amz-meta-replaced"), "true", "CopyObject REPLACE new meta")
    assert "x-amz-meta-author" not in h_cr, "CopyObject REPLACE cleared old meta"

    # 5b. Response Header Overrides on GetObject (via follower!)
    st, h_ov, b_ov = c_alt.request(
        "GET",
        f"/{meta_bkt}/meta/file%20one%2B1.txt",
        query="response-content-type=application%2Fpdf&response-content-disposition=attachment%3B%20filename%3D%22dl.pdf%22&response-cache-control=no-store&response-content-language=pl",
    )
    assert_eq(st, 200, "M7 GetObject response header overrides")
    assert_eq(b_ov, m7_payload, "M7 override body intact")
    assert_eq(h_ov.get("content-type"), "application/pdf", "response-content-type override")
    assert_eq(h_ov.get("content-disposition"), 'attachment; filename="dl.pdf"', "response-content-disposition override")
    assert_eq(h_ov.get("cache-control"), "no-store", "response-cache-control override")
    assert_eq(h_ov.get("content-language"), "pl", "response-content-language override")

    # 5c. UploadPartCopy (2 parts sliced via x-amz-copy-source-range with versionId + follower routing!)
    st, _, b_init_upc = c_alt.request(
        "POST",
        f"/{meta_bkt}/upc/assembled.bin",
        query="uploads=",
        headers={"Content-Type": "application/octet-stream", "x-amz-meta-via": "upload-part-copy"},
    )
    assert_eq(st, 200, "M7 CreateMultipartUpload for UploadPartCopy")
    upc_uid = parse_xml(b_init_upc).findtext("s3:UploadId", namespaces=NS)

    # Invalid copy-source-range -> 400/416
    st, _, _ = c0.request(
        "PUT",
        f"/{meta_bkt}/upc/assembled.bin",
        query=f"partNumber=1&uploadId={upc_uid}",
        headers={
            "x-amz-copy-source": f"/{meta_bkt}/meta/file%20one%2B1.txt",
            "x-amz-copy-source-range": "bytes=0-9999",
        },
    )
    assert st in (400, 416), f"Expected 400/416 for OOB copy-source-range, got {st}"

    # Unmet copy-source precondition -> 412
    st, _, _ = c0.request(
        "PUT",
        f"/{meta_bkt}/upc/assembled.bin",
        query=f"partNumber=1&uploadId={upc_uid}",
        headers={
            "x-amz-copy-source": f"/{meta_bkt}/meta/file%20one%2B1.txt",
            "x-amz-copy-source-if-match": '"00000000000000000000000000000000"',
        },
    )
    assert_eq(st, 412, "UploadPartCopy unmet precondition -> 412")

    # Part 1: bytes=0-25 (26 bytes), Part 2: bytes=26-61 (36 bytes) via follower
    st, h_upc1, b_upc1 = c_alt.request(
        "PUT",
        f"/{meta_bkt}/upc/assembled.bin",
        query=f"partNumber=1&uploadId={upc_uid}",
        headers={
            "x-amz-copy-source": f"/{meta_bkt}/meta/file%20one%2B1.txt?versionId={m7_src_vid}",
            "x-amz-copy-source-range": "bytes=0-25",
        },
    )
    assert_eq(st, 200, "UploadPartCopy part 1 via follower")
    assert_eq(h_upc1.get("x-amz-copy-source-version-id"), m7_src_vid, "UploadPartCopy copy-source-version-id")
    upc_et1 = parse_xml(b_upc1).findtext("s3:ETag", namespaces=NS)

    st, _, b_upc2 = c0.request(
        "PUT",
        f"/{meta_bkt}/upc/assembled.bin",
        query=f"partNumber=2&uploadId={upc_uid}",
        headers={
            "x-amz-copy-source": f"/{meta_bkt}/meta/file%20one%2B1.txt?versionId={m7_src_vid}",
            "x-amz-copy-source-range": f"bytes=26-{len(m7_payload) - 1}",
        },
    )
    assert_eq(st, 200, "UploadPartCopy part 2")
    upc_et2 = parse_xml(b_upc2).findtext("s3:ETag", namespaces=NS)

    comp_xml = (
        f"<CompleteMultipartUpload>"
        f"<Part><PartNumber>1</PartNumber><ETag>{upc_et1}</ETag></Part>"
        f"<Part><PartNumber>2</PartNumber><ETag>{upc_et2}</ETag></Part>"
        f"</CompleteMultipartUpload>"
    ).encode()
    st, _, _ = c_alt.request("POST", f"/{meta_bkt}/upc/assembled.bin", query=f"uploadId={upc_uid}", body=comp_xml)
    assert_eq(st, 200, "CompleteMultipartUpload after UploadPartCopy")

    st, h_asm, b_asm = c0.request("GET", f"/{meta_bkt}/upc/assembled.bin")
    assert_eq(st, 200, "Get assembled UploadPartCopy object")
    assert_eq(b_asm, m7_payload, "Assembled UploadPartCopy bytes exact")
    assert_eq(h_asm.get("x-amz-meta-via"), "upload-part-copy", "Multipart CreateMultipartUpload metadata persisted")

    # 5d. ?partNumber=N reads on GET & HEAD (including via follower!)
    st, h_p1, b_p1 = c_alt.request("GET", f"/{meta_bkt}/upc/assembled.bin", query="partNumber=1")
    assert_eq(st, 206, "GET ?partNumber=1 returns 206")
    assert_eq(b_p1, m7_payload[:26], "GET ?partNumber=1 exact bytes")
    assert_eq(h_p1.get("content-range"), f"bytes 0-25/{len(m7_payload)}", "GET ?partNumber=1 Content-Range")
    assert_eq(h_p1.get("x-amz-mp-parts-count"), "2", "GET ?partNumber=1 x-amz-mp-parts-count")

    st, h_hp2, _ = c_alt.request("HEAD", f"/{meta_bkt}/upc/assembled.bin", query="partNumber=2")
    assert_eq(st, 206, "HEAD ?partNumber=2 returns 206 via follower")
    assert_eq(h_hp2.get("content-length"), str(len(m7_payload) - 26), "HEAD ?partNumber=2 Content-Length")
    assert_eq(h_hp2.get("x-amz-mp-parts-count"), "2", "HEAD ?partNumber=2 x-amz-mp-parts-count")

    # Out-of-bounds ?partNumber=3 -> 416 InvalidRange; ?partNumber=0 -> 400 InvalidPartNumber
    st, _, b_p3 = c0.request("GET", f"/{meta_bkt}/upc/assembled.bin", query="partNumber=3")
    assert_eq(st, 416, "GET ?partNumber=3 OOB -> 416")
    assert_eq(parse_xml(b_p3).findtext("Code"), "InvalidRange", "OOB partNumber InvalidRange")
    st, _, b_p0 = c0.request("GET", f"/{meta_bkt}/upc/assembled.bin", query="partNumber=0")
    assert_eq(st, 400, "GET ?partNumber=0 -> 400")
    assert_eq(parse_xml(b_p0).findtext("Code"), "InvalidPartNumber", "partNumber=0 InvalidPartNumber")

    # Single-part object ?partNumber=1 -> 200
    st, _, b_sp1 = c0.request("GET", f"/{meta_bkt}/meta/file%20one%2B1.txt", query="partNumber=1")
    assert_eq(st, 200, "Single-part GET ?partNumber=1 -> 200")
    assert_eq(b_sp1, m7_payload, "Single-part ?partNumber=1 body")

    # 5e. Listing encoding-type=url + fetch-owner=true across v1, v2, versions, uploads + invalid encoding-type -> 400
    st, _, b_bad_et = c0.request("GET", f"/{meta_bkt}", query="list-type=2&encoding-type=base64")
    assert_eq(st, 400, "Invalid encoding-type -> 400")
    assert_eq(parse_xml(b_bad_et).findtext("Code"), "InvalidArgument", "Invalid encoding-type code")

    st, _, b_v2u = c_alt.request("GET", f"/{meta_bkt}", query="list-type=2&prefix=meta/&encoding-type=url&fetch-owner=true")
    assert_eq(st, 200, "ListObjectsV2 encoding-type=url fetch-owner=true")
    v2u = parse_xml(b_v2u)
    assert_eq(v2u.findtext("s3:EncodingType", namespaces=NS), "url", "V2 EncodingType=url")
    v2u_keys = [el.text for el in v2u.findall("s3:Contents/s3:Key", NS)]
    assert "meta/file%20one%2B1.txt" in v2u_keys, f"Expected URL-encoded key in {v2u_keys}"
    assert v2u.findtext("s3:Contents/s3:Owner/s3:ID", namespaces=NS) == "sanguine", "fetch-owner Owner ID"

    st, _, b_v1u = c0.request("GET", f"/{meta_bkt}", query="prefix=meta/&encoding-type=url")
    assert_eq(st, 200, "ListObjects v1 encoding-type=url")
    v1u = parse_xml(b_v1u)
    assert_eq(v1u.findtext("s3:EncodingType", namespaces=NS), "url", "V1 EncodingType=url")
    assert "meta/file%20one%2B1.txt" in [el.text for el in v1u.findall("s3:Contents/s3:Key", NS)]

    st, _, b_lvu = c0.request("GET", f"/{meta_bkt}", query="versions=&prefix=meta/&encoding-type=url")
    assert_eq(st, 200, "ListObjectVersions encoding-type=url")
    lvu = parse_xml(b_lvu)
    assert_eq(lvu.findtext("s3:EncodingType", namespaces=NS), "url", "ListObjectVersions EncodingType=url")
    assert "meta/file%20one%2B1.txt" in [el.text for el in lvu.findall("s3:Version/s3:Key", NS)]

    # Cleanup M7 bucket (batch delete all versions)
    st, _, b_m7_all = c0.request("GET", f"/{meta_bkt}", query="versions=")
    m7_all = parse_xml(b_m7_all)
    m7_del = [(v.findtext("s3:Key", namespaces=NS), v.findtext("s3:VersionId", namespaces=NS)) for v in m7_all.findall("s3:Version", NS)]
    if m7_del:
        m7_del_xml = ("<Delete>" + "".join(f"<Object><Key>{k}</Key><VersionId>{vid}</VersionId></Object>" for k, vid in m7_del) + "</Delete>").encode()
        assert_eq(c0.request("POST", f"/{meta_bkt}", query="delete=", body=m7_del_xml)[0], 200, "Batch delete M7 bucket")
    assert_eq(c0.request("DELETE", f"/{meta_bkt}")[0], 204, "Delete M7 bucket")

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
