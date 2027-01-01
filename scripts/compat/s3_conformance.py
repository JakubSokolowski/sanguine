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
import http.server
import json
import os
import struct
import sys
import threading
import time
import urllib.parse
import xml.etree.ElementTree as ET
import zlib

S3_NS = "http://s3.amazonaws.com/doc/2006-03-01/"
NS = {"s3": S3_NS}


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def md5_b64(data: bytes) -> str:
    return base64.b64encode(hashlib.md5(data).digest()).decode("ascii")


def crc32_raw(data: bytes) -> bytes:
    return struct.pack(">I", zlib.crc32(data) & 0xFFFFFFFF)


def crc32_b64(data: bytes) -> str:
    return base64.b64encode(crc32_raw(data)).decode("ascii")


_CRC32C_TABLE = []
for _i in range(256):
    _c = _i
    for _ in range(8):
        _c = (_c >> 1) ^ 0x82F63B78 if (_c & 1) else (_c >> 1)
    _CRC32C_TABLE.append(_c)


def crc32c_raw(data: bytes) -> bytes:
    crc = 0xFFFFFFFF
    for b in data:
        crc = (crc >> 8) ^ _CRC32C_TABLE[(crc ^ b) & 0xFF]
    return struct.pack(">I", (crc ^ 0xFFFFFFFF) & 0xFFFFFFFF)


def crc32c_b64(data: bytes) -> str:
    return base64.b64encode(crc32c_raw(data)).decode("ascii")


def sha1_raw(data: bytes) -> bytes:
    return hashlib.sha1(data).digest()


def sha1_b64(data: bytes) -> str:
    return base64.b64encode(sha1_raw(data)).decode("ascii")


def sha256_raw(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def sha256_b64(data: bytes) -> str:
    return base64.b64encode(sha256_raw(data)).decode("ascii")


def composite_ck_b64(raw_fn, parts: list[bytes]) -> str:
    concat = b"".join(raw_fn(p) for p in parts)
    return f"{base64.b64encode(raw_fn(concat)).decode('ascii')}-{len(parts)}"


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

    k_signing = derive_signing_key(sk, date_stamp, region)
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



def derive_signing_key(sk: str, date_stamp: str, region: str = "us-east-1") -> bytes:
    def _h(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()
    return _h(_h(_h(_h(("AWS4" + sk).encode("utf-8"), date_stamp), region), "s3"), "aws4_request")


def purge_versioned_bucket(client: S3Client, bucket: str, check_count: bool = False) -> None:
    st, _, body = client.request("GET", f"/{bucket}", query="versions=")
    assert_eq(st, 200, f"ListObjectVersions before purge ({bucket})")
    root = parse_xml(body)
    del_objs = [
        (el.findtext("s3:Key", namespaces=NS), el.findtext("s3:VersionId", namespaces=NS))
        for tag in ("s3:Version", "s3:DeleteMarker")
        for el in root.findall(tag, NS)
    ]
    if del_objs:
        del_xml = (
            "<Delete>"
            + "".join(f"<Object><Key>{k}</Key><VersionId>{vid}</VersionId></Object>" for k, vid in del_objs)
            + "</Delete>"
        ).encode()
        st, _, b_dr = client.request(
            "POST",
            f"/{bucket}",
            query="delete=",
            body=del_xml,
            headers={"Content-MD5": md5_b64(del_xml)},
        )
        assert_eq(st, 200, f"Batch versioned DeleteObjects ({bucket})")
        if check_count:
            assert_eq(len(parse_xml(b_dr).findall("s3:Deleted", NS)), len(del_objs), "All versions deleted")
    assert_eq(client.request("DELETE", f"/{bucket}")[0], 204, f"Delete bucket ({bucket})")


def send_aws_chunked_trailer(
    client: S3Client,
    path: str,
    data: bytes,
    algo_hdr: str,
    ck_val: str,
    signed_chunks: bool,
    tamper_trailer_sig: bool = False,
):
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    scope = f"{date_stamp}/us-east-1/s3/aws4_request"
    mode_hdr = (
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
        if signed_chunks
        else "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
    )
    hdrs_map = {
        "content-encoding": "aws-chunked",
        "host": client.host_port,
        "x-amz-content-sha256": mode_hdr,
        "x-amz-date": amz_date,
        "x-amz-decoded-content-length": str(len(data)),
        "x-amz-trailer": algo_hdr,
    }
    sorted_k = sorted(hdrs_map.keys())
    canon_hdrs = "".join(f"{k}:{hdrs_map[k]}\n" for k in sorted_k)
    sh = ";".join(sorted_k)
    canon_req = f"PUT\n{sigv4_encode(path, False)}\n\n{canon_hdrs}\n{sh}\n{mode_hdr}"
    sts = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{sha256_hex(canon_req.encode())}"
    skey = derive_signing_key(client.sk, date_stamp)
    seed_sig = hmac.new(skey, sts.encode("utf-8"), hashlib.sha256).hexdigest()

    if signed_chunks:
        empty_h = sha256_hex(b"")
        c1_sts = f"AWS4-HMAC-SHA256-PAYLOAD\n{amz_date}\n{scope}\n{seed_sig}\n{empty_h}\n{sha256_hex(data)}"
        c1_sig = hmac.new(skey, c1_sts.encode("utf-8"), hashlib.sha256).hexdigest()
        c0_sts = f"AWS4-HMAC-SHA256-PAYLOAD\n{amz_date}\n{scope}\n{c1_sig}\n{empty_h}\n{empty_h}"
        c0_sig = hmac.new(skey, c0_sts.encode("utf-8"), hashlib.sha256).hexdigest()
        canon_tr = f"{algo_hdr}:{ck_val}\n"
        tr_sts = f"AWS4-HMAC-SHA256-TRAILER\n{amz_date}\n{scope}\n{c0_sig}\n{sha256_hex(canon_tr.encode())}"
        tr_sig = hmac.new(skey, tr_sts.encode("utf-8"), hashlib.sha256).hexdigest()
        if tamper_trailer_sig:
            tr_sig = ("0" if tr_sig[0] != "0" else "1") + tr_sig[1:]
        wire_body = (
            f"{len(data):x};chunk-signature={c1_sig}\r\n".encode()
            + data
            + f"\r\n0;chunk-signature={c0_sig}\r\n{algo_hdr}:{ck_val}\r\nx-amz-trailer-signature:{tr_sig}\r\n\r\n".encode()
        )
    else:
        wire_body = f"{len(data):x}\r\n".encode() + data + f"\r\n0\r\n{algo_hdr}:{ck_val}\r\n\r\n".encode()

    send_hdrs = {
        "Host": client.host_port,
        "Content-Encoding": "aws-chunked",
        "X-Amz-Date": amz_date,
        "X-Amz-Content-Sha256": mode_hdr,
        "X-Amz-Decoded-Content-Length": str(len(data)),
        "X-Amz-Trailer": algo_hdr,
        "Authorization": f"AWS4-HMAC-SHA256 Credential={client.ak}/{scope}, SignedHeaders={sh}, Signature={seed_sig}",
    }
    return client.request("PUT", path, body=wire_body, headers=send_hdrs, sign=False)


def test_core_buckets_and_sigv4(c0: S3Client, c_alt: S3Client) -> None:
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
    assert_eq(c0.request("DELETE", enc_path)[0], 204, "Delete special key")
    assert_eq(c0.request("DELETE", f"/{bkt}")[0], 204, "Delete compat bucket")


def test_versioning_and_tagging(c0: S3Client, c_alt: S3Client) -> None:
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
    purge_versioned_bucket(c0, ver_bkt, check_count=True)


def test_lifecycle(c0: S3Client, c_alt: S3Client) -> None:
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

    st_k, _, b_k = c0.request("GET", f"/{lc_bkt}/exp/keeper.txt")
    assert_eq(st_k, 200, "Untagged/non-matching keeper still alive")
    assert_eq(b_k, b"keep-me", "Keeper payload intact")

    # Delete lifecycle configuration
    st, _, _ = c0.request("DELETE", f"/{lc_bkt}", query="lifecycle=")
    assert_eq(st, 204, "DeleteBucketLifecycleConfiguration")
    st, _, _ = c0.request("GET", f"/{lc_bkt}", query="lifecycle=")
    assert_eq(st, 404, "Lifecycle gone after delete")
    assert_eq(c0.request("DELETE", f"/{lc_bkt}/exp/keeper.txt")[0], 204, "Delete keeper")
    assert_eq(c0.request("DELETE", f"/{lc_bkt}")[0], 204, "Delete lc bucket")


def test_metadata_and_upload_part_copy(c0: S3Client, c_alt: S3Client) -> None:
    meta_bkt = f"compat-meta-{int(time.time())}"
    assert_eq(c0.request("PUT", f"/{meta_bkt}")[0], 200, "Create bucket")
    ver_xml = b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>'
    assert_eq(c0.request("PUT", f"/{meta_bkt}", query="versioning", body=ver_xml)[0], 200, "Enable versioning on bucket")

    meta_payload = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    st, h_mput, _ = c_alt.request(
        "PUT",
        f"/{meta_bkt}/meta/file%20one%2B1.txt",
        body=meta_payload,
        headers={
            "Content-Type": "text/plain",
            "Cache-Control": "public, max-age=1800",
            "Content-Disposition": 'inline; filename="orig.txt"',
            "Content-Encoding": "identity",
            "Content-Language": "en-US",
            "Expires": "Wed, 21 Oct 2026 07:28:00 GMT",
            "x-amz-meta-mtime": "1767225600.25",
            "X-Amz-Meta-Author": "sanguine-meta",
        },
    )
    assert_eq(st, 200, "PutObject with metadata via follower")
    meta_src_vid = h_mput["x-amz-version-id"]

    # HEAD & GET via follower preserve all x-amz-meta-* & HTTP headers
    st, h_mhead, _ = c_alt.request("HEAD", f"/{meta_bkt}/meta/file%20one%2B1.txt")
    assert_eq(st, 200, "HeadObject via follower")
    assert_eq(h_mhead.get("cache-control"), "public, max-age=1800", "Head Cache-Control")
    assert_eq(h_mhead.get("content-disposition"), 'inline; filename="orig.txt"', "Head Content-Disposition")
    assert_eq(h_mhead.get("content-encoding"), "identity", "Head Content-Encoding")
    assert_eq(h_mhead.get("content-language"), "en-US", "Head Content-Language")
    assert_eq(h_mhead.get("expires"), "Wed, 21 Oct 2026 07:28:00 GMT", "Head Expires")
    assert_eq(h_mhead.get("x-amz-meta-mtime"), "1767225600.25", "Head x-amz-meta-mtime")
    assert_eq(h_mhead.get("x-amz-meta-author"), "sanguine-meta", "Head x-amz-meta-author")

    # 2 KiB user metadata limit -> 400 MetadataTooLarge
    st, _, b_mtl = c0.request(
        "PUT",
        f"/{meta_bkt}/meta/too-big.txt",
        body=b"x",
        headers={"x-amz-meta-huge": "A" * 2045},
    )
    assert_eq(st, 400, ">2KiB user metadata -> 400")
    assert_eq(parse_xml(b_mtl).findtext("Code"), "MetadataTooLarge", "MetadataTooLarge code")

    # CopyObject COPY preserves metadata; REPLACE replaces metadata & HTTP headers
    st, _, _ = c_alt.request(
        "PUT",
        f"/{meta_bkt}/meta/copy-keep.txt",
        headers={"x-amz-copy-source": f"/{meta_bkt}/meta/file%20one%2B1.txt"},
    )
    assert_eq(st, 200, "CopyObject COPY")
    st, h_ck, _ = c0.request("HEAD", f"/{meta_bkt}/meta/copy-keep.txt")
    assert_eq(h_ck.get("x-amz-meta-author"), "sanguine-meta", "CopyObject COPY preserves x-amz-meta-author")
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
    assert_eq(st, 200, "CopyObject REPLACE")
    st, h_cr, _ = c0.request("HEAD", f"/{meta_bkt}/meta/copy-repl.txt")
    assert_eq(h_cr.get("content-type"), "application/json", "CopyObject REPLACE Content-Type")
    assert_eq(h_cr.get("cache-control"), "no-cache", "CopyObject REPLACE Cache-Control")
    assert_eq(h_cr.get("x-amz-meta-replaced"), "true", "CopyObject REPLACE new meta")
    assert "x-amz-meta-author" not in h_cr, "CopyObject REPLACE cleared old meta"

    st, h_ov, b_ov = c_alt.request(
        "GET",
        f"/{meta_bkt}/meta/file%20one%2B1.txt",
        query="response-content-type=application%2Fpdf&response-content-disposition=attachment%3B%20filename%3D%22dl.pdf%22&response-cache-control=no-store&response-content-language=pl",
    )
    assert_eq(st, 200, "GetObject response header overrides")
    assert_eq(b_ov, meta_payload, "override body intact")
    assert_eq(h_ov.get("content-type"), "application/pdf", "response-content-type override")
    assert_eq(h_ov.get("content-disposition"), 'attachment; filename="dl.pdf"', "response-content-disposition override")
    assert_eq(h_ov.get("cache-control"), "no-store", "response-cache-control override")
    assert_eq(h_ov.get("content-language"), "pl", "response-content-language override")

    st, _, b_init_upc = c_alt.request(
        "POST",
        f"/{meta_bkt}/upc/assembled.bin",
        query="uploads=",
        headers={"Content-Type": "application/octet-stream", "x-amz-meta-via": "upload-part-copy"},
    )
    assert_eq(st, 200, "CreateMultipartUpload for UploadPartCopy")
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
            "x-amz-copy-source": f"/{meta_bkt}/meta/file%20one%2B1.txt?versionId={meta_src_vid}",
            "x-amz-copy-source-range": "bytes=0-25",
        },
    )
    assert_eq(st, 200, "UploadPartCopy part 1 via follower")
    assert_eq(h_upc1.get("x-amz-copy-source-version-id"), meta_src_vid, "UploadPartCopy copy-source-version-id")
    upc_et1 = parse_xml(b_upc1).findtext("s3:ETag", namespaces=NS)

    st, _, b_upc2 = c0.request(
        "PUT",
        f"/{meta_bkt}/upc/assembled.bin",
        query=f"partNumber=2&uploadId={upc_uid}",
        headers={
            "x-amz-copy-source": f"/{meta_bkt}/meta/file%20one%2B1.txt?versionId={meta_src_vid}",
            "x-amz-copy-source-range": f"bytes=26-{len(meta_payload) - 1}",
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
    assert_eq(b_asm, meta_payload, "Assembled UploadPartCopy bytes exact")
    assert_eq(h_asm.get("x-amz-meta-via"), "upload-part-copy", "Multipart CreateMultipartUpload metadata persisted")

    st, h_p1, b_p1 = c_alt.request("GET", f"/{meta_bkt}/upc/assembled.bin", query="partNumber=1")
    assert_eq(st, 206, "GET ?partNumber=1 returns 206")
    assert_eq(b_p1, meta_payload[:26], "GET ?partNumber=1 exact bytes")
    assert_eq(h_p1.get("content-range"), f"bytes 0-25/{len(meta_payload)}", "GET ?partNumber=1 Content-Range")
    assert_eq(h_p1.get("x-amz-mp-parts-count"), "2", "GET ?partNumber=1 x-amz-mp-parts-count")

    st, h_hp2, _ = c_alt.request("HEAD", f"/{meta_bkt}/upc/assembled.bin", query="partNumber=2")
    assert_eq(st, 206, "HEAD ?partNumber=2 returns 206 via follower")
    assert_eq(h_hp2.get("content-length"), str(len(meta_payload) - 26), "HEAD ?partNumber=2 Content-Length")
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
    assert_eq(b_sp1, meta_payload, "Single-part ?partNumber=1 body")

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

    purge_versioned_bucket(c0, meta_bkt)


def test_checksums_and_attributes(c0: S3Client, c_alt: S3Client) -> None:
    ck_bkt = f"compat-ck-{int(time.time())}"
    assert_eq(c0.request("PUT", f"/{ck_bkt}")[0], 200, "Create checksum bucket")
    ver_xml = b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>'
    assert_eq(c0.request("PUT", f"/{ck_bkt}", query="versioning", body=ver_xml)[0], 200, "Enable versioning on checksum bucket")

    ck_data = b"123456789"
    for algo, hdr, fn in [
        ("CRC32", "x-amz-checksum-crc32", crc32_b64),
        ("CRC32C", "x-amz-checksum-crc32c", crc32c_b64),
        ("SHA1", "x-amz-checksum-sha1", sha1_b64),
        ("SHA256", "x-amz-checksum-sha256", sha256_b64),
    ]:
        want_ck = fn(ck_data)
        st, h_put, _ = c_alt.request(
            "PUT",
            f"/{ck_bkt}/algo/{algo.lower()}.txt",
            body=ck_data,
            headers={"x-amz-sdk-checksum-algorithm": algo, hdr: want_ck},
        )
        assert_eq(st, 200, f"PutObject {algo} via follower")
        assert_eq(h_put.get(hdr), want_ck, f"PutObject {algo} response header")
        assert_eq(h_put.get("x-amz-checksum-type"), "FULL_OBJECT", f"PutObject {algo} checksum type")

        # Without checksum-mode, HeadObject/GetObject MUST NOT return x-amz-checksum-*
        st, h_nomode, _ = c0.request("HEAD", f"/{ck_bkt}/algo/{algo.lower()}.txt")
        assert_eq(st, 200, f"HeadObject {algo} no mode")
        assert hdr not in h_nomode, f"Expected no {hdr} without x-amz-checksum-mode"

        st, h_mode, _ = c_alt.request(
            "HEAD",
            f"/{ck_bkt}/algo/{algo.lower()}.txt",
            headers={"x-amz-checksum-mode": "ENABLED"},
        )
        assert_eq(st, 200, f"HeadObject {algo} ENABLED via follower")
        assert_eq(h_mode.get(hdr), want_ck, f"HeadObject {algo} value")
        st, h_gmode, b_gmode = c_alt.request(
            "GET",
            f"/{ck_bkt}/algo/{algo.lower()}.txt",
            headers={"x-amz-checksum-mode": "ENABLED"},
        )
        assert_eq(st, 200, f"GetObject {algo} ENABLED")
        assert_eq(b_gmode, ck_data, f"GetObject {algo} body")
        assert_eq(h_gmode.get(hdr), want_ck, f"GetObject {algo} value")

    # Server-computed checksum when only x-amz-sdk-checksum-algorithm is sent
    st, h_auto, _ = c0.request(
        "PUT",
        f"/{ck_bkt}/algo/auto-crc32c.txt",
        body=ck_data,
        headers={"x-amz-sdk-checksum-algorithm": "CRC32C"},
    )
    assert_eq(st, 200, "PutObject server-computed CRC32C")
    assert_eq(h_auto.get("x-amz-checksum-crc32c"), "4waSgw==", "server-computed CRC32C value")
    auto_vid = h_auto["x-amz-version-id"]

    # Negative checksum cases: BadDigest (400), unsupported algo (400), conflicting algos (400)
    st, _, b_bad = c_alt.request(
        "PUT",
        f"/{ck_bkt}/algo/bad.txt",
        body=ck_data,
        headers={"x-amz-checksum-crc32c": "AAAAAA=="},
    )
    assert_eq(st, 400, "BadDigest status")
    assert_eq(parse_xml(b_bad).findtext("Code"), "BadDigest", "BadDigest XML code")

    st, _, _ = c0.request(
        "PUT",
        f"/{ck_bkt}/algo/unsup.txt",
        body=ck_data,
        headers={"x-amz-sdk-checksum-algorithm": "BOGUS99"},
    )
    assert_eq(st, 400, "unsupported algorithm -> 400")

    st, _, _ = c0.request(
        "PUT",
        f"/{ck_bkt}/algo/conflict.txt",
        body=ck_data,
        headers={"x-amz-sdk-checksum-algorithm": "CRC32", "x-amz-checksum-crc32c": "4waSgw=="},
    )
    assert_eq(st, 400, "conflicting checksum headers -> 400")


    tr_payload = b"streaming-aws-chunked-trailer-payload"
    tr_crc32c = crc32c_b64(tr_payload)
    st, h_str_ok, _ = send_aws_chunked_trailer(c_alt, f"/{ck_bkt}/stream/signed.txt", tr_payload, "x-amz-checksum-crc32c", tr_crc32c, True)
    assert_eq(st, 200, "signed aws-chunked trailer PUT via follower")
    assert_eq(h_str_ok.get("x-amz-checksum-crc32c"), tr_crc32c, "signed trailer returned checksum")
    st, h_str_get, b_str_get = c0.request("GET", f"/{ck_bkt}/stream/signed.txt", headers={"x-amz-checksum-mode": "ENABLED"})
    assert_eq(st, 200, "GET signed trailer object")
    assert_eq(b_str_get, tr_payload, "signed trailer decoded bytes exact")
    assert_eq(h_str_get.get("x-amz-checksum-crc32c"), tr_crc32c, "signed trailer stored checksum")

    # Tampered trailer signature -> 403 SignatureDoesNotMatch
    st, _, b_tsig = send_aws_chunked_trailer(c0, f"/{ck_bkt}/stream/tampered.txt", tr_payload, "x-amz-checksum-crc32c", tr_crc32c, True, tamper_trailer_sig=True)
    assert_eq(st, 403, "tampered x-amz-trailer-signature -> 403")
    assert_eq(parse_xml(b_tsig).findtext("Code"), "SignatureDoesNotMatch", "tampered trailer sig code")

    # Unsigned trailer valid + bad digest rejection
    st, _, _ = send_aws_chunked_trailer(c_alt, f"/{ck_bkt}/stream/unsigned.txt", tr_payload, "x-amz-checksum-crc32c", tr_crc32c, False)
    assert_eq(st, 200, "unsigned aws-chunked trailer PUT via follower")
    st, _, b_ubad = send_aws_chunked_trailer(c0, f"/{ck_bkt}/stream/unsigned-bad.txt", tr_payload, "x-amz-checksum-crc32c", "AAAAAA==", False)
    assert_eq(st, 400, "unsigned trailer bad checksum -> 400")
    assert_eq(parse_xml(b_ubad).findtext("Code"), "BadDigest", "unsigned trailer BadDigest")

    # 6c. Multipart Upload with SHA256 Composite Checksum + CopyObject recompute + GetObjectAttributes
    st, h_ck_init, b_ck_init = c_alt.request(
        "POST",
        f"/{ck_bkt}/mpu/ck-sha256.bin",
        query="uploads=",
        headers={"x-amz-checksum-algorithm": "SHA256"},
    )
    assert_eq(st, 200, "CreateMultipartUpload SHA256")
    assert_eq(h_ck_init.get("x-amz-checksum-algorithm"), "SHA256", "CreateMultipartUpload checksum-algorithm header")
    ck_uid = parse_xml(b_ck_init).findtext("s3:UploadId", namespaces=NS)

    mp1 = b"CK-PART-1-" * 200
    mp2 = b"CK-PART-2-" * 250
    mp1_sha = sha256_b64(mp1)
    mp2_sha = sha256_b64(mp2)
    want_comp_sha = composite_ck_b64(sha256_raw, [mp1, mp2])

    # Bad part checksum -> 400 BadDigest
    st, _, b_mpbad = c0.request(
        "PUT",
        f"/{ck_bkt}/mpu/ck-sha256.bin",
        query=f"partNumber=1&uploadId={ck_uid}",
        body=mp1,
        headers={"x-amz-checksum-sha256": sha256_b64(b"wrong")},
    )
    assert_eq(st, 400, "UploadPart bad SHA256 -> 400")
    assert_eq(parse_xml(b_mpbad).findtext("Code"), "BadDigest", "UploadPart BadDigest")

    st, h_up1, _ = c_alt.request(
        "PUT",
        f"/{ck_bkt}/mpu/ck-sha256.bin",
        query=f"partNumber=1&uploadId={ck_uid}",
        body=mp1,
        headers={"x-amz-checksum-sha256": mp1_sha},
    )
    assert_eq(st, 200, "UploadPart 1 SHA256 via follower")
    assert_eq(h_up1.get("x-amz-checksum-sha256"), mp1_sha, "UploadPart 1 response checksum")
    mp1_et = h_up1["etag"]

    st, h_up2, _ = c0.request(
        "PUT",
        f"/{ck_bkt}/mpu/ck-sha256.bin",
        query=f"partNumber=2&uploadId={ck_uid}",
        body=mp2,
        headers={"x-amz-checksum-sha256": mp2_sha},
    )
    assert_eq(st, 200, "UploadPart 2 SHA256")
    mp2_et = h_up2["etag"]

    # ListParts exposes ChecksumAlgorithm and per-part ChecksumSHA256
    st, _, b_lp8 = c0.request("GET", f"/{ck_bkt}/mpu/ck-sha256.bin", query=f"uploadId={ck_uid}")
    assert_eq(st, 200, "ListParts")
    lp8_xml = parse_xml(b_lp8)
    assert_eq(lp8_xml.findtext("s3:ChecksumAlgorithm", namespaces=NS), "SHA256", "ListParts ChecksumAlgorithm")
    assert_eq(lp8_xml.findall("s3:Part", NS)[0].findtext("s3:ChecksumSHA256", namespaces=NS), mp1_sha, "ListParts part 1 checksum")

    # CompleteMultipartUpload with bad per-part checksum -> 400 BadDigest
    bad_comp_xml = (
        f"<CompleteMultipartUpload>"
        f"<Part><PartNumber>1</PartNumber><ETag>{mp1_et}</ETag><ChecksumSHA256>{sha256_b64(b'bad')}</ChecksumSHA256></Part>"
        f"<Part><PartNumber>2</PartNumber><ETag>{mp2_et}</ETag><ChecksumSHA256>{mp2_sha}</ChecksumSHA256></Part>"
        f"</CompleteMultipartUpload>"
    ).encode()
    st, _, b_bc = c0.request("POST", f"/{ck_bkt}/mpu/ck-sha256.bin", query=f"uploadId={ck_uid}", body=bad_comp_xml)
    assert_eq(st, 400, "CompleteMultipartUpload bad part checksum -> 400")
    assert_eq(parse_xml(b_bc).findtext("Code"), "BadDigest", "CompleteMultipartUpload BadDigest")

    good_comp_xml = (
        f"<CompleteMultipartUpload>"
        f"<Part><PartNumber>1</PartNumber><ETag>{mp1_et}</ETag><ChecksumSHA256>{mp1_sha}</ChecksumSHA256></Part>"
        f"<Part><PartNumber>2</PartNumber><ETag>{mp2_et}</ETag><ChecksumSHA256>{mp2_sha}</ChecksumSHA256></Part>"
        f"</CompleteMultipartUpload>"
    ).encode()
    st, h_comp8, b_comp8 = c_alt.request(
        "POST",
        f"/{ck_bkt}/mpu/ck-sha256.bin",
        query=f"uploadId={ck_uid}",
        body=good_comp_xml,
        headers={"x-amz-checksum-sha256": want_comp_sha},
    )
    assert_eq(st, 200, "CompleteMultipartUpload valid composite SHA256 via follower")
    assert_eq(h_comp8.get("x-amz-checksum-sha256"), want_comp_sha, "Complete composite header")
    assert_eq(h_comp8.get("x-amz-checksum-type"), "COMPOSITE", "Complete checksum type header")
    comp8_xml = parse_xml(b_comp8)
    assert_eq(comp8_xml.findtext("s3:ChecksumSHA256", namespaces=NS), want_comp_sha, "Complete XML ChecksumSHA256")
    comp8_etag = comp8_xml.findtext("s3:ETag", namespaces=NS)

    st, _, _ = c0.request("GET", f"/{ck_bkt}/algo/auto-crc32c.txt", query="attributes=")
    assert_eq(st, 400, "GetObjectAttributes missing x-amz-object-attributes -> 400")

    st, h_attr1, b_attr1 = c_alt.request(
        "GET",
        f"/{ck_bkt}/algo/auto-crc32c.txt",
        query=f"attributes=&versionId={auto_vid}",
        headers={"x-amz-object-attributes": "ETag,Checksum,StorageClass,ObjectSize"},
    )
    assert_eq(st, 200, "GetObjectAttributes single-part via follower")
    assert_eq(h_attr1.get("x-amz-version-id"), auto_vid, "GetObjectAttributes version-id header")
    assert "last-modified" in h_attr1, "GetObjectAttributes Last-Modified header"
    a1 = parse_xml(b_attr1)
    assert not a1.findtext("s3:ETag", namespaces=NS).startswith('"'), "GetObjectAttributes ETag MUST be unquoted"
    assert_eq(a1.findtext("s3:Checksum/s3:ChecksumCRC32C", namespaces=NS), "4waSgw==", "GetObjectAttributes ChecksumCRC32C")
    assert_eq(a1.findtext("s3:Checksum/s3:ChecksumType", namespaces=NS), "FULL_OBJECT", "GetObjectAttributes ChecksumType")
    assert_eq(a1.findtext("s3:StorageClass", namespaces=NS), "STANDARD", "GetObjectAttributes StorageClass")
    assert_eq(a1.findtext("s3:ObjectSize", namespaces=NS), str(len(ck_data)), "GetObjectAttributes ObjectSize")

    st, _, b_attr_p1 = c_alt.request(
        "GET",
        f"/{ck_bkt}/mpu/ck-sha256.bin",
        query="attributes=",
        headers={"x-amz-object-attributes": "ETag,Checksum,ObjectParts,ObjectSize", "x-amz-max-parts": "1"},
    )
    assert_eq(st, 200, "GetObjectAttributes multipart page 1 via follower")
    ap1 = parse_xml(b_attr_p1)
    assert_eq(ap1.findtext("s3:ETag", namespaces=NS), comp8_etag.strip('"'), "GetObjectAttributes multipart unquoted ETag")
    assert_eq(ap1.findtext("s3:Checksum/s3:ChecksumSHA256", namespaces=NS), want_comp_sha.rsplit("-", 1)[0], "GetObjectAttributes composite base64")
    assert_eq(ap1.findtext("s3:Checksum/s3:ChecksumType", namespaces=NS), "COMPOSITE", "GetObjectAttributes COMPOSITE")
    assert_eq(ap1.findtext("s3:ObjectParts/s3:PartsCount", namespaces=NS), "2", "ObjectParts PartsCount")
    assert_eq(ap1.findtext("s3:ObjectParts/s3:IsTruncated", namespaces=NS), "true", "ObjectParts page 1 truncated")
    assert_eq(ap1.findtext("s3:ObjectParts/s3:NextPartNumberMarker", namespaces=NS), "1", "ObjectParts NextPartNumberMarker")
    assert_eq(len(ap1.findall("s3:ObjectParts/s3:Part", NS)), 1, "ObjectParts page 1 count")
    assert_eq(ap1.findtext("s3:ObjectParts/s3:Part/s3:ChecksumSHA256", namespaces=NS), mp1_sha, "ObjectParts part 1 checksum")

    st, _, b_attr_p2 = c0.request(
        "GET",
        f"/{ck_bkt}/mpu/ck-sha256.bin",
        query="attributes=",
        headers={"x-amz-object-attributes": "ObjectParts", "x-amz-max-parts": "1", "x-amz-part-number-marker": "1"},
    )
    assert_eq(st, 200, "GetObjectAttributes multipart page 2")
    ap2 = parse_xml(b_attr_p2)
    assert_eq(ap2.findtext("s3:ObjectParts/s3:IsTruncated", namespaces=NS), "false", "ObjectParts page 2 not truncated")
    assert_eq(ap2.findtext("s3:ObjectParts/s3:Part/s3:PartNumber", namespaces=NS), "2", "ObjectParts part 2 number")
    assert_eq(ap2.findtext("s3:ObjectParts/s3:Part/s3:ChecksumSHA256", namespaces=NS), mp2_sha, "ObjectParts part 2 checksum")

    purge_versioned_bucket(c0, ck_bkt)


def test_multi_tenant_auth_policy_acl_tagging(c0: S3Client, c_alt: S3Client) -> None:
    print("  [6/9] Multi-tenant credentials, STS tokens, bucket policies, ACLs & bucket tagging...")
    mt_bkt = "compat-multi-tenant-auth"
    st, _, _ = c0.request("PUT", f"/{mt_bkt}")
    assert_eq(st, 200, "Create multi-tenant auth bucket")

    # 7a. Bucket Tagging: 404 NoSuchTagSet when empty, PUT -> 204, GET -> 200, DELETE -> 204
    st, _, b_notags = c_alt.request("GET", f"/{mt_bkt}", query="tagging=")
    assert_eq(st, 404, "GET empty bucket tagging -> 404")
    assert_eq(parse_xml(b_notags).findtext("Code"), "NoSuchTagSet", "NoSuchTagSet code")

    btag_xml = b"<Tagging><TagSet><Tag><Key>env</Key><Value>compat</Value></Tag><Tag><Key>team</Key><Value>sanguine</Value></Tag></TagSet></Tagging>"
    st, _, _ = c_alt.request(
        "PUT",
        f"/{mt_bkt}",
        query="tagging=",
        body=btag_xml,
        headers={"Content-MD5": md5_b64(btag_xml)},
    )
    assert_eq(st, 204, "PUT bucket tagging via follower")

    st, _, b_tags = c0.request("GET", f"/{mt_bkt}", query="tagging=")
    assert_eq(st, 200, "GET bucket tagging")
    tag_map = {
        el.findtext("s3:Key", namespaces=NS): el.findtext("s3:Value", namespaces=NS)
        for el in parse_xml(b_tags).findall("s3:TagSet/s3:Tag", NS)
    }
    assert_eq(tag_map, {"env": "compat", "team": "sanguine"}, "bucket tags match")

    st, _, _ = c_alt.request("DELETE", f"/{mt_bkt}", query="tagging=")
    assert_eq(st, 204, "DELETE bucket tagging")
    st, _, _ = c0.request("GET", f"/{mt_bkt}", query="tagging=")
    assert_eq(st, 404, "GET deleted bucket tagging -> 404")

    # 7b. Bucket & Object ACLs (?acl + x-amz-acl)
    st, _, b_acl = c0.request("GET", f"/{mt_bkt}", query="acl=")
    assert_eq(st, 200, "GET default bucket ACL")
    assert b"FULL_CONTROL" in b_acl, "owner FULL_CONTROL grant present"
    assert b"AllUsers" not in b_acl, "private bucket has no AllUsers grant"

    st, _, _ = c0.request("PUT", f"/{mt_bkt}/public-acl.txt", body=b"acl-public-body", headers={"x-amz-acl": "public-read"})
    assert_eq(st, 200, "PUT object with x-amz-acl: public-read")

    # Anonymous GET succeeds on object with public-read ACL
    st, _, b_anon_acl = c_alt.request("GET", f"/{mt_bkt}/public-acl.txt", sign=False)
    assert_eq(st, 200, "Anonymous GET on public-read object ACL")
    assert_eq(b_anon_acl, b"acl-public-body", "Anonymous GET body exact")

    # Switch object ACL back to private via ?acl -> anonymous GET denied
    st, _, _ = c_alt.request("PUT", f"/{mt_bkt}/public-acl.txt", query="acl=", headers={"x-amz-acl": "private"})
    assert_eq(st, 200, "PUT object ACL -> private")
    st, _, _ = c0.request("GET", f"/{mt_bkt}/public-acl.txt", sign=False)
    assert_eq(st, 403, "Anonymous GET denied after private ACL")

    # Bucket ACL round-trip via XML body
    st, _, _ = c0.request("PUT", f"/{mt_bkt}", query="acl=", headers={"x-amz-acl": "public-read"})
    assert_eq(st, 200, "PUT bucket ACL -> public-read")
    st, _, b_pub_acl = c_alt.request("GET", f"/{mt_bkt}", query="acl=")
    assert_eq(st, 200, "GET bucket ACL -> public-read")
    assert b"AllUsers" in b_pub_acl, "public-read bucket XML has AllUsers"
    st, _, _ = c0.request("PUT", f"/{mt_bkt}", query="acl=", headers={"x-amz-acl": "private"})
    assert_eq(st, 200, "Reset bucket ACL -> private")

    # 7c. Multi-credential key store: create scoped tenant keys + STS session token + rotate + revoke
    create_a = json.dumps({
        "action": "create",
        "access_key": "ak-compat-tenant-a",
        "secret_key": "sk-compat-a-v1",
        "role": "read_write",
        "allowed_buckets": [mt_bkt],
        "allowed_prefixes": ["tenant-a/"],
        "description": "Tenant A",
    }).encode()
    st, _, b_ca = c_alt.request("POST", "/_admin/credentials", body=create_a)
    assert_eq(st, 200, "Create tenant-a key via follower")
    assert_eq(json.loads(b_ca.decode())["access_key"], "ak-compat-tenant-a", "created ak")

    create_sts = json.dumps({
        "action": "create",
        "access_key": "ak-compat-sts",
        "secret_key": "sk-compat-sts-v1",
        "session_token": "sts-tok-compat-123",
        "role": "read_only",
        "allowed_buckets": [mt_bkt],
    }).encode()
    st, _, _ = c0.request("POST", "/_admin/credentials", body=create_sts)
    assert_eq(st, 200, "Create STS read-only key")

    st, _, b_list = c0.request("GET", "/_admin/credentials")
    assert_eq(st, 200, "List credentials")
    listed_aks = [c["access_key"] for c in json.loads(b_list.decode())["credentials"]]
    assert "ak-compat-tenant-a" in listed_aks and "ak-compat-sts" in listed_aks, "both keys listed"
    assert "sk-compat-a-v1" not in b_list.decode(), "secrets never leaked in list response"

    c_ta = S3Client(f"http://{c_alt.host_port}", "ak-compat-tenant-a", "sk-compat-a-v1")
    # Non-admin key cannot access /_admin/credentials
    st, _, _ = c_ta.request("GET", "/_admin/credentials")
    assert_eq(st, 403, "Scoped key denied on /_admin/credentials")

    # Prefix isolation: tenant-a can write tenant-a/*, denied on tenant-b/*
    st, _, _ = c_ta.request("PUT", f"/{mt_bkt}/tenant-a/file.txt", body=b"tenant-a-data")
    assert_eq(st, 200, "Tenant A PUT inside tenant-a/")
    st, _, b_ta = c_ta.request("GET", f"/{mt_bkt}/tenant-a/file.txt")
    assert_eq(st, 200, "Tenant A GET inside tenant-a/")
    assert_eq(b_ta, b"tenant-a-data", "Tenant A GET exact")
    st, _, _ = c_ta.request("PUT", f"/{mt_bkt}/tenant-b/escape.txt", body=b"nope")
    assert_eq(st, 403, "Tenant A denied on tenant-b/")

    # STS key: missing token -> 400 InvalidToken; valid token -> GET 200, PUT 403 (read_only)
    c_sts = S3Client(f"http://{c0.host_port}", "ak-compat-sts", "sk-compat-sts-v1")
    st, _, b_notok = c_sts.request("GET", f"/{mt_bkt}/tenant-a/file.txt")
    assert_eq(st, 400, "STS key without x-amz-security-token -> 400")
    assert_eq(parse_xml(b_notok).findtext("Code"), "InvalidToken", "InvalidToken code")
    st, _, b_sts_ok = c_sts.request(
        "GET",
        f"/{mt_bkt}/tenant-a/file.txt",
        headers={"x-amz-security-token": "sts-tok-compat-123"},
    )
    assert_eq(st, 200, "STS key with valid token GET 200")
    assert_eq(b_sts_ok, b"tenant-a-data", "STS GET body exact")
    st, _, _ = c_sts.request(
        "PUT",
        f"/{mt_bkt}/tenant-a/ro-fail.txt",
        body=b"no",
        headers={"x-amz-security-token": "sts-tok-compat-123"},
    )
    assert_eq(st, 403, "STS read-only key denied PUT")

    # Online key rotation: old secret fails 403, new secret succeeds 200
    rot_a = json.dumps({
        "action": "rotate",
        "access_key": "ak-compat-tenant-a",
        "secret_key": "sk-compat-a-v2",
    }).encode()
    st, _, _ = c0.request("POST", "/_admin/credentials", body=rot_a)
    assert_eq(st, 200, "Rotate tenant-a secret")
    st, _, _ = c_ta.request("GET", f"/{mt_bkt}/tenant-a/file.txt")
    assert_eq(st, 403, "Old rotated secret rejected")
    c_ta_v2 = S3Client(f"http://{c0.host_port}", "ak-compat-tenant-a", "sk-compat-a-v2")
    st, _, _ = c_ta_v2.request("GET", f"/{mt_bkt}/tenant-a/file.txt")
    assert_eq(st, 200, "New rotated secret accepted")

    # 7d. Bucket Policy (?policy): 404 absent, 400 malformed, public-read vs explicit Deny
    st, _, b_nopol = c0.request("GET", f"/{mt_bkt}", query="policy=")
    assert_eq(st, 404, "GET absent bucket policy -> 404")
    assert_eq(parse_xml(b_nopol).findtext("Code"), "NoSuchBucketPolicy", "NoSuchBucketPolicy code")

    st, _, b_malpol = c0.request("PUT", f"/{mt_bkt}", query="policy=", body=b"{bad-json")
    assert_eq(st, 400, "PUT malformed bucket policy -> 400")
    assert_eq(parse_xml(b_malpol).findtext("Code"), "MalformedPolicy", "MalformedPolicy code")

    st, _, _ = c0.request("PUT", f"/{mt_bkt}/public/hello.txt", body=b"public-policy-ok")
    assert_eq(st, 200, "PUT public/hello.txt")
    st, _, _ = c0.request("PUT", f"/{mt_bkt}/public/secret.txt", body=b"top-secret")
    assert_eq(st, 200, "PUT public/secret.txt")

    pol_doc = json.dumps({
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "PublicRead",
                "Effect": "Allow",
                "Principal": "*",
                "Action": ["s3:GetObject", "s3:ListBucket"],
                "Resource": [f"arn:aws:s3:::{mt_bkt}", f"arn:aws:s3:::{mt_bkt}/public/*"],
            },
            {
                "Sid": "DenySecret",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:GetObject",
                "Resource": f"arn:aws:s3:::{mt_bkt}/public/secret.txt",
            },
        ],
    }).encode()
    st, _, _ = c_alt.request("PUT", f"/{mt_bkt}", query="policy=", body=pol_doc)
    assert_eq(st, 204, "PUT bucket policy via follower")

    st, _, b_gotpol = c0.request("GET", f"/{mt_bkt}", query="policy=")
    assert_eq(st, 200, "GET bucket policy")
    assert_eq(json.loads(b_gotpol.decode())["Version"], "2012-10-17", "Policy JSON roundtrip")

    # Anonymous GET on public/hello.txt -> 200, anonymous GET on public/secret.txt -> 403 (Deny wins!)
    st, _, b_pub_ok = c_alt.request("GET", f"/{mt_bkt}/public/hello.txt", sign=False)
    assert_eq(st, 200, "Anonymous GET allowed by bucket policy")
    assert_eq(b_pub_ok, b"public-policy-ok", "Anonymous GET policy body exact")
    st, _, _ = c0.request("GET", f"/{mt_bkt}/public/secret.txt", sign=False)
    assert_eq(st, 403, "Anonymous GET denied by explicit Deny statement")
    st, _, _ = c0.request("PUT", f"/{mt_bkt}/public/anon-write.txt", body=b"nope", sign=False)
    assert_eq(st, 403, "Anonymous PUT denied by bucket policy")

    # Delete policy -> anonymous GET now 403
    st, _, _ = c0.request("DELETE", f"/{mt_bkt}", query="policy=")
    assert_eq(st, 204, "DELETE bucket policy")
    st, _, _ = c0.request("GET", f"/{mt_bkt}/public/hello.txt", sign=False)
    assert_eq(st, 403, "Anonymous GET denied after policy deletion")

    # Revoke both managed credentials -> rejected immediately
    st, _, _ = c0.request("DELETE", "/_admin/credentials/ak-compat-tenant-a")
    assert_eq(st, 200, "DELETE credential ak-compat-tenant-a")
    st, _, _ = c_ta_v2.request("GET", f"/{mt_bkt}/tenant-a/file.txt")
    assert_eq(st, 403, "Revoked credential rejected")
    st, _, _ = c0.request("DELETE", "/_admin/credentials/ak-compat-sts")
    assert_eq(st, 200, "DELETE credential ak-compat-sts")

    purge_versioned_bucket(c0, mt_bkt)


def test_object_lock_and_notifications(c0: S3Client, c_alt: S3Client) -> None:
    print("  [7/9] Object Lock (WORM Compliance, Governance, Legal Hold) & Bucket Event Notifications...")
    suffix = f"{int(time.time())}-{os.getpid()}"
    ol_bkt = f"s3-worm-{suffix}"

    # 8a. Create bucket with Object Lock enabled (auto-enables versioning, forbids suspension).
    st, _, _ = c0.request("PUT", f"/{ol_bkt}", headers={"x-amz-bucket-object-lock-enabled": "true"})
    assert_eq(st, 200, "CreateBucket with x-amz-bucket-object-lock-enabled: true")

    st, _, b_ver = c_alt.request("GET", f"/{ol_bkt}", query="versioning=")
    assert_eq(st, 200, "GET versioning on object-lock bucket via follower")
    assert_eq(parse_xml(b_ver).findtext("s3:Status", namespaces=NS), "Enabled", "Object Lock auto-enables versioning")

    # Suspending versioning must be rejected with 409 InvalidBucketState
    susp_xml = b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Suspended</Status></VersioningConfiguration>'
    st, _, b_susp = c0.request("PUT", f"/{ol_bkt}", query="versioning=", body=susp_xml)
    assert_eq(st, 409, "Suspend versioning on object-lock bucket -> 409")
    assert_eq(parse_xml(b_susp).findtext("Code"), "InvalidBucketState", "InvalidBucketState error code")

    # Configure default GOVERNANCE 1-day retention via follower
    ol_xml = (
        b'<ObjectLockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        b"<ObjectLockEnabled>Enabled</ObjectLockEnabled>"
        b"<Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>1</Days></DefaultRetention></Rule>"
        b"</ObjectLockConfiguration>"
    )
    st, _, _ = c_alt.request("PUT", f"/{ol_bkt}", query="object-lock=", body=ol_xml)
    assert_eq(st, 200, "PUT bucket object-lock config via follower")

    st, _, b_ol = c0.request("GET", f"/{ol_bkt}", query="object-lock=")
    assert_eq(st, 200, "GET bucket object-lock config")
    ol_root = parse_xml(b_ol)
    assert_eq(ol_root.findtext("s3:ObjectLockEnabled", namespaces=NS), "Enabled", "ObjectLockEnabled")
    assert_eq(ol_root.findtext("s3:Rule/s3:DefaultRetention/s3:Mode", namespaces=NS), "GOVERNANCE", "Default mode")
    assert_eq(ol_root.findtext("s3:Rule/s3:DefaultRetention/s3:Days", namespaces=NS), "1", "Default days")

    # Put object inheriting default GOVERNANCE retention
    st, h_gov, _ = c0.request("PUT", f"/{ol_bkt}/gov.txt", body=b"gov-worm-payload")
    assert_eq(st, 200, "PUT object inheriting default GOVERNANCE retention")
    vid_gov = h_gov.get("x-amz-version-id", "")
    assert vid_gov, "gov.txt got VersionId"

    st, h_head, _ = c_alt.request("HEAD", f"/{ol_bkt}/gov.txt", query=f"versionId={vid_gov}")
    assert_eq(st, 200, "HEAD gov.txt via follower")
    assert_eq(h_head.get("x-amz-object-lock-mode"), "GOVERNANCE", "HEAD echoes GOVERNANCE mode")
    assert h_head.get("x-amz-object-lock-retain-until-date"), "HEAD echoes RetainUntilDate"

    st, _, b_ret = c0.request("GET", f"/{ol_bkt}/gov.txt", query=f"retention=&versionId={vid_gov}")
    assert_eq(st, 200, "GET ?retention on gov.txt")
    assert_eq(parse_xml(b_ret).findtext("s3:Mode", namespaces=NS), "GOVERNANCE", "GET ?retention mode")

    # Deleting GOVERNANCE version without bypass -> 403; with bypass -> 204
    st, _, b_del_deny = c0.request("DELETE", f"/{ol_bkt}/gov.txt", query=f"versionId={vid_gov}")
    assert_eq(st, 403, "DELETE GOVERNANCE version without bypass -> 403")
    assert_eq(parse_xml(b_del_deny).findtext("Code"), "AccessDenied", "AccessDenied on locked version")

    st, _, _ = c_alt.request(
        "DELETE",
        f"/{ol_bkt}/gov.txt",
        query=f"versionId={vid_gov}",
        headers={"x-amz-bypass-governance-retention": "true"},
    )
    assert_eq(st, 204, "DELETE GOVERNANCE version with bypass via follower -> 204")

    # Explicit COMPLIANCE retention + LegalHold=ON (use +3600s future date)
    future_1 = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=2)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    future_2 = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=4)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    shorter_1 = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=30)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    st, h_comp, _ = c0.request(
        "PUT",
        f"/{ol_bkt}/comp.txt",
        body=b"compliance-immutable",
        headers={
            "x-amz-object-lock-mode": "COMPLIANCE",
            "x-amz-object-lock-retain-until-date": future_1,
            "x-amz-object-lock-legal-hold": "ON",
        },
    )
    assert_eq(st, 200, "PUT COMPLIANCE + LegalHold=ON object")
    vid_comp = h_comp.get("x-amz-version-id", "")
    assert vid_comp, "comp.txt got VersionId"

    st, h_get_c, b_get_c = c_alt.request("GET", f"/{ol_bkt}/comp.txt")
    assert_eq(st, 200, "GET comp.txt via follower")
    assert_eq(b_get_c, b"compliance-immutable", "comp.txt body exact")
    assert_eq(h_get_c.get("x-amz-object-lock-mode"), "COMPLIANCE", "GET echoes COMPLIANCE")
    assert_eq(h_get_c.get("x-amz-object-lock-legal-hold"), "ON", "GET echoes LegalHold=ON")

    st, _, b_lh = c0.request("GET", f"/{ol_bkt}/comp.txt", query=f"legal-hold=&versionId={vid_comp}")
    assert_eq(st, 200, "GET ?legal-hold")
    assert_eq(parse_xml(b_lh).findtext("s3:Status", namespaces=NS), "ON", "LegalHold status ON")

    # Shortening COMPLIANCE must fail 403 even with bypass; extending must succeed 200
    short_xml = f'<Retention xmlns="{S3_NS}"><Mode>COMPLIANCE</Mode><RetainUntilDate>{shorter_1}</RetainUntilDate></Retention>'.encode()
    st, _, _ = c0.request(
        "PUT",
        f"/{ol_bkt}/comp.txt",
        query=f"retention=&versionId={vid_comp}",
        body=short_xml,
        headers={"x-amz-bypass-governance-retention": "true"},
    )
    assert_eq(st, 403, "Shorten COMPLIANCE retention -> 403")

    ext_xml = f'<Retention xmlns="{S3_NS}"><Mode>COMPLIANCE</Mode><RetainUntilDate>{future_2}</RetainUntilDate></Retention>'.encode()
    st, _, _ = c_alt.request(
        "PUT",
        f"/{ol_bkt}/comp.txt",
        query=f"retention=&versionId={vid_comp}",
        body=ext_xml,
    )
    assert_eq(st, 200, "Extend COMPLIANCE retention -> 200")

    # Deleting COMPLIANCE + LegalHold=ON version fails 403 even with bypass, both single and batch
    st, _, _ = c0.request(
        "DELETE",
        f"/{ol_bkt}/comp.txt",
        query=f"versionId={vid_comp}",
        headers={"x-amz-bypass-governance-retention": "true"},
    )
    assert_eq(st, 403, "DELETE COMPLIANCE version with bypass -> 403")

    del_batch = f'<Delete><Object><Key>comp.txt</Key><VersionId>{vid_comp}</VersionId></Object></Delete>'.encode()
    st, _, b_db = c0.request(
        "POST",
        f"/{ol_bkt}",
        query="delete=",
        body=del_batch,
        headers={"Content-MD5": md5_b64(del_batch), "x-amz-bypass-governance-retention": "true"},
    )
    assert_eq(st, 200, "Batch DeleteObjects on COMPLIANCE version returns 200 with Error")
    db_root = parse_xml(b_db)
    assert_eq(len(db_root.findall("s3:Deleted", NS)), 0, "COMPLIANCE version not in Deleted")
    assert_eq(db_root.findtext("s3:Error/s3:Code", namespaces=NS), "AccessDenied", "Batch reports AccessDenied")

    # Unversioned DELETE creates a delete marker while keeping the COMPLIANCE version intact
    st, h_dm, _ = c0.request("DELETE", f"/{ol_bkt}/comp.txt")
    assert_eq(st, 204, "Unversioned DELETE creates delete marker")
    assert_eq(h_dm.get("x-amz-delete-marker"), "true", "x-amz-delete-marker=true")
    st, _, b_still = c0.request("GET", f"/{ol_bkt}/comp.txt", query=f"versionId={vid_comp}")
    assert_eq(st, 200, "COMPLIANCE version still readable by versionId")
    assert_eq(b_still, b"compliance-immutable", "COMPLIANCE body intact")

    # Toggle LegalHold OFF via ?legal-hold (note: COMPLIANCE retention still protects it!)
    lh_off = f'<LegalHold xmlns="{S3_NS}"><Status>OFF</Status></LegalHold>'.encode()
    st, _, _ = c_alt.request("PUT", f"/{ol_bkt}/comp.txt", query=f"legal-hold=&versionId={vid_comp}", body=lh_off)
    assert_eq(st, 200, "PUT ?legal-hold OFF")
    st, _, b_lh2 = c0.request("GET", f"/{ol_bkt}/comp.txt", query=f"legal-hold=&versionId={vid_comp}")
    assert_eq(parse_xml(b_lh2).findtext("s3:Status", namespaces=NS), "OFF", "LegalHold status OFF")

    # 8b. Bucket Event Notifications (?notification) with real HTTP webhook receiver + retry proof
    notif_bkt = f"s3-notif-{suffix}"
    st, _, _ = c0.request("PUT", f"/{notif_bkt}")
    assert_eq(st, 200, "CreateBucket for notification tests")

    received_lock = threading.Lock()
    received_events: list[dict] = []
    seen_ids_attempts: dict[str, int] = {}
    fail_first_done = [False]

    class WebhookHandler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            cl = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(cl) if cl > 0 else b""
            eid = self.headers.get("X-Sanguine-Event-Id", "")
            with received_lock:
                seen_ids_attempts[eid] = seen_ids_attempts.get(eid, 0) + 1
                # Inject a single transient 500 on the very first webhook delivery to verify idempotent retry!
                if not fail_first_done[0]:
                    fail_first_done[0] = True
                    self.send_response(500)
                    self.send_header("Content-Length", "4")
                    self.end_headers()
                    self.wfile.write(b"busy")
                    return
                received_events.append({"event_id": eid, "payload": json.loads(raw.decode("utf-8"))})
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, format, *args):
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), WebhookHandler)
    hook_port = srv.server_address[1]
    srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
    srv_thread.start()
    try:
        hook_url = f"http://127.0.0.1:{hook_port}/s3-events"
        notif_xml = (
            f'<NotificationConfiguration xmlns="{S3_NS}">'
            f"<TopicConfiguration>"
            f"<Id>events-hook</Id>"
            f"<Topic>{hook_url}</Topic>"
            f"<Event>s3:ObjectCreated:*</Event>"
            f"<Event>s3:ObjectRemoved:*</Event>"
            f"<Filter><S3Key>"
            f"<FilterRule><Name>prefix</Name><Value>incoming/</Value></FilterRule>"
            f"<FilterRule><Name>suffix</Name><Value>.json</Value></FilterRule>"
            f"</S3Key></Filter>"
            f"</TopicConfiguration>"
            f"</NotificationConfiguration>"
        ).encode()

        st, _, _ = c_alt.request("PUT", f"/{notif_bkt}", query="notification=", body=notif_xml)
        assert_eq(st, 200, "PUT ?notification via follower")

        st, _, b_ncfg = c0.request("GET", f"/{notif_bkt}", query="notification=")
        assert_eq(st, 200, "GET ?notification")
        assert hook_url.encode() in b_ncfg, "GET ?notification echoes endpoint"

        # Non-matching key should NOT fire webhook
        st, _, _ = c0.request("PUT", f"/{notif_bkt}/ignored/a.txt", body=b"skip")
        assert_eq(st, 200, "PUT non-matching key")

        # Matching PutObject + CopyObject + DeleteObject should fire 3 events (with retry on 1st)
        st, _, _ = c0.request("PUT", f"/{notif_bkt}/incoming/order-1.json", body=b'{"id":1}')
        assert_eq(st, 200, "PUT matching notification key")
        st, _, _ = c0.request(
            "PUT",
            f"/{notif_bkt}/incoming/order-2.json",
            headers={"x-amz-copy-source": f"/{notif_bkt}/incoming/order-1.json"},
        )
        assert_eq(st, 200, "CopyObject matching notification key")
        st, _, _ = c_alt.request("DELETE", f"/{notif_bkt}/incoming/order-1.json")
        assert_eq(st, 204, "DeleteObject matching notification key")

        deadline = time.time() + 12.0
        while time.time() < deadline:
            with received_lock:
                if len(received_events) >= 3:
                    break
            time.sleep(0.15)

        with received_lock:
            got_names = sorted(e["payload"]["Records"][0]["eventName"] for e in received_events)
            got_keys = sorted(e["payload"]["Records"][0]["s3"]["object"]["key"] for e in received_events)
            retried_any = any(cnt >= 2 for cnt in seen_ids_attempts.values())
            for e in received_events:
                rec = e["payload"]["Records"][0]
                assert_eq(rec["s3"]["bucket"]["name"], notif_bkt, "event bucket name")
                assert_eq(rec["s3"]["configurationId"], "events-hook", "event rule id")
                assert_eq(rec["eventId"], e["event_id"], "header and JSON eventId match")
        assert_eq(
            got_names,
            ["ObjectCreated:Copy", "ObjectCreated:Put", "ObjectRemoved:Delete"],
            "Webhook delivered exact Put, Copy & Delete events",
        )
        assert all(k.startswith("incoming/") and k.endswith(".json") for k in got_keys), "Only matching keys delivered"
        assert retried_any, "Transient 500 webhook delivery retried with identical eventId"

        # Clear notification config with empty <NotificationConfiguration/>
        st, _, _ = c0.request("PUT", f"/{notif_bkt}", query="notification=", body=b"<NotificationConfiguration/>")
        assert_eq(st, 200, "Clear ?notification config")
    finally:
        srv.shutdown()
        srv.server_close()

    purge_versioned_bucket(c0, notif_bkt)


def test_browser_compat(c0: S3Client, c_alt: S3Client, ak: str, sk: str) -> None:
    print("  [8/9] Browser & App Compat (CORS/OPTIONS, Presigned POST, Multi-Range, 100-continue, Conditional Delete)...")
    import socket as _socket

    b_bkt = f"compat-cors-{int(time.time())}-{os.getpid()}"
    assert_eq(c0.request("PUT", f"/{b_bkt}")[0], 200, "Create CORS compat bucket")

    # 9a. Bucket CORS (`?cors`), unauthenticated OPTIONS preflight & live Origin headers
    st, _, b_nocors = c_alt.request("GET", f"/{b_bkt}", query="cors")
    assert_eq(st, 404, "GetBucketCors before PutBucketCors -> 404")
    assert_eq(parse_xml(b_nocors).findtext("Code"), "NoSuchCORSConfiguration", "NoSuchCORSConfiguration code")

    st, _, _ = c_alt.request(
        "OPTIONS",
        f"/{b_bkt}/obj.txt",
        headers={"Origin": "https://app.example.com", "Access-Control-Request-Method": "PUT"},
        sign=False,
    )
    assert_eq(st, 403, "OPTIONS preflight before CORS configured -> 403")

    cors_xml = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b"<CORSConfiguration>"
        b"<CORSRule>"
        b"<ID>browser-uploads</ID>"
        b"<AllowedOrigin>https://*.example.com</AllowedOrigin>"
        b"<AllowedMethod>GET</AllowedMethod>"
        b"<AllowedMethod>HEAD</AllowedMethod>"
        b"<AllowedMethod>PUT</AllowedMethod>"
        b"<AllowedMethod>POST</AllowedMethod>"
        b"<AllowedHeader>Content-Type</AllowedHeader>"
        b"<AllowedHeader>x-amz-*</AllowedHeader>"
        b"<ExposeHeader>ETag</ExposeHeader>"
        b"<ExposeHeader>x-amz-request-id</ExposeHeader>"
        b"<MaxAgeSeconds>1800</MaxAgeSeconds>"
        b"</CORSRule>"
        b"</CORSConfiguration>"
    )
    st, _, _ = c_alt.request("PUT", f"/{b_bkt}", query="cors", body=cors_xml, headers={"Content-MD5": md5_b64(cors_xml)})
    assert_eq(st, 200, "PutBucketCors via follower")
    st, _, b_cors = c0.request("GET", f"/{b_bkt}", query="cors")
    assert_eq(st, 200, "GetBucketCors")
    cors_parsed = parse_xml(b_cors)
    assert_eq(cors_parsed.findtext("s3:CORSRule/s3:ID", namespaces=NS), "browser-uploads", "GetBucketCors ID")
    assert_eq(cors_parsed.findtext("s3:CORSRule/s3:MaxAgeSeconds", namespaces=NS), "1800", "GetBucketCors MaxAgeSeconds")

    for cli_lbl, cli in [("leader", c0), ("follower", c_alt)]:
        st, h_opt, _ = cli.request(
            "OPTIONS",
            f"/{b_bkt}/uploads/file.bin",
            headers={
                "Origin": "https://portal.example.com",
                "Access-Control-Request-Method": "PUT",
                "Access-Control-Request-Headers": "content-type, X-Amz-Meta-User",
            },
            sign=False,
        )
        assert_eq(st, 200, f"OPTIONS preflight allowed via {cli_lbl}")
        assert_eq(h_opt.get("access-control-allow-origin"), "https://portal.example.com", f"OPTIONS ACAO via {cli_lbl}")
        assert "PUT" in (h_opt.get("access-control-allow-methods") or ""), f"OPTIONS ACAM via {cli_lbl}"
        assert_eq(h_opt.get("access-control-allow-headers"), "content-type, X-Amz-Meta-User", f"OPTIONS ACAH via {cli_lbl}")
        assert_eq(h_opt.get("access-control-expose-headers"), "ETag, x-amz-request-id", f"OPTIONS ACEH via {cli_lbl}")
        assert_eq(h_opt.get("access-control-max-age"), "1800", f"OPTIONS ACMA via {cli_lbl}")
        assert_eq(h_opt.get("vary"), "Origin, Access-Control-Request-Headers, Access-Control-Request-Method", f"OPTIONS Vary via {cli_lbl}")

    assert_eq(
        c_alt.request("OPTIONS", f"/{b_bkt}/x", headers={"Origin": "https://evil.invalid", "Access-Control-Request-Method": "GET"}, sign=False)[0],
        403,
        "OPTIONS disallowed origin -> 403",
    )
    assert_eq(
        c_alt.request("OPTIONS", f"/{b_bkt}/x", headers={"Origin": "https://portal.example.com", "Access-Control-Request-Method": "DELETE"}, sign=False)[0],
        403,
        "OPTIONS disallowed method -> 403",
    )
    assert_eq(
        c_alt.request(
            "OPTIONS",
            f"/{b_bkt}/x",
            headers={"Origin": "https://portal.example.com", "Access-Control-Request-Method": "PUT", "Access-Control-Request-Headers": "X-Forbidden"},
            sign=False,
        )[0],
        403,
        "OPTIONS disallowed header -> 403",
    )

    # 9b. Browser Presigned POST (`multipart/form-data` + SigV4 Policy)
    def build_presigned_post_body(
        bucket_name: str,
        key_template: str,
        filename: str,
        file_bytes: bytes,
        file_ct: str = "text/plain",
        extra_fields: list[tuple[str, str]] | None = None,
        extra_conds: list | None = None,
        expiration: str = "2035-01-01T00:00:00Z",
        tamper_sig: bool = False,
        unsigned_fields: list[tuple[str, str]] | None = None,
    ) -> tuple[str, bytes]:
        now_dt = datetime.datetime.now(datetime.timezone.utc)
        amz_date = now_dt.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = now_dt.strftime("%Y%m%d")
        region = "us-east-1"
        scope = f"{date_stamp}/{region}/s3/aws4_request"
        cred = f"{ak}/{scope}"
        conds: list = [
            {"bucket": bucket_name},
            ["starts-with", "$key", key_template.split("${filename}")[0]],
            {"x-amz-algorithm": "AWS4-HMAC-SHA256"},
            {"x-amz-credential": cred},
            {"x-amz-date": amz_date},
        ]
        if extra_conds:
            conds.extend(extra_conds)
        policy_doc = {"expiration": expiration, "conditions": conds}
        policy_b64 = base64.b64encode(json.dumps(policy_doc, separators=(",", ":")).encode("utf-8")).decode("ascii")

        def _hm(k: bytes, m: str) -> bytes:
            return hmac.new(k, m.encode("utf-8"), hashlib.sha256).digest()

        skey = _hm(_hm(_hm(_hm(("AWS4" + sk).encode("utf-8"), date_stamp), region), "s3"), "aws4_request")
        sig_hex = hmac.new(skey, policy_b64.encode("utf-8"), hashlib.sha256).hexdigest()
        if tamper_sig:
            sig_hex = ("0" if sig_hex[0] != "0" else "1") + sig_hex[1:]
        boundary = "----SanguineCompatPostBoundary"
        fields: list[tuple[str, str]] = [
            ("key", key_template),
            ("X-Amz-Algorithm", "AWS4-HMAC-SHA256"),
            ("X-Amz-Credential", cred),
            ("X-Amz-Date", amz_date),
            ("Policy", policy_b64),
            ("X-Amz-Signature", sig_hex),
        ]
        if extra_fields:
            fields.extend(extra_fields)
        if unsigned_fields:
            fields.extend(unsigned_fields)
        buf = bytearray()
        for fk, fv in fields:
            buf.extend(f'--{boundary}\r\nContent-Disposition: form-data; name="{fk}"\r\n\r\n{fv}\r\n'.encode("utf-8"))
        buf.extend(
            f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{filename}"\r\nContent-Type: {file_ct}\r\n\r\n'.encode("utf-8")
        )
        buf.extend(file_bytes)
        buf.extend(f"\r\n--{boundary}--\r\n".encode("utf-8"))
        return f"multipart/form-data; boundary={boundary}", bytes(buf)

    post_payload = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    mp_ct, mp_body = build_presigned_post_body(
        b_bkt,
        "browser/${filename}",
        "photo.bin",
        post_payload,
        file_ct="application/octet-stream",
        extra_fields=[
            ("Content-Type", "text/plain"),
            ("x-amz-meta-uploader", "browser-compat"),
            ("success_action_status", "201"),
        ],
        extra_conds=[
            {"Content-Type": "text/plain"},
            ["starts-with", "$x-amz-meta-uploader", "browser-"],
            {"success_action_status": "201"},
            ["content-length-range", 10, 128],
        ],
    )
    st, h_p201, b_p201 = c_alt.request(
        "POST",
        f"/{b_bkt}",
        body=mp_body,
        headers={"Content-Type": mp_ct, "Origin": "https://portal.example.com"},
        sign=False,
    )
    assert_eq(st, 201, "Presigned POST 201 via follower")
    assert_eq(h_p201.get("access-control-allow-origin"), "https://portal.example.com", "Presigned POST live CORS ACAO")
    assert_eq(h_p201.get("access-control-expose-headers"), "ETag, x-amz-request-id", "Presigned POST live CORS ACEH")
    assert_eq(h_p201.get("vary"), "Origin", "Presigned POST live CORS Vary")
    p201_xml = parse_xml(b_p201)
    assert_eq(p201_xml.findtext("Bucket"), b_bkt, "PostResponse Bucket")
    assert_eq(p201_xml.findtext("Key"), "browser/photo.bin", "PostResponse substituted Key")
    post_etag = p201_xml.findtext("ETag")
    assert post_etag and post_etag.startswith('"'), "PostResponse ETag"

    st, h_gp, b_gp = c_alt.request("GET", f"/{b_bkt}/browser/photo.bin", headers={"Origin": "https://portal.example.com"})
    assert_eq(st, 200, "GET Presigned POST object via follower")
    assert_eq(b_gp, post_payload, "GET Presigned POST payload exact")
    assert_eq(h_gp.get("x-amz-meta-uploader"), "browser-compat", "Presigned POST user metadata persisted")
    assert_eq(h_gp.get("content-type"), "text/plain", "Presigned POST Content-Type persisted")
    assert_eq(h_gp.get("access-control-allow-origin"), "https://portal.example.com", "GET live CORS ACAO via follower")
    assert_eq(h_gp.get("vary"), "Origin", "GET live CORS Vary via follower")

    mp_ct24, mp_body24 = build_presigned_post_body(b_bkt, "browser/default204.txt", "d.txt", b"default-204-body")
    st, h_p204, b_p204 = c0.request("POST", f"/{b_bkt}", body=mp_body24, headers={"Content-Type": mp_ct24}, sign=False)
    assert_eq(st, 204, "Presigned POST default 204")
    assert_eq(b_p204, b"", "Presigned POST 204 empty body")
    assert "etag" in h_p204, "Presigned POST 204 ETag header"

    mp_ct303, mp_body303 = build_presigned_post_body(
        b_bkt,
        "browser/redir.txt",
        "r.txt",
        b"redirect-body",
        extra_fields=[("success_action_redirect", "https://callback.example.com/done")],
        extra_conds=[{"success_action_redirect": "https://callback.example.com/done"}],
    )
    st, h_p303, _ = c_alt.request("POST", f"/{b_bkt}", body=mp_body303, headers={"Content-Type": mp_ct303}, sign=False)
    assert_eq(st, 303, "Presigned POST 303 redirect via follower")
    loc303 = h_p303.get("location", "")
    assert loc303.startswith("https://callback.example.com/done?bucket="), f"303 Location prefix: {loc303}"
    assert "key=browser%2Fredir.txt" in loc303, f"303 Location key: {loc303}"

    # Presigned POST negative security checks
    ct_exp, bd_exp = build_presigned_post_body(b_bkt, "browser/exp.txt", "e.txt", b"expired-body", expiration="2020-01-01T00:00:00Z")
    assert_eq(c_alt.request("POST", f"/{b_bkt}", body=bd_exp, headers={"Content-Type": ct_exp}, sign=False)[0], 403, "Expired POST policy -> 403")
    ct_tmp, bd_tmp = build_presigned_post_body(b_bkt, "browser/tmp.txt", "t.txt", b"tampered-body", tamper_sig=True)
    assert_eq(c0.request("POST", f"/{b_bkt}", body=bd_tmp, headers={"Content-Type": ct_tmp}, sign=False)[0], 403, "Tampered POST sig -> 403")
    ct_uns, bd_uns = build_presigned_post_body(
        b_bkt, "browser/uns.txt", "u.txt", b"unsigned-body", unsigned_fields=[("x-amz-meta-sneaky", "hack")]
    )
    assert_eq(c_alt.request("POST", f"/{b_bkt}", body=bd_uns, headers={"Content-Type": ct_uns}, sign=False)[0], 403, "Unsigned POST field -> 403")
    ct_sm, bd_sm = build_presigned_post_body(
        b_bkt, "browser/sm.txt", "s.txt", b"hi", extra_conds=[["content-length-range", 10, 20]]
    )
    st, _, b_sm = c0.request("POST", f"/{b_bkt}", body=bd_sm, headers={"Content-Type": ct_sm}, sign=False)
    assert_eq(st, 400, "EntityTooSmall -> 400")
    assert_eq(parse_xml(b_sm).findtext("Code"), "EntityTooSmall", "EntityTooSmall XML code")
    ct_lg, bd_lg = build_presigned_post_body(
        b_bkt, "browser/lg.txt", "l.txt", b"x" * 30, extra_conds=[["content-length-range", 10, 20]]
    )
    st, _, b_lg = c0.request("POST", f"/{b_bkt}", body=bd_lg, headers={"Content-Type": ct_lg}, sign=False)
    assert_eq(st, 400, "EntityTooLarge -> 400")
    assert_eq(parse_xml(b_lg).findtext("Code"), "EntityTooLarge", "EntityTooLarge XML code")

    # 9c. Multi-Range (`Range: bytes=0-4, 10-14, -5` -> 206 multipart/byteranges)
    st, h_mr, b_mr = c_alt.request("GET", f"/{b_bkt}/browser/photo.bin", headers={"Range": "bytes=0-4, 10-14, -5"})
    assert_eq(st, 206, "Multi-Range 206 via follower")
    mr_ct = h_mr.get("content-type", "")
    assert mr_ct.startswith("multipart/byteranges; boundary="), f"Multi-Range Content-Type: {mr_ct}"
    assert "content-range" not in h_mr, "Multi-Range must not set top-level Content-Range"
    mr_bnd = mr_ct.split("boundary=", 1)[1].strip().encode("ascii")
    raw_parts = b_mr.split(b"--" + mr_bnd)
    parsed_mr = []
    for rp in raw_parts:
        if rp.startswith(b"\r\n") and b"\r\n\r\n" in rp:
            ph, pb = rp[2:].split(b"\r\n\r\n", 1)
            if pb.endswith(b"\r\n"):
                pb = pb[:-2]
            ph_map = {}
            for ln in ph.decode("ascii").split("\r\n"):
                k_h, v_h = ln.split(":", 1)
                ph_map[k_h.strip().lower()] = v_h.strip()
            parsed_mr.append((ph_map, pb))
    assert_eq(len(parsed_mr), 3, "Multi-Range 3 parts")
    assert_eq(parsed_mr[0][0].get("content-range"), f"bytes 0-4/{len(post_payload)}", "part 1 Content-Range")
    assert_eq(parsed_mr[0][1], post_payload[0:5], "part 1 bytes")
    assert_eq(parsed_mr[1][0].get("content-range"), f"bytes 10-14/{len(post_payload)}", "part 2 Content-Range")
    assert_eq(parsed_mr[1][1], post_payload[10:15], "part 2 bytes")
    assert_eq(parsed_mr[2][0].get("content-range"), f"bytes {len(post_payload)-5}-{len(post_payload)-1}/{len(post_payload)}", "part 3 Content-Range")
    assert_eq(parsed_mr[2][1], post_payload[-5:], "part 3 bytes")

    st, _, _ = c_alt.request("GET", f"/{b_bkt}/browser/photo.bin", headers={"Range": "bytes=999-1000, 2000-3000"})
    assert_eq(st, 416, "Multi-Range all unsatisfiable -> 416")

    # 9d. Expect: 100-continue on leader and follower + 417 on unsupported Expect
    for cli_lbl, cli in [("leader", c0), ("follower", c_alt)]:
        exp_body = f"expect-100-continue-payload-{cli_lbl}".encode("utf-8")
        exp_path = f"/{b_bkt}/expect-{cli_lbl}.txt"
        exp_hdrs = sign_headers("PUT", exp_path, "", cli.host_port, exp_body, ak, sk, extra_headers={"Content-Type": "text/plain"})
        exp_hdrs["Expect"] = "100-continue"
        exp_hdrs["Content-Length"] = str(len(exp_body))
        exp_hdrs["Connection"] = "close"
        head_wire = f"PUT {exp_path} HTTP/1.1\r\n" + "".join(f"{k}: {v}\r\n" for k, v in exp_hdrs.items()) + "\r\n"
        with _socket.create_connection((cli.hostname, cli.port), timeout=10) as sock:
            sock.sendall(head_wire.encode("utf-8"))
            interim = b""
            while b"\r\n\r\n" not in interim:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                interim += chunk
            assert interim.startswith(b"HTTP/1.1 100 Continue\r\n"), f"{cli_lbl} expected 100 Continue, got {interim!r}"
            sock.sendall(exp_body)
            final = b""
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                final += chunk
            assert final.startswith(b"HTTP/1.1 200 "), f"{cli_lbl} expected 200 after 100-continue, got {final[:80]!r}"
        st, _, got_exp = c0.request("GET", exp_path)
        assert_eq(st, 200, f"GET 100-continue object ({cli_lbl})")
        assert_eq(got_exp, exp_body, f"100-continue payload exact ({cli_lbl})")

    st, _, _ = c0.request("PUT", f"/{b_bkt}/bad-expect.txt", body=b"abc", headers={"Expect": "bogus-token"})
    assert_eq(st, 417, "Unsupported Expect token -> 417")

    # 9e. Conditional DeleteObject (`If-Match`, `x-amz-if-match-size`, `x-amz-if-match-last-modified-time`)
    st, h_hd, _ = c_alt.request("HEAD", f"/{b_bkt}/browser/photo.bin")
    assert_eq(st, 200, "HEAD for conditional delete")
    photo_etag = h_hd["etag"]
    photo_lm = h_hd["last-modified"]
    assert_eq(c_alt.request("DELETE", f"/{b_bkt}/browser/photo.bin", headers={"If-Match": '"00000000000000000000000000000000"'})[0], 412, "DeleteObject wrong If-Match -> 412")
    assert_eq(c_alt.request("DELETE", f"/{b_bkt}/browser/photo.bin", headers={"x-amz-if-match-size": str(len(post_payload) + 1)})[0], 412, "DeleteObject wrong If-Match-Size -> 412")
    assert_eq(c_alt.request("DELETE", f"/{b_bkt}/browser/photo.bin", headers={"x-amz-if-match-last-modified-time": "Thu, 01 Jan 2020 00:00:00 GMT"})[0], 412, "DeleteObject wrong If-Match-Last-Modified-Time -> 412")
    assert_eq(
        c_alt.request(
            "DELETE",
            f"/{b_bkt}/browser/photo.bin",
            headers={
                "If-Match": photo_etag,
                "x-amz-if-match-size": str(len(post_payload)),
                "x-amz-if-match-last-modified-time": photo_lm,
            },
        )[0],
        204,
        "DeleteObject matching all 3 conditionals via follower -> 204",
    )
    assert_eq(c0.request("GET", f"/{b_bkt}/browser/photo.bin")[0], 404, "Conditionally deleted object is gone")

    # Conditional CompleteMultipartUpload (`If-None-Match: *` and `If-Match`) via follower
    st, _, b_cinit = c0.request("POST", f"/{b_bkt}/browser/default204.txt", query="uploads=")
    assert_eq(st, 200, "Init conditional MPU")
    c_uid = parse_xml(b_cinit).findtext("s3:UploadId", namespaces=NS)
    st, h_cup1, _ = c_alt.request("PUT", f"/{b_bkt}/browser/default204.txt", query=f"partNumber=1&uploadId={c_uid}", body=b"mpu-cond-body")
    assert_eq(st, 200, "Upload part for conditional MPU")
    c_comp_xml = f"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{h_cup1['etag']}</ETag></Part></CompleteMultipartUpload>".encode()
    assert_eq(
        c_alt.request("POST", f"/{b_bkt}/browser/default204.txt", query=f"uploadId={c_uid}", body=c_comp_xml, headers={"If-None-Match": "*"})[0],
        412,
        "CompleteMultipartUpload If-None-Match:* fails 412 when object exists",
    )
    assert_eq(
        c_alt.request("POST", f"/{b_bkt}/browser/default204.txt", query=f"uploadId={c_uid}", body=c_comp_xml, headers={"If-Match": h_p204["etag"]})[0],
        200,
        "CompleteMultipartUpload matching If-Match succeeds via follower",
    )

    # DeleteBucketCors -> 204 -> GetBucketCors -> 404 -> OPTIONS -> 403
    assert_eq(c_alt.request("DELETE", f"/{b_bkt}", query="cors")[0], 204, "DeleteBucketCors via follower")
    assert_eq(c0.request("GET", f"/{b_bkt}", query="cors")[0], 404, "GetBucketCors after delete -> 404")
    assert_eq(
        c0.request("OPTIONS", f"/{b_bkt}/browser/default204.txt", headers={"Origin": "https://portal.example.com", "Access-Control-Request-Method": "GET"}, sign=False)[0],
        403,
        "OPTIONS after DeleteBucketCors -> 403",
    )

    purge_versioned_bucket(c0, b_bkt)


def test_streaming_drives_kv(c0: S3Client, c_alt: S3Client) -> None:
    print("  [9/9] Streaming chunked I/O, drive fault isolation & DiskMetaStore listing...")
    bkt = f"compat-stream-{int(time.time())}"
    assert_eq(c0.request("PUT", f"/{bkt}")[0], 200, "Create streaming bucket")
    ver_xml = b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>'
    assert_eq(c0.request("PUT", f"/{bkt}", query="versioning", body=ver_xml)[0], 200, "Enable versioning on streaming bucket")

    # 9a. Multi-chunk streaming PUT (>1 MiB across 5 chunks at 256 KiB), GET, cross-chunk Range & multi-range
    big = bytes(((i * 131 + 17) & 0xFF) for i in range(1_150_000))
    st, h_put, _ = c_alt.request("PUT", f"/{bkt}/stream/big.bin", body=big, headers={"Content-Type": "application/octet-stream"})
    assert_eq(st, 200, "Streaming multi-chunk PutObject via follower")
    want_etag = f'"{hashlib.md5(big).hexdigest()}"'
    assert_eq(h_put.get("etag"), want_etag, "Streaming PutObject ETag exact")

    st, h_hd, _ = c0.request("HEAD", f"/{bkt}/stream/big.bin")
    assert_eq(st, 200, "Streaming HeadObject")
    assert_eq(h_hd.get("content-length"), str(len(big)), "Streaming HeadObject Content-Length")

    st, _, got_big = c0.request("GET", f"/{bkt}/stream/big.bin")
    assert_eq(st, 200, "Streaming GetObject")
    assert_eq(len(got_big), len(big), "Streaming GetObject length")
    assert got_big == big, "Streaming GetObject payload mismatch"

    st, h_rng, got_rng = c_alt.request("GET", f"/{bkt}/stream/big.bin", headers={"Range": "bytes=200000-600123"})
    assert_eq(st, 206, "Streaming cross-chunk Range -> 206")
    assert got_rng == big[200000:600124], "Streaming cross-chunk Range payload mismatch"

    st, h_mr, got_mr = c0.request("GET", f"/{bkt}/stream/big.bin", headers={"Range": "bytes=100-4095, 260000-270000, 800000-804095"})
    assert_eq(st, 206, "Streaming cross-chunk multi-range -> 206")
    assert "multipart/byteranges" in h_mr.get("content-type", "").lower(), "Streaming multi-range content-type"
    assert big[100:4096] in got_mr and big[260000:270001] in got_mr and big[800000:804096] in got_mr, "Streaming multi-range slices exact"

    # 9b. Multi-chunk streaming UploadPart + CompleteMultipartUpload
    st, _, b_init = c0.request("POST", f"/{bkt}/stream/mpu.bin", query="uploads=")
    assert_eq(st, 200, "Streaming MPU init")
    uid = parse_xml(b_init).findtext("s3:UploadId", namespaces=NS)
    p1 = bytes(((i * 73 + 5) & 0xFF) for i in range(320_000))
    p2 = bytes(((i * 97 + 11) & 0xFF) for i in range(310_000))
    st, hp1, _ = c_alt.request("PUT", f"/{bkt}/stream/mpu.bin", query=f"partNumber=1&uploadId={uid}", body=p1)
    assert_eq(st, 200, "Streaming UploadPart 1 via follower")
    st, hp2, _ = c0.request("PUT", f"/{bkt}/stream/mpu.bin", query=f"partNumber=2&uploadId={uid}", body=p2)
    assert_eq(st, 200, "Streaming UploadPart 2")
    comp_xml = (
        f"<CompleteMultipartUpload>"
        f"<Part><PartNumber>1</PartNumber><ETag>{hp1['etag']}</ETag></Part>"
        f"<Part><PartNumber>2</PartNumber><ETag>{hp2['etag']}</ETag></Part>"
        f"</CompleteMultipartUpload>"
    ).encode()
    st, _, _ = c_alt.request("POST", f"/{bkt}/stream/mpu.bin", query=f"uploadId={uid}", body=comp_xml)
    assert_eq(st, 200, "Streaming CompleteMultipartUpload")
    st, _, got_mpu = c0.request("GET", f"/{bkt}/stream/mpu.bin")
    assert_eq(st, 200, "GET streaming chunked MPU")
    assert got_mpu == p1 + p2, "Streaming chunked MPU bytes exact"

    # 9c. Drive pool /_admin/drives fault isolation & recovery
    st, _, b_drv = c0.request("GET", "/_admin/drives")
    assert_eq(st, 200, "GET /_admin/drives")
    drv_info = json.loads(b_drv.decode("utf-8"))
    expect_drives = int(os.environ.get("SANGUINE_EXPECT_DRIVES", "0"))
    assert drv_info["drives_total"] >= 1 and drv_info["drives_healthy"] >= 1, f"Unexpected drives payload: {drv_info}"
    if expect_drives >= 2:
        assert drv_info["drives_total"] >= expect_drives and drv_info["drives_healthy"] >= expect_drives, (
            f"Expected at least {expect_drives} healthy drives (SANGUINE_EXPECT_DRIVES={expect_drives}), got: {drv_info}"
        )
    if drv_info["drives_total"] >= 2 and drv_info["drives_healthy"] >= 2:
        st, _, _ = c0.request("POST", "/_admin/drives", body=b'{"action":"offline","drive_index":1,"reason":"e2e-test"}', headers={"Content-Type": "application/json"})
        assert_eq(st, 200, "POST /_admin/drives offline drive 1")
        st, _, b_deg = c0.request("GET", "/_admin/drives")
        assert_eq(st, 200, "GET /_admin/drives degraded")
        deg = json.loads(b_deg.decode("utf-8"))
        assert deg["drives_offline"] >= 1 and deg["drives_healthy"] >= 1, f"Expected degraded drive: {deg}"
        deg_payload = b"drive-degraded-write-payload-" * 200
        assert_eq(c0.request("PUT", f"/{bkt}/drives/degraded.bin", body=deg_payload)[0], 200, "PUT while drive 1 offline")
        st, _, got_deg = c_alt.request("GET", f"/{bkt}/drives/degraded.bin")
        assert_eq(st, 200, "GET while drive 1 offline")
        assert_eq(got_deg, deg_payload, "Degraded drive payload exact")
        assert_eq(c0.request("POST", "/_admin/drives", body=b'{"action":"online","drive_index":1}', headers={"Content-Type": "application/json"})[0], 200, "POST /_admin/drives online drive 1")
        assert_eq(c0.request("POST", "/_admin/drives", body=b'{"action":"probe"}', headers={"Content-Type": "application/json"})[0], 200, "POST /_admin/drives probe")
        st, _, b_rec = c0.request("GET", "/_admin/drives")
        assert_eq(st, 200, "GET /_admin/drives after probe")
        rec = json.loads(b_rec.decode("utf-8"))
        assert rec["drives_offline"] == 0 and rec["drives_healthy"] == drv_info["drives_total"], (
            f"Expected all drives healthy after online+probe, got: {rec}"
        )

    # 9d. On-disk DiskMetaStore paginated ListObjectsV2 (with delimiter) & ListObjectVersions across snapshot burst
    for i in range(12):
        assert_eq(c0.request("PUT", f"/{bkt}/kv/a/k-{i:02d}", body=b"a")[0], 200, "KV seed a")
        assert_eq(c0.request("PUT", f"/{bkt}/kv/b/k-{i:02d}", body=b"b")[0], 200, "KV seed b")
    for i in range(4):
        assert_eq(c_alt.request("PUT", f"/{bkt}/kv/root-{i:02d}", body=b"r1")[0], 200, "KV seed root")
    assert_eq(c0.request("PUT", f"/{bkt}/kv/root-00", body=b"r2")[0], 200, "KV extra version")
    assert_eq(c_alt.request("DELETE", f"/{bkt}/kv/root-01")[0], 204, "KV delete marker")

    got_cps: list[str] = []
    got_keys: list[str] = []
    tok = ""
    for _ in range(10):
        q = "list-type=2&prefix=kv/&delimiter=/&max-keys=2"
        if tok:
            q += f"&continuation-token={urllib.parse.quote(tok, safe='')}"
        st, _, bx = c_alt.request("GET", f"/{bkt}", query=q)
        assert_eq(st, 200, "KV paginated ListObjectsV2")
        doc = parse_xml(bx)
        got_cps.extend(el.text for el in doc.findall("s3:CommonPrefixes/s3:Prefix", NS))
        got_keys.extend(el.text for el in doc.findall("s3:Contents/s3:Key", NS))
        if doc.findtext("s3:IsTruncated", namespaces=NS) != "true":
            break
        tok = doc.findtext("s3:NextContinuationToken", namespaces=NS) or ""
    assert_eq(got_cps, ["kv/a/", "kv/b/"], "KV delimited CommonPrefixes exact")
    assert_eq(got_keys, ["kv/root-00", "kv/root-02", "kv/root-03"], "KV paginated root keys exact")

    v_cnt = 0
    dm_cnt = 0
    km = ""
    vm = ""
    for _ in range(10):
        q = "versions=&prefix=kv/root-&max-keys=2"
        if km:
            q += f"&key-marker={urllib.parse.quote(km, safe='')}"
        if vm:
            q += f"&version-id-marker={urllib.parse.quote(vm, safe='')}"
        st, _, bx = c0.request("GET", f"/{bkt}", query=q)
        assert_eq(st, 200, "KV paginated ListObjectVersions")
        doc = parse_xml(bx)
        v_cnt += len(doc.findall("s3:Version", NS))
        dm_cnt += len(doc.findall("s3:DeleteMarker", NS))
        if doc.findtext("s3:IsTruncated", namespaces=NS) != "true":
            break
        km = doc.findtext("s3:NextKeyMarker", namespaces=NS) or ""
        vm = doc.findtext("s3:NextVersionIdMarker", namespaces=NS) or ""
    assert_eq(v_cnt, 5, "KV paginated version count exact")
    assert_eq(dm_cnt, 1, "KV paginated delete marker count exact")

    purge_versioned_bucket(c0, bkt)


def discover_roles(clients: list[S3Client]) -> tuple[S3Client, S3Client, list[S3Client]]:
    """Query /healthz on every endpoint to verify cluster health and real leader/follower roles."""
    if len(clients) == 1:
        st, _, _ = clients[0].request("GET", "/healthz", sign=False)
        assert_eq(st, 200, f"GET /healthz on {clients[0].host_port}")
        return clients[0], clients[0], []

    leader: S3Client | None = None
    followers: list[S3Client] = []
    leader_ids: set[int] = set()
    for cli in clients:
        st, _, body = cli.request("GET", "/healthz", sign=False)
        assert_eq(st, 200, f"GET /healthz on {cli.host_port}")
        info = json.loads(body.decode("utf-8"))
        assert_eq(info.get("status"), "ok", f"/healthz status on {cli.host_port}")
        lid = info.get("leader_id")
        assert lid is not None and lid > 0, f"No leader_id on {cli.host_port}: {info}"
        leader_ids.add(int(lid))
        if (info.get("role") or "").lower() == "leader":
            leader = cli
        else:
            followers.append(cli)

    assert len(leader_ids) == 1, f"Nodes disagree on leader_id: {leader_ids}"
    assert leader is not None, "Expected one leader among provided endpoints"
    assert len(followers) >= 1, "Expected at least one follower among provided endpoints"
    return leader, followers[0], followers[1:]


def verify_extra_followers(leader: S3Client, extra_followers: list[S3Client]) -> None:
    if not extra_followers:
        return
    bkt = f"compat-allnodes-{int(time.time())}"
    assert_eq(leader.request("PUT", f"/{bkt}")[0], 200, "Create all-nodes bucket")
    for idx, follower in enumerate(extra_followers, start=2):
        key = f"node-check-{idx}.txt"
        payload = f"written-via-extra-follower-{idx}".encode("utf-8")
        assert_eq(follower.request("PUT", f"/{bkt}/{key}", body=payload)[0], 200, f"PUT via follower {follower.host_port}")
        st, _, got = leader.request("GET", f"/{bkt}/{key}")
        assert_eq(st, 200, "GET extra follower object on leader")
        assert_eq(got, payload, "Extra follower write visible on leader")
        st, _, got_f = follower.request("GET", f"/{bkt}/{key}")
        assert_eq(st, 200, f"GET extra follower object on {follower.host_port}")
        assert_eq(got_f, payload, "Extra follower readback exact")
        assert_eq(follower.request("DELETE", f"/{bkt}/{key}")[0], 204, f"DELETE via follower {follower.host_port}")
    assert_eq(leader.request("DELETE", f"/{bkt}")[0], 204, "Cleanup all-nodes bucket")


def run_all(endpoints: list[str], ak: str, sk: str) -> None:
    clients = [S3Client(ep, ak, sk) for ep in endpoints]
    c0, c_alt, extra_followers = discover_roles(clients)
    verify_extra_followers(c0, extra_followers)
    test_core_buckets_and_sigv4(c0, c_alt)
    test_versioning_and_tagging(c0, c_alt)
    test_lifecycle(c0, c_alt)
    test_metadata_and_upload_part_copy(c0, c_alt)
    test_checksums_and_attributes(c0, c_alt)
    test_multi_tenant_auth_policy_acl_tagging(c0, c_alt)
    test_object_lock_and_notifications(c0, c_alt)
    test_browser_compat(c0, c_alt, ak, sk)
    test_streaming_drives_kv(c0, c_alt)
    print("PASS: s3_conformance.py")


if __name__ == "__main__":
    eps = os.environ.get("SANGUINE_ENDPOINTS", "http://127.0.0.1:19001,http://127.0.0.1:19002").split(",")
    ak = os.environ.get("SANGUINE_ACCESS_KEY", "sanguine-dev")
    sk = os.environ.get("SANGUINE_SECRET_KEY", "sanguine-dev-secret")
    run_all([e.strip() for e in eps if e.strip()], ak, sk)
