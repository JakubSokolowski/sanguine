#!/usr/bin/env python3
"""Minimal stdlib-only AWS SigV4 + HTTP/1.1 keep-alive S3 client & stats helpers for benchmarks."""

from __future__ import annotations

import datetime
import hashlib
import hmac
import http.client
import math
import urllib.parse
from typing import Any


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def sign_sigv4(
    method: str,
    host: str,
    path: str,
    query: str,
    headers: dict[str, str],
    payload: bytes,
    access_key: str,
    secret_key: str,
    region: str = "us-east-1",
    service: str = "s3",
    unsigned_payload: bool = False,
) -> dict[str, str]:
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")

    payload_hash = "UNSIGNED-PAYLOAD" if unsigned_payload else hashlib.sha256(payload).hexdigest()

    hdrs: dict[str, str] = {k.lower(): v.strip() for k, v in headers.items()}
    hdrs["host"] = host
    hdrs["x-amz-date"] = amz_date
    hdrs["x-amz-content-sha256"] = payload_hash

    signed_keys = sorted(hdrs.keys())
    canonical_headers = "".join(f"{k}:{hdrs[k]}\n" for k in signed_keys)
    signed_headers = ";".join(signed_keys)

    if query:
        pairs = urllib.parse.parse_qsl(query, keep_blank_values=True)
        pairs.sort(key=lambda kv: (kv[0], kv[1]))
        canonical_query = "&".join(
            f"{urllib.parse.quote(k, safe='-_.~')}={urllib.parse.quote(v, safe='-_.~')}"
            for k, v in pairs
        )
    else:
        canonical_query = ""

    canonical_uri = urllib.parse.quote(path, safe="/-_.~")
    canonical_request = "\n".join(
        [method, canonical_uri, canonical_query, canonical_headers, signed_headers, payload_hash]
    )

    credential_scope = f"{date_stamp}/{region}/{service}/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )

    k_date = _hmac_sha256(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, service)
    k_signing = _hmac_sha256(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    out = dict(headers)
    out["Host"] = host
    out["x-amz-date"] = amz_date
    out["x-amz-content-sha256"] = payload_hash
    out["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    return out


class KeepAliveS3Client:
    """Thread-local HTTP/1.1 keep-alive S3 client with automatic reconnect."""

    def __init__(
        self,
        host: str,
        access_key: str = "benchadmin",
        secret_key: str = "benchsecret",
        timeout: float = 15.0,
        unsigned_payload: bool = True,
    ):
        self.host = host
        self.access_key = access_key
        self.secret_key = secret_key
        self.timeout = timeout
        self.unsigned_payload = unsigned_payload
        self._conn: http.client.HTTPConnection | None = None

    def _get_conn(self) -> http.client.HTTPConnection:
        if self._conn is None:
            self._conn = http.client.HTTPConnection(self.host, timeout=self.timeout)
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def request(
        self,
        method: str,
        path: str,
        query: str = "",
        body: bytes = b"",
        headers: dict[str, str] | None = None,
        retry_broken_pipe: bool = True,
    ) -> tuple[int, dict[str, str], bytes]:
        hdrs = dict(headers or {})
        hdrs["Content-Length"] = str(len(body))
        signed = sign_sigv4(
            method=method,
            host=self.host,
            path=path,
            query=query,
            headers=hdrs,
            payload=body,
            access_key=self.access_key,
            secret_key=self.secret_key,
            unsigned_payload=self.unsigned_payload,
        )
        target = f"{path}?{query}" if query else path

        attempts = 2 if retry_broken_pipe else 1
        last_exc: Exception | None = None
        for attempt in range(attempts):
            conn = self._get_conn()
            try:
                conn.request(method, target, body=body if body else None, headers=signed)
                resp = conn.getresponse()
                data = resp.read()
                resp_hdrs = {k.lower(): v for k, v in resp.getheaders()}
                if resp_hdrs.get("connection", "").lower() == "close":
                    self.close()
                return (resp.status, resp_hdrs, data)
            except (
                http.client.RemoteDisconnected,
                http.client.CannotSendRequest,
                http.client.ResponseNotReady,
                BrokenPipeError,
                ConnectionResetError,
            ) as exc:
                last_exc = exc
                self.close()
                if attempt + 1 >= attempts:
                    raise
            except Exception:
                self.close()
                raise
        raise RuntimeError(f"request failed: {last_exc}")

    def create_bucket(self, bucket: str) -> int:
        st, _, _ = self.request("PUT", f"/{bucket}")
        return st

    def put_object(
        self,
        bucket: str,
        key: str,
        body: bytes,
        extra_headers: dict[str, str] | None = None,
        retry_broken_pipe: bool = False,
    ) -> tuple[int, dict[str, str], bytes]:
        return self.request(
            "PUT",
            f"/{bucket}/{key}",
            body=body,
            headers=extra_headers,
            retry_broken_pipe=retry_broken_pipe,
        )

    def get_object(
        self, bucket: str, key: str, extra_headers: dict[str, str] | None = None
    ) -> tuple[int, dict[str, str], bytes]:
        return self.request("GET", f"/{bucket}/{key}", headers=extra_headers)

    def head_object(self, bucket: str, key: str) -> tuple[int, dict[str, str]]:
        st, hdrs, _ = self.request("HEAD", f"/{bucket}/{key}")
        return (st, hdrs)

    def delete_object(self, bucket: str, key: str) -> int:
        st, _, _ = self.request("DELETE", f"/{bucket}/{key}", retry_broken_pipe=False)
        return st

    def list_objects_v2(
        self,
        bucket: str,
        prefix: str = "",
        delimiter: str = "",
        max_keys: int = 1000,
        continuation_token: str = "",
    ) -> tuple[int, bytes]:
        params = [("list-type", "2"), ("max-keys", str(max_keys))]
        if prefix:
            params.append(("prefix", prefix))
        if delimiter:
            params.append(("delimiter", delimiter))
        if continuation_token:
            params.append(("continuation-token", continuation_token))
        query = urllib.parse.urlencode(params)
        st, _, data = self.request("GET", f"/{bucket}", query=query)
        return (st, data)


def summarize_latencies_ms(samples_ms: list[float]) -> dict[str, Any]:
    if not samples_ms:
        return {
            "count": 0,
            "avg_ms": None,
            "p50_ms": None,
            "p90_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "p999_ms": None,
            "max_ms": None,
        }
    s = sorted(samples_ms)
    n = len(s)

    def pct(p: float) -> float:
        idx = min(n - 1, max(0, int(math.ceil((p / 100.0) * n)) - 1))
        return round(s[idx], 3)

    return {
        "count": n,
        "avg_ms": round(sum(s) / n, 3),
        "p50_ms": pct(50.0),
        "p90_ms": pct(90.0),
        "p95_ms": pct(95.0),
        "p99_ms": pct(99.0),
        "p999_ms": pct(99.9),
        "max_ms": round(s[-1], 3),
    }


def parse_prometheus_metrics(text: str) -> dict[str, float]:
    out: dict[str, float] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) >= 2:
            try:
                out[parts[0]] = float(parts[1])
            except ValueError:
                pass
    return out
