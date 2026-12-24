# Sanguine S3 Ecosystem Conformance Matrix

Sanguine verifies drop-in S3 compatibility across both built-in zero-dependency wire suites and third-party ecosystem tools using `scripts/compat/`.

## Running Suites

```sh
# Full stdlib wire conformance + AWS CLI v2 + rclone
./scripts/compat/run_compat.sh

# Third-party ecosystem runner (conformance, boto3, Ceph s3-tests, MinIO mint, restic, DuckDB, Litestream)
./scripts/compat/run_ecosystem_compat.sh --suite all

# Run an individual suite against a live endpoint
SANGUINE_ENDPOINT=http://127.0.0.1:9001 ./scripts/compat/run_ecosystem_compat.sh --suite duckdb
```

Set `STRICT_ECOSYSTEM=1` in CI environments where all third-party binaries are installed so skipped suites fail the run.

## Compatibility Coverage Matrix

| Suite / Tool | Runner | Verified S3 Surface |
| --- | --- | --- |
| `s3_conformance.py` | `./scripts/ci/smoke_e2e.sh` (CI) & `run_compat.sh` | Buckets, SigV4/Presigned/STS, Vhost, ListV1/V2/Versions (`encoding-type=url`, `fetch-owner`), Ranges & Multi-Range (`multipart/byteranges`), Conditional CAS & Conditional `DeleteObject` (`If-Match`/`x-amz-if-match-size`/`x-amz-if-match-last-modified-time`), `Expect: 100-continue`, Bucket CORS (`?cors` + `OPTIONS` preflight + live headers), Browser Presigned POST (`multipart/form-data` + SigV4 Policy), Multipart, `UploadPartCopy`, `partNumber`, Flexible Checksums (`CRC32`/`CRC32C`/`SHA1`/`SHA256`/`CRC64NVME`), `GetObjectAttributes`, Multi-Tenant Credentials, Bucket Policies, ACLs, Bucket/Object Tagging, Lifecycle, **Object Lock (WORM Compliance/Governance/LegalHold)**, **Bucket Event Notifications (`?notification` webhook delivery + idempotent retry)** |
| `aws` CLI v2 | `run_compat.sh` | `s3 mb/cp/sync/ls/rm/rb/presign`, >5 MiB multipart + `UploadPartCopy`, `s3api` metadata/checksums/versioning/tagging/lifecycle |
| `rclone` | `run_compat.sh` | `mkdir/lsd/copy/sync/check` (100% hash verification including >5 MiB multipart), server-side `copyto`, `purge` |
| `boto3` | `ecosystem_boto3_suite.py` | CRUD, Checksums, Multipart, Range, Bucket Policy/Tagging, Notifications, Object Lock WORM (`GOVERNANCE`/`COMPLIANCE`/`LegalHold`) |
| Ceph `s3-tests` | `run_ecosystem_compat.sh --suite ceph-s3-tests` | Filtered `s3tests_boto3/functional` suite (set `CEPH_S3_TESTS_DIR`) |
| MinIO `mint` | `run_ecosystem_compat.sh --suite mint` | `minio/mint` Docker container (`aws-sdk-go`) |
| `restic` | `run_ecosystem_compat.sh --suite restic` | Encrypted repository `init`, `backup`, `check --read-data`, `restore` byte-for-byte `diff` |
| `duckdb` | `run_ecosystem_compat.sh --suite duckdb` | `httpfs` Parquet `COPY ... TO 's3://...'` & `read_parquet('s3://...')` aggregation |
| `litestream` | `run_ecosystem_compat.sh --suite litestream` | SQLite WAL live replication to S3 & point-in-time `litestream restore` |
