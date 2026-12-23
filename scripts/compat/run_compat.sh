#!/usr/bin/env bash
set -euo pipefail

# Reproducible real-world S3 compatibility verification harness for Sanguine:
#   1. Spawns a local 3-node Sanguine cluster in 2+1 EC mode (or targets SANGUINE_ENDPOINT)
#   2. Runs Python S3 conformance suite (Ceph s3-tests-style wire/XML/header checks)
#   3. Runs real `aws` CLI v2 (`aws s3` + `aws s3api` versioning, tagging, lifecycle, presign, >5 MiB multipart)
#   4. Runs real `rclone` (local binary or `rclone/rclone` Docker container: copy, sync, check, server-side copy, >5 MiB multipart, purge)

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
SANGUINE_BIN="${SANGUINE_BIN:-/tmp/sanguine}"
AK="${SANGUINE_ACCESS_KEY:-sanguine-dev}"
SK="${SANGUINE_SECRET_KEY:-sanguine-dev-secret}"
RUN_ID="$(date +%s)-$$"

PIDS=()
TMPDIR_WORK="$(mktemp -d /tmp/sanguine-compat.XXXXXX)"

cleanup() {
  local rc=$?
  for pid in "${PIDS[@]:-}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  for pid in "${PIDS[@]:-}"; do
    wait "$pid" 2>/dev/null || true
  done
  rm -rf "$TMPDIR_WORK"
  exit "$rc"
}
trap cleanup EXIT

if [[ -z "${SANGUINE_ENDPOINT:-}" ]]; then
  if [[ ! -x "$SANGUINE_BIN" ]]; then
    echo "==> Building sanguine server binary -> $SANGUINE_BIN"
    (cd "$ROOT_DIR" && BLOOD_CPU=generic blood build sanguine_server.main -o "$SANGUINE_BIN")
  fi

  PORT1=19101
  PORT2=19102
  PORT3=19103
  mkdir -p "$TMPDIR_WORK/n1" "$TMPDIR_WORK/n2" "$TMPDIR_WORK/n3"

  echo "==> Starting local 3-node Sanguine EC (2+1) cluster on ports $PORT1, $PORT2, $PORT3..."
  common_env=(
    SANGUINE_ACCESS_KEY="$AK"
    SANGUINE_SECRET_KEY="$SK"
    SANGUINE_AUTH_MODE="sigv4"
    SANGUINE_STORAGE_MODE="ec"
    SANGUINE_EC_DATA_SHARDS="2"
    SANGUINE_EC_PARITY_SHARDS="1"
    SANGUINE_SNAPSHOT_THRESHOLD="32"
    SANGUINE_GC_INTERVAL_MS="300"
    SANGUINE_GC_GRACE_MS="1000"
    SANGUINE_REPAIR_INTERVAL_MS="300"
    SANGUINE_LIFECYCLE_DAY_MS="1000"
  )

  env "${common_env[@]}" NODE_ID="sanguine-1" PORT="$PORT1" \
    PEERS="sanguine-2@127.0.0.1:$PORT2,sanguine-3@127.0.0.1:$PORT3" \
    DATA_DIR="$TMPDIR_WORK/n1" "$SANGUINE_BIN" >"$TMPDIR_WORK/n1.log" 2>&1 &
  PIDS+=($!)

  env "${common_env[@]}" NODE_ID="sanguine-2" PORT="$PORT2" \
    PEERS="sanguine-1@127.0.0.1:$PORT1,sanguine-3@127.0.0.1:$PORT3" \
    DATA_DIR="$TMPDIR_WORK/n2" "$SANGUINE_BIN" >"$TMPDIR_WORK/n2.log" 2>&1 &
  PIDS+=($!)

  env "${common_env[@]}" NODE_ID="sanguine-3" PORT="$PORT3" \
    PEERS="sanguine-1@127.0.0.1:$PORT1,sanguine-2@127.0.0.1:$PORT2" \
    DATA_DIR="$TMPDIR_WORK/n3" "$SANGUINE_BIN" >"$TMPDIR_WORK/n3.log" 2>&1 &
  PIDS+=($!)

  SANGUINE_ENDPOINT="http://127.0.0.1:$PORT1"
  SANGUINE_ENDPOINTS="http://127.0.0.1:$PORT1,http://127.0.0.1:$PORT2,http://127.0.0.1:$PORT3"

  echo "==> Waiting for Raft leader election..."
  READY=0
  for _ in $(seq 1 80); do
    if curl -fsS "http://127.0.0.1:$PORT1/healthz" 2>/dev/null | grep -q '"leader_id":[1-3]'; then
      READY=1
      break
    fi
    sleep 0.15
  done
  if [[ "$READY" != "1" ]]; then
    echo "ERROR: Sanguine cluster failed to elect a leader" >&2
    cat "$TMPDIR_WORK/n1.log" "$TMPDIR_WORK/n2.log" "$TMPDIR_WORK/n3.log" >&2 || true
    exit 1
  fi
else
  SANGUINE_ENDPOINTS="${SANGUINE_ENDPOINTS:-$SANGUINE_ENDPOINT}"
fi

echo "==> [1/3] Running S3 Conformance Suite (s3_conformance.py)..."
SANGUINE_ENDPOINTS="$SANGUINE_ENDPOINTS" SANGUINE_ACCESS_KEY="$AK" SANGUINE_SECRET_KEY="$SK" \
  python3 "$ROOT_DIR/scripts/compat/s3_conformance.py"

echo "==> [2/3] Running AWS CLI v2 compatibility suite..."
if command -v aws >/dev/null 2>&1; then
  export AWS_ACCESS_KEY_ID="$AK"
  export AWS_SECRET_ACCESS_KEY="$SK"
  export AWS_DEFAULT_REGION="us-east-1"
  export AWS_EC2_METADATA_DISABLED="true"
  # Force AWS CLI multipart threshold/chunksize = 5MB so 6 MiB server-side `s3 cp` exercises real UploadPartCopy!
  cat > "$TMPDIR_WORK/aws-config" <<'EOF'
[default]
s3 =
    multipart_threshold = 5MB
    multipart_chunksize = 5MB
EOF
  export AWS_CONFIG_FILE="$TMPDIR_WORK/aws-config"

  AWS_BKT="aws-compat-${RUN_ID}"
  mkdir -p "$TMPDIR_WORK/aws-src/sub" "$TMPDIR_WORK/aws-dst"
  printf "hello from aws cli\n" > "$TMPDIR_WORK/aws-src/hello.txt"
  printf "nested file\n" > "$TMPDIR_WORK/aws-src/sub/nested.txt"
  # 6 MiB payload to force real AWS CLI multipart upload & UploadPartCopy (>5 MiB)
  dd if=/dev/urandom of="$TMPDIR_WORK/aws-big.bin" bs=1048576 count=6 2>/dev/null

  aws --endpoint-url "$SANGUINE_ENDPOINT" s3 mb "s3://$AWS_BKT"
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3 cp "$TMPDIR_WORK/aws-src/hello.txt" "s3://$AWS_BKT/hello.txt"
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3 cp "$TMPDIR_WORK/aws-big.bin" "s3://$AWS_BKT/big.bin"
  # M7: >5 MiB server-side copy via UploadPartCopy!
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3 cp "s3://$AWS_BKT/big.bin" "s3://$AWS_BKT/big-copy.bin"
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3 cp "s3://$AWS_BKT/big-copy.bin" "$TMPDIR_WORK/aws-big-dl.bin"
  cmp -s "$TMPDIR_WORK/aws-big.bin" "$TMPDIR_WORK/aws-big-dl.bin"

  # M7: get-object --part-number 1 on 6 MiB multipart object (2 parts: 5 MiB + 1 MiB)
  PART1_JSON="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api get-object \
    --bucket "$AWS_BKT" --key big.bin --part-number 1 "$TMPDIR_WORK/aws-big-p1.bin")"
  echo "$PART1_JSON" | grep -q '"PartsCount": 2'
  dd if="$TMPDIR_WORK/aws-big.bin" of="$TMPDIR_WORK/aws-big-p1-want.bin" bs=1048576 count=5 2>/dev/null
  cmp -s "$TMPDIR_WORK/aws-big-p1.bin" "$TMPDIR_WORK/aws-big-p1-want.bin"

  # M7: Custom user metadata (x-amz-meta-*), standard HTTP headers, CopyObject REPLACE,
  #     encoding-type=url + fetch-owner, and response-content-disposition override!
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api put-object \
    --bucket "$AWS_BKT" --key "meta/hello world+1.txt" --body "$TMPDIR_WORK/aws-src/hello.txt" \
    --content-type "text/plain" --cache-control "max-age=600" \
    --content-disposition 'inline; filename="orig.txt"' \
    --metadata "author=sanguine,stage=m7" >/dev/null
  META_HEAD="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api head-object \
    --bucket "$AWS_BKT" --key "meta/hello world+1.txt")"
  echo "$META_HEAD" | grep -q '"author": "sanguine"'
  echo "$META_HEAD" | grep -q '"CacheControl": "max-age=600"'

  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api copy-object \
    --bucket "$AWS_BKT" --key "meta/replaced.txt" \
    --copy-source "$AWS_BKT/meta/hello world+1.txt" \
    --metadata-directive REPLACE --content-type "application/json" \
    --cache-control "no-cache" --metadata "author=replaced" >/dev/null
  REPL_HEAD="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api head-object \
    --bucket "$AWS_BKT" --key "meta/replaced.txt")"
  echo "$REPL_HEAD" | grep -q '"author": "replaced"'
  echo "$REPL_HEAD" | grep -q '"CacheControl": "no-cache"'

  LIST_URL="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api list-objects-v2 \
    --no-paginate --bucket "$AWS_BKT" --prefix "meta/" --encoding-type url --fetch-owner)"
  echo "$LIST_URL" | grep -q '"EncodingType": "url"'
  echo "$LIST_URL" | grep -q 'meta/hello%20world%2B1.txt'
  echo "$LIST_URL" | grep -q '"Owner"'

  OV_GET="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api get-object \
    --bucket "$AWS_BKT" --key "meta/hello world+1.txt" \
    --response-content-disposition 'attachment; filename="custom.txt"' \
    "$TMPDIR_WORK/aws-ov.txt")"
  echo "$OV_GET" | grep -q 'custom.txt'

  # M8: End-to-end flexible checksums (CRC32C, SHA256), HeadObject --checksum-mode ENABLED,
  #     multipart composite checksums, GetObjectAttributes & BadDigest rejection!
  printf "123456789" > "$TMPDIR_WORK/ck9.txt"
  PUT_CRC32C="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api put-object \
    --bucket "$AWS_BKT" --key "ck/crc32c.txt" --body "$TMPDIR_WORK/ck9.txt" \
    --checksum-algorithm CRC32C)"
  echo "$PUT_CRC32C" | grep -q '"ChecksumCRC32C": "4waSgw=="'

  HEAD_CRC32C="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api head-object \
    --bucket "$AWS_BKT" --key "ck/crc32c.txt" --checksum-mode ENABLED)"
  echo "$HEAD_CRC32C" | grep -q '"ChecksumCRC32C": "4waSgw=="'

  PUT_SHA256="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api put-object \
    --bucket "$AWS_BKT" --key "ck/sha256.txt" --body "$TMPDIR_WORK/ck9.txt" \
    --checksum-algorithm SHA256)"
  echo "$PUT_SHA256" | grep -q '"ChecksumSHA256":'

  ATTR_SINGLE="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api get-object-attributes \
    --bucket "$AWS_BKT" --key "ck/crc32c.txt" \
    --object-attributes ETag Checksum StorageClass ObjectSize)"
  echo "$ATTR_SINGLE" | grep -q '"ChecksumCRC32C": "4waSgw=="'
  echo "$ATTR_SINGLE" | grep -q '"ObjectSize": 9'
  echo "$ATTR_SINGLE" | grep -q '"StorageClass": "STANDARD"'

  # Bad checksum mismatch MUST fail with BadDigest
  if aws --endpoint-url "$SANGUINE_ENDPOINT" s3api put-object \
      --bucket "$AWS_BKT" --key "ck/bad.txt" --body "$TMPDIR_WORK/ck9.txt" \
      --checksum-crc32-c "AAAAAA==" >/dev/null 2>"$TMPDIR_WORK/baddigest.err"; then
    echo "ERROR: Expected BadDigest error on mismatched checksum!" >&2
    exit 1
  fi
  grep -q "BadDigest" "$TMPDIR_WORK/baddigest.err"

  # Multipart upload with CRC32C composite checksum + GetObjectAttributes ObjectParts!
  CK_UID="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api create-multipart-upload \
    --bucket "$AWS_BKT" --key "ck/mpu-crc32c.bin" --checksum-algorithm CRC32C \
    --query UploadId --output text)"
  P1_JSON="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api upload-part \
    --bucket "$AWS_BKT" --key "ck/mpu-crc32c.bin" --upload-id "$CK_UID" --part-number 1 \
    --body "$TMPDIR_WORK/ck9.txt" --checksum-algorithm CRC32C)"
  P2_JSON="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api upload-part \
    --bucket "$AWS_BKT" --key "ck/mpu-crc32c.bin" --upload-id "$CK_UID" --part-number 2 \
    --body "$TMPDIR_WORK/aws-src/hello.txt" --checksum-algorithm CRC32C)"
  PARTS_JSON="$(python3 - "$P1_JSON" "$P2_JSON" <<'PY'
import json, sys
p1, p2 = json.loads(sys.argv[1]), json.loads(sys.argv[2])
print(json.dumps({"Parts": [
    {"PartNumber": 1, "ETag": p1["ETag"], "ChecksumCRC32C": p1["ChecksumCRC32C"]},
    {"PartNumber": 2, "ETag": p2["ETag"], "ChecksumCRC32C": p2["ChecksumCRC32C"]},
]}))
PY
  )"
  COMP_CK="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api complete-multipart-upload \
    --bucket "$AWS_BKT" --key "ck/mpu-crc32c.bin" --upload-id "$CK_UID" \
    --multipart-upload "$PARTS_JSON")"
  echo "$COMP_CK" | grep -q '"ChecksumCRC32C":'
  echo "$COMP_CK" | grep -q -- '-2"'

  ATTR_MPU="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api get-object-attributes \
    --bucket "$AWS_BKT" --key "ck/mpu-crc32c.bin" \
    --object-attributes ETag Checksum ObjectParts ObjectSize)"
  echo "$ATTR_MPU" | grep -q '"TotalPartsCount": 2'
  echo "$ATTR_MPU" | grep -q '"ChecksumType": "COMPOSITE"'
  echo "$ATTR_MPU" | grep -q '"ChecksumCRC32C": "4waSgw=="'

  aws --endpoint-url "$SANGUINE_ENDPOINT" s3 sync "$TMPDIR_WORK/aws-src" "s3://$AWS_BKT/synced"
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3 ls "s3://$AWS_BKT/" --recursive
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3 sync "s3://$AWS_BKT/synced" "$TMPDIR_WORK/aws-dst"
  cmp -s "$TMPDIR_WORK/aws-src/sub/nested.txt" "$TMPDIR_WORK/aws-dst/sub/nested.txt"

  # Presigned URL via aws s3 presign
  PRESIGN_URL="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3 presign "s3://$AWS_BKT/hello.txt" --expires-in 300)"
  curl -fsS "$PRESIGN_URL" | grep -qx "hello from aws cli"

  # s3api versioning + delete marker + restore + tagging + lifecycle
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api put-bucket-versioning \
    --bucket "$AWS_BKT" --versioning-configuration Status=Enabled
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api get-bucket-versioning \
    --bucket "$AWS_BKT" | grep -q '"Enabled"'

  V1_ID="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api put-object \
    --bucket "$AWS_BKT" --key ver.txt --body "$TMPDIR_WORK/aws-src/hello.txt" \
    --tagging "stage=v1&owner=sanguine" --query VersionId --output text)"
  printf "second version\n" > "$TMPDIR_WORK/v2.txt"
  V2_ID="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api put-object \
    --bucket "$AWS_BKT" --key ver.txt --body "$TMPDIR_WORK/v2.txt" \
    --query VersionId --output text)"
  test "$V1_ID" != "$V2_ID"

  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api get-object \
    --bucket "$AWS_BKT" --key ver.txt --version-id "$V1_ID" "$TMPDIR_WORK/ver-v1-dl.txt" >/dev/null
  cmp -s "$TMPDIR_WORK/aws-src/hello.txt" "$TMPDIR_WORK/ver-v1-dl.txt"

  # Tagging via s3api
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api get-object-tagging \
    --bucket "$AWS_BKT" --key ver.txt --version-id "$V1_ID" | grep -q '"stage"'
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api put-object-tagging \
    --bucket "$AWS_BKT" --key ver.txt --version-id "$V2_ID" \
    --tagging 'TagSet=[{Key=env,Value=prod}]'
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api get-object-tagging \
    --bucket "$AWS_BKT" --key ver.txt --version-id "$V2_ID" | grep -q '"prod"'

  # Delete marker + list-object-versions + restore
  DM_ID="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api delete-object \
    --bucket "$AWS_BKT" --key ver.txt --query VersionId --output text)"
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api list-object-versions \
    --bucket "$AWS_BKT" --prefix ver.txt | grep -q "$DM_ID"
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api delete-object \
    --bucket "$AWS_BKT" --key ver.txt --version-id "$DM_ID" >/dev/null
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api get-object \
    --bucket "$AWS_BKT" --key ver.txt "$TMPDIR_WORK/ver-restored.txt" >/dev/null
  cmp -s "$TMPDIR_WORK/v2.txt" "$TMPDIR_WORK/ver-restored.txt"

  # Lifecycle via s3api
  cat > "$TMPDIR_WORK/lifecycle.json" <<'EOF'
{
  "Rules": [
    {
      "ID": "expire-old-logs",
      "Status": "Enabled",
      "Filter": { "Prefix": "logs/" },
      "Expiration": { "Date": "2020-01-01T00:00:00Z" }
    }
  ]
}
EOF
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api put-bucket-lifecycle-configuration \
    --bucket "$AWS_BKT" --lifecycle-configuration "file://$TMPDIR_WORK/lifecycle.json"
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api get-bucket-lifecycle-configuration \
    --bucket "$AWS_BKT" | grep -q "expire-old-logs"
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api delete-bucket-lifecycle --bucket "$AWS_BKT"

  # M9: AWS CLI v2 Bucket CORS (`put-bucket-cors`, `get-bucket-cors`, `delete-bucket-cors`),
  #     curl OPTIONS preflight, browser-style `curl -F` SigV4 Presigned POST, multi-range & Expect: 100-continue!
  cat > "$TMPDIR_WORK/cors.json" <<'EOF'
{
  "CORSRules": [
    {
      "ID": "cli-cors-rule",
      "AllowedOrigins": ["https://*.example.com"],
      "AllowedMethods": ["GET", "PUT", "POST", "HEAD"],
      "AllowedHeaders": ["Content-Type", "x-amz-*"],
      "ExposeHeaders": ["ETag", "x-amz-request-id"],
      "MaxAgeSeconds": 3600
    }
  ]
}
EOF
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api put-bucket-cors \
    --bucket "$AWS_BKT" --cors-configuration "file://$TMPDIR_WORK/cors.json"
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api get-bucket-cors \
    --bucket "$AWS_BKT" | grep -q '"cli-cors-rule"'

  curl -fsSI -X OPTIONS "$SANGUINE_ENDPOINT/$AWS_BKT/hello.txt" \
    -H "Origin: https://app.example.com" \
    -H "Access-Control-Request-Method: POST" \
    -H "Access-Control-Request-Headers: Content-Type" \
    | tr -d '\r' > "$TMPDIR_WORK/cors-opt.hdrs"
  grep -qi '^Access-Control-Allow-Origin: https://app.example.com$' "$TMPDIR_WORK/cors-opt.hdrs"
  grep -qi '^Access-Control-Max-Age: 3600$' "$TMPDIR_WORK/cors-opt.hdrs"

  # Browser-style `curl -F` SigV4 Presigned POST upload (201 <PostResponse> + ${filename})
  printf "0123456789abcdefghijklmnopqrstuvwxyz" > "$TMPDIR_WORK/browser-upload.txt"
  POST_SIGNED="$(python3 - "$AWS_BKT" "$AK" "$SK" <<'PY'
import base64, datetime, hashlib, hmac, json, sys
bkt, ak, sk = sys.argv[1], sys.argv[2], sys.argv[3]
now = datetime.datetime.now(datetime.timezone.utc)
amz_date = now.strftime("%Y%m%dT%H%M%SZ")
ds = now.strftime("%Y%m%d")
cred = f"{ak}/{ds}/us-east-1/s3/aws4_request"
pol = {
    "expiration": "2035-01-01T00:00:00Z",
    "conditions": [
        {"bucket": bkt},
        ["starts-with", "$key", "curl-post/"],
        {"x-amz-algorithm": "AWS4-HMAC-SHA256"},
        {"x-amz-credential": cred},
        {"x-amz-date": amz_date},
        {"success_action_status": "201"},
        {"x-amz-meta-via": "curl-form"},
        ["content-length-range", 1, 1024],
    ],
}
pol_b64 = base64.b64encode(json.dumps(pol, separators=(",", ":")).encode()).decode()
def h(k, m): return hmac.new(k, m.encode(), hashlib.sha256).digest()
skey = h(h(h(h(("AWS4" + sk).encode(), ds), "us-east-1"), "s3"), "aws4_request")
sig = hmac.new(skey, pol_b64.encode(), hashlib.sha256).hexdigest()
print(amz_date, cred, pol_b64, sig)
PY
)"
  read -r POST_AMZ_DATE POST_CRED POST_POLICY POST_SIG <<< "$POST_SIGNED"
  CURL_POST_XML="$(curl -fsS -H "Origin: https://app.example.com" -H "Expect: 100-continue" \
    -F 'key=curl-post/${filename}' \
    -F "X-Amz-Algorithm=AWS4-HMAC-SHA256" \
    -F "X-Amz-Credential=$POST_CRED" \
    -F "X-Amz-Date=$POST_AMZ_DATE" \
    -F "Policy=$POST_POLICY" \
    -F "X-Amz-Signature=$POST_SIG" \
    -F "success_action_status=201" \
    -F "x-amz-meta-via=curl-form" \
    -F "file=@$TMPDIR_WORK/browser-upload.txt;filename=hello-form.txt" \
    "$SANGUINE_ENDPOINT/$AWS_BKT")"
  echo "$CURL_POST_XML" | grep -q "<Key>curl-post/hello-form.txt</Key>"

  # Multi-range curl check via presigned URL (`Range: bytes=0-4, 10-14, -3`)
  MR_PRESIGN="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3 presign "s3://$AWS_BKT/curl-post/hello-form.txt" --expires-in 300)"
  curl -fsS -D "$TMPDIR_WORK/mr.hdrs" -H "Range: bytes=0-4, 10-14, -3" "$MR_PRESIGN" > "$TMPDIR_WORK/mr.body"
  grep -qi '^Content-Type: multipart/byteranges; boundary=' "$TMPDIR_WORK/mr.hdrs"
  grep -q 'Content-Range: bytes 0-4/36' "$TMPDIR_WORK/mr.body"
  grep -q 'Content-Range: bytes 10-14/36' "$TMPDIR_WORK/mr.body"
  grep -q 'Content-Range: bytes 33-35/36' "$TMPDIR_WORK/mr.body"

  aws --endpoint-url "$SANGUINE_ENDPOINT" s3api delete-bucket-cors --bucket "$AWS_BKT"

  # Clean up aws-compat bucket (including all versions)
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3 rm "s3://$AWS_BKT" --recursive >/dev/null
  VERSIONS_JSON="$(aws --endpoint-url "$SANGUINE_ENDPOINT" s3api list-object-versions --bucket "$AWS_BKT" --output json)"
  python3 - "$VERSIONS_JSON" "$SANGUINE_ENDPOINT" "$AWS_BKT" "$AK" "$SK" <<'PY'
import json, subprocess, sys
data = json.loads(sys.argv[1])
ep, bkt = sys.argv[2], sys.argv[3]
objs = []
for v in data.get("Versions", []):
    objs.append({"Key": v["Key"], "VersionId": v["VersionId"]})
for d in data.get("DeleteMarkers", []):
    objs.append({"Key": d["Key"], "VersionId": d["VersionId"]})
if objs:
    subprocess.run(
        ["aws", "--endpoint-url", ep, "s3api", "delete-objects", "--bucket", bkt, "--delete", json.dumps({"Objects": objs})],
        check=True,
        stdout=subprocess.DEVNULL,
    )
PY
  aws --endpoint-url "$SANGUINE_ENDPOINT" s3 rb "s3://$AWS_BKT"
  echo "PASS: AWS CLI v2 compatibility suite"
else
  echo "SKIP: aws CLI not installed"
fi

echo "==> [3/3] Running rclone compatibility suite..."
RCLONE_BKT="rclone-compat-${RUN_ID}"
mkdir -p "$TMPDIR_WORK/rc-src/dir1" "$TMPDIR_WORK/rc-dst"
printf "rclone alpha\n" > "$TMPDIR_WORK/rc-src/alpha.txt"
printf "rclone nested\n" > "$TMPDIR_WORK/rc-src/dir1/beta.txt"
dd if=/dev/urandom of="$TMPDIR_WORK/rc-src/multipart-6m.bin" bs=1048576 count=6 2>/dev/null

run_rclone() {
  if command -v rclone >/dev/null 2>&1; then
    RCLONE_CONFIG_SANG_TYPE=s3 \
    RCLONE_CONFIG_SANG_PROVIDER=Other \
    RCLONE_CONFIG_SANG_ACCESS_KEY_ID="$AK" \
    RCLONE_CONFIG_SANG_SECRET_ACCESS_KEY="$SK" \
    RCLONE_CONFIG_SANG_ENDPOINT="$SANGUINE_ENDPOINT" \
    RCLONE_CONFIG_SANG_REGION=us-east-1 \
    RCLONE_CONFIG_SANG_FORCE_PATH_STYLE=true \
    RCLONE_CONFIG_SANG_UPLOAD_CUTOFF=5M \
    RCLONE_CONFIG_SANG_COPY_CUTOFF=5M \
    RCLONE_CONFIG_SANG_CHUNK_SIZE=5M \
      rclone "$@"
  else
    # Run official rclone container pointing at host loopback endpoint
    local docker_ep="${SANGUINE_ENDPOINT/127.0.0.1/host.docker.internal}"
    docker_ep="${docker_ep/localhost/host.docker.internal}"
    docker run --rm \
      -v "$TMPDIR_WORK:/work" \
      -e RCLONE_CONFIG_SANG_TYPE=s3 \
      -e RCLONE_CONFIG_SANG_PROVIDER=Other \
      -e RCLONE_CONFIG_SANG_ACCESS_KEY_ID="$AK" \
      -e RCLONE_CONFIG_SANG_SECRET_ACCESS_KEY="$SK" \
      -e RCLONE_CONFIG_SANG_ENDPOINT="$docker_ep" \
      -e RCLONE_CONFIG_SANG_REGION=us-east-1 \
      -e RCLONE_CONFIG_SANG_FORCE_PATH_STYLE=true \
      -e RCLONE_CONFIG_SANG_UPLOAD_CUTOFF=5M \
      -e RCLONE_CONFIG_SANG_COPY_CUTOFF=5M \
      -e RCLONE_CONFIG_SANG_CHUNK_SIZE=5M \
      rclone/rclone:latest "$@"
  fi
}

if command -v rclone >/dev/null 2>&1; then
  RC_SRC="$TMPDIR_WORK/rc-src"
  RC_DST="$TMPDIR_WORK/rc-dst"
  HAS_RCLONE=1
elif command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  RC_SRC="/work/rc-src"
  RC_DST="/work/rc-dst"
  HAS_RCLONE=1
else
  HAS_RCLONE=0
fi

if [[ "$HAS_RCLONE" == "1" ]]; then
  run_rclone mkdir "sang:$RCLONE_BKT"
  run_rclone lsd "sang:" | grep -q "$RCLONE_BKT"
  run_rclone copy "$RC_SRC" "sang:$RCLONE_BKT/tree"
  run_rclone ls "sang:$RCLONE_BKT/tree"
  # M7: rclone check MUST verify 100% of hashes (including 6 MiB multipart via x-amz-meta-md5chksum!)
  RC_CHECK_OUT="$(run_rclone check "$RC_SRC" "sang:$RCLONE_BKT/tree" -v 2>&1)"
  echo "$RC_CHECK_OUT"
  if echo "$RC_CHECK_OUT" | grep -q "hashes could not be checked"; then
    echo "ERROR: rclone check had unchecked multipart hashes!" >&2
    exit 1
  fi
  echo "$RC_CHECK_OUT" | grep -q "0 differences found"
  # Server-side CopyObject (<5 MiB) AND server-side UploadPartCopy (>5 MiB)!
  run_rclone copyto "sang:$RCLONE_BKT/tree/alpha.txt" "sang:$RCLONE_BKT/copied-alpha.txt"
  run_rclone copyto "sang:$RCLONE_BKT/tree/multipart-6m.bin" "sang:$RCLONE_BKT/copied-6m.bin"
  run_rclone copyto "sang:$RCLONE_BKT/copied-6m.bin" "$RC_DST/copied-6m.bin"
  cmp -s "$TMPDIR_WORK/rc-src/multipart-6m.bin" "$TMPDIR_WORK/rc-dst/copied-6m.bin"
  run_rclone sync "sang:$RCLONE_BKT/tree" "$RC_DST"
  cmp -s "$TMPDIR_WORK/rc-src/multipart-6m.bin" "$TMPDIR_WORK/rc-dst/multipart-6m.bin"
  run_rclone delete "sang:$RCLONE_BKT/copied-alpha.txt"
  run_rclone delete "sang:$RCLONE_BKT/copied-6m.bin"
  run_rclone purge "sang:$RCLONE_BKT"
  echo "PASS: rclone compatibility suite"
else
  echo "SKIP: neither rclone nor docker available"
fi

echo "==> ALL REAL-WORLD S3 COMPATIBILITY SUITES PASSED!"
