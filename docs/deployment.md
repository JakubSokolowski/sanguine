# Sanguine Production Deployment Guide

This guide covers deploying Sanguine in **3-node (`2+1` Reed-Solomon)** and **6-node (`4+2` Reed-Solomon)** erasure-coded clusters, performing online dynamic membership changes via Raft §6 Joint Consensus, scraping Prometheus metrics & OpenTelemetry traces, and terminating external TLS with **Caddy** or **Envoy**.

> [!IMPORTANT]
> Blood's built-in `pkg/tls` is pre-alpha and unaudited. Always terminate external HTTPS/TLS at a battle-tested reverse proxy (such as Caddy or Envoy) in front of Sanguine, and keep internal node-to-node traffic on a private network (VPC / WireGuard / Tailscale).

---

## 1. Storage Modes & Cluster Sizing

Sanguine supports two content-addressed blob storage modes per node (configurable via environment variables; replicated and erasure-coded objects coexist transparently in the same cluster):

| Topology | Env Configuration | Storage Overhead | Fault Tolerance |
|---|---|---|---|
| **3-node EC** | `SANGUINE_STORAGE_MODE=ec`<br>`SANGUINE_EC_DATA_SHARDS=2`<br>`SANGUINE_EC_PARITY_SHARDS=1` | **1.5x** | Any 1 node/disk failure |
| **6-node EC (high efficiency)** | `SANGUINE_STORAGE_MODE=ec`<br>`SANGUINE_EC_DATA_SHARDS=4`<br>`SANGUINE_EC_PARITY_SHARDS=2` | **1.5x** | Any 2 shard losses; Raft tolerates `f=2` (quorum 4/6) |
| **3-node Replicated** | `SANGUINE_STORAGE_MODE=replicated` | **3.0x** (W=2 durable quorum) | Any 1 node/disk failure |

### Core Environment Variables

| Variable | Default | Purpose |
|---|---|---|
| `NODE_ID` | `sanguine-1` | Stable node name; trailing numeric suffix (or FNV-1a hash) derives Raft node ID |
| `PORT` | `9000` | HTTP listen port |
| `PEERS` | *(empty)* | Comma-separated peer endpoints (`sanguine-2:9000,sanguine-3:9000`) |
| `DATA_DIR` | `/data` | Durable storage root (`raft/` WAL + snapshots, `blobs/` content-addressed shards) |
| `DATA_DIRS` | *(falls back to `DATA_DIR`)* | Comma-separated local drive directories for multi-drive pack/blob pools |
| `SANGUINE_CHUNK_SIZE` | `4194304` | Streaming object chunk size in bytes |
| `SANGUINE_MAX_OBJECT_BYTES` | `5368709120` (5 GiB) | Maximum allowed single-object PUT size in bytes |
| `SANGUINE_RAFT_GROUPS` | `1` (single voter) or `min(voters, 3)` | Initial Multi-Raft shard group count |
| `SANGUINE_HTTP_WORKERS` | auto (`24` single-node / `28` multi-node; `4`–`8` under tight cgroups) | HTTP worker pool size |
| `SANGUINE_WAL_INLINE` | `1` | Inline small object payloads in Raft WAL before pack sync (`0` to disable) |
| `SANGUINE_ACCESS_KEY` / `SANGUINE_SECRET_KEY` | `sanguine-dev` / `sanguine-dev-secret` | SigV4 credentials (override with strong secrets in production!) |
| `SANGUINE_AUTH_MODE` | `sigv4` | `sigv4` (enforced on all S3 + admin endpoints) or `none` (dev only) |
| `SANGUINE_VHOST_DOMAINS` | *(empty)* | Comma-separated base domains for virtual-hosted-style routing (e.g., `s3.example.com`) |
| `SANGUINE_STORAGE_MODE` | `replicated` | `ec` (Reed-Solomon `GF(2^8)`) or `replicated` (`W=2` full blobs) |
| `SANGUINE_EC_DATA_SHARDS` | `2` | Reed-Solomon data shards `k` |
| `SANGUINE_EC_PARITY_SHARDS` | `1` | Reed-Solomon parity shards `m` (`k + m <= 255`) |
| `SANGUINE_SNAPSHOT_THRESHOLD` | `4096` | Raft log entries before automatic atomic snapshot & log compaction |
| `SANGUINE_GC_INTERVAL_MS` | `500` | Two-phase mark-and-sweep orphan blob GC cadence |
| `SANGUINE_GC_GRACE_MS` | `3000` | Grace window before unreferenced blobs are unlinked, and the shortest time between two moves of a group's GC fence (at least 1 s). Uploads are safe at any value. Use the same one on every node: the node with the shortest window sets the pace, and an upload that stalls for longer than one move ends with `503` |
| `SANGUINE_REPAIR_INTERVAL_MS` | `500` | Background anti-entropy pull/push + EC shard reconstruction interval |
| `SANGUINE_UPLOAD_TTL_SECS` | `30` | TTL before abandoned multipart uploads are deterministically reaped |
| `SANGUINE_UPLOAD_INFLIGHT_BYTES` | `201326592` | Node-wide budget for upload chunk bytes, encoded shards and pack frames (minimum 16 MiB). Bytes are reserved before a chunk is received and kept until its last frame is written; uploads wait for budget and answer `SlowDown` after 30 s. Chunks received from peers have a budget of their own, half as large, and are refused with `503` after 1 s. A chunk size that does not fit is reduced at start, with a log line |
| `SANGUINE_INITIAL_VOTERS` | *(all peers)* | Comma-separated initial Raft voting node IDs (allows booting non-voters) |
| `SANGUINE_LIFECYCLE_DAY_MS` | `86400000` | Duration of one lifecycle expiration day in milliseconds (lower in tests) |

### Example: 6-Node (`4+2` EC) Node Environment

```bash
# Node 1 of 6 (repeat for sanguine-2 .. sanguine-6 with updated NODE_ID and PEERS)
NODE_ID="sanguine-1"
PORT="9000"
PEERS="sanguine-2:9000,sanguine-3:9000,sanguine-4:9000,sanguine-5:9000,sanguine-6:9000"
DATA_DIR="/var/lib/sanguine"
SANGUINE_ACCESS_KEY="<prod-access-key>"
SANGUINE_SECRET_KEY="<prod-secret-key>"
SANGUINE_AUTH_MODE="sigv4"
SANGUINE_VHOST_DOMAINS="s3.example.com"
SANGUINE_STORAGE_MODE="ec"
SANGUINE_EC_DATA_SHARDS="4"
SANGUINE_EC_PARITY_SHARDS="2"
SANGUINE_SNAPSHOT_THRESHOLD="256"
SANGUINE_GC_GRACE_MS="30000"
SANGUINE_UPLOAD_TTL_SECS="86400"
```

---

## 2. Dynamic Cluster Membership (Raft §6 Joint Consensus)

Sanguine supports online cluster membership changes without downtime using **Raft §6 Joint Consensus** (`C_old -> C_old,new -> C_new`). Both admin endpoints require SigV4 authentication (when `SANGUINE_AUTH_MODE=sigv4`) and automatically forward requests from followers to the current leader.

### Inspect Cluster State

```bash
curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" \
  --user "$SANGUINE_ACCESS_KEY:$SANGUINE_SECRET_KEY" \
  http://sanguine-1:9000/_admin/cluster | jq .
```

Example response:

```json
{
  "node_id": "sanguine-1",
  "raft_id": 1,
  "role": "Leader",
  "term": 3,
  "leader_id": 1,
  "voters": [1, 2, 3],
  "next_voters": null,
  "is_joint": false,
  "joint_configs_committed": 0,
  "peers": [
    {"id": 2, "host": "sanguine-2", "port": 9000},
    {"id": 3, "host": "sanguine-3", "port": 9000}
  ]
}
```

### Add a Node Online

1. Start the new node (`sanguine-4`) pointing its `PEERS` at the existing nodes (`sanguine-1:9000,sanguine-2:9000,sanguine-3:9000`) and wait for `/healthz` to return `200 OK`.
2. Propose adding `sanguine-4` via `POST /_admin/cluster/members`:

```bash
curl -sS -X POST --aws-sigv4 "aws:amz:us-east-1:s3" \
  --user "$SANGUINE_ACCESS_KEY:$SANGUINE_SECRET_KEY" \
  -H "Content-Type: application/json" \
  -d '{"action":"add","node_id":"sanguine-4","endpoint":"sanguine-4:9000"}' \
  http://sanguine-1:9000/_admin/cluster/members | jq .
```

Sanguine appends `C_old,new` (`voters: [1,2,3], next_voters: [1,2,3,4]`), waits for dual-quorum commit, automatically appends `C_new` (`voters: [1,2,3,4]`), and catches `sanguine-4` up via `AppendEntries` or `InstallSnapshot` (persisting the updated `ClusterConfig` inside Raft snapshots).

### Remove a Node Online

```bash
curl -sS -X POST --aws-sigv4 "aws:amz:us-east-1:s3" \
  --user "$SANGUINE_ACCESS_KEY:$SANGUINE_SECRET_KEY" \
  -H "Content-Type: application/json" \
  -d '{"action":"remove","node_id":"sanguine-4"}' \
  http://sanguine-1:9000/_admin/cluster/members | jq .
```

If the current leader is removed, it commits `C_new`, broadcasts the final commit index to the remaining voters, and steps down cleanly without causing split-brain.

### Operational Safety Rules
- Never submit concurrent membership changes (Sanguine rejects overlapping transitions with `409 Conflict` while `is_joint == true`).
- Always add/remove nodes so the cluster maintains odd voter counts (`3`, `5`, `7`) where possible for optimal fault tolerance.
- Wait for background anti-entropy repair (`sanguine_ec_shards_repaired_total` / `sanguine_blobs_repaired_total`) to catch up on a newly added node before decommissioning an old node.
- **Write leases and rolling upgrades**: a node that stores a chunk for a peer's upload leases it (the `x-sanguine-lease` header on `PUT /_internal/blob`, a `lease` line in `POST /_internal/blobs/pin`). The lease ends when the group's replicated GC fence has moved twice, and a commit that comes later than that is refused with `503`, so a stalled or late commit never references a collected chunk. Versions with and without leases interoperate, with these limits:
  - *Upgrading*: no fence moves until every voter knows it, so upgraded nodes do not collect unreferenced blobs while an old voter remains. Disk usage grows by what is overwritten and deleted in that time. Nodes that still run the old version keep collecting by grace window alone. An upload with chunks on such a node must finish within about two thirds of `SANGUINE_GC_GRACE_MS` of its last contact with that node, or it ends with `503`. Raise `SANGUINE_GC_GRACE_MS` on all nodes above 1.5 times the longest upload before you start, or let clients retry, and restore it afterwards.
  - *Downgrading* is only supported without writes. An old version ignores the fence and the token at the end of a commit, so it applies a late commit that upgraded nodes refuse, and from then on the replicas differ. Stop all writers, wait until every node reports the same `applied_index` for every group (`GET /_admin/cluster/shards`), replace all nodes, and only then let writers back in.
  - *A voter that is down* does not stop collection on nodes that have seen it answer since they started. A node that was itself restarted meanwhile collects nothing until that voter is back or has been removed from the cluster.
  - *New nodes and splits*: a node reads the fence through the log after every start and collects nothing older until it has moved twice, about two grace windows. A new shard starts at its parent's fence.

---

## 3. Observability: Prometheus `/metrics` & OpenTelemetry

### Prometheus Scraping

Every Sanguine node exposes non-blocking Prometheus text exposition on `GET /metrics` (served directly on the reactor thread with bounded memory):

```yaml
# prometheus.yml
scrape_configs:
  - job_name: sanguine
    scrape_interval: 15s
    metrics_path: /metrics
    static_configs:
      - targets:
          - sanguine-1:9000
          - sanguine-2:9000
          - sanguine-3:9000
```

#### Exported Metrics

| Metric | Type | Description |
|---|---|---|
| `sanguine_http_requests_total{op,status}` | Counter | Total S3/admin HTTP requests by operation and status code |
| `sanguine_http_request_duration_seconds{op}` | Histogram | Request latency distribution by S3 operation |
| `sanguine_raft_term` | Gauge | Current Raft term |
| `sanguine_raft_role` | Gauge | Node Raft role (`0=Follower`, `1=Candidate`, `2=Leader`) |
| `sanguine_raft_commit_index` | Gauge | Raft committed log index |
| `sanguine_raft_applied_index` | Gauge | Raft applied state machine index |
| `sanguine_raft_snapshot_index` | Gauge | Latest compacted/installed Raft snapshot index |
| `sanguine_raft_log_entries` | Gauge | Uncompacted tail log length |
| `sanguine_raft_voters` | Gauge | Active voter count in `ClusterConfig` |
| `sanguine_raft_joint_configs_committed_total` | Counter | Completed Raft §6 joint-consensus transitions |
| `sanguine_ec_objects_encoded_total` | Counter | Objects/parts encoded via Reed-Solomon `GF(2^8)` |
| `sanguine_ec_shards_reconstructed_total` | Counter | Reads reconstructed from parity shards due to missing/corrupt data shards |
| `sanguine_ec_shards_repaired_total` | Counter | Missing/corrupt EC shards repaired by background anti-entropy |
| `sanguine_blobs_on_disk` | Gauge | Total content-addressed blobs/shards currently on local disk |
| `sanguine_blobs_live` | Gauge | Total live blobs/shards referenced by committed S3 metadata |
| `sanguine_blobs_repaired_total` | Counter | Total blobs/shards repaired via anti-entropy |
| `sanguine_blob_gc_reclaimed_total` | Counter | Total unreferenced orphan blobs/shards reclaimed by two-phase GC |

### OpenTelemetry Trace Context Propagation

Sanguine integrates W3C Trace Context propagation via Blood's `std.log.SpanContext` on every S3 and admin request:
- Extracts incoming `traceparent` headers (`std.log.SpanContext.parse_traceparent`), creating a child span context (`SpanContext.child`) for the request (or minting a fresh trace/span ID when none is supplied).
- Echoes `traceparent` alongside `x-amz-request-id` in HTTP responses and forwards `traceparent` across follower-to-leader RPCs for end-to-end distributed trace correlation.
- Operates without spawning background exporter threads so `SIGTERM` graceful shutdown remains deterministic under tight memory/PID cgroup limits.

---

## 4. External TLS Reverse Proxy Configuration

### Key Requirements for S3 Proxies
1. **Preserve the exact `Host` header** — AWS SigV4 signs `Host`, and virtual-hosted-style routing (`<bucket>.s3.example.com`) parses the bucket name from `Host`.
2. **Wildcard TLS certificate** — Provision both `s3.example.com` and `*.s3.example.com` for virtual-hosted-style buckets.
3. **No request body buffering & generous streaming timeouts** — Required for large `PutObject` (>1 MiB), multipart `UploadPart`, and `aws-chunked` payloads.
4. **`Expect: 100-continue` passthrough** — AWS SDKs send `Expect: 100-continue` on large PUTs before transmitting the body.
5. **Block public access to `/_internal/*` and `/metrics`** — Only expose `/` (S3 API) and `/healthz` (optional) publicly; restrict `/metrics` and `/_admin/*` to private/internal networks.
6. **Bucket policies with `aws:SourceIp` / `aws:SecureTransport`** — Sanguine derives `aws:SourceIp` strictly from the TCP socket peer address (never trusting spoofable `X-Forwarded-For` / `X-Real-Ip` / `X-Forwarded-Proto` headers). Behind a reverse proxy, `aws:SourceIp` evaluates against the proxy's source IP and `aws:SecureTransport` is `false`; enforce client IP allow/deny lists and HTTPS redirection at the reverse proxy when fronting Sanguine.

### Option A: Caddy (`Caddyfile`)

```caddyfile
s3.example.com, *.s3.example.com {
    tls {
        dns cloudflare {env.CF_API_TOKEN}
    }

    # Block internal peer RPCs and metrics from public internet
    @blocked path /_internal/* /metrics /_admin/*
    respond @blocked 403

    reverse_proxy sanguine-1:9000 sanguine-2:9000 sanguine-3:9000 {
        # Preserve original Host for SigV4 & virtual-hosted bucket routing
        header_up Host {http.request.host}

        # Stream large uploads/downloads without full buffering
        flush_interval -1

        health_uri /healthz
        health_interval 2s
        health_timeout 1s

        transport http {
            dial_timeout 5s
            response_header_timeout 120s
            read_timeout 300s
            write_timeout 300s
            expect_continue_timeout 2s
        }
    }
}
```

### Option B: Envoy (`envoy.yaml`)

```yaml
static_resources:
  listeners:
    - name: s3_https
      address:
        socket_address: { address: 0.0.0.0, port_value: 443 }
      filter_chains:
        - transport_socket:
            name: envoy.transport_sockets.tls
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.DownstreamTlsContext
              common_tls_context:
                tls_certificates:
                  - certificate_chain: { filename: "/etc/envoy/certs/fullchain.pem" }
                    private_key: { filename: "/etc/envoy/certs/privkey.pem" }
                alpn_protocols: ["h2", "http/1.1"]
          filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager
                stat_prefix: sanguine_s3
                stream_idle_timeout: 300s
                request_timeout: 0s
                use_remote_address: true
                # Preserve exact Host header and pass 100-continue through cleanly
                route_config:
                  name: sanguine_routes
                  virtual_hosts:
                    - name: s3_vhost
                      domains: ["s3.example.com", "*.s3.example.com"]
                      routes:
                        - match: { prefix: "/_internal/" }
                          direct_response: { status: 403 }
                        - match: { prefix: "/metrics" }
                          direct_response: { status: 403 }
                        - match: { prefix: "/_admin/" }
                          direct_response: { status: 403 }
                        - match: { prefix: "/" }
                          route:
                            cluster: sanguine_cluster
                            timeout: 300s
                            auto_host_rewrite: false
                            retry_policy:
                              retry_on: "connect-failure,refused-stream,reset"
                              num_retries: 2
                http_filters:
                  - name: envoy.filters.http.router
                    typed_config:
                      "@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router

  clusters:
    - name: sanguine_cluster
      type: STRICT_DNS
      lb_policy: ROUND_ROBIN
      connect_timeout: 5s
      per_connection_buffer_limit_bytes: 1048576
      health_checks:
        - timeout: 2s
          interval: 2s
          unhealthy_threshold: 2
          healthy_threshold: 1
          http_health_check:
            path: "/healthz"
      load_assignment:
        cluster_name: sanguine_cluster
        endpoints:
          - lb_endpoints:
              - endpoint: { address: { socket_address: { address: sanguine-1, port_value: 9000 } } }
              - endpoint: { address: { socket_address: { address: sanguine-2, port_value: 9000 } } }
              - endpoint: { address: { socket_address: { address: sanguine-3, port_value: 9000 } } }
```
