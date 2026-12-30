# Sanguine Deployment Notes

Configuration flags and environment variables are defined in `apps/server/config.blood` (`sanguine --help`); exported Prometheus metrics are defined in `apps/server/observability.blood` (`GET /metrics`).

> [!IMPORTANT]
> Blood's `pkg/tls` is pre-alpha and unaudited. Terminate external HTTPS/TLS at a reverse proxy (Caddy/Envoy) and keep internal peer traffic on a private network.

## Cluster Membership & Write Leases

- Never submit concurrent membership changes (`409 Conflict` while `is_joint == true`); keep odd voter counts (`3`, `5`, `7`) where possible and wait for anti-entropy repair before decommissioning an old node.
- **Write leases and GC fences**: a node storing a chunk for a peer upload leases it (`x-sanguine-lease` on `PUT /_internal/blob`, `lease` on `POST /_internal/blobs/pin`). The lease ends after the group's replicated GC fence moves twice; late commits are rejected with `503`. After restart, a node reads the fence through the log and defers collection until it moves twice; new shards start at their parent's fence.

## External TLS Reverse Proxy Requirements

1. Preserve the exact `Host` header (required for SigV4 and virtual-hosted bucket routing) with a wildcard cert (`s3.example.com`, `*.s3.example.com`).
2. Disable request body buffering (`flush_interval -1`) and pass `Expect: 100-continue` through.
3. Block public access to `/_internal/*`, `/_admin/*`, and `/metrics`.
4. `aws:SourceIp` comes strictly from the TCP socket peer address (never `X-Forwarded-For`/`X-Real-Ip`), and `aws:SecureTransport` is `false` behind a proxy; enforce IP allow/deny lists and HTTPS redirects at the proxy.

```caddyfile
s3.example.com, *.s3.example.com {
    @blocked path /_internal/* /metrics /_admin/*
    respond @blocked 403

    reverse_proxy sanguine-1:9000 sanguine-2:9000 sanguine-3:9000 {
        header_up Host {http.request.host}
        flush_interval -1
        health_uri /healthz
    }
}
```
