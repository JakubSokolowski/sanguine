import { AsyncLocalStorage } from "node:async_hooks";
import * as savescum from "@savescum/sdk";
import { EXPECTED_STORAGE_MODE, SINGLE_NODE_MODE, endpoints } from "./config";
import { GOLDEN_ENTRY_IDS, type GoldenScrubReachableId } from "./golden-ids";

export type AssertionTopology = "all" | "single_node" | "multi_node" | "quorum" | "four_node" | "ec";
export type DriverAssertionOrigin = "oracle" | "workload";

export interface CatalogMeta {
  readonly title: string;
  readonly description: string;
  readonly tags: readonly string[];
  readonly origin?: DriverAssertionOrigin;
  readonly topology?: AssertionTopology;
}

/**
 * Complete catalog of boolean `always` invariants emitted by the Sanguine driver.
 * Every key is registered upfront via `savescum.declareAssertions({ definitions })` before
 * `setupComplete()` so Savescum has full titles, descriptions, tags, and origins even on runs
 * that do not fail (or do not visit every swarm group).
 */
export const BOOLEAN_ASSERTION_CATALOG = {
  // --- Health, metrics, tracing, and cluster admin ---
  healthz_no_5xx: {
    title: "/healthz never returns 5xx",
    description: "Every HTTP response from a node's local /healthz liveness probe must have status < 500.",
    tags: ["healthz", "http"],
  },
  healthz_response_valid: {
    title: "/healthz returns valid JSON status and node_id",
    description: "A 200 OK /healthz response must parse as valid JSON reporting status='ok' and a non-empty node_id.",
    tags: ["healthz", "http"],
  },
  raft_voter_count_valid: {
    title: "Raft voter count stays within cluster bounds",
    description: "Reported Raft voting configuration size in /healthz must stay within [1, 5] voters.",
    tags: ["raft", "membership", "healthz"],
  },
  s3_no_unexpected_5xx: {
    title: "S3 operations never return unexpected 5xx",
    description: "Every S3 HTTP response must have status < 500 or transient 503 ServiceUnavailable.",
    tags: ["s3", "http"],
  },
  metrics_endpoint_valid: {
    title: "/metrics exposes required Prometheus series",
    description: "A 200 OK /metrics scrape must contain # HELP, # TYPE, sanguine_http_requests_total, sanguine_raft_term, sanguine_raft_voters, sanguine_ec_objects_encoded_total, sanguine_ec_shards_reconstructed_total, and sanguine_blob_gc_reclaimed_total.",
    tags: ["observability", "metrics"],
  },
  metrics_no_5xx: {
    title: "/metrics never returns 5xx",
    description: "HTTP responses from /metrics (excluding transient 503/403) must have status < 500.",
    tags: ["observability", "metrics", "http"],
  },
  otel_traceparent_propagated: {
    title: "W3C traceparent header is echoed with matching trace ID",
    description: "When a request sends a valid W3C traceparent header, the S3 response must echo a valid traceparent with the same 32-hex trace ID.",
    tags: ["observability", "tracing"],
  },
  admin_cluster_json_valid: {
    title: "GET /_admin/cluster returns valid cluster topology JSON",
    description: "A 200 OK GET /_admin/cluster response must parse as JSON containing a valid voters list and boolean is_joint flag within topology bounds.",
    tags: ["admin", "raft", "membership"],
  },
  raft_member_add_valid: {
    title: "Adding standby voter transitions cluster to 4 voters",
    description: "A 200 OK POST /_admin/cluster/members add response must include the added voter, total 4 voters, clear is_joint, and record at least one joint config commit.",
    tags: ["admin", "raft", "membership"],
    topology: "four_node",
  },
  s3_joined_node_linearizable_get: {
    title: "Newly joined voter serves linearizable GET for sentinel object",
    description: "Immediately after adding a 4th voter, GET of the sentinel object on the joined node must return the exact sentinel body.",
    tags: ["raft", "membership", "linearizability"],
    topology: "four_node",
  },
  s3_joined_node_durable: {
    title: "Sentinel object remains durable on newly joined voter",
    description: "GET of the committed sentinel object on a newly joined voter must not return 404 NotFound.",
    tags: ["raft", "membership", "durability"],
    topology: "four_node",
  },
  admin_members_no_unexpected_error: {
    title: "POST /_admin/cluster/members never returns unexpected 5xx",
    description: "Membership add/remove requests (excluding expected 409/503/403) must return HTTP status < 500.",
    tags: ["admin", "raft", "membership", "http"],
    topology: "four_node",
  },
  raft_member_remove_valid: {
    title: "Removing a voter cleanly transitions cluster to 3 voters",
    description: "A 200 OK POST /_admin/cluster/members remove response must exclude the removed voter, leave 3 voters, clear is_joint, and increment joint_configs_committed.",
    tags: ["admin", "raft", "membership"],
    topology: "four_node",
  },
  s3_post_remove_linearizable_get: {
    title: "Remaining voters serve linearizable GET after voter removal",
    description: "After removing a voter (including live leader self-removal), GET of the sentinel object on a surviving voter must return the exact sentinel body.",
    tags: ["raft", "membership", "linearizability"],
    topology: "four_node",
  },
  s3_post_remove_durable: {
    title: "Sentinel object remains durable after voter removal",
    description: "GET of the committed sentinel object on a surviving voter after membership removal must not return 404 NotFound.",
    tags: ["raft", "membership", "durability"],
    topology: "four_node",
  },

  // --- Core KV, boundary sizes, and bucket lifecycle ---
  s3_boundary_put_etag_exact: {
    title: "Boundary-size PutObject returns exact MD5 ETag",
    description: "Single-shot PutObject across storage tier boundaries (0B through 320 KiB) must return the exact MD5 ETag of the uploaded buffer.",
    tags: ["s3", "storage", "integrity"],
  },
  s3_boundary_head_exact: {
    title: "Boundary-size HeadObject returns exact Content-Length and ETag",
    description: "HeadObject for a committed boundary-size object must return the exact Content-Length and MD5 ETag.",
    tags: ["s3", "storage", "integrity"],
  },
  s3_boundary_get_exact: {
    title: "Boundary-size GetObject returns exact bytes, SHA-256, and ETag",
    description: "GetObject for a committed boundary-size object must return exact byte length, SHA-256 digest, and MD5 ETag.",
    tags: ["s3", "storage", "integrity"],
  },
  s3_boundary_range_exact: {
    title: "Boundary-size Range GET returns exact 206 slice",
    description: "A Range GET straddling chunk/EC boundaries must return HTTP 206 with the exact expected byte slice.",
    tags: ["s3", "range", "integrity"],
  },
  s3_put_etag_valid: {
    title: "PutObject returns exact MD5 ETag for uploaded payload",
    description: "Every committed core KV PutObject must return an ETag matching the MD5 digest of the uploaded bytes.",
    tags: ["s3", "kv", "integrity"],
  },
  s3_put_data_bucket_exists: {
    title: "Core data bucket never disappears during PutObject",
    description: "PutObject to the pre-created sanguine-data bucket must never fail with 404 NoSuchBucket.",
    tags: ["s3", "kv", "durability"],
  },
  s3_atomic_no_torn_read: {
    title: "GetObject never returns a torn payload or mismatched ETag",
    description: "Every 200 OK core KV GetObject must pass payload framing verification and match its reported ETag.",
    tags: ["s3", "kv", "integrity"],
  },
  s3_no_delete_resurrection: {
    title: "Confirmed deleted key is never resurrected by GetObject",
    description: "When the key tracker confirms a key is absent with no indeterminate writes in flight, GetObject must observe 404 rather than a resurrected value.",
    tags: ["s3", "kv", "linearizability"],
  },
  s3_linearizable_get: {
    title: "GetObject observes only states allowed by linearizable key history",
    description: "Every conclusive GetObject (200 or 404) must match either the confirmed state or an in-flight indeterminate state for that key.",
    tags: ["s3", "kv", "linearizability"],
  },
  s3_durable_get: {
    title: "Confirmed present key never disappears with 404 on GetObject",
    description: "When the key tracker confirms a key is present with no indeterminate delete allowed, GetObject must not return 404.",
    tags: ["s3", "kv", "durability"],
  },
  s3_linearizable_head_object: {
    title: "HeadObject observes only states allowed by linearizable key history",
    description: "Every conclusive HeadObject (200 or 404) must match a permitted state (ETag and Content-Length, or absent) in the key tracker.",
    tags: ["s3", "kv", "linearizability"],
  },
  s3_list_v2_sorted_and_named: {
    title: "ListObjectsV2 returns strictly sorted keys with expected bucket name",
    description: "A 200 OK ListObjectsV2 response must echo the requested bucket name and return keys in strictly increasing lexicographical order.",
    tags: ["s3", "listing"],
  },
  s3_list_v2_consistent: {
    title: "ListObjectsV2 is consistent with confirmed present and absent keys",
    description: "ListObjectsV2 must include all confirmed-present keys (with no indeterminate delete) and exclude all confirmed-absent keys (with no indeterminate put).",
    tags: ["s3", "listing", "linearizability"],
  },
  s3_list_data_bucket_exists: {
    title: "Core data bucket never disappears during ListObjectsV2",
    description: "ListObjectsV2 on the pre-created sanguine-data bucket must never return 404 NoSuchBucket.",
    tags: ["s3", "listing", "durability"],
  },
  s3_create_existing_bucket_returns_409: {
    title: "CreateBucket on existing bucket returns 409 BucketAlreadyOwnedByYou",
    description: "Attempting to re-create the existing sanguine-data bucket must be rejected with HTTP 409 rather than succeeding.",
    tags: ["s3", "bucket"],
  },
  s3_bucket_not_empty_enforced: {
    title: "DeleteBucket on non-empty data bucket is rejected with 409",
    description: "Deleting sanguine-data while it contains the sentinel object must be rejected with HTTP 409 BucketNotEmpty.",
    tags: ["s3", "bucket"],
  },
  s3_ephem_bucket_not_empty_enforced: {
    title: "DeleteBucket on non-empty ephemeral bucket is rejected with 409",
    description: "Deleting an ephemeral bucket while a live object exists in it must be rejected with HTTP 409 BucketNotEmpty.",
    tags: ["s3", "bucket"],
  },

  // --- CAS, conditional requests, and concurrency ---
  s3_cas_winner_read_exact: {
    title: "If-None-Match winner body is readable identically across nodes",
    description: "After a concurrent If-None-Match='*' race produces a winner, GetObject must return that exact winner payload.",
    tags: ["s3", "cas", "linearizability"],
  },
  s3_conditional_get_304: {
    title: "GetObject with matching If-None-Match returns 304 Not Modified",
    description: "A conditional GetObject whose If-None-Match matches the object's current ETag must return HTTP 304 instead of 200.",
    tags: ["s3", "cas", "http"],
  },
  s3_cas_if_match_rejects_mismatch: {
    title: "PutObject with wrong If-Match ETag is rejected with 412",
    description: "A conditional PutObject supplying a non-matching If-Match ETag must fail with HTTP 412 PreconditionFailed.",
    tags: ["s3", "cas"],
  },
  s3_cas_if_match_update_etag: {
    title: "PutObject with matching If-Match updates object with exact ETag",
    description: "A successful conditional PutObject with matching If-Match must return the exact MD5 ETag of the new body.",
    tags: ["s3", "cas", "integrity"],
  },
  s3_adv_conc_put_etag: {
    title: "Concurrent PutObject storm returns exact MD5 ETag per write",
    description: "Every committed PutObject during a multi-node concurrent storm must return its exact MD5 ETag.",
    tags: ["s3", "concurrency", "integrity"],
  },
  s3_adv_conc_no_torn_read: {
    title: "Concurrent read/write storm never exposes a torn read",
    description: "Every 200 OK GetObject during a concurrent read/write storm must belong to a valid generated token with matching ETag.",
    tags: ["s3", "concurrency", "integrity"],
  },
  s3_adv_conc_lin_realtime: {
    title: "Concurrent read/write storm preserves real-time linearizability",
    description: "In a multi-node concurrent storm, reads must never observe a write superseded before the read started, and writes must not regress across sequential reads.",
    tags: ["s3", "concurrency", "linearizability"],
  },
  s3_adv_self_copy_replace_exact: {
    title: "Self-copy with MetadataDirective=REPLACE preserves body and replaces metadata",
    description: "Copying an object onto itself with MetadataDirective=REPLACE must preserve the exact body bytes while updating user metadata and Content-Type.",
    tags: ["s3", "copy", "metadata"],
  },
  s3_adv_cas_mpu_winner_exact: {
    title: "Conditional CompleteMultipartUpload winner reads back exact assembled bytes",
    description: "After a concurrent If-None-Match='*' CompleteMultipartUpload race produces a winner, GetObject must match the winning upload's exact assembled bytes.",
    tags: ["s3", "cas", "multipart"],
    topology: "multi_node",
  },
  s3_cas_c16_healthy_no_503_storm: {
    title: "Healthy c=16 If-None-Match race avoids SlowDown 503 storms",
    description: "Under a healthy >=3-node quorum with stable Raft terms and no transport errors, a 16-way If-None-Match='*' CAS storm must not trigger SlowDown 503 admission-control rejections.",
    tags: ["s3", "cas", "concurrency", "availability"],
    topology: "quorum",
  },
  s3_cas_c16_if_match_healthy_no_503_storm: {
    title: "Healthy c=16 If-Match race avoids SlowDown 503 storms",
    description: "Under a healthy >=3-node quorum with stable Raft terms and no transport errors, each 16-way If-Match CAS wave must not trigger SlowDown 503 admission-control rejections.",
    tags: ["s3", "cas", "concurrency", "availability"],
    topology: "quorum",
  },
  s3_cas_c16_if_match_linearizable: {
    title: "Sequential c=16 If-Match waves converge to final winner payload",
    description: "After multi-wave c=16 If-Match CAS contention completes, reading the key must return the final winning wave's exact payload.",
    tags: ["s3", "cas", "linearizability"],
  },
  s3_wg_put_etag_exact: {
    title: "Wing-Gong register PUT/CAS returns exact MD5 ETag",
    description: "Every committed PUT or CAS operation in the Wing-Gong linearizability history must return the exact MD5 ETag of its value.",
    tags: ["s3", "linearizability", "integrity"],
  },
  s3_wg_no_torn_read: {
    title: "Wing-Gong register GET never returns a torn value",
    description: "Every 200 OK GET in the Wing-Gong history must parse as a known generated register token with matching ETag.",
    tags: ["s3", "linearizability", "integrity"],
  },
  s3_wg_register_linearizable: {
    title: "Single-key overlapping PUT/CAS/DELETE/GET history is Wing-Gong linearizable",
    description: "The recorded real-time invoke/complete history of overlapping PUT, If-None-Match, If-Match, DELETE, and GET operations on a key must admit a valid sequential linearization.",
    tags: ["s3", "linearizability", "cas"],
  },

  // --- Golden Registry ---
  s3_golden_seed_etag_exact: {
    title: "Golden registry object seed returns exact expected ETag",
    description: "Seeding an immutable Golden Registry recipe (single-shot or multipart) must return the exact computed MD5 or composite ETag.",
    tags: ["s3", "golden", "integrity"],
  },
  s3_golden_registry_intact: {
    title: "Golden registry object remains intact across faults, splits, and GC",
    description: "Full GetObject scrub of a committed Golden Registry entry must never return 404 and must match exact size, SHA-256, ETag, and optional VersionId/CRC32C/WORM headers.",
    tags: ["s3", "golden", "durability", "integrity"],
  },
  s3_golden_registry_head_exact: {
    title: "Golden registry HeadObject matches exact size and ETag",
    description: "HeadObject on a committed Golden Registry entry must return the exact expected Content-Length and ETag.",
    tags: ["s3", "golden", "integrity"],
  },
  s3_golden_registry_range_exact: {
    title: "Golden registry Range GET returns exact expected slice",
    description: "Boundary-straddling Range GET on a committed Golden Registry entry must return HTTP 206 with the exact expected byte slice.",
    tags: ["s3", "golden", "range", "integrity"],
  },

  // --- WAL-inline (single-node replicated mode) ---
  s3_wal_inline_put_etag_exact: {
    title: "WAL-inline PutObject returns exact MD5 ETag",
    description: "A small PutObject eligible for the WAL-inline fast path must return the exact MD5 ETag of the uploaded payload.",
    tags: ["s3", "wal_inline", "integrity"],
    topology: "single_node",
  },
  s3_replicated_non_inline_put_etag_exact: {
    title: "Non-inline replicated PutObject returns exact MD5 ETag",
    description: "A larger PutObject taking the 2-sync PutObjectRef path in replicated mode must return the exact MD5 ETag.",
    tags: ["s3", "wal_inline", "integrity"],
    topology: "single_node",
  },
  s3_replicated_non_inline_exact: {
    title: "Non-inline replicated object reads back exact bytes and SHA-256",
    description: "GetObject of a non-inline replicated object must return exact size, SHA-256, and MD5 ETag.",
    tags: ["s3", "wal_inline", "durability"],
    topology: "single_node",
  },
  s3_wal_inline_persisted_intact: {
    title: "WAL-inline object stays intact after materialization and faults",
    description: "GetObject of a previously committed WAL-inline object must remain durable and match exact size, SHA-256, and MD5 ETag.",
    tags: ["s3", "wal_inline", "durability", "integrity"],
    topology: "single_node",
  },

  // --- Recovery, post-heal convergence, wipe/rejoin, HTTP protocol ---
  s3_post_heal_shard_map_converged: {
    title: "All active voters converge to identical shard map after heal",
    description: "Once faults heal and all active voters report healthy, every voter's /_admin/cluster/shards epoch, ranges, and voter sets must match identically.",
    tags: ["recovery", "sharding", "convergence"],
  },
  s3_post_heal_golden_list_consistent: {
    title: "All active voters return identical golden/ listing after heal",
    description: "Once healed, ListObjectsV2 under prefix 'golden/' must return the exact same key set across every active voter.",
    tags: ["recovery", "golden", "listing", "convergence"],
  },
  s3_post_heal_golden_all_nodes_intact: {
    title: "All active voters serve intact sampled golden objects after heal",
    description: "Once healed, every active voter must return exact size, SHA-256, and ETag for sampled committed Golden Registry entries.",
    tags: ["recovery", "golden", "durability", "convergence"],
  },
  raft_wiped_node_rejoin_valid: {
    title: "Wiped node cleanly rejoins 3-voter cluster as 4th voter",
    description: "After removing a voter, wiping its disk, and restarting it, re-adding it via /_admin/cluster/members must succeed with 4 voters and is_joint=false.",
    tags: ["recovery", "raft", "membership"],
    topology: "four_node",
  },
  s3_wiped_node_sentinel_intact: {
    title: "Wiped-and-rejoined node serves intact sentinel object",
    description: "After rejoining from empty disk via Raft snapshot/log catch-up, the rejoined node must serve the exact sentinel object body.",
    tags: ["recovery", "raft", "durability"],
    topology: "four_node",
  },
  s3_wiped_node_golden_intact: {
    title: "Wiped-and-rejoined node serves intact Golden Registry objects",
    description: "After rejoining from empty disk, the rejoined node must serve exact bytes, SHA-256, and ETag for committed Golden Registry entries.",
    tags: ["recovery", "golden", "durability"],
    topology: "four_node",
  },
  s3_midstream_abort_recovered_exact: {
    title: "Node stays healthy and serves exact probe PUT/GET after mid-stream TCP abort",
    description: "After aborting a PUT mid-body with TCP RST on a node, a subsequent probe PUT on that node and GET from a peer (when available, otherwise from the same node) must match exact bytes and MD5 ETag.",
    tags: ["http", "protocol", "recovery"],
  },
  s3_http_keepalive_framing_valid: {
    title: "HTTP/1.1 keep-alive connection preserves exact response framing",
    description: "Sequential PUT/HEAD/range-GET/missing-GET/full-GET requests over a single HTTP/1.1 keep-alive socket must never emit stray HEAD bodies, malformed framing, or trailing bytes.",
    tags: ["http", "protocol"],
  },
  s3_http_keepalive_reuse_exact: {
    title: "HTTP/1.1 keep-alive sequence returns exact object bytes and status codes",
    description: "Over a reused HTTP/1.1 keep-alive socket, PUT (200), HEAD (200 + exact Content-Length), Range GET (206 + exact slice), missing-key GET (404), and full GET (200 + exact bytes) must all succeed accurately.",
    tags: ["http", "protocol", "integrity"],
  },

  // --- Churn and GC ---
  s3_churn_put_etag_valid: {
    title: "Churn burst PutObject returns exact MD5 ETag",
    description: "Every committed PutObject during a churn/compaction burst must return the exact MD5 ETag of its payload.",
    tags: ["s3", "gc", "churn", "integrity"],
  },
  s3_churn_surviving_key_exact: {
    title: "Surviving key after churn burst reads back exact bytes and ETag",
    description: "After churning and deleting sibling keys, the surviving key must return exact bytes and ETag without corruption.",
    tags: ["s3", "gc", "churn", "integrity"],
  },
  s3_churn_surviving_key_durable: {
    title: "Surviving key after churn burst remains durable (never 404)",
    description: "A committed surviving key in a churn burst must never be falsely reaped by GC or compaction.",
    tags: ["s3", "gc", "churn", "durability"],
  },
  s3_gc_dedup_resurrection_intact: {
    title: "Deduplicated blob survives delete+resurrect across GC",
    description: "When two keys share identical content and one is deleted/re-created concurrently with GC, the live key must remain readable with exact bytes and SHA-256.",
    tags: ["s3", "gc", "dedup", "durability"],
  },
  s3_gc_read_race_intact: {
    title: "Concurrent GET during overwrite/GC race returns intact v1 or v2",
    description: "A GET racing against object overwrite and GC must return either the complete intact v1 payload or the complete intact v2 payload, never torn data or 404.",
    tags: ["s3", "gc", "concurrency", "integrity"],
  },

  // --- Multipart and large objects ---
  s3_multipart_part1_etag: {
    title: "Multipart UploadPart 1 returns exact MD5 ETag",
    description: "UploadPart for part 1 must return the exact MD5 ETag of part 1 bytes.",
    tags: ["s3", "multipart", "integrity"],
  },
  s3_multipart_part2_etag: {
    title: "Multipart UploadPart 2 returns exact MD5 ETag",
    description: "UploadPart for part 2 must return the exact MD5 ETag of part 2 bytes.",
    tags: ["s3", "multipart", "integrity"],
  },
  s3_multipart_uncommitted_invisible: {
    title: "Uncommitted multipart upload is invisible to GetObject",
    description: "Before CompleteMultipartUpload succeeds on a fresh key, GetObject must return 404 rather than exposing uncommitted part data.",
    tags: ["s3", "multipart", "isolation"],
  },
  s3_multipart_list_parts_ok: {
    title: "ListParts returns exact uploaded part numbers in order",
    description: "ListParts on an active 2-part upload must return part numbers [1, 2].",
    tags: ["s3", "multipart", "listing"],
  },
  s3_multipart_list_uploads_contains_active: {
    title: "ListMultipartUploads includes active in-progress upload",
    description: "ListMultipartUploads must include the active upload's key and UploadId before completion or abort.",
    tags: ["s3", "multipart", "listing"],
  },
  s3_multipart_composite_etag_valid: {
    title: "CompleteMultipartUpload returns exact S3 composite ETag",
    description: "CompleteMultipartUpload must return the exact MD5-of-concatenated-part-MD5s composite ETag with part count suffix.",
    tags: ["s3", "multipart", "integrity"],
  },
  s3_multipart_get_exact: {
    title: "Completed multipart object reads back exact concatenated bytes",
    description: "GetObject after CompleteMultipartUpload must return the exact concatenation of all committed parts.",
    tags: ["s3", "multipart", "integrity"],
  },
  s3_multipart_durable_after_complete: {
    title: "Completed multipart object remains durable (never 404)",
    description: "GetObject immediately after a committed CompleteMultipartUpload must not return 404 NotFound.",
    tags: ["s3", "multipart", "durability"],
  },
  s3_multipart_range_cross_part: {
    title: "Range GET spanning multipart part boundary returns exact slice",
    description: "A Range GET crossing from part 1 into part 2 of a completed multipart object must return the exact expected byte slice.",
    tags: ["s3", "multipart", "range"],
  },
  s3_large_put_etag: {
    title: "Large PutObject returns exact MD5 ETag",
    description: "A large single-shot PutObject (>= 128 KiB) must return the exact MD5 ETag of the uploaded buffer.",
    tags: ["s3", "storage", "integrity"],
  },
  s3_large_object_roundtrip: {
    title: "Large object roundtrip reads back exact SHA-256 and length",
    description: "GetObject on a committed large object must return exact byte length and SHA-256 digest across EC/chunk storage.",
    tags: ["s3", "storage", "integrity"],
  },
  s3_large_object_durable: {
    title: "Committed large object remains durable (never 404)",
    description: "GetObject on a committed large object must not return 404 NotFound.",
    tags: ["s3", "storage", "durability"],
  },
  s3_upload_part_copy_complete_etag: {
    title: "UploadPartCopy CompleteMultipartUpload returns exact composite ETag",
    description: "Completing a multipart upload built with UploadPartCopy must return the exact expected composite ETag.",
    tags: ["s3", "multipart", "copy"],
  },
  s3_upload_part_copy_get_exact: {
    title: "UploadPartCopy assembled object reads back exact bytes",
    description: "GetObject on a completed UploadPartCopy object must return the exact expected concatenated source ranges.",
    tags: ["s3", "multipart", "copy", "integrity"],
  },
  s3_part_number_get_exact: {
    title: "GetObject?partNumber=N returns exact single part bytes",
    description: "GetObject with partNumber=N on a multipart object must return the exact bytes of part N with PartsCount metadata.",
    tags: ["s3", "multipart", "range"],
  },
  s3_part_number_head_exact: {
    title: "HeadObject?partNumber=N returns exact part size and PartsCount",
    description: "HeadObject with partNumber=N must report the exact Content-Length of part N and total PartsCount.",
    tags: ["s3", "multipart", "metadata"],
  },
  s3_adv_bad_md5_rejected: {
    title: "PutObject with corrupted Content-MD5 is rejected with 400",
    description: "PutObject supplying a deliberately mismatched Content-MD5 header must be rejected with HTTP 400 BadDigest.",
    tags: ["s3", "checksum", "integrity"],
  },
  s3_adv_large_upc_sha256_exact: {
    title: "Large EC UploadPartCopy object matches exact SHA-256",
    description: "GetObject of a large UploadPartCopy object spanning EC stripes must match exact byte length and SHA-256.",
    tags: ["s3", "multipart", "copy", "ec"],
  },
  s3_adv_large_upc_part2_exact: {
    title: "Large EC UploadPartCopy partNumber=2 matches exact slice",
    description: "GetObject?partNumber=2 on a large EC UploadPartCopy object must return the exact bytes of part 2.",
    tags: ["s3", "multipart", "copy", "ec"],
  },
  s3_adv_large_upc_cross_range_exact: {
    title: "Large EC UploadPartCopy cross-part Range GET matches exact slice",
    description: "A Range GET crossing part boundaries of a large EC UploadPartCopy object must return the exact byte slice.",
    tags: ["s3", "multipart", "range", "ec"],
  },
  s3_adv_mpu_stale_etag_rejected: {
    title: "CompleteMultipartUpload rejects stale/mismatched part ETag with 400",
    description: "After overwriting a part number, CompleteMultipartUpload supplying the stale part ETag must be rejected with HTTP 400 InvalidPart.",
    tags: ["s3", "multipart"],
  },
  s3_adv_mpu_bad_order_rejected: {
    title: "CompleteMultipartUpload rejects unsorted part list with 400",
    description: "CompleteMultipartUpload with parts listed out of ascending PartNumber order must be rejected with HTTP 400 InvalidPartOrder.",
    tags: ["s3", "multipart"],
  },
  s3_adv_mpu_overwrite_assembled_exact: {
    title: "Multipart upload with overwritten part assembles latest part bytes",
    description: "After re-uploading a part number with new data, CompleteMultipartUpload and GetObject must reflect the replacement part bytes.",
    tags: ["s3", "multipart", "integrity"],
  },

  // --- Range, Copy, Batch Delete ---
  s3_range_206_exact: {
    title: "Single-range GET returns HTTP 206 with exact slice and Content-Range",
    description: "A valid byte-range GetObject must return 206 Partial Content with exact bytes matching the requested range.",
    tags: ["s3", "range", "integrity"],
  },
  s3_range_416_enforced: {
    title: "Out-of-bounds Range GET returns HTTP 416 InvalidRange",
    description: "A GetObject with a byte range starting past the object's end must be rejected with HTTP 416.",
    tags: ["s3", "range", "http"],
  },
  s3_copy_object_etag: {
    title: "CopyObject returns exact ETag of source object",
    description: "CopyObject must return an ETag matching the source object's MD5 ETag.",
    tags: ["s3", "copy", "integrity"],
  },
  s3_copy_object_exact: {
    title: "Copied object reads back exact source bytes",
    description: "GetObject on the destination key after CopyObject must return the exact bytes of the source object.",
    tags: ["s3", "copy", "integrity"],
  },
  s3_copy_object_durable: {
    title: "Copied object remains durable (never 404)",
    description: "GetObject on a committed CopyObject destination must not return 404 NotFound.",
    tags: ["s3", "copy", "durability"],
  },
  s3_delete_objects_response_ok: {
    title: "Batch DeleteObjects reports all requested keys deleted without errors",
    description: "A 200 OK DeleteObjects batch response must have empty Errors and report every requested key in Deleted.",
    tags: ["s3", "batch_delete"],
  },
  s3_delete_objects_no_resurrection: {
    title: "Keys removed by batch DeleteObjects stay absent (404)",
    description: "After batch DeleteObjects confirms deletion, subsequent GetObject on those keys must return 404 rather than resurrecting them.",
    tags: ["s3", "batch_delete", "linearizability"],
  },

  // --- Auth, SigV4, Presigned, Multi-tenant Policy & ACL ---
  s3_sigv4_rejects_bad_signature: {
    title: "SigV4 rejects tampered request signature with 403",
    description: "A request carrying a corrupted SigV4 signature must be rejected with HTTP 403 SignatureDoesNotMatch.",
    tags: ["s3", "auth", "sigv4"],
  },
  s3_sigv4_rejects_skewed_time: {
    title: "SigV4 rejects excessive clock skew with 403",
    description: "A request signed with a timestamp > 15 minutes from server time must be rejected with HTTP 403 RequestTimeTooSkewed.",
    tags: ["s3", "auth", "sigv4"],
  },
  s3_presigned_get_exact: {
    title: "Valid presigned GET URL serves exact object payload",
    description: "A SigV4 query-presigned GET request must return 200 OK with the exact object body.",
    tags: ["s3", "auth", "presigned"],
  },
  s3_presigned_expired_rejected: {
    title: "Expired presigned GET URL is rejected with 403",
    description: "A SigV4 query-presigned GET request past X-Amz-Expires must be rejected with HTTP 403 AccessDenied.",
    tags: ["s3", "auth", "presigned"],
  },
  s3_vhost_routing_ok: {
    title: "Virtual-hosted-style bucket Host header routes to exact object",
    description: "A GetObject addressed via virtual-hosted Host (<bucket>.s3...) must resolve the bucket and return the exact object body.",
    tags: ["s3", "routing", "http"],
  },
  s3_sigv4_requires_host_signed: {
    title: "SigV4 rejects requests omitting host from SignedHeaders with 403",
    description: "A SigV4 request whose SignedHeaders omits 'host' must be rejected with HTTP 403.",
    tags: ["s3", "auth", "sigv4"],
  },
  s3_sigv4_requires_amz_headers_signed: {
    title: "SigV4 rejects unsigned x-amz-* headers with 403",
    description: "A SigV4 request carrying an x-amz-* header missing from SignedHeaders must be rejected with HTTP 403.",
    tags: ["s3", "auth", "sigv4"],
  },
  s3_adv_presign_override_exact: {
    title: "Presigned GET with response-* query overrides applies exact headers",
    description: "A signed presigned GET including response-content-type/disposition query overrides must return 200 with those exact response headers and body.",
    tags: ["s3", "auth", "presigned"],
  },
  s3_adv_presign_tamper_rejected: {
    title: "Tampering with presigned GET query overrides is rejected with 403",
    description: "Modifying a signed response-* query parameter on a presigned GET URL must fail signature verification with HTTP 403.",
    tags: ["s3", "auth", "presigned"],
  },
  s3_auth_bucket_tagging_roundtrip: {
    title: "PutBucketTagging/GetBucketTagging round-trips exact tag set",
    description: "GetBucketTagging after PutBucketTagging must return the exact key/value tag set.",
    tags: ["s3", "tagging", "bucket"],
  },
  s3_auth_policy_public_read_exact: {
    title: "Bucket policy allowing anonymous s3:GetObject serves exact body",
    description: "An anonymous GET against a bucket whose policy allows Principal='*' s3:GetObject must return 200 OK with the exact object payload.",
    tags: ["s3", "auth", "policy"],
  },
  s3_auth_policy_explicit_deny_enforced: {
    title: "Bucket policy explicit Deny overrides Allow with 403",
    description: "When a bucket policy contains both Allow and explicit Deny for s3:GetObject, anonymous GET must be rejected with HTTP 403.",
    tags: ["s3", "auth", "policy"],
  },
  s3_auth_scoped_prefix_isolation: {
    title: "Prefix-scoped tenant credential is denied outside its prefix with 403",
    description: "A tenant credential scoped to a specific key prefix must receive HTTP 403 when attempting operations outside that prefix.",
    tags: ["s3", "auth", "multi_tenant"],
  },
  s3_auth_rotated_old_secret_rejected: {
    title: "Rotated credential immediately rejects old secret key with 403",
    description: "After rotating a tenant credential secret via admin API, requests signed with the previous secret must be rejected with HTTP 403.",
    tags: ["s3", "auth", "multi_tenant"],
  },
  s3_auth_bucket_acl_xml_valid: {
    title: "GetBucketAcl response includes AccessControlPolicy marker",
    description: "A 200 OK GET /<bucket>?acl response body must contain the 'AccessControlPolicy' substring.",
    tags: ["s3", "auth", "acl"],
  },

  // --- Browser compatibility (CORS, Presigned POST, Multi-range, Conditional DELETE) ---
  s3_cors_get_exact: {
    title: "PutBucketCors/GetBucketCors round-trips exact CORS rules",
    description: "GetBucketCors after PutBucketCors must return the configured AllowedOrigins, AllowedMethods, and ExposeHeaders.",
    tags: ["s3", "cors", "browser"],
  },
  s3_cors_preflight_headers_exact: {
    title: "CORS OPTIONS preflight returns exact Access-Control-* headers",
    description: "An OPTIONS preflight for an allowed origin and method must return 200 with matching Access-Control-Allow-Origin and Access-Control-Allow-Methods.",
    tags: ["s3", "cors", "browser"],
  },
  s3_cors_disallowed_origin_rejected: {
    title: "CORS OPTIONS preflight rejects disallowed origin with 403",
    description: "An OPTIONS preflight from an origin not matching any CORS rule must be rejected with HTTP 403.",
    tags: ["s3", "cors", "browser"],
  },
  s3_cors_live_headers_exact: {
    title: "Actual GET with allowed Origin attaches live CORS response headers",
    description: "A GET request carrying an allowed Origin header must include matching Access-Control-Allow-Origin and Access-Control-Expose-Headers.",
    tags: ["s3", "cors", "browser"],
  },
  s3_post_201_exact: {
    title: "Presigned POST upload returns 201 XML with exact Bucket, Key, and ETag",
    description: "A valid SigV4 multipart/form-data presigned POST with success_action_status=201 must return HTTP 201 and PostResponse XML matching Bucket, Key, and MD5 ETag.",
    tags: ["s3", "presigned_post", "browser"],
  },
  s3_post_get_exact: {
    title: "Object uploaded via presigned POST reads back exact bytes and Content-Type",
    description: "GetObject of a presigned POST upload must return the exact uploaded body and Content-Type.",
    tags: ["s3", "presigned_post", "integrity"],
  },
  s3_post_303_redirect_exact: {
    title: "Presigned POST with success_action_redirect returns 303 Location",
    description: "A valid presigned POST specifying success_action_redirect must return HTTP 303 with Location containing bucket, key, and etag query params.",
    tags: ["s3", "presigned_post", "browser"],
  },
  s3_post_expired_rejected: {
    title: "Expired presigned POST policy is rejected with 403",
    description: "A presigned POST whose policy expiration timestamp is in the past must be rejected with HTTP 403.",
    tags: ["s3", "presigned_post", "auth"],
  },
  s3_post_tampered_rejected: {
    title: "Tampered presigned POST signature is rejected with 403",
    description: "A presigned POST with a modified signature or policy must be rejected with HTTP 403.",
    tags: ["s3", "presigned_post", "auth"],
  },
  s3_post_unsigned_field_rejected: {
    title: "Presigned POST with extra unsigned form field is rejected with 403",
    description: "A presigned POST carrying a form field not authorized by the signed policy conditions must be rejected with HTTP 403.",
    tags: ["s3", "presigned_post", "auth"],
  },
  s3_post_oversize_rejected: {
    title: "Presigned POST violating content-length-range is rejected with 400",
    description: "A presigned POST whose file payload exceeds the policy's content-length-range maximum must be rejected with HTTP 400 EntityTooLarge.",
    tags: ["s3", "presigned_post", "browser"],
  },
  s3_multirange_206_exact: {
    title: "Multi-range GET returns 206 multipart/byteranges with exact slices",
    description: "A multi-range GetObject must return HTTP 206 multipart/byteranges containing exact Content-Range headers and byte slices for every requested subrange.",
    tags: ["s3", "range", "http"],
  },
  s3_cond_delete_mismatch_rejected: {
    title: "Conditional DELETE with mismatched If-Match is rejected with 412",
    description: "DeleteObject carrying a non-matching If-Match ETag must fail with HTTP 412 PreconditionFailed.",
    tags: ["s3", "cas", "delete"],
  },
  s3_cond_delete_match_deleted: {
    title: "Conditional DELETE with matching If-Match deletes object",
    description: "After conditional DeleteObject with matching If-Match succeeds, GetObject must return 404 NotFound.",
    tags: ["s3", "cas", "delete"],
  },

  // --- Checksums and GetObjectAttributes ---
  s3_checksum_put_crc32c_exact: {
    title: "PutObject with CRC32C returns exact ChecksumCRC32C",
    description: "PutObject supplying a valid CRC32C checksum must echo the exact ChecksumCRC32C in the response.",
    tags: ["s3", "checksum", "integrity"],
  },
  s3_checksum_head_checksum_enabled_exact: {
    title: "HeadObject with ChecksumMode=ENABLED returns exact ChecksumCRC32C",
    description: "HeadObject with x-amz-checksum-mode=ENABLED must return the exact stored ChecksumCRC32C.",
    tags: ["s3", "checksum", "metadata"],
  },
  s3_checksum_get_checksum_enabled_exact: {
    title: "GetObject with ChecksumMode=ENABLED returns exact bytes and ChecksumCRC32C",
    description: "GetObject with x-amz-checksum-mode=ENABLED must return exact payload bytes and matching ChecksumCRC32C.",
    tags: ["s3", "checksum", "integrity"],
  },
  s3_checksum_bad_digest_rejected: {
    title: "PutObject with corrupted CRC32C checksum is rejected with 400",
    description: "PutObject supplying an intentionally wrong ChecksumCRC32C must be rejected with HTTP 400 BadDigest.",
    tags: ["s3", "checksum", "integrity"],
  },
  s3_checksum_aws_chunked_trailer_put_exact: {
    title: "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER PutObject echoes exact CRC32C",
    description: "When a signed aws-chunked PutObject with trailing x-amz-checksum-crc32c returns HTTP 200, its response header must echo the exact CRC32C digest.",
    tags: ["s3", "checksum", "streaming"],
  },
  s3_checksum_multipart_composite_checksum_exact: {
    title: "Multipart SHA-256 upload returns exact composite checksum",
    description: "CompleteMultipartUpload with per-part SHA-256 checksums must compute and return the exact S3 composite ChecksumSHA256 with '-N' suffix.",
    tags: ["s3", "checksum", "multipart"],
  },
  s3_checksum_get_object_attributes_page1_exact: {
    title: "GetObjectAttributes page 1 returns exact ETag, Size, Checksum, and first part",
    description: "GetObjectAttributes with MaxParts=1 must return exact ETag, ObjectSize, composite SHA-256 Checksum, TotalPartsCount=2, IsTruncated=true, and part 1.",
    tags: ["s3", "checksum", "attributes"],
  },
  s3_checksum_get_object_attributes_page2_exact: {
    title: "GetObjectAttributes page 2 returns second part via PartNumberMarker",
    description: "GetObjectAttributes with MaxParts=1 and PartNumberMarker='1' must return part 2 with IsTruncated=false and exact part size and SHA-256 checksum.",
    tags: ["s3", "checksum", "attributes"],
  },

  // --- Lifecycle ---
  s3_lifecycle_config_roundtrip: {
    title: "PutBucketLifecycleConfiguration/GetBucketLifecycleConfiguration round-trips rules",
    description: "GetBucketLifecycleConfiguration must return the configured expiration rules with matching IDs and prefixes.",
    tags: ["s3", "lifecycle"],
  },
  s3_lifecycle_keeper_preserved: {
    title: "Lifecycle expiration never deletes non-matching keeper prefix",
    description: "While lifecycle sweeps expiring prefixes, objects outside the expiration rule prefix must remain intact with exact bytes.",
    tags: ["s3", "lifecycle", "durability"],
  },
  s3_lifecycle_noncurrent_preserved_latest: {
    title: "NoncurrentVersionExpiration preserves latest object version",
    description: "When lifecycle expires noncurrent versions, the current version of the object must remain intact and readable.",
    tags: ["s3", "lifecycle", "versioning", "durability"],
  },

  // --- Metadata, encoding, response overrides ---
  s3_metadata_head_exact: {
    title: "HeadObject returns exact user metadata, Cache-Control, and Content-Disposition",
    description: "HeadObject must preserve custom x-amz-meta-* entries and standard HTTP metadata headers exactly as uploaded.",
    tags: ["s3", "metadata"],
  },
  s3_metadata_get_exact: {
    title: "GetObject returns exact user metadata and body",
    description: "GetObject must preserve custom x-amz-meta-* entries, standard HTTP headers, and exact object bytes.",
    tags: ["s3", "metadata", "integrity"],
  },
  s3_copy_preserves_metadata: {
    title: "CopyObject (COPY directive) preserves source metadata",
    description: "CopyObject without MetadataDirective=REPLACE must carry over the source object's user metadata and standard headers.",
    tags: ["s3", "metadata", "copy"],
  },
  s3_copy_replaces_metadata: {
    title: "CopyObject (REPLACE directive) replaces source metadata cleanly",
    description: "CopyObject with MetadataDirective=REPLACE must drop old x-amz-meta-* keys and apply only the replacement metadata.",
    tags: ["s3", "metadata", "copy"],
  },
  s3_metadata_too_large_rejected: {
    title: "PutObject exceeding 2 KiB user metadata limit is rejected with 400",
    description: "PutObject with > 2 KiB of x-amz-meta-* headers must be rejected with HTTP 400 MetadataTooLarge.",
    tags: ["s3", "metadata"],
  },
  s3_encoding_type_url_xml_valid: {
    title: "ListObjectsV2 encoding-type=url URL-encodes special characters in XML",
    description: "ListObjectsV2 with encoding-type=url must emit <EncodingType>url</EncodingType> and properly URL-encode special key characters.",
    tags: ["s3", "listing", "encoding"],
  },
  s3_fetch_owner_valid: {
    title: "ListObjectsV2 fetch-owner=true includes <Owner> XML elements",
    description: "ListObjectsV2 with fetch-owner=true must populate Owner ID/DisplayName entries on listed objects.",
    tags: ["s3", "listing", "metadata"],
  },
  s3_response_overrides_exact: {
    title: "Signed GetObject response-* overrides set exact response headers",
    description: "GetObject with response-content-type, response-content-disposition, and response-cache-control query params must echo those exact headers.",
    tags: ["s3", "metadata", "http"],
  },

  // --- Object Lock (WORM) and Notifications ---
  worm_forbids_versioning_suspend: {
    title: "Object Lock bucket rejects suspending versioning with 409",
    description: "PutBucketVersioning(Suspended) on an Object-Lock-enabled bucket must be rejected with HTTP 409 InvalidBucketState.",
    tags: ["s3", "worm", "versioning"],
  },
  worm_compliance_delete_blocked: {
    title: "WORM COMPLIANCE object blocks deletion before RetainUntilDate",
    description: "Deleting a specific version protected by COMPLIANCE retention (even with BypassGovernanceRetention) must fail with HTTP 403 AccessDenied.",
    tags: ["s3", "worm", "security"],
  },
  worm_compliance_version_intact: {
    title: "WORM COMPLIANCE object remains readable with exact bytes and headers",
    description: "After a blocked delete attempt, a COMPLIANCE-locked version must remain readable with exact body and Object Lock headers.",
    tags: ["s3", "worm", "durability"],
  },
  worm_governance_delete_blocked_without_bypass: {
    title: "WORM GOVERNANCE object blocks deletion without bypass header",
    description: "Deleting a GOVERNANCE-locked version without x-amz-bypass-governance-retention:true must be rejected with HTTP 403 AccessDenied.",
    tags: ["s3", "worm", "security"],
  },
  s3_notification_config_roundtrip: {
    title: "PutBucketNotificationConfiguration/GetBucketNotificationConfiguration round-trips rules",
    description: "GetBucketNotificationConfiguration must return the configured webhook/topic notification rules.",
    tags: ["s3", "notifications"],
  },

  // --- Multi-Raft sharding, splits, transfers, cross-shard snapshots, bucket-config fan-out ---
  admin_shards_get_no_5xx: {
    title: "GET /_admin/cluster/shards never returns 5xx",
    description: "GET /_admin/cluster/shards (excluding transient 503/403) must return HTTP status < 500.",
    tags: ["admin", "sharding", "http"],
  },
  admin_shards_json_valid: {
    title: "GET /_admin/cluster/shards returns valid JSON",
    description: "A 200 OK GET /_admin/cluster/shards response must parse cleanly as JSON.",
    tags: ["admin", "sharding"],
  },
  shard_map_hash_coverage_exact: {
    title: "ShardMap hash ranges strictly tile [0, u64::MAX] without gaps or overlap",
    description: "Every reported ShardMap must have epoch >= 1 and shard ranges contiguously tiling [0, 2^64-1] with no gaps or overlaps.",
    tags: ["sharding", "consensus"],
  },
  shard_overlap_split_coverage_valid: {
    title: "Concurrent overlapping shard split preserves exact hash tiling",
    description: "When a second shard split runs concurrently with another split, the resulting ShardMap must strictly tile [0, u64::MAX].",
    tags: ["sharding", "concurrency"],
  },
  shard_overlap_split_json_valid: {
    title: "Concurrent overlapping shard split returns valid JSON",
    description: "A 200 OK response from a concurrent POST /_admin/cluster/shards/split must parse as valid JSON.",
    tags: ["admin", "sharding"],
  },
  s3_split_concurrent_policy_deny_enforced: {
    title: "Bucket policy Deny committed during shard split is enforced on all shards",
    description: "Once PutBucketPolicy(Deny) returns 204 during a concurrent shard split, anonymous GET on keys routed to any child shard must return 403.",
    tags: ["sharding", "policy", "security"],
  },
  s3_split_concurrent_put_etag: {
    title: "PutObject concurrent with shard split returns exact MD5 ETag",
    description: "Every committed PutObject racing against a shard split must return its exact MD5 ETag.",
    tags: ["sharding", "concurrency", "integrity"],
  },
  s3_split_concurrent_no_torn_read: {
    title: "GetObject concurrent with shard split never returns a torn value",
    description: "Every 200 OK GetObject racing against a shard split must return a complete valid write payload with matching ETag.",
    tags: ["sharding", "concurrency", "integrity"],
  },
  s3_split_concurrent_list_no_duplicates: {
    title: "Cross-shard ListObjectsV2 during split returns no duplicate keys",
    description: "ListObjectsV2 racing against a shard split must never return duplicate keys across parent/child shard boundaries.",
    tags: ["sharding", "listing", "concurrency"],
  },
  s3_split_concurrent_list_untouched_present: {
    title: "Cross-shard ListObjectsV2 during split retains untouched keys",
    description: "ListObjectsV2 racing against a shard split must continue returning pre-existing untouched keys.",
    tags: ["sharding", "listing", "durability"],
  },
  s3_split_concurrent_lin_get: {
    title: "Post-split GetObject matches latest committed concurrent write",
    description: "After concurrent split writes finish, reading each written key must return a valid committed sequence (never losing the latest confirmed write).",
    tags: ["sharding", "linearizability"],
  },
  shard_split_result_valid: {
    title: "POST /_admin/cluster/shards/split returns valid increased-epoch tiled ShardMap",
    description: "A 200 OK shard split response must parse as JSON with strictly higher epoch, increased shard count, and exact [0, u64::MAX] coverage.",
    tags: ["admin", "sharding"],
  },
  admin_shards_split_no_5xx: {
    title: "POST /_admin/cluster/shards/split never returns unexpected 5xx",
    description: "Shard split requests (excluding expected 409/503/403) must return HTTP status < 500.",
    tags: ["admin", "sharding", "http"],
  },
  s3_post_split_sentinel_intact: {
    title: "Sentinel object remains intact after shard split",
    description: "After a shard split, GetObject on the sentinel key from a peer node must return the exact sentinel body.",
    tags: ["sharding", "durability"],
  },
  s3_post_split_sentinel_durable: {
    title: "Sentinel object never returns 404 after shard split",
    description: "After a shard split, GetObject on the committed sentinel key must not return 404 NotFound.",
    tags: ["sharding", "durability"],
  },
  s3_post_split_object_intact: {
    title: "Pre-split object remains intact after shard split",
    description: "An object written before a shard split must read back with an intact committed payload on a peer node afterward.",
    tags: ["sharding", "durability", "integrity"],
  },
  s3_post_split_object_durable: {
    title: "Pre-split object never returns 404 after shard split",
    description: "A committed pre-split object must not disappear with 404 after shard splitting.",
    tags: ["sharding", "durability"],
  },
  s3_post_split_list_contains_key: {
    title: "Post-split ListObjectsV2 includes committed pre-split key",
    description: "After a shard split, cross-shard ListObjectsV2 must include the committed pre-split object key.",
    tags: ["sharding", "listing", "durability"],
  },
  s3_post_transfer_sentinel_intact: {
    title: "Sentinel object remains intact after Raft leader transfer",
    description: "After transferring a shard's Raft leadership to another voter, GetObject on the sentinel key must return the exact sentinel body.",
    tags: ["sharding", "raft", "durability"],
    topology: "multi_node",
  },
  s3_post_transfer_sentinel_durable: {
    title: "Sentinel object never returns 404 after Raft leader transfer",
    description: "After a Raft leader transfer, GetObject on the committed sentinel key must not return 404 NotFound.",
    tags: ["sharding", "raft", "durability"],
    topology: "multi_node",
  },
  admin_shards_transfer_no_5xx: {
    title: "POST /_admin/cluster/shards/transfer never returns unexpected 5xx",
    description: "Shard leader transfer requests (excluding expected 409/503/403) must return HTTP status < 500.",
    tags: ["admin", "sharding", "http"],
    topology: "multi_node",
  },
  s3_cross_shard_list_no_duplicates: {
    title: "Cross-shard ListObjectsV2 contains no duplicate keys",
    description: "Scatter-gather ListObjectsV2 across multiple shards must return unique keys with no duplicates.",
    tags: ["sharding", "listing"],
  },
  s3_cross_shard_list_causal_snapshot: {
    title: "Cross-shard ListObjectsV2 obeys causal snapshot monotonicity",
    description: "If key B was committed strictly after key A across shards, a single cross-shard ListObjectsV2 observing B must also observe A.",
    tags: ["sharding", "listing", "linearizability"],
  },
  s3_delete_bucket_rollback_preserves_versioning: {
    title: "Aborted DeleteBucket rollback preserves bucket versioning on Group 0",
    description: "When DeleteBucket races with a live write and aborts with 409, Group 0 must retain Versioning=Enabled.",
    tags: ["sharding", "bucket", "versioning"],
  },
  s3_delete_bucket_rollback_preserves_cors: {
    title: "Aborted DeleteBucket rollback preserves bucket CORS on Group 0",
    description: "When DeleteBucket races with a live write and aborts with 409, Group 0 must retain the configured CORS rules.",
    tags: ["sharding", "bucket", "cors"],
  },
  s3_delete_bucket_rollback_shard_versioning_intact: {
    title: "Aborted DeleteBucket rollback preserves versioning on all data shards",
    description: "After a rolled-back DeleteBucket, PutObject routed to any data shard must still generate a non-null VersionId.",
    tags: ["sharding", "bucket", "versioning"],
  },
  s3_policy_fanout_deny_enforced: {
    title: "Bucket policy Deny is enforced on every shard once visible on Group 0",
    description: "Once Group 0 reports an explicit Deny bucket policy (even if PutBucketPolicy returned 503 mid-fan-out), anonymous GET on every shard must return 403 rather than 200.",
    tags: ["sharding", "policy", "security", "fanout"],
  },
  s3_versioning_fanout_enforced: {
    title: "Bucket versioning is enforced on every shard once visible on Group 0",
    description: "Once Group 0 reports Versioning=Enabled (even if PutBucketVersioning returned 503 mid-fan-out), PutObject on every shard must generate a non-null VersionId.",
    tags: ["sharding", "versioning", "fanout"],
  },

  // --- Streaming, JBOD drives, KV pagination ---
  stream_put_etag_exact: {
    title: "Streaming chunked PutObject returns exact MD5 ETag",
    description: "A large streaming PutObject (spanning multiple stream chunks) must return the exact MD5 ETag.",
    tags: ["s3", "streaming", "integrity"],
  },
  stream_head_exact: {
    title: "Streaming object HeadObject returns exact Content-Length and ETag",
    description: "HeadObject on a streamed multi-chunk object must report exact byte length and MD5 ETag.",
    tags: ["s3", "streaming", "metadata"],
  },
  stream_get_exact: {
    title: "Streaming object GetObject returns exact bytes and SHA-256",
    description: "GetObject on a streamed multi-chunk object must return exact byte length and SHA-256 digest.",
    tags: ["s3", "streaming", "integrity"],
  },
  stream_cross_chunk_range_exact: {
    title: "Range GET spanning stream chunk boundaries returns exact slice",
    description: "A Range GET crossing internal stream chunk boundaries must return HTTP 206 with the exact expected byte slice.",
    tags: ["s3", "streaming", "range"],
  },
  stream_multirange_exact: {
    title: "Multi-range GET on streamed object returns exact multipart slices",
    description: "A multi-range GET across stream chunks must return 206 multipart/byteranges matching every requested slice.",
    tags: ["s3", "streaming", "range"],
  },
  stream_chunked_mpu_checksum_exact: {
    title: "Chunked streaming multipart upload returns exact composite SHA-256",
    description: "A chunked streaming multipart upload with per-part SHA-256 checksums must return the exact composite ChecksumSHA256.",
    tags: ["s3", "streaming", "multipart", "checksum"],
  },
  stream_chunked_mpu_exact: {
    title: "Chunked streaming multipart upload reads back exact bytes and SHA-256",
    description: "GetObject after completing a chunked streaming multipart upload must match exact combined length and SHA-256.",
    tags: ["s3", "streaming", "multipart", "integrity"],
  },
  stream_chunked_mpu_checksum_no_400: {
    title: "Valid streaming multipart checksum upload never fails with 400",
    description: "A valid streaming multipart upload with accurate SHA-256 checksums must not fail with HTTP 400 BadDigest.",
    tags: ["s3", "streaming", "multipart", "checksum"],
  },
  jbod_admin_drives_valid: {
    title: "GET /_admin/drives returns valid JBOD drive status JSON",
    description: "A 200 OK GET /_admin/drives response must parse cleanly and expose at least one drive entry with valid status fields.",
    tags: ["admin", "jbod", "storage"],
  },
  jbod_metrics_exposed: {
    title: "/metrics exposes JBOD drive health gauges",
    description: "When JBOD drives are configured, /metrics must expose sanguine_jbod_drives_total, sanguine_jbod_drives_healthy, and sanguine_jbod_drives_offline series.",
    tags: ["observability", "jbod", "metrics"],
  },
  jbod_drive_marked_offline: {
    title: "Injected drive I/O fault transitions affected JBOD drive offline",
    description: "After isolating a JBOD drive via admin fault/offline action, /_admin/drives must reflect the drive as offline.",
    tags: ["jbod", "storage", "fault_isolation"],
  },
  jbod_degraded_rw_ok: {
    title: "Cluster continues serving exact reads/writes with degraded JBOD drive",
    description: "With a JBOD drive offline, reading existing objects and writing/reading a new object must succeed with exact bytes.",
    tags: ["jbod", "storage", "availability"],
  },
  kv_paginated_list_v2_exact: {
    title: "Paginated ListObjectsV2 returns exact complete sorted key set",
    description: "Walking ListObjectsV2 across continuation tokens must return every expected key in exact sorted order with no duplicates or omissions.",
    tags: ["s3", "listing", "kv"],
  },
  kv_paginated_list_versions_exact: {
    title: "Paginated ListObjectVersions returns exact versions and delete markers",
    description: "Walking ListObjectVersions across key/version-id markers must return every committed version and delete marker without duplicates or drops.",
    tags: ["s3", "listing", "versioning", "kv"],
  },

  // --- Versioning and Tagging ---
  s3_versioning_status_enabled: {
    title: "GetBucketVersioning reports Enabled after PutBucketVersioning",
    description: "After PutBucketVersioning(Enabled) succeeds, GetBucketVersioning must return Status='Enabled'.",
    tags: ["s3", "versioning"],
  },
  s3_versioning_generates_version_id: {
    title: "PutObject into versioned bucket generates non-null VersionId",
    description: "Every committed PutObject into an Enabled-versioning bucket must return a non-empty, non-'null' VersionId.",
    tags: ["s3", "versioning"],
  },
  s3_versioning_distinct_ids: {
    title: "Overwriting versioned key produces distinct VersionIds",
    description: "Two sequential PutObject calls to the same key in a versioned bucket must receive distinct VersionIds.",
    tags: ["s3", "versioning"],
  },
  s3_versioning_get_exact: {
    title: "GetObject by explicit noncurrent VersionId returns exact historical bytes",
    description: "Reading a noncurrent VersionId must return that exact version's body and VersionId header.",
    tags: ["s3", "versioning", "integrity"],
  },
  s3_versioning_noncurrent_durable: {
    title: "Noncurrent object version remains durable (never 404)",
    description: "After overwriting a key in a versioned bucket, GetObject with the prior VersionId must not return 404.",
    tags: ["s3", "versioning", "durability"],
  },
  s3_versioning_delete_creates_marker: {
    title: "Unversioned DELETE in versioned bucket creates a Delete Marker",
    description: "DeleteObject without VersionId in a versioned bucket must return DeleteMarker=true and a non-empty VersionId.",
    tags: ["s3", "versioning"],
  },
  s3_versioning_dm_hides_key: {
    title: "Delete Marker hides current key from unversioned GetObject (404)",
    description: "When the current version of a key is a Delete Marker, an unversioned GetObject must return 404 rather than 200.",
    tags: ["s3", "versioning"],
  },
  s3_versioning_list_contains_all: {
    title: "ListObjectVersions includes all committed versions and Delete Markers",
    description: "ListObjectVersions must include both v1 and v2 in Versions and the Delete Marker in DeleteMarkers.",
    tags: ["s3", "versioning", "listing"],
  },
  s3_versioning_bucket_not_empty_enforced: {
    title: "DeleteBucket on versioned bucket with versions/markers fails with 409",
    description: "Deleting a versioned bucket that still contains object versions or delete markers must be rejected with HTTP 409 BucketNotEmpty.",
    tags: ["s3", "versioning", "bucket"],
  },
  s3_versioning_dm_restore_exact: {
    title: "Deleting Delete Marker restores prior current version with exact bytes",
    description: "After deleting the Delete Marker by VersionId, unversioned GetObject must restore v2 with exact VersionId and body.",
    tags: ["s3", "versioning", "integrity"],
  },
  s3_versioning_dm_restore_durable: {
    title: "Version restored by deleting Delete Marker stays readable (never 404)",
    description: "After deleting the Delete Marker by VersionId, unversioned GetObject must not return 404.",
    tags: ["s3", "versioning", "durability"],
  },
  s3_tagging_roundtrip_exact: {
    title: "PutObjectTagging/GetObjectTagging round-trips exact tag set",
    description: "GetObjectTagging must return the exact set of key/value tags written by PutObjectTagging.",
    tags: ["s3", "tagging"],
  },
  s3_tagging_update_exact: {
    title: "PutObjectTagging overwrites previous tag set cleanly",
    description: "A second PutObjectTagging must replace the prior tag set so GetObjectTagging returns only the updated tags.",
    tags: ["s3", "tagging"],
  },
  s3_tagging_invalid_rejected: {
    title: "PutObjectTagging with > 10 tags is rejected with 400",
    description: "Supplying more than 10 object tags in PutObjectTagging must be rejected with HTTP 400 InvalidTag.",
    tags: ["s3", "tagging"],
  },
  s3_tagging_delete_exact: {
    title: "DeleteObjectTagging clears all object tags",
    description: "After DeleteObjectTagging succeeds, GetObjectTagging must return an empty TagSet.",
    tags: ["s3", "tagging"],
  },
  s3_adv_ver_upc_assembled_exact: {
    title: "Cross-version UploadPartCopy assembles exact bytes from distinct versions",
    description: "Completing a multipart upload copied from distinct source versions via CopySourceVersionId must read back the exact combined bytes.",
    tags: ["s3", "versioning", "multipart", "copy"],
  },
  s3_adv_ver_upc_parts_exact: {
    title: "Cross-version UploadPartCopy partNumber reads return exact per-part bytes",
    description: "GetObject?partNumber=1 and partNumber=2 on a cross-version UploadPartCopy object must match each copied source version slice.",
    tags: ["s3", "versioning", "multipart", "copy"],
  },
  s3_adv_ver_isolation_exact: {
    title: "Per-version tags and metadata stay isolated across object versions",
    description: "Mutating tags on v2 must leave v1's tags, metadata, and body completely untouched.",
    tags: ["s3", "versioning", "tagging", "isolation"],
  },
  s3_adv_susp_null_replaces_null_keeps_v1: {
    title: "Suspended-versioning overwrite replaces null version while preserving v1",
    description: "In a Suspended-versioning bucket, overwriting replaces the 'null' version without altering pre-existing non-'null' version v1.",
    tags: ["s3", "versioning"],
  },
  s3_adv_susp_dm_null_keeps_v1: {
    title: "Suspended-versioning delete writes null Delete Marker while keeping v1",
    description: "In a Suspended-versioning bucket, unversioned DELETE creates a 'null' Delete Marker hiding current GET while keeping v1 readable by VersionId.",
    tags: ["s3", "versioning"],
  },
  s3_adv_susp_list_versions_paginated_exact: {
    title: "Paginated ListObjectVersions in suspended bucket lists all null and versioned entries",
    description: "Walking ListObjectVersions across markers in a Suspended-versioning bucket must include every surviving version and null delete marker without duplicates.",
    tags: ["s3", "versioning", "listing"],
  },
} as const satisfies Record<string, CatalogMeta>;

/**
 * Bound-LTE (`always` with `bound_lte` guidance) assertions emitted by the driver.
 * Gives Savescum's explorer distance-to-violation guidance.
 */
export const BOUND_LTE_ASSERTION_CATALOG = {
  raft_log_bounded_after_compaction: {
    title: "Raft in-memory log stays bounded after compaction",
    description: "After snapshot compaction runs, the trailing in-memory Raft log_len reported by /healthz must stay <= 512 entries.",
    tags: ["raft", "snapshot", "bounds"],
  },
  blob_count_bounded: {
    title: "Total stored blobs stay bounded relative to live blobs",
    description: "Total blobCount reported by /healthz must not exceed liveBlobCount + 256.",
    tags: ["storage", "gc", "bounds"],
  },
  s3_cas_if_none_match_unique_winner: {
    title: "Concurrent If-None-Match='*' race elects at most 1 winner",
    description: "Across concurrent PutObject If-None-Match='*' racers on a fresh key, winners.length must be <= 1.",
    tags: ["s3", "cas", "linearizability", "bounds"],
  },
  s3_adv_cas_mpu_unique_winner: {
    title: "Concurrent conditional CompleteMultipartUpload race elects at most 1 winner",
    description: "Across concurrent CompleteMultipartUpload If-None-Match='*' racers on a fresh key, winners.length must be <= 1.",
    tags: ["s3", "cas", "multipart", "bounds"],
    topology: "multi_node",
  },
  s3_cas_c16_unique_winner: {
    title: "16-way If-None-Match='*' CAS storm elects at most 1 winner",
    description: "Across 16 concurrent PutObject If-None-Match='*' racers, winners.length must be <= 1.",
    tags: ["s3", "cas", "concurrency", "bounds"],
  },
  s3_cas_c16_if_match_unique_winner: {
    title: "16-way If-Match CAS wave elects at most 1 winner per ETag",
    description: "Within each 16-way PutObject If-Match=<etag> contention wave, roundWinners.length must be <= 1.",
    tags: ["s3", "cas", "concurrency", "bounds"],
  },
} as const satisfies Record<string, CatalogMeta>;

/**
 * Assertions driven through `savescum.afterHealInvariant(...)` (separate union so `assertAlways`
 * cannot accidentally emit a second independent evaluation of the same ID).
 */
export const AFTER_HEAL_ASSERTION_CATALOG = {
  s3_post_heal_convergence_sweep: {
    title: "Post-heal convergence sweep observes no cluster or data divergence",
    description: "During an exclusive post-heal sweep (when active voters settle to healthy), no shard-map, golden/ listing, or golden-object divergence is observed.",
    tags: ["recovery", "convergence", "golden"],
  },
} as const satisfies Record<string, CatalogMeta>;

/**
 * Static `reachable` coverage witnesses emitted by the driver.
 * Dynamic node (`healthz_node_N_ok`, `s3_node_N_served`) and Golden Registry
 * (`s3_golden_scrub_<id>_ok`) witnesses are generated from topology/shared IDs below.
 */
export const STATIC_REACHABLE_CATALOG = {
  all_three_nodes_ready: {
    title: "Configured Sanguine cluster passed initial readiness checks",
    description: "All configured Sanguine nodes passed initial /healthz probes, and initial voters passed Raft leader election, SigV4 auth, and core bucket setup checks before workload start.",
    tags: ["lifecycle", "readiness"],
    origin: "workload",
  },
  raft_leader_failover_observed: {
    title: "Raft leader failover observed across healthz probes",
    description: "Coverage witness recording that healthz probes observed a change in reported Raft leader ID across rounds.",
    tags: ["raft", "failover", "coverage"],
    topology: "multi_node",
  },
  s3_lifecycle_sweeper_expired: {
    title: "Background lifecycle sweeper expired at least one object",
    description: "Coverage witness recording lifecycle_expired > 0 in /healthz telemetry.",
    tags: ["s3", "lifecycle", "coverage"],
  },
  ec_object_committed: {
    title: "Erasure-coded object committed",
    description: "Coverage witness recording ec_encoded > 0 in /healthz telemetry.",
    tags: ["storage", "ec", "coverage"],
    topology: "ec",
  },
  ec_shard_reconstructed: {
    title: "Erasure-coded shard reconstructed on read",
    description: "Coverage witness recording ec_reconstructed > 0 in /healthz telemetry.",
    tags: ["storage", "ec", "coverage"],
    topology: "ec",
  },
  ec_shard_repaired: {
    title: "Erasure-coded shard repaired in background",
    description: "Coverage witness recording ec_shards_repaired > 0 in /healthz telemetry.",
    tags: ["storage", "ec", "coverage"],
    topology: "ec",
  },
  raft_joint_config_committed: {
    title: "Raft joint consensus membership change committed",
    description: "Coverage witness recording joint_configs_committed > 0 during cluster membership reconfiguration.",
    tags: ["raft", "membership", "coverage"],
    topology: "four_node",
  },
  raft_snapshot_compacted: {
    title: "Raft log compacted into snapshot",
    description: "Coverage witness recording snapshot_index > 0 or snapshots_taken > 0 in /healthz telemetry.",
    tags: ["raft", "snapshot", "coverage"],
  },
  raft_install_snapshot_applied: {
    title: "Raft InstallSnapshot applied on a follower",
    description: "Coverage witness recording snapshots_installed > 0 in /healthz telemetry.",
    tags: ["raft", "snapshot", "coverage"],
    topology: "multi_node",
  },
  blob_anti_entropy_repaired: {
    title: "Blob anti-entropy repaired a missing or damaged blob",
    description: "Coverage witness recording repaired_blobs > 0 in /healthz telemetry.",
    tags: ["storage", "anti_entropy", "coverage"],
    topology: "multi_node",
  },
  blob_gc_reclaimed: {
    title: "Background blob GC reclaimed dead blobs",
    description: "Coverage witness recording gc_reclaimed > 0 in /healthz telemetry.",
    tags: ["storage", "gc", "coverage"],
  },
  s3_sigv4_clock_skew_403: {
    title: "SigV4 RequestTimeTooSkewed 403 observed",
    description: "Coverage witness recording a 403 RequestTimeTooSkewed response from SigV4 time-skew validation.",
    tags: ["s3", "auth", "sigv4", "coverage"],
  },
  s3_sigv4_bad_sig_403: {
    title: "SigV4 bad signature rejected with 403",
    description: "Coverage witness recording 403 rejection of a corrupted SigV4 signature.",
    tags: ["s3", "auth", "sigv4", "coverage"],
  },
  s3_presigned_get_ok: {
    title: "Presigned GET succeeded",
    description: "Coverage witness recording a verified 200 OK SigV4 presigned GET.",
    tags: ["s3", "auth", "presigned", "coverage"],
  },
  s3_presigned_expired_403: {
    title: "Expired presigned GET rejected with 403",
    description: "Coverage witness recording 403 rejection of an expired presigned GET URL.",
    tags: ["s3", "auth", "presigned", "coverage"],
  },
  s3_vhost_get_ok: {
    title: "Virtual-hosted-style GET succeeded",
    description: "Coverage witness recording a verified 200 OK virtual-hosted-style S3 GET.",
    tags: ["s3", "routing", "coverage"],
  },
  s3_sigv4_unsigned_host_403: {
    title: "Unsigned host header rejected with 403",
    description: "Coverage witness recording 403 rejection when SigV4 SignedHeaders omits 'host'.",
    tags: ["s3", "auth", "sigv4", "coverage"],
  },
  s3_sigv4_unsigned_amz_403: {
    title: "Unsigned x-amz-* header rejected with 403",
    description: "Coverage witness recording 403 rejection when an x-amz-* header is omitted from SigV4 SignedHeaders.",
    tags: ["s3", "auth", "sigv4", "coverage"],
  },
  s3_adv_presign_override_ok: {
    title: "Presigned GET response overrides verified",
    description: "Coverage witness recording verified response-* header overrides on a presigned GET.",
    tags: ["s3", "auth", "presigned", "coverage"],
  },
  s3_adv_presign_tamper_403_ok: {
    title: "Tampered presigned GET override rejected with 403",
    description: "Coverage witness recording 403 rejection of tampered presigned query overrides.",
    tags: ["s3", "auth", "presigned", "coverage"],
  },
  s3_cors_put_get_ok: {
    title: "Bucket CORS Put/Get roundtrip succeeded",
    description: "Coverage witness recording verified PutBucketCors/GetBucketCors roundtrip.",
    tags: ["s3", "cors", "coverage"],
  },
  s3_cors_preflight_200_ok: {
    title: "Allowed CORS preflight returned 200",
    description: "Coverage witness recording verified 200 OK CORS OPTIONS preflight.",
    tags: ["s3", "cors", "coverage"],
  },
  s3_cors_preflight_403_ok: {
    title: "Disallowed CORS preflight rejected with 403",
    description: "Coverage witness recording 403 rejection of a disallowed CORS origin preflight.",
    tags: ["s3", "cors", "coverage"],
  },
  s3_cors_live_headers_ok: {
    title: "Live CORS headers verified on GET",
    description: "Coverage witness recording verified Access-Control-* headers on an actual GET.",
    tags: ["s3", "cors", "coverage"],
  },
  s3_post_201_ok: {
    title: "Presigned POST 201 upload succeeded",
    description: "Coverage witness recording verified HTTP 201 presigned POST upload.",
    tags: ["s3", "presigned_post", "coverage"],
  },
  s3_post_303_ok: {
    title: "Presigned POST 303 redirect succeeded",
    description: "Coverage witness recording verified HTTP 303 presigned POST redirect.",
    tags: ["s3", "presigned_post", "coverage"],
  },
  s3_post_expired_403_ok: {
    title: "Expired presigned POST rejected with 403",
    description: "Coverage witness recording 403 rejection of an expired presigned POST policy.",
    tags: ["s3", "presigned_post", "coverage"],
  },
  s3_post_tampered_403_ok: {
    title: "Tampered presigned POST rejected with 403",
    description: "Coverage witness recording 403 rejection of a tampered presigned POST signature.",
    tags: ["s3", "presigned_post", "coverage"],
  },
  s3_post_unsigned_403_ok: {
    title: "Unsigned presigned POST field rejected with 403",
    description: "Coverage witness recording 403 rejection of an unauthorized presigned POST form field.",
    tags: ["s3", "presigned_post", "coverage"],
  },
  s3_post_oversize_400_ok: {
    title: "Oversize presigned POST rejected with 400",
    description: "Coverage witness recording 400 rejection of an oversize presigned POST payload.",
    tags: ["s3", "presigned_post", "coverage"],
  },
  s3_multirange_206_ok: {
    title: "Multi-range 206 GET verified",
    description: "Coverage witness recording verified 206 multipart/byteranges response.",
    tags: ["s3", "range", "coverage"],
  },
  s3_cond_delete_412_ok: {
    title: "Conditional DELETE mismatch rejected with 412",
    description: "Coverage witness recording 412 PreconditionFailed on mismatched conditional DELETE.",
    tags: ["s3", "cas", "delete", "coverage"],
  },
  s3_cond_delete_204_ok: {
    title: "Conditional DELETE match succeeded with 204",
    description: "Coverage witness recording successful conditional DELETE with matching If-Match.",
    tags: ["s3", "cas", "delete", "coverage"],
  },
  s3_cas_if_none_match_412: {
    title: "Concurrent If-None-Match loser received 412",
    description: "Coverage witness recording at least one 412 loser during an If-None-Match='*' race.",
    tags: ["s3", "cas", "coverage"],
  },
  s3_cas_if_none_match_won: {
    title: "Concurrent If-None-Match race committed a winner",
    description: "Coverage witness recording a single winning PutObject in an If-None-Match='*' race.",
    tags: ["s3", "cas", "coverage"],
  },
  s3_conditional_get_304_ok: {
    title: "Conditional GetObject returned 304 Not Modified",
    description: "Coverage witness recording HTTP 304 Not Modified for matching If-None-Match.",
    tags: ["s3", "cas", "coverage"],
  },
  s3_cas_if_match_412: {
    title: "PutObject If-Match mismatch rejected with 412",
    description: "Coverage witness recording HTTP 412 PreconditionFailed on mismatched If-Match PUT.",
    tags: ["s3", "cas", "coverage"],
  },
  s3_cas_if_match_ok: {
    title: "PutObject If-Match update succeeded",
    description: "Coverage witness recording a committed If-Match conditional overwrite.",
    tags: ["s3", "cas", "coverage"],
  },
  s3_adv_conc_storm_ok: {
    title: "Concurrent linearizability storm verified",
    description: "Coverage witness recording a completed concurrent read/write linearizability storm.",
    tags: ["s3", "concurrency", "linearizability", "coverage"],
  },
  s3_adv_conc_multinode_overlap_ok: {
    title: "Multi-node concurrent linearizability overlap verified",
    description: "Coverage witness recording overlapping concurrent operations across distinct cluster nodes.",
    tags: ["s3", "concurrency", "linearizability", "coverage"],
    topology: "multi_node",
  },
  s3_adv_self_copy_ok: {
    title: "Self-copy metadata replacement verified",
    description: "Coverage witness recording a verified self-CopyObject with MetadataDirective=REPLACE.",
    tags: ["s3", "copy", "metadata", "coverage"],
  },
  s3_adv_cas_mpu_412: {
    title: "Conditional CompleteMultipartUpload loser received 412",
    description: "Coverage witness recording a 412 loser during a conditional CompleteMultipartUpload race.",
    tags: ["s3", "cas", "multipart", "coverage"],
    topology: "multi_node",
  },
  s3_adv_cas_mpu_won: {
    title: "Conditional CompleteMultipartUpload race committed a winner",
    description: "Coverage witness recording a winning CompleteMultipartUpload in a conditional CAS race.",
    tags: ["s3", "cas", "multipart", "coverage"],
    topology: "multi_node",
  },
  s3_cas_c16_inm_clean_ok: {
    title: "c=16 If-None-Match race produced one winner with zero 503s",
    description: "Coverage witness recording a 16-way If-None-Match='*' CAS wave that elected exactly 1 winner with zero HTTP 503 responses.",
    tags: ["s3", "cas", "concurrency", "coverage"],
  },
  s3_cas_c16_if_match_clean_ok: {
    title: "c=16 If-Match contention wave completed without fast 503s",
    description: "Coverage witness recording a c=16 If-Match contention wave whose second wave committed a winner with zero fast (<150 ms) 503s.",
    tags: ["s3", "cas", "concurrency", "coverage"],
  },
  s3_wg_register_budget_exceeded: {
    title: "Wing-Gong linearizability checker hit search step budget",
    description: "Coverage witness noting a dense overlapping history exceeded the exact Wing-Gong search budget and was treated as inconclusive.",
    tags: ["s3", "linearizability", "coverage"],
  },
  s3_wg_register_lin_verified: {
    title: "Wing-Gong single-key register history verified linearizable",
    description: "Coverage witness recording an exact Wing-Gong linearization proof on an overlapping multi-op history.",
    tags: ["s3", "linearizability", "coverage"],
  },
  s3_checksum_put_checksum_ok: {
    title: "PutObject CRC32C checksum verified",
    description: "Coverage witness recording verified CRC32C PutObject.",
    tags: ["s3", "checksum", "coverage"],
  },
  s3_checksum_head_checksum_enabled_ok: {
    title: "HeadObject ChecksumMode=ENABLED verified",
    description: "Coverage witness recording verified CRC32C returned by HeadObject.",
    tags: ["s3", "checksum", "coverage"],
  },
  s3_checksum_bad_digest_400_ok: {
    title: "Corrupted CRC32C PutObject rejected with 400",
    description: "Coverage witness recording 400 BadDigest rejection of an invalid CRC32C.",
    tags: ["s3", "checksum", "coverage"],
  },
  s3_checksum_aws_chunked_trailer_ok: {
    title: "Signed aws-chunked trailing CRC32C PutObject verified",
    description: "Coverage witness recording verified STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER upload.",
    tags: ["s3", "checksum", "streaming", "coverage"],
  },
  s3_checksum_multipart_composite_checksum_ok: {
    title: "Multipart composite SHA-256 checksum verified",
    description: "Coverage witness recording verified composite SHA-256 on CompleteMultipartUpload.",
    tags: ["s3", "checksum", "multipart", "coverage"],
  },
  s3_checksum_get_object_attributes_ok: {
    title: "GetObjectAttributes page 1 verified",
    description: "Coverage witness recording verified GetObjectAttributes response.",
    tags: ["s3", "checksum", "attributes", "coverage"],
  },
  s3_checksum_get_object_attributes_paginated_ok: {
    title: "GetObjectAttributes page 2 pagination verified",
    description: "Coverage witness recording verified multi-page GetObjectAttributes pagination.",
    tags: ["s3", "checksum", "attributes", "coverage"],
  },
  gc_dedup_resurrection_ok: {
    title: "Deduplicated blob delete/resurrect race verified",
    description: "Coverage witness recording verified intact deduplicated blob across delete/re-create/GC.",
    tags: ["s3", "gc", "dedup", "coverage"],
  },
  gc_concurrent_read_race_ok: {
    title: "Concurrent GET during overwrite/GC race verified",
    description: "Coverage witness recording verified concurrent read/overwrite/GC race.",
    tags: ["s3", "gc", "concurrency", "coverage"],
  },
  s3_golden_registry_range_ok: {
    title: "Golden registry Range GET scrub verified",
    description: "Coverage witness recording verified boundary-straddling Range GET on a Golden Registry entry.",
    tags: ["s3", "golden", "range", "coverage"],
  },
  s3_lifecycle_config_ok: {
    title: "Bucket lifecycle configuration roundtrip verified",
    description: "Coverage witness recording verified Put/GetBucketLifecycleConfiguration.",
    tags: ["s3", "lifecycle", "coverage"],
  },
  s3_lifecycle_current_expired_ok: {
    title: "Lifecycle current-version expiration verified",
    description: "Coverage witness recording verified expiration of a current object matching a lifecycle rule.",
    tags: ["s3", "lifecycle", "coverage"],
  },
  s3_lifecycle_noncurrent_expired_ok: {
    title: "Lifecycle noncurrent-version expiration verified",
    description: "Coverage witness recording verified expiration of a noncurrent version under a lifecycle rule.",
    tags: ["s3", "lifecycle", "versioning", "coverage"],
  },
  s3_metadata_roundtrip_ok: {
    title: "Object metadata Head/Get roundtrip verified",
    description: "Coverage witness recording verified custom and standard HTTP metadata preservation.",
    tags: ["s3", "metadata", "coverage"],
  },
  s3_copy_metadata_preserved_ok: {
    title: "CopyObject metadata preservation verified",
    description: "Coverage witness recording verified metadata preservation on CopyObject.",
    tags: ["s3", "metadata", "copy", "coverage"],
  },
  s3_copy_metadata_replaced_ok: {
    title: "CopyObject metadata replacement verified",
    description: "Coverage witness recording verified MetadataDirective=REPLACE on CopyObject.",
    tags: ["s3", "metadata", "copy", "coverage"],
  },
  s3_metadata_too_large_400_ok: {
    title: "Oversize user metadata rejected with 400",
    description: "Coverage witness recording 400 MetadataTooLarge rejection.",
    tags: ["s3", "metadata", "coverage"],
  },
  s3_encoding_type_url_ok: {
    title: "ListObjectsV2 encoding-type=url verified",
    description: "Coverage witness recording verified URL-encoded ListObjectsV2 XML.",
    tags: ["s3", "listing", "encoding", "coverage"],
  },
  s3_fetch_owner_ok: {
    title: "ListObjectsV2 fetch-owner=true verified",
    description: "Coverage witness recording verified Owner elements in ListObjectsV2 XML.",
    tags: ["s3", "listing", "metadata", "coverage"],
  },
  s3_response_overrides_ok: {
    title: "GetObject response-* overrides verified",
    description: "Coverage witness recording verified GetObject response header overrides.",
    tags: ["s3", "metadata", "coverage"],
  },
  s3_auth_bucket_tagging_ok: {
    title: "Bucket tagging roundtrip verified",
    description: "Coverage witness recording verified Put/GetBucketTagging.",
    tags: ["s3", "tagging", "coverage"],
  },
  s3_auth_policy_public_read_ok: {
    title: "Bucket policy anonymous Allow read verified",
    description: "Coverage witness recording verified anonymous GET permitted by bucket policy.",
    tags: ["s3", "auth", "policy", "coverage"],
  },
  s3_auth_policy_explicit_deny_403: {
    title: "Bucket policy explicit Deny returned 403",
    description: "Coverage witness recording verified 403 enforcement of an explicit Deny bucket policy.",
    tags: ["s3", "auth", "policy", "coverage"],
  },
  s3_auth_scoped_sts_put_ok: {
    title: "Prefix-scoped tenant credential PUT succeeded inside prefix",
    description: "Coverage witness recording authorized PUT by a prefix-scoped tenant credential.",
    tags: ["s3", "auth", "multi_tenant", "coverage"],
  },
  s3_auth_scoped_prefix_denied_403: {
    title: "Prefix-scoped tenant credential denied outside prefix with 403",
    description: "Coverage witness recording 403 prefix isolation enforcement.",
    tags: ["s3", "auth", "multi_tenant", "coverage"],
  },
  s3_auth_rotated_old_secret_403: {
    title: "Rotated credential old secret rejected with 403",
    description: "Coverage witness recording 403 rejection after credential secret rotation.",
    tags: ["s3", "auth", "multi_tenant", "coverage"],
  },
  s3_auth_rotated_new_secret_ok: {
    title: "Rotated credential new secret authorized request",
    description: "Coverage witness recording successful request with a newly rotated credential secret.",
    tags: ["s3", "auth", "multi_tenant", "coverage"],
  },
  s3_auth_credential_revoked_ok: {
    title: "Tenant credential deleted via admin API",
    description: "Coverage witness recording a 200 OK DELETE /_admin/credentials/<ak> revocation request.",
    tags: ["s3", "auth", "multi_tenant", "coverage"],
  },
  s3_auth_bucket_acl_ok: {
    title: "GetBucketAcl AccessControlPolicy response observed",
    description: "Coverage witness recording a 200 OK GetBucketAcl response body containing 'AccessControlPolicy'.",
    tags: ["s3", "auth", "acl", "coverage"],
  },
  s3_multipart_list_parts: {
    title: "ListParts verified on active multipart upload",
    description: "Coverage witness recording verified ListParts response.",
    tags: ["s3", "multipart", "coverage"],
  },
  s3_multipart_list_uploads: {
    title: "ListMultipartUploads verified on active upload",
    description: "Coverage witness recording verified ListMultipartUploads response.",
    tags: ["s3", "multipart", "coverage"],
  },
  s3_multipart_completed: {
    title: "Multipart upload completed and verified",
    description: "Coverage witness recording verified CompleteMultipartUpload.",
    tags: ["s3", "multipart", "coverage"],
  },
  s3_multipart_range_ok: {
    title: "Cross-part multipart Range GET verified",
    description: "Coverage witness recording verified Range GET across multipart part boundaries.",
    tags: ["s3", "multipart", "range", "coverage"],
  },
  s3_multipart_aborted: {
    title: "Multipart upload aborted cleanly",
    description: "Coverage witness recording successful AbortMultipartUpload.",
    tags: ["s3", "multipart", "coverage"],
  },
  s3_large_object_ok: {
    title: "Large object roundtrip verified",
    description: "Coverage witness recording verified large single-shot Put/Get roundtrip.",
    tags: ["s3", "storage", "coverage"],
  },
  s3_upload_part_copy_ok: {
    title: "UploadPartCopy multipart assembly verified",
    description: "Coverage witness recording verified UploadPartCopy + CompleteMultipartUpload.",
    tags: ["s3", "multipart", "copy", "coverage"],
  },
  s3_part_number_read_ok: {
    title: "GetObject/HeadObject ?partNumber=N verified",
    description: "Coverage witness recording verified per-part multipart reads.",
    tags: ["s3", "multipart", "coverage"],
  },
  s3_adv_bad_md5_400_ok: {
    title: "Bad Content-MD5 rejected with 400",
    description: "Coverage witness recording 400 BadDigest rejection of mismatched Content-MD5.",
    tags: ["s3", "checksum", "coverage"],
  },
  s3_adv_large_upc_ok: {
    title: "Large EC UploadPartCopy verified",
    description: "Coverage witness recording verified large EC UploadPartCopy full, partNumber, and range reads.",
    tags: ["s3", "multipart", "copy", "ec", "coverage"],
  },
  s3_adv_mpu_stale_etag_400_ok: {
    title: "Stale multipart part ETag rejected with 400",
    description: "Coverage witness recording 400 InvalidPart rejection on stale part ETag.",
    tags: ["s3", "multipart", "coverage"],
  },
  s3_adv_mpu_bad_order_400_ok: {
    title: "Out-of-order multipart parts rejected with 400",
    description: "Coverage witness recording 400 InvalidPartOrder rejection.",
    tags: ["s3", "multipart", "coverage"],
  },
  s3_adv_mpu_overwrite_ok: {
    title: "Multipart part overwrite assembly verified",
    description: "Coverage witness recording verified multipart completion after overwriting a part.",
    tags: ["s3", "multipart", "coverage"],
  },
  worm_suspend_blocked_ok: {
    title: "Object Lock versioning suspend blocked with 409",
    description: "Coverage witness recording 409 InvalidBucketState rejection when suspending versioning on an Object Lock bucket.",
    tags: ["s3", "worm", "coverage"],
  },
  worm_compliance_protected_ok: {
    title: "WORM COMPLIANCE delete blocked with 403",
    description: "Coverage witness recording 403 protection of a COMPLIANCE-locked version.",
    tags: ["s3", "worm", "coverage"],
  },
  worm_governance_bypass_ok: {
    title: "WORM GOVERNANCE delete succeeded with bypass header",
    description: "Coverage witness recording successful deletion of a GOVERNANCE-locked version using BypassGovernanceRetention.",
    tags: ["s3", "worm", "coverage"],
  },
  s3_notification_webhook_delivered: {
    title: "Bucket notification webhook received S3 event",
    description: "Coverage witness recording delivery of an S3 event payload to the configured webhook endpoint.",
    tags: ["s3", "notifications", "coverage"],
  },
  s3_boundary_size_roundtrip_ok: {
    title: "Boundary-size Put/Head/Get roundtrip verified",
    description: "Coverage witness recording verified boundary-size object roundtrip.",
    tags: ["s3", "storage", "coverage"],
  },
  s3_boundary_range_ok: {
    title: "Boundary-size Range GET verified",
    description: "Coverage witness recording verified boundary-straddling Range GET.",
    tags: ["s3", "range", "coverage"],
  },
  s3_put_committed: {
    title: "Core KV PutObject committed",
    description: "Coverage witness recording a committed core KV PutObject.",
    tags: ["s3", "kv", "coverage"],
  },
  s3_overwrite_committed: {
    title: "Core KV overwrite PutObject committed",
    description: "Coverage witness recording a committed overwrite of an existing core KV key.",
    tags: ["s3", "kv", "coverage"],
  },
  s3_cross_node_linearizable_get: {
    title: "Cross-node linearizable GetObject verified",
    description: "Coverage witness recording a linearizable GET served by a different node than the immediately preceding writer.",
    tags: ["s3", "kv", "linearizability", "coverage"],
    topology: "multi_node",
  },
  s3_delete_verified_404: {
    title: "Deleted core KV key verified absent with 404",
    description: "Coverage witness recording a 404 GET confirming deletion of a core KV key.",
    tags: ["s3", "kv", "coverage"],
  },
  s3_head_object_ok: {
    title: "Core KV HeadObject verified",
    description: "Coverage witness recording a verified linearizable HeadObject.",
    tags: ["s3", "kv", "coverage"],
  },
  s3_delete_committed: {
    title: "Core KV DeleteObject committed",
    description: "Coverage witness recording a committed core KV DeleteObject.",
    tags: ["s3", "kv", "coverage"],
  },
  s3_list_v2_ok: {
    title: "Core KV ListObjectsV2 verified",
    description: "Coverage witness recording a verified consistent ListObjectsV2.",
    tags: ["s3", "listing", "coverage"],
  },
  s3_create_bucket_409_handled: {
    title: "Duplicate CreateBucket 409 handled",
    description: "Coverage witness recording expected 409 BucketAlreadyOwnedByYou response.",
    tags: ["s3", "bucket", "coverage"],
  },
  s3_bucket_not_empty_409: {
    title: "Non-empty DeleteBucket 409 handled",
    description: "Coverage witness recording expected 409 BucketNotEmpty response.",
    tags: ["s3", "bucket", "coverage"],
  },
  s3_bucket_lifecycle_complete: {
    title: "Ephemeral bucket create/write/delete lifecycle completed",
    description: "Coverage witness recording full ephemeral bucket create, non-empty guard, object delete, and bucket delete.",
    tags: ["s3", "bucket", "coverage"],
  },
  metrics_endpoint_scraped: {
    title: "/metrics endpoint scraped and validated",
    description: "Coverage witness recording a valid Prometheus scrape of /metrics.",
    tags: ["observability", "metrics", "coverage"],
  },
  otel_traceparent_ok: {
    title: "W3C traceparent echo verified",
    description: "Coverage witness recording verified traceparent propagation.",
    tags: ["observability", "tracing", "coverage"],
  },
  admin_cluster_inspected: {
    title: "GET /_admin/cluster inspected",
    description: "Coverage witness recording a valid /_admin/cluster inspection.",
    tags: ["admin", "raft", "coverage"],
  },
  raft_member_added: {
    title: "Raft standby voter added via admin API",
    description: "Coverage witness recording successful 3 -> 4 voter addition.",
    tags: ["raft", "membership", "coverage"],
    topology: "four_node",
  },
  raft_node_4_joined: {
    title: "Node 4 joined Raft voter set",
    description: "Coverage witness recording sanguine-4 joining the active Raft voting set.",
    tags: ["raft", "membership", "coverage"],
    topology: "four_node",
  },
  s3_joined_member_served: {
    title: "Newly joined voter served sentinel GET",
    description: "Coverage witness recording linearizable sentinel GET served by a newly joined voter.",
    tags: ["raft", "membership", "coverage"],
    topology: "four_node",
  },
  raft_member_removed: {
    title: "Raft voter removed via admin API",
    description: "Coverage witness recording successful 4 -> 3 voter removal.",
    tags: ["raft", "membership", "coverage"],
    topology: "four_node",
  },
  raft_leader_removed_stepdown: {
    title: "Active Raft leader removed itself and stepped down",
    description: "Coverage witness recording live removal of the current Raft leader.",
    tags: ["raft", "membership", "coverage"],
    topology: "four_node",
  },
  s3_post_remove_served: {
    title: "Surviving voter served sentinel GET after removal",
    description: "Coverage witness recording linearizable sentinel GET after voter removal.",
    tags: ["raft", "membership", "coverage"],
    topology: "four_node",
  },
  s3_range_206_ok: {
    title: "Single-range 206 GET verified",
    description: "Coverage witness recording verified 206 Partial Content Range GET.",
    tags: ["s3", "range", "coverage"],
  },
  s3_range_416_ok: {
    title: "Invalid range 416 verified",
    description: "Coverage witness recording verified 416 InvalidRange rejection.",
    tags: ["s3", "range", "coverage"],
  },
  s3_copy_object_ok: {
    title: "CopyObject roundtrip verified",
    description: "Coverage witness recording verified CopyObject + GetObject.",
    tags: ["s3", "copy", "coverage"],
  },
  s3_delete_objects_ok: {
    title: "Batch DeleteObjects verified",
    description: "Coverage witness recording verified batch DeleteObjects execution.",
    tags: ["s3", "batch_delete", "coverage"],
  },
  post_heal_sweep_inconclusive: {
    title: "Post-heal convergence sweep exited inconclusively",
    description: "Coverage witness noting a post-heal sweep skipped assertion because faults remained active or nodes did not settle in time.",
    tags: ["recovery", "convergence", "coverage"],
  },
  post_heal_shard_map_converged_ok: {
    title: "Post-heal shard map convergence verified",
    description: "Coverage witness recording verified cross-node shard map convergence after heal.",
    tags: ["recovery", "sharding", "coverage"],
  },
  post_heal_golden_list_ok: {
    title: "Post-heal golden/ listing convergence verified",
    description: "Coverage witness recording verified cross-node golden/ listing agreement after heal.",
    tags: ["recovery", "golden", "coverage"],
  },
  post_heal_convergence_sweep_ok: {
    title: "Post-heal convergence sweep completed verified checks",
    description: "Coverage witness recording a post-heal sweep that completed at least two verified convergence checks across active voters.",
    tags: ["recovery", "convergence", "coverage"],
  },
  raft_removed_node_wiped: {
    title: "Removed Raft node wiped and restarted from empty disk",
    description: "Coverage witness recording a clean wipe-restart of a removed 4th voter.",
    tags: ["recovery", "raft", "membership", "coverage"],
    topology: "four_node",
  },
  raft_wiped_node_rejoined: {
    title: "Wiped node rejoined Raft cluster",
    description: "Coverage witness recording successful re-addition of a wiped node as 4th voter.",
    tags: ["recovery", "raft", "membership", "coverage"],
    topology: "four_node",
  },
  s3_wiped_node_sentinel_ok: {
    title: "Wiped-and-rejoined node served sentinel object",
    description: "Coverage witness recording verified sentinel GET from a wiped-and-rejoined node.",
    tags: ["recovery", "raft", "coverage"],
    topology: "four_node",
  },
  s3_wiped_node_golden_served: {
    title: "Wiped-and-rejoined node served Golden Registry object",
    description: "Coverage witness recording verified Golden Registry GET from a wiped-and-rejoined node.",
    tags: ["recovery", "golden", "coverage"],
    topology: "four_node",
  },
  http_midstream_abort_sent: {
    title: "Mid-stream TCP RST abort sent during PutObject",
    description: "Coverage witness recording deliberate mid-body TCP RST during an S3 PUT.",
    tags: ["http", "protocol", "coverage"],
  },
  http_midstream_abort_recovered_ok: {
    title: "Node recovered cleanly after mid-stream TCP abort",
    description: "Coverage witness recording clean recovery and subsequent PUT/GET after mid-stream TCP RST.",
    tags: ["http", "protocol", "recovery", "coverage"],
  },
  http_keepalive_reuse_ok: {
    title: "HTTP/1.1 keep-alive multi-request sequence verified",
    description: "Coverage witness recording verified PUT/HEAD/range-GET/404-GET/full-GET reuse over one HTTP/1.1 socket.",
    tags: ["http", "protocol", "coverage"],
  },
  admin_shards_inspected: {
    title: "GET /_admin/cluster/shards inspected and validated",
    description: "Coverage witness recording a valid /_admin/cluster/shards inspection.",
    tags: ["admin", "sharding", "coverage"],
  },
  shard_overlap_split_committed: {
    title: "Concurrent overlapping shard split committed",
    description: "Coverage witness recording a second overlapping shard split committing cleanly.",
    tags: ["sharding", "concurrency", "coverage"],
  },
  s3_split_concurrent_policy_deny_403: {
    title: "Policy Deny enforced during concurrent shard split",
    description: "Coverage witness recording 403 Deny enforcement during a concurrent shard split.",
    tags: ["sharding", "policy", "coverage"],
  },
  s3_split_concurrent_list_ok: {
    title: "Cross-shard ListObjectsV2 succeeded during concurrent split",
    description: "Coverage witness recording duplicate-free ListObjectsV2 racing against a shard split.",
    tags: ["sharding", "listing", "coverage"],
  },
  multi_raft_shard_split_committed: {
    title: "Multi-Raft shard split committed",
    description: "Coverage witness recording a committed shard split via /_admin/cluster/shards/split.",
    tags: ["sharding", "raft", "coverage"],
  },
  s3_post_split_linearizable_read: {
    title: "Post-split linearizable read verified on peer",
    description: "Coverage witness recording intact pre-split object read on a peer node after split.",
    tags: ["sharding", "linearizability", "coverage"],
  },
  multi_raft_shard_rebalance_committed: {
    title: "Multi-Raft shard rebalance committed",
    description: "Coverage witness recording a committed shard replica rebalance across voters.",
    tags: ["sharding", "raft", "coverage"],
    topology: "four_node",
  },
  raft_leader_transfer_ok: {
    title: "Raft shard leader transfer succeeded",
    description: "Coverage witness recording a committed Raft leader transfer via admin API.",
    tags: ["sharding", "raft", "coverage"],
    topology: "multi_node",
  },
  s3_cross_shard_list_mid_write_consistent: {
    title: "Cross-shard ListObjectsV2 causal snapshot verified mid-write",
    description: "Coverage witness recording a causally consistent cross-shard listing during concurrent writes.",
    tags: ["sharding", "listing", "linearizability", "coverage"],
  },
  s3_delete_bucket_rollback_race_409: {
    title: "Concurrent DeleteBucket vs write race triggered 409 rollback",
    description: "Coverage witness recording a 409 BucketNotEmpty rollback during a DeleteBucket race.",
    tags: ["sharding", "bucket", "coverage"],
  },
  s3_delete_bucket_rollback_verified: {
    title: "DeleteBucket rollback metadata preservation verified",
    description: "Coverage witness recording intact versioning and CORS across all shards after DeleteBucket rollback.",
    tags: ["sharding", "bucket", "coverage"],
  },
  bucket_config_multishard_fanout_probed: {
    title: "Multi-shard bucket config fan-out oracle probed",
    description: "Coverage witness recording execution of the multi-shard bucket config fan-out check with >= 2 shards.",
    tags: ["sharding", "fanout", "coverage"],
  },
  bucket_config_policy_fanout_503_observed: {
    title: "PutBucketPolicy returned 503 during multi-shard fan-out",
    description: "Coverage witness recording a 503 during multi-shard PutBucketPolicy fan-out (probing partial fan-out window).",
    tags: ["sharding", "policy", "fanout", "coverage"],
  },
  s3_policy_fanout_deny_ok: {
    title: "Policy Deny enforced across shard",
    description: "Coverage witness recording verified 403 Deny enforcement on a shard after multi-shard PutBucketPolicy.",
    tags: ["sharding", "policy", "fanout", "coverage"],
  },
  bucket_config_versioning_fanout_503_observed: {
    title: "PutBucketVersioning returned 503 during multi-shard fan-out",
    description: "Coverage witness recording a 503 during multi-shard PutBucketVersioning fan-out (probing partial fan-out window).",
    tags: ["sharding", "versioning", "fanout", "coverage"],
  },
  s3_versioning_fanout_ok: {
    title: "Versioning VersionId enforced across shard",
    description: "Coverage witness recording verified non-null VersionId generation on a shard after multi-shard PutBucketVersioning.",
    tags: ["sharding", "versioning", "fanout", "coverage"],
  },
  streaming_chunked_put_get_ok: {
    title: "Streaming chunked Put/Head/Get verified",
    description: "Coverage witness recording verified multi-chunk streaming Put/Head/Get roundtrip.",
    tags: ["s3", "streaming", "coverage"],
  },
  streaming_cross_chunk_range_ok: {
    title: "Streaming cross-chunk Range GET verified",
    description: "Coverage witness recording verified Range GET across stream chunk boundaries.",
    tags: ["s3", "streaming", "range", "coverage"],
  },
  streaming_multirange_ok: {
    title: "Streaming multi-range GET verified",
    description: "Coverage witness recording verified multi-range GET on a streamed object.",
    tags: ["s3", "streaming", "range", "coverage"],
  },
  streaming_chunked_mpu_checksum_ok: {
    title: "Streaming multipart composite checksum verified",
    description: "Coverage witness recording verified composite SHA-256 on a chunked streaming multipart upload.",
    tags: ["s3", "streaming", "multipart", "checksum", "coverage"],
  },
  streaming_chunked_multipart_ok: {
    title: "Streaming chunked multipart roundtrip verified",
    description: "Coverage witness recording verified chunked streaming multipart Put/Complete/Get.",
    tags: ["s3", "streaming", "multipart", "coverage"],
  },
  jbod_drives_admin_ok: {
    title: "GET /_admin/drives verified",
    description: "Coverage witness recording valid /_admin/drives inspection.",
    tags: ["admin", "jbod", "coverage"],
  },
  jbod_fault_isolation_and_recovery_ok: {
    title: "JBOD drive fault isolation and degraded R/W verified",
    description: "Coverage witness recording successful degraded reads/writes with an isolated JBOD drive.",
    tags: ["jbod", "storage", "coverage"],
  },
  streaming_snapshot_burst_ok: {
    title: "Streaming KV snapshot burst completed",
    description: "Coverage witness recording a burst of writes triggering streaming KV snapshot/compaction.",
    tags: ["storage", "kv", "snapshot", "coverage"],
  },
  kv_paginated_listing_ok: {
    title: "KV paginated ListObjectsV2 verified",
    description: "Coverage witness recording verified multi-page ListObjectsV2.",
    tags: ["s3", "listing", "kv", "coverage"],
  },
  kv_version_listing_ok: {
    title: "KV paginated ListObjectVersions verified",
    description: "Coverage witness recording verified multi-page ListObjectVersions.",
    tags: ["s3", "listing", "versioning", "kv", "coverage"],
  },
  s3_versioning_enabled_ok: {
    title: "Bucket versioning Enabled verified",
    description: "Coverage witness recording verified Put/GetBucketVersioning(Enabled).",
    tags: ["s3", "versioning", "coverage"],
  },
  s3_versioning_put_ok: {
    title: "Versioned overwrite produced distinct VersionIds",
    description: "Coverage witness recording two distinct VersionIds on a versioned key.",
    tags: ["s3", "versioning", "coverage"],
  },
  s3_versioning_noncurrent_read_ok: {
    title: "Noncurrent version read verified",
    description: "Coverage witness recording verified GetObject of a noncurrent VersionId.",
    tags: ["s3", "versioning", "coverage"],
  },
  s3_versioning_delete_marker_created: {
    title: "Versioned Delete Marker created",
    description: "Coverage witness recording creation of a Delete Marker via unversioned DELETE.",
    tags: ["s3", "versioning", "coverage"],
  },
  s3_versioning_dm_404_ok: {
    title: "Delete Marker hid key with 404",
    description: "Coverage witness recording 404 response when current version is a Delete Marker.",
    tags: ["s3", "versioning", "coverage"],
  },
  s3_versioning_list_ok: {
    title: "ListObjectVersions verified",
    description: "Coverage witness recording verified ListObjectVersions containing versions and delete markers.",
    tags: ["s3", "versioning", "listing", "coverage"],
  },
  s3_versioning_bucket_not_empty_409: {
    title: "Versioned DeleteBucket non-empty 409 verified",
    description: "Coverage witness recording 409 BucketNotEmpty on a versioned bucket.",
    tags: ["s3", "versioning", "bucket", "coverage"],
  },
  s3_versioning_dm_restored_ok: {
    title: "Version restored by deleting Delete Marker",
    description: "Coverage witness recording verified restoration of prior version after deleting Delete Marker.",
    tags: ["s3", "versioning", "coverage"],
  },
  s3_tagging_put_get_ok: {
    title: "Object tagging Put/Get verified",
    description: "Coverage witness recording verified Put/GetObjectTagging.",
    tags: ["s3", "tagging", "coverage"],
  },
  s3_tagging_updated_ok: {
    title: "Object tagging update verified",
    description: "Coverage witness recording verified PutObjectTagging replacement.",
    tags: ["s3", "tagging", "coverage"],
  },
  s3_tagging_invalid_400_ok: {
    title: "Invalid >10 object tags rejected with 400",
    description: "Coverage witness recording 400 InvalidTag rejection.",
    tags: ["s3", "tagging", "coverage"],
  },
  s3_tagging_deleted_ok: {
    title: "Object tagging delete verified",
    description: "Coverage witness recording verified DeleteObjectTagging.",
    tags: ["s3", "tagging", "coverage"],
  },
  s3_adv_ver_upc_cross_version_ok: {
    title: "Cross-version UploadPartCopy verified",
    description: "Coverage witness recording verified multipart copy across distinct source object versions.",
    tags: ["s3", "versioning", "multipart", "copy", "coverage"],
  },
  s3_adv_ver_isolation_ok: {
    title: "Per-version tagging/metadata isolation verified",
    description: "Coverage witness recording verified isolation between versions when mutating tags.",
    tags: ["s3", "versioning", "tagging", "coverage"],
  },
  s3_adv_susp_versioning_ok: {
    title: "Suspended-versioning semantics verified",
    description: "Coverage witness recording verified null overwrite and null Delete Marker in a Suspended bucket.",
    tags: ["s3", "versioning", "coverage"],
  },
  s3_adv_susp_list_paginated_ok: {
    title: "Paginated ListObjectVersions in suspended bucket verified",
    description: "Coverage witness recording verified paginated version listing in a Suspended bucket.",
    tags: ["s3", "versioning", "listing", "coverage"],
  },
  s3_wal_inline_put_ok: {
    title: "WAL-inline PutObject committed",
    description: "Coverage witness recording a committed small WAL-inline PutObject.",
    tags: ["s3", "wal_inline", "coverage"],
    topology: "single_node",
  },
  s3_replicated_non_inline_ok: {
    title: "Non-inline replicated Put/Get verified",
    description: "Coverage witness recording a verified non-inline PutObjectRef roundtrip in replicated mode.",
    tags: ["s3", "wal_inline", "coverage"],
    topology: "single_node",
  },
  s3_wal_inline_materialized_verified: {
    title: "WAL-inline object read back intact after materialization",
    description: "Coverage witness recording verified readback of a materialized WAL-inline object.",
    tags: ["s3", "wal_inline", "coverage"],
    topology: "single_node",
  },
} as const satisfies Record<string, CatalogMeta>;

export type BooleanAssertionId = keyof typeof BOOLEAN_ASSERTION_CATALOG;
export type BoundLteAssertionId = keyof typeof BOUND_LTE_ASSERTION_CATALOG;
export type AfterHealAssertionId = keyof typeof AFTER_HEAL_ASSERTION_CATALOG;
export type StaticReachableAssertionId = keyof typeof STATIC_REACHABLE_CATALOG;

export type NodeHealthzReachableId = `healthz_node_${number}_ok`;
export type NodeServedReachableId = `s3_node_${number}_served`;

export type ReachableAssertionId =
  | StaticReachableAssertionId
  | NodeHealthzReachableId
  | NodeServedReachableId
  | GoldenScrubReachableId;

export type DriverAssertionId =
  | BooleanAssertionId
  | BoundLteAssertionId
  | AfterHealAssertionId
  | ReachableAssertionId;

export function nodeHealthzReachableId(index: number): NodeHealthzReachableId {
  if (!Number.isInteger(index) || index < 1) {
    throw new RangeError(`Expected positive integer node index, got ${index}`);
  }
  return `healthz_node_${index}_ok`;
}

export function nodeServedReachableId(index: number): NodeServedReachableId {
  if (!Number.isInteger(index) || index < 1) {
    throw new RangeError(`Expected positive integer node index, got ${index}`);
  }
  return `s3_node_${index}_served`;
}

export interface OracleFailDiagnostics {
  message?: string;
  expected?: string;
  actual?: string;
  details?: Record<string, unknown>;
  signature?: string;
}

export type OracleAssertionOptions = Pick<
  savescum.AssertionOptions,
  "message" | "expected" | "actual" | "details" | "context" | "signature"
> & {
  origin: DriverAssertionOrigin;
};

const actionOpStorage = new AsyncLocalStorage<{ op: string }>();
let activeSwarmFeatures: readonly string[] = [];

export function setActiveSwarmFeatureNames(names: readonly string[]): void {
  activeSwarmFeatures = [...names];
}

export function runWithActionOp<T>(op: string, fn: () => Promise<T>): Promise<T> {
  return actionOpStorage.run({ op }, fn);
}

export function currentActionOp(): string | undefined {
  return actionOpStorage.getStore()?.op;
}

export function currentAssertionContext(): savescum.AssertionContext | undefined {
  const op = actionOpStorage.getStore()?.op;
  if (!op && activeSwarmFeatures.length === 0) return undefined;
  const ctx: savescum.AssertionContext = {};
  if (op) ctx.op = op;
  if (activeSwarmFeatures.length > 0) ctx.features = [...activeSwarmFeatures];
  return ctx;
}

/**
 * Builds v2 `AssertionOptions` BEFORE calling `assertAlways` / `assertAlwaysLte` so no wrapper
 * stack frame sits between the oracle callsite and `@savescum/sdk`.
 *
 * Passing evaluations emit lean `{ origin, context }` (omitting `details`/`message`/`expected`/`actual`
 * so `emitCanonicalAssert` stays compact on passes); failing evaluations lazily construct full
 * diagnostics with AsyncLocalStorage `context: { op, features }`.
 */
export function oracleOpts(
  ok: boolean,
  onFail: () => OracleFailDiagnostics,
  origin: DriverAssertionOrigin = "oracle"
): OracleAssertionOptions {
  const context = currentAssertionContext();
  if (ok) {
    return context ? { origin, context } : { origin };
  }
  const fail = onFail();
  const opts: OracleAssertionOptions = { origin };
  if (context) opts.context = context;
  if (fail.message !== undefined) opts.message = fail.message;
  if (fail.expected !== undefined) opts.expected = fail.expected;
  if (fail.actual !== undefined) opts.actual = fail.actual;
  if (fail.details !== undefined) opts.details = fail.details;
  if (fail.signature !== undefined) opts.signature = fail.signature;
  return opts;
}

/**
 * Zero-frame narrowed aliases to `@savescum/sdk` so:
 * 1. `captureCallStack()` reports the exact oracle file/line rather than `assertions.ts`.
 * 2. Unregistered IDs, kind/guidance mismatches, and options smuggled into the `detail` slot
 *    are rejected at compile time.
 */
export const assertAlways: (
  id: BooleanAssertionId,
  ok: boolean,
  detail: undefined,
  options: OracleAssertionOptions
) => void = savescum.always;

export const assertAlwaysLte: (
  id: BoundLteAssertionId,
  left: number,
  right: number,
  detail: undefined,
  options: OracleAssertionOptions
) => void = savescum.alwaysLte;

export const assertAfterHealInvariant: (
  id: AfterHealAssertionId,
  checkFn: () => boolean | void | Promise<boolean | void>,
  options?: savescum.AfterHealInvariantOptions
) => Promise<boolean> = savescum.afterHealInvariant;

export const markReachable: (id: ReachableAssertionId) => void = savescum.reachable;

export interface TopologyFilterOptions {
  readonly nodeIndices?: readonly number[];
  readonly singleNodeMode?: boolean;
  readonly storageMode?: string;
}

function isTopologyApplicable(
  topology: AssertionTopology | undefined,
  opts: Required<TopologyFilterOptions>
): boolean {
  const mode = topology ?? "all";
  if (mode === "all") return true;
  if (mode === "single_node") return opts.singleNodeMode;
  if (mode === "multi_node") return !opts.singleNodeMode && opts.nodeIndices.length >= 2;
  if (mode === "quorum") return !opts.singleNodeMode && opts.nodeIndices.length >= 3;
  if (mode === "four_node") return !opts.singleNodeMode && opts.nodeIndices.length >= 4;
  if (mode === "ec") return !opts.singleNodeMode && opts.storageMode !== "replicated";
  return true;
}

export function buildDriverAssertionDefinitions(
  filter?: TopologyFilterOptions
): savescum.AssertionDefinitionInput[] {
  const resolved: Required<TopologyFilterOptions> = {
    nodeIndices: filter?.nodeIndices ?? endpoints.map((_, idx) => idx + 1),
    singleNodeMode: filter?.singleNodeMode ?? SINGLE_NODE_MODE,
    storageMode: filter?.storageMode ?? EXPECTED_STORAGE_MODE,
  };

  const defs: savescum.AssertionDefinitionInput[] = [];

  for (const [id, meta] of Object.entries(BOOLEAN_ASSERTION_CATALOG) as [
    BooleanAssertionId,
    CatalogMeta,
  ][]) {
    if (!isTopologyApplicable(meta.topology, resolved)) continue;
    defs.push({
      id,
      kind: "always",
      guidance: "boolean",
      title: meta.title,
      description: meta.description,
      tags: meta.tags,
      origin: meta.origin ?? "oracle",
      provenance: "explicitly_declared",
    });
  }

  for (const [id, meta] of Object.entries(BOUND_LTE_ASSERTION_CATALOG) as [
    BoundLteAssertionId,
    CatalogMeta,
  ][]) {
    if (!isTopologyApplicable(meta.topology, resolved)) continue;
    defs.push({
      id,
      kind: "always",
      guidance: "bound_lte",
      title: meta.title,
      description: meta.description,
      tags: meta.tags,
      origin: meta.origin ?? "oracle",
      provenance: "explicitly_declared",
    });
  }

  for (const [id, meta] of Object.entries(AFTER_HEAL_ASSERTION_CATALOG) as [
    AfterHealAssertionId,
    CatalogMeta,
  ][]) {
    if (!isTopologyApplicable(meta.topology, resolved)) continue;
    defs.push({
      id,
      kind: "always",
      guidance: "boolean",
      title: meta.title,
      description: meta.description,
      tags: meta.tags,
      origin: meta.origin ?? "oracle",
      provenance: "explicitly_declared",
    });
  }

  for (const [id, meta] of Object.entries(STATIC_REACHABLE_CATALOG) as [
    StaticReachableAssertionId,
    CatalogMeta,
  ][]) {
    if (!isTopologyApplicable(meta.topology, resolved)) continue;
    defs.push({
      id,
      kind: "reachable",
      guidance: "boolean",
      title: meta.title,
      description: meta.description,
      tags: meta.tags,
      origin: meta.origin ?? "oracle",
      provenance: "explicitly_declared",
    });
  }

  for (const idx of resolved.nodeIndices) {
    if (!Number.isInteger(idx) || idx < 1) continue;
    defs.push({
      id: nodeHealthzReachableId(idx),
      kind: "reachable",
      guidance: "boolean",
      title: `Node sanguine-${idx} responded healthy on /healthz`,
      description: `Coverage witness recording at least one valid 200 OK /healthz probe from sanguine-${idx}.`,
      tags: ["healthz", "coverage"],
      origin: "workload",
      provenance: "explicitly_declared",
    });
    defs.push({
      id: nodeServedReachableId(idx),
      kind: "reachable",
      guidance: "boolean",
      title: `Node sanguine-${idx} served a verified linearizable S3 GET`,
      description: `Coverage witness recording at least one verified linearizable S3 GET served by sanguine-${idx}.`,
      tags: ["s3", "linearizability", "coverage"],
      origin: "oracle",
      provenance: "explicitly_declared",
    });
  }

  for (const entryId of GOLDEN_ENTRY_IDS) {
    defs.push({
      id: `s3_golden_scrub_${entryId}_ok`,
      kind: "reachable",
      guidance: "boolean",
      title: `Golden registry entry ${entryId} scrubbed intact`,
      description: `Coverage witness recording a full GET/SHA-256/ETag scrub verifying Golden Registry entry '${entryId}'.`,
      tags: ["s3", "golden", "coverage"],
      origin: "oracle",
      provenance: "explicitly_declared",
    });
  }

  return defs;
}

export function registerDriverAssertions(
  sdk: Pick<typeof savescum, "declareAssertions"> = savescum,
  filter?: TopologyFilterOptions
): savescum.AssertionDefinitionInput[] {
  const definitions = buildDriverAssertionDefinitions(filter);
  sdk.declareAssertions({ definitions });
  return definitions;
}
