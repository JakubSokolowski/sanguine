import { GetObjectCommand } from "@aws-sdk/client-s3";
import * as savescum from "@savescum/sdk";
import { assertAlways, markReachable, nodeServedReachableId, oracleOpts } from "../assertions";
import {
  DATA_BUCKET,
  EXPECTED_STORAGE_MODE,
  MIN_EXPECTED_VOTERS,
  SENTINEL_BODY,
  SENTINEL_KEY,
} from "../config";
import { nodes, setActiveVoterIds, type NodeTarget } from "../cluster";
import { abortSignal, assertAllowedHttpStatus, httpStatusOf, rawHttpRequest } from "../http-raw";
import { buildSigV4Headers } from "../sigv4";

export async function doMetricsAndOtelCheck(node: NodeTarget): Promise<void> {
  // 1. Scrape Prometheus text exposition on GET /metrics.
  const res = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: "/metrics",
    headers: { Host: node.hostHeader },
    timeoutMs: 1200,
  });
  if (res !== null) {
    if (res.status !== 503 && res.status !== 403) {
      const no5xx = res.status < 500;
      assertAlways(
        "metrics_no_5xx",
        no5xx,
        undefined,
        oracleOpts(no5xx, () => ({
          expected: "HTTP < 500",
          actual: `HTTP ${res.status}`,
          details: {
            node: node.nodeId,
            status: res.status,
          },
        }))
      );
    }
    if (res.status === 200) {
      const text = res.body.toString("utf8");
      const valid =
        text.includes("# HELP") &&
        text.includes("# TYPE") &&
        text.includes("sanguine_http_requests_total") &&
        text.includes("sanguine_raft_term") &&
        text.includes("sanguine_raft_voters") &&
        text.includes("sanguine_ec_objects_encoded_total") &&
        text.includes("sanguine_ec_shards_reconstructed_total") &&
        text.includes("sanguine_blob_gc_reclaimed_total");
      assertAlways("metrics_endpoint_valid", valid, undefined, oracleOpts(valid, () => ({ details: {
        node: node.nodeId,
        len: text.length,
        preview: text.slice(0, 240),
      } })));
      if (valid) {
        markReachable("metrics_endpoint_scraped");
      }
    }
  }

  // 2. Verify W3C OTel traceparent propagation across S3 requests & leader forwarding.
  const traceId = "4bf92f3577b34da6a3ce929d0e0e4736";
  const parentSpan = "00f067aa0ba902b7";
  const incomingTp = `00-${traceId}-${parentSpan}-01`;
  const path = `/${DATA_BUCKET}/${SENTINEL_KEY}`;
  const hdrs = {
    ...buildSigV4Headers({
      method: "GET",
      path,
      hostHeader: node.hostHeader,
      date: new Date(),
    }),
    traceparent: incomingTp,
  };
  const tpRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: path,
    headers: hdrs,
  });
  if (tpRes !== null && tpRes.status === 200) {
    const outTp = tpRes.headers["traceparent"] ?? "";
    const parts = outTp.split("-");
    const ok =
      parts.length === 4 &&
      parts[0] === "00" &&
      parts[1] === traceId &&
      parts[2] !== parentSpan &&
      (parts[2]?.length ?? 0) === 16;
    assertAlways("otel_traceparent_propagated", ok, undefined, oracleOpts(ok, () => ({ details: {
      node: node.nodeId,
      incomingTp,
      outTp,
    } })));
    if (ok) {
      markReachable("otel_traceparent_ok");
    }
  }
}

export async function doAdminClusterAndJointReconfig(node: NodeTarget): Promise<void> {
  // 1. Inspect GET /_admin/cluster (SigV4 authenticated) to read live Raft voter set & leader.
  const getHdrs = buildSigV4Headers({
    method: "GET",
    path: "/_admin/cluster",
    hostHeader: node.hostHeader,
    date: new Date(),
  });
  const getRes = await rawHttpRequest({
    host: node.host,
    port: node.port,
    method: "GET",
    target: "/_admin/cluster",
    headers: getHdrs,
  });

  let curVoters: number[] | null = null;
  let curLeaderId: number | null = null;
  let isJoint = false;

  if (getRes !== null && getRes.status === 200) {
    try {
      const parsed = JSON.parse(getRes.body.toString("utf8")) as {
        voters?: unknown;
        is_joint?: unknown;
        leader_id?: unknown;
        storage_mode?: unknown;
        joint_configs_committed?: unknown;
      };
      const votersArr = Array.isArray(parsed.voters)
        ? parsed.voters.filter((x): x is number => typeof x === "number")
        : [];
      const votersOk =
        votersArr.length >= MIN_EXPECTED_VOTERS && votersArr.length <= nodes.length;
      const modeOk = parsed.storage_mode === EXPECTED_STORAGE_MODE;
      {
        const ok = votersOk && modeOk;
        assertAlways("admin_cluster_json_valid", ok, undefined, oracleOpts(ok, () => ({ details: {
        node: node.nodeId,
        parsed,
      } })));
      }
      if (votersOk && modeOk) {
        markReachable("admin_cluster_inspected");
        curVoters = votersArr;
        isJoint = parsed.is_joint === true;
        curLeaderId = typeof parsed.leader_id === "number" ? parsed.leader_id : null;
        if (!isJoint) {
          setActiveVoterIds(votersArr);
        }
      }
      if (typeof parsed.joint_configs_committed === "number" && parsed.joint_configs_committed > 0) {
        markReachable("raft_joint_config_committed");
      }
    } catch {
      assertAlways("admin_cluster_json_valid", false, undefined, oracleOpts(false, () => ({ details: {
        node: node.nodeId,
        body: getRes.body.toString("utf8").slice(0, 200),
      } })));
    }
  }

  if (curVoters === null || isJoint || nodes.length < 4) {
    return;
  }

  // 2. Live membership reconfiguration stress via POST /_admin/cluster/members:
  //    - When at 3 voters: ADD the 4th standby node (3 -> 4), then immediately serve linearizable
  //    - When at 4 voters: REMOVE either the current Raft leader (50%: tests live leader self-removal
  if (curVoters.length === 3) {
    const standby = nodes.find((n) => !curVoters!.includes(n.index));
    if (!standby) return;

    const payload = {
      action: "add",
      node_id: standby.nodeId,
      endpoint: `${standby.host}:${standby.port}`,
    };
    const body = Buffer.from(JSON.stringify(payload), "utf8");
    const postHdrs = {
      ...buildSigV4Headers({
        method: "POST",
        path: "/_admin/cluster/members",
        hostHeader: node.hostHeader,
        body,
        date: new Date(),
      }),
      "Content-Type": "application/json",
    };
    const postRes = await rawHttpRequest({
      host: node.host,
      port: node.port,
      method: "POST",
      target: "/_admin/cluster/members",
      headers: postHdrs,
      body,
      timeoutMs: 4000,
    });
    if (postRes !== null) {
      if (postRes.status !== 409 && postRes.status !== 503 && postRes.status !== 403) {
        const no5xx = postRes.status < 500;
        assertAlways(
          "admin_members_no_unexpected_error",
          no5xx,
          undefined,
          oracleOpts(no5xx, () => ({
            expected: "HTTP < 500",
            actual: `HTTP ${postRes.status}`,
            details: {
              node: node.nodeId,
              op: "add",
              status: postRes.status,
            },
          }))
        );
      }
      if (postRes.status === 200) {
        try {
          const parsed = JSON.parse(postRes.body.toString("utf8")) as {
            voters?: unknown;
            is_joint?: unknown;
            joint_configs_committed?: unknown;
          };
          const newVoters = Array.isArray(parsed.voters)
            ? parsed.voters.filter((x): x is number => typeof x === "number")
            : [];
          const ok =
            newVoters.length === 4 &&
            newVoters.includes(standby.index) &&
            parsed.is_joint === false &&
            typeof parsed.joint_configs_committed === "number" &&
            parsed.joint_configs_committed >= 1;
          assertAlways("raft_member_add_valid", ok, undefined, oracleOpts(ok, () => ({ details: {
            node: node.nodeId,
            added: standby.nodeId,
            parsed,
          } })));
          if (ok) {
            setActiveVoterIds(newVoters);
            markReachable("raft_member_added");
            markReachable("raft_joint_config_committed");
            if (standby.index === 4) {
              markReachable("raft_node_4_joined");
            }
            try {
              const got = await standby.client.send(
                new GetObjectCommand({ Bucket: DATA_BUCKET, Key: SENTINEL_KEY }),
                { abortSignal: abortSignal() }
              );
              assertAlways("s3_joined_node_durable", true, undefined, oracleOpts(true, () => ({})));
              const txt = (await got.Body?.transformToString()) ?? "";
              {
                const ok = txt === SENTINEL_BODY;
                assertAlways("s3_joined_node_linearizable_get", ok, undefined, oracleOpts(ok, () => ({ details: {
                node: standby.nodeId,
                got: txt,
              } })));
              }
              if (txt === SENTINEL_BODY) {
                markReachable("s3_joined_member_served");
                markReachable(nodeServedReachableId(standby.index));
              }
            } catch (err) {
              const st = httpStatusOf(err);
              assertAllowedHttpStatus("GetObject(joined-node)", standby, st, err);
              if (st === 404) {
                assertAlways("s3_joined_node_durable", false, undefined, oracleOpts(false, () => ({
                  expected: "HTTP 200",
                  actual: "HTTP 404",
                  details: {
                    node: standby.nodeId,
                    key: SENTINEL_KEY,
                  },
                })));
              }
            }
          }
        } catch {
          assertAlways("raft_member_add_valid", false, undefined, oracleOpts(false, () => ({ details: {
            node: node.nodeId,
            body: postRes.body.toString("utf8").slice(0, 200),
          } })));
        }
      }
    }
  } else if (curVoters.length === 4) {
    const removeLeader = curLeaderId !== null && curVoters.includes(curLeaderId) && savescum.randomInt(2) === 0;
    const victimId = removeLeader
      ? curLeaderId!
      : curVoters.filter((id) => id !== curLeaderId)[
          savescum.randomInt(Math.max(1, curVoters.filter((id) => id !== curLeaderId).length))
        ] ?? curVoters[curVoters.length - 1]!;
    const victim = nodes.find((n) => n.index === victimId);
    if (!victim) return;

    const targetNode =
      nodes.find((n) => curVoters!.includes(n.index) && n.index !== victimId) ?? node;

    const payload = { action: "remove", node_id: victim.nodeId };
    const body = Buffer.from(JSON.stringify(payload), "utf8");
    const postHdrs = {
      ...buildSigV4Headers({
        method: "POST",
        path: "/_admin/cluster/members",
        hostHeader: targetNode.hostHeader,
        body,
        date: new Date(),
      }),
      "Content-Type": "application/json",
    };
    const postRes = await rawHttpRequest({
      host: targetNode.host,
      port: targetNode.port,
      method: "POST",
      target: "/_admin/cluster/members",
      headers: postHdrs,
      body,
      timeoutMs: 4000,
    });
    if (postRes !== null) {
      if (postRes.status !== 409 && postRes.status !== 503 && postRes.status !== 403) {
        const no5xx = postRes.status < 500;
        assertAlways(
          "admin_members_no_unexpected_error",
          no5xx,
          undefined,
          oracleOpts(no5xx, () => ({
            expected: "HTTP < 500",
            actual: `HTTP ${postRes.status}`,
            details: {
              node: targetNode.nodeId,
              op: "remove",
              status: postRes.status,
            },
          }))
        );
      }
      if (postRes.status === 200) {
        try {
          const parsed = JSON.parse(postRes.body.toString("utf8")) as {
            voters?: unknown;
            is_joint?: unknown;
            joint_configs_committed?: unknown;
          };
          const newVoters = Array.isArray(parsed.voters)
            ? parsed.voters.filter((x): x is number => typeof x === "number")
            : [];
          const ok =
            newVoters.length === 3 &&
            !newVoters.includes(victimId) &&
            parsed.is_joint === false &&
            typeof parsed.joint_configs_committed === "number" &&
            parsed.joint_configs_committed >= 1;
          assertAlways("raft_member_remove_valid", ok, undefined, oracleOpts(ok, () => ({ details: {
            node: targetNode.nodeId,
            removed: victim.nodeId,
            removeLeader,
            parsed,
          } })));
          if (ok) {
            setActiveVoterIds(newVoters);
            markReachable("raft_member_removed");
            markReachable("raft_joint_config_committed");
            if (removeLeader) {
              markReachable("raft_leader_removed_stepdown");
            }
            const survivor = nodes.find((n) => newVoters.includes(n.index));
            if (survivor) {
              // Leader self-removal triggers a brief election handoff; retry transient 503s
              // so `s3_post_remove_linearizable_get` / `s3_post_remove_served` are exercised cleanly.
              for (let attempt = 0; attempt < 3; attempt++) {
                try {
                  const got = await survivor.client.send(
                    new GetObjectCommand({ Bucket: DATA_BUCKET, Key: SENTINEL_KEY }),
                    { abortSignal: abortSignal() }
                  );
                  assertAlways("s3_post_remove_durable", true, undefined, oracleOpts(true, () => ({})));
                  const txt = (await got.Body?.transformToString()) ?? "";
                  {
                    const ok = txt === SENTINEL_BODY;
                    assertAlways("s3_post_remove_linearizable_get", ok, undefined, oracleOpts(ok, () => ({ details: {
                    node: survivor.nodeId,
                    removed: victim.nodeId,
                    got: txt,
                  } })));
                  }
                  if (txt === SENTINEL_BODY) {
                    markReachable("s3_post_remove_served");
                  }
                  break;
                } catch (err) {
                  const st = httpStatusOf(err);
                  assertAllowedHttpStatus("GetObject(post-remove)", survivor, st, err);
                  if (st === 404) {
                    assertAlways("s3_post_remove_durable", false, undefined, oracleOpts(false, () => ({
                      expected: "HTTP 200",
                      actual: "HTTP 404",
                      details: {
                        node: survivor.nodeId,
                        removed: victim.nodeId,
                      },
                    })));
                    break;
                  }
                  if (st === 503 && attempt < 2) {
                    await Bun.sleep(150);
                    continue;
                  }
                  break;
                }
              }
            }
          }
        } catch {
          assertAlways("raft_member_remove_valid", false, undefined, oracleOpts(false, () => ({ details: {
            node: targetNode.nodeId,
            body: postRes.body.toString("utf8").slice(0, 200),
          } })));
        }
      }
    }
  }
}
