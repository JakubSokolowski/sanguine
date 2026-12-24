import * as savescum from "@savescum/sdk";
import { pickNode, type NodeTarget } from "../cluster";
import { rawHttpRequest } from "../http-raw";
import { buildSigV4Headers } from "../sigv4";

const WORM_BUCKET = "sanguine-worm-lock";
const NOTIF_BUCKET = "sanguine-notif-events";
let wormSeq = 0;

interface ReceivedWebhookEvent {
  eventId: string;
  eventName: string;
  bucket: string;
  key: string;
}

let webhookServer: ReturnType<typeof Bun.serve> | null = null;
let webhookPort = 0;
const receivedEvents: ReceivedWebhookEvent[] = [];

function ensureWebhookServer(): number {
  if (webhookServer !== null) {
    return webhookPort;
  }
  webhookServer = Bun.serve({
    hostname: "0.0.0.0",
    port: 0,
    async fetch(req) {
      try {
        const eventId = req.headers.get("x-sanguine-event-id") ?? "";
        const raw = await req.text();
        const parsed = JSON.parse(raw) as {
          Records?: Array<{
            eventName?: string;
            eventId?: string;
            s3?: { bucket?: { name?: string }; object?: { key?: string } };
          }>;
        };
        const rec = parsed.Records?.[0];
        if (rec) {
          receivedEvents.push({
            eventId: eventId || rec.eventId || "",
            eventName: rec.eventName ?? "",
            bucket: rec.s3?.bucket?.name ?? "",
            key: decodeURIComponent(rec.s3?.object?.key ?? ""),
          });
          if (receivedEvents.length > 256) {
            receivedEvents.splice(0, receivedEvents.length - 256);
          }
        }
      } catch {
        return new Response("bad", { status: 400 });
      }
      return new Response("ok", { status: 200 });
    },
  });
  webhookPort = webhookServer.port ?? 0;
  return webhookPort;
}

async function signedReq(opts: {
  node: NodeTarget;
  method: string;
  path: string;
  query?: string;
  body?: Buffer;
  extraHeaders?: Record<string, string>;
}) {
  const hdrs = buildSigV4Headers({
    method: opts.method,
    path: opts.path,
    query: opts.query,
    hostHeader: opts.node.hostHeader,
    body: opts.body,
    date: new Date(),
    extraHeaders: opts.extraHeaders,
  });
  const target = opts.query ? `${opts.path}?${opts.query}` : opts.path;
  return rawHttpRequest({
    host: opts.node.host,
    port: opts.node.port,
    method: opts.method,
    target,
    headers: hdrs,
    body: opts.body,
  });
}

export async function doObjectLockWormCheck(): Promise<void> {
  wormSeq += 1;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);

  // 1. Ensure Object Lock bucket exists (with x-amz-bucket-object-lock-enabled: true).
  const mk = await signedReq({
    node: n1,
    method: "PUT",
    path: `/${WORM_BUCKET}`,
    extraHeaders: { "x-amz-bucket-object-lock-enabled": "true" },
  });
  if (mk === null || (mk.status !== 200 && mk.status !== 409)) {
    return;
  }

  // 2. Suspending versioning on an Object Lock bucket MUST fail with 409 InvalidBucketState.
  const suspXml = Buffer.from(
    `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Suspended</Status></VersioningConfiguration>`,
    "utf8"
  );
  const suspRes = await signedReq({
    node: n2,
    method: "PUT",
    path: `/${WORM_BUCKET}`,
    query: "versioning=",
    body: suspXml,
  });
  if (suspRes !== null && suspRes.status !== 503) {
    const ok = suspRes.status === 409 && suspRes.body.toString("utf8").includes("InvalidBucketState");
    savescum.always("worm_forbids_versioning_suspend", ok, {
      node: n2.nodeId,
      status: suspRes.status,
    });
    if (ok) savescum.reachable("worm_suspend_blocked_ok");
  }

  // 3. Put a COMPLIANCE + LegalHold=ON object far in the future (survives clock jumps!).
  const futureDate = new Date(Date.now() + 365 * 24 * 3600 * 1000).toISOString();
  const compKey = `worm/comp-${wormSeq}.txt`;
  const compBody = Buffer.from(`worm-immutable-payload-${wormSeq}`, "utf8");
  const putComp = await signedReq({
    node: n1,
    method: "PUT",
    path: `/${WORM_BUCKET}/${compKey}`,
    body: compBody,
    extraHeaders: {
      "x-amz-object-lock-mode": "COMPLIANCE",
      "x-amz-object-lock-retain-until-date": futureDate,
      "x-amz-object-lock-legal-hold": "ON",
    },
  });
  if (putComp !== null && putComp.status === 200) {
    const vid = putComp.headers["x-amz-version-id"];
    if (vid) {
      // Permanent delete WITH bypass-governance MUST be rejected with 403 AccessDenied.
      const delComp = await signedReq({
        node: n2,
        method: "DELETE",
        path: `/${WORM_BUCKET}/${compKey}`,
        query: `versionId=${encodeURIComponent(vid)}`,
        extraHeaders: { "x-amz-bypass-governance-retention": "true" },
      });
      if (delComp !== null && delComp.status !== 503) {
        const blocked = delComp.status === 403 && delComp.body.toString("utf8").includes("AccessDenied");
        savescum.always("worm_compliance_delete_blocked", blocked, {
          node: n2.nodeId,
          status: delComp.status,
          key: compKey,
          vid,
        });
        if (blocked) savescum.reachable("worm_compliance_protected_ok");
      }

      // Locked version MUST still be readable by versionId on another node.
      const getComp = await signedReq({
        node: n2,
        method: "GET",
        path: `/${WORM_BUCKET}/${compKey}`,
        query: `versionId=${encodeURIComponent(vid)}`,
      });
      if (getComp !== null && getComp.status !== 503) {
        const intact =
          getComp.status === 200 &&
          getComp.body.equals(compBody) &&
          getComp.headers["x-amz-object-lock-mode"] === "COMPLIANCE" &&
          getComp.headers["x-amz-object-lock-legal-hold"] === "ON";
        savescum.always("worm_compliance_version_intact", intact, {
          node: n2.nodeId,
          status: getComp.status,
          key: compKey,
          vid,
        });
      }
    }
  }

  // 4. GOVERNANCE lock: blocked without bypass, allowed with bypass.
  const govKey = `worm/gov-${wormSeq}.txt`;
  const putGov = await signedReq({
    node: n1,
    method: "PUT",
    path: `/${WORM_BUCKET}/${govKey}`,
    body: Buffer.from(`gov-payload-${wormSeq}`, "utf8"),
    extraHeaders: {
      "x-amz-object-lock-mode": "GOVERNANCE",
      "x-amz-object-lock-retain-until-date": futureDate,
    },
  });
  if (putGov !== null && putGov.status === 200) {
    const gvid = putGov.headers["x-amz-version-id"];
    if (gvid) {
      const delNoBypass = await signedReq({
        node: n2,
        method: "DELETE",
        path: `/${WORM_BUCKET}/${govKey}`,
        query: `versionId=${encodeURIComponent(gvid)}`,
      });
      if (delNoBypass !== null && delNoBypass.status !== 503) {
        const blocked = delNoBypass.status === 403;
        savescum.always("worm_governance_delete_blocked_without_bypass", blocked, {
          node: n2.nodeId,
          status: delNoBypass.status,
        });
      }
      const delWithBypass = await signedReq({
        node: n1,
        method: "DELETE",
        path: `/${WORM_BUCKET}/${govKey}`,
        query: `versionId=${encodeURIComponent(gvid)}`,
        extraHeaders: { "x-amz-bypass-governance-retention": "true" },
      });
      if (delWithBypass !== null && delWithBypass.status === 204) {
        savescum.reachable("worm_governance_bypass_ok");
      }
    }
  }
}

export async function doBucketNotificationCheck(): Promise<void> {
  wormSeq += 1;
  const n1 = pickNode();
  const n2 = pickNode(n1.index);
  const port = ensureWebhookServer();
  if (port === 0) {
    return;
  }

  const mk = await signedReq({ node: n1, method: "PUT", path: `/${NOTIF_BUCKET}` });
  if (mk === null || (mk.status !== 200 && mk.status !== 409)) {
    return;
  }

  const webhookHost = process.env.SANGUINE_WEBHOOK_HOST ?? "driver";
  const hookUrl = `http://${webhookHost}:${port}/s3-events`;
  const notifXml = Buffer.from(
    `<NotificationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
      `<TopicConfiguration><Id>driver-hook</Id><Topic>${hookUrl}</Topic>` +
      `<Event>s3:ObjectCreated:*</Event><Event>s3:ObjectRemoved:*</Event>` +
      `<Filter><S3Key><FilterRule><Name>prefix</Name><Value>events/</Value></FilterRule></S3Key></Filter>` +
      `</TopicConfiguration></NotificationConfiguration>`,
    "utf8"
  );

  const putCfg = await signedReq({
    node: n1,
    method: "PUT",
    path: `/${NOTIF_BUCKET}`,
    query: "notification=",
    body: notifXml,
  });
  if (putCfg === null || putCfg.status !== 200) {
    return;
  }

  const getCfg = await signedReq({
    node: n2,
    method: "GET",
    path: `/${NOTIF_BUCKET}`,
    query: "notification=",
  });
  if (getCfg !== null && getCfg.status === 200) {
    const roundtripOk = getCfg.body.toString("utf8").includes(hookUrl);
    savescum.always("s3_notification_config_roundtrip", roundtripOk, {
      node: n2.nodeId,
    });
  }

  const key = `events/item-${wormSeq}.json`;
  const putObj = await signedReq({
    node: n2,
    method: "PUT",
    path: `/${NOTIF_BUCKET}/${key}`,
    body: Buffer.from(`{"seq":${wormSeq}}`, "utf8"),
  });
  if (putObj === null || putObj.status !== 200) {
    return;
  }

  // Poll briefly for asynchronous background webhook delivery (tolerant of leader failover / faults).
  for (let i = 0; i < 12; i++) {
    const found = receivedEvents.find(
      (ev) => ev.bucket === NOTIF_BUCKET && ev.key === key && ev.eventName === "ObjectCreated:Put"
    );
    if (found) {
      savescum.reachable("s3_notification_webhook_delivered");
      return;
    }
    await Bun.sleep(150);
  }
}
