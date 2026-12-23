import http from "node:http";
import * as savescum from "@savescum/sdk";
import { REQUEST_TIMEOUT_MS } from "./config";
import type { NodeTarget } from "./cluster";

export function abortSignal(timeoutMs = REQUEST_TIMEOUT_MS): AbortSignal {
  return AbortSignal.timeout(timeoutMs);
}

export function httpStatusOf(err: unknown): number | undefined {
  if (typeof err === "object" && err !== null && "$metadata" in err) {
    const meta = (err as { $metadata?: { httpStatusCode?: number } }).$metadata;
    return meta?.httpStatusCode;
  }
  return undefined;
}

export function errorNameOf(err: unknown): string {
  if (typeof err === "object" && err !== null && "Code" in err) {
    const code = (err as { Code?: unknown }).Code;
    if (typeof code === "string" && code.length > 0) return code;
  }
  if (err instanceof Error) return err.name;
  return String(err);
}

export function isClockSkewError(err: unknown): boolean {
  const st = httpStatusOf(err);
  if (st !== 403) return false;
  const name = errorNameOf(err);
  return name === "RequestTimeTooSkewed" || String(err).includes("RequestTimeTooSkewed");
}

export interface RawHttpResult {
  status: number;
  headers: Record<string, string>;
  body: Buffer;
}

export function rawHttpRequest(opts: {
  host: string;
  port: number;
  method: string;
  target: string;
  headers: Record<string, string>;
  body?: Buffer;
  timeoutMs?: number;
}): Promise<RawHttpResult | null> {
  return new Promise((resolve) => {
    const body = opts.body ?? Buffer.alloc(0);
    const req = http.request(
      {
        hostname: opts.host,
        port: opts.port,
        method: opts.method,
        path: opts.target,
        headers: {
          ...opts.headers,
          Connection: "close",
          "Content-Length": String(body.length),
        },
        timeout: opts.timeoutMs ?? REQUEST_TIMEOUT_MS,
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (c: Buffer) => chunks.push(c));
        res.on("end", () => {
          const outHdrs: Record<string, string> = {};
          for (const [k, v] of Object.entries(res.headers)) {
            if (typeof v === "string") outHdrs[k.toLowerCase()] = v;
            else if (Array.isArray(v)) outHdrs[k.toLowerCase()] = v.join(",");
          }
          resolve({
            status: res.statusCode ?? 0,
            headers: outHdrs,
            body: Buffer.concat(chunks),
          });
        });
        res.on("error", () => resolve(null));
      }
    );
    req.on("timeout", () => {
      req.destroy();
      resolve(null);
    });
    req.on("error", () => resolve(null));
    if (body.length > 0) req.write(body);
    req.end();
  });
}

export function assertAllowedHttpStatus(op: string, node: NodeTarget, status: number | undefined, err: unknown): void {
  if (status === undefined) return;
  if (isClockSkewError(err)) {
    savescum.reachable("s3_sigv4_clock_skew_403");
    return;
  }
  savescum.always("s3_no_unexpected_5xx", status < 500 || status === 503, {
    op,
    node: node.nodeId,
    status,
    error: errorNameOf(err),
  });
}
