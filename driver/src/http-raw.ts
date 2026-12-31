import net from "node:net";
import { Readable } from "node:stream";
import * as savescum from "@savescum/sdk";
import { REQUEST_TIMEOUT_MS } from "./config";
import type { NodeTarget } from "./cluster";
import { buildSigV4Headers } from "./sigv4";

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
  reason?: string;
  headers: Record<string, string>;
  body: Buffer;
}

const CRLF2 = Buffer.from("\r\n\r\n", "ascii");
const CRLF = Buffer.from("\r\n", "ascii");

function decodeChunkedBody(buf: Buffer): { ok: true; body: Buffer } | { ok: false } {
  const out: Buffer[] = [];
  let off = 0;
  while (true) {
    const lineEnd = buf.indexOf(CRLF, off);
    if (lineEnd === -1) return { ok: false };
    const sizeLine = buf.subarray(off, lineEnd).toString("ascii").split(";")[0]!.trim();
    if (sizeLine.length === 0 || !/^[0-9a-fA-F]+$/.test(sizeLine)) return { ok: false };
    const chunkLen = parseInt(sizeLine, 16);
    off = lineEnd + 2;
    if (chunkLen === 0) {
      // Terminating chunk must end with CRLF (or trailers + CRLFCRLF).
      if (buf.length < off + 2) return { ok: false };
      if (buf[off] === 13 && buf[off + 1] === 10) {
        return { ok: true, body: Buffer.concat(out) };
      }
      const trailerEnd = buf.indexOf(CRLF2, off);
      if (trailerEnd === -1) return { ok: false };
      return { ok: true, body: Buffer.concat(out) };
    }
    if (buf.length < off + chunkLen + 2) return { ok: false };
    out.push(buf.subarray(off, off + chunkLen));
    off += chunkLen;
    if (buf[off] !== 13 || buf[off + 1] !== 10) return { ok: false };
    off += 2;
  }
}

/**
 * Strict, single-attempt HTTP/1.1 client over raw `node:net` TCP.
 *
 * Avoids Bun 1.2.9's `node:http` / `fetch` keep-alive auto-retry bug where a mid-response
 * TCP RST causes Bun to silently re-send the request (even POST/PUT) and splice the second
 * response's body onto the first response's status/headers.
 *
 * Guarantees:
 * - Always sends `Connection: close` and never silently retries.
 * - Strictly verifies `Content-Length` / `Transfer-Encoding: chunked` framing and returns
 *   `null` on any premature EOF, truncation, or transport error.
 */
export interface SignalLike {
  readonly aborted: boolean;
  onabort?: unknown;
  addEventListener?: (type: string, listener: () => void, opts?: { once?: boolean }) => void;
  removeEventListener?: (type: string, listener: () => void) => void;
}

export function rawHttpRequest(opts: {
  host: string;
  port: number;
  method: string;
  target: string;
  headers: Record<string, string>;
  body?: Buffer;
  timeoutMs?: number;
  signal?: SignalLike;
}): Promise<RawHttpResult | null> {
  return new Promise((resolve) => {
    if (opts.signal?.aborted) {
      resolve(null);
      return;
    }

    const body = opts.body ?? Buffer.alloc(0);
    const method = opts.method.toUpperCase();
    const timeoutMs = opts.timeoutMs ?? REQUEST_TIMEOUT_MS;
    const headerLines: string[] = [`${method} ${opts.target} HTTP/1.1`];

    let hasHost = false;
    let hasContentLength = false;
    let isChunkedReq = false;
    for (const [k, v] of Object.entries(opts.headers)) {
      const kl = k.toLowerCase();
      if (kl === "connection") continue;
      if (kl === "host") hasHost = true;
      if (kl === "content-length") hasContentLength = true;
      if (kl === "transfer-encoding" && v.toLowerCase().includes("chunked")) isChunkedReq = true;
      headerLines.push(`${k}: ${v}`);
    }
    if (!hasHost) {
      headerLines.push(`Host: ${opts.host}:${opts.port}`);
    }
    headerLines.push("Connection: close");
    if (!hasContentLength && !isChunkedReq) {
      headerLines.push(`Content-Length: ${body.length}`);
    }
    const reqHead = Buffer.from(`${headerLines.join("\r\n")}\r\n\r\n`, "latin1");

    const sock = net.createConnection({ host: opts.host, port: opts.port });
    let settled = false;
    const chunks: Buffer[] = [];
    let totalBytes = 0;

    let parsedHead: {
      status: number;
      reason: string;
      headers: Record<string, string>;
      bodyOffset: number;
      expectedLen: number | null;
      isChunked: boolean;
      noBody: boolean;
    } | null = null;

    const cleanup = () => {
      if (timer !== null) {
        clearTimeout(timer);
        timer = null;
      }
      if (opts.signal) {
        if (typeof opts.signal.removeEventListener === "function") {
          opts.signal.removeEventListener("abort", onAbort);
        } else if (opts.signal.onabort === onAbort) {
          opts.signal.onabort = null;
        }
      }
    };

    const fail = () => {
      if (settled) return;
      settled = true;
      cleanup();
      sock.destroy();
      resolve(null);
    };

    const succeed = (res: RawHttpResult) => {
      if (settled) return;
      settled = true;
      cleanup();
      sock.destroy();
      resolve(res);
    };

    const onAbort = () => fail();
    if (opts.signal) {
      if (typeof opts.signal.addEventListener === "function") {
        opts.signal.addEventListener("abort", onAbort, { once: true });
      } else {
        opts.signal.onabort = onAbort;
      }
    }

    let timer: ReturnType<typeof setTimeout> | null = setTimeout(() => fail(), timeoutMs);

    const tryParseHead = (combined: Buffer): boolean => {
      let start = 0;
      while (true) {
        const hdrEnd = combined.indexOf(CRLF2, start);
        if (hdrEnd === -1) return false;
        const headText = combined.subarray(start, hdrEnd).toString("latin1");
        const lines = headText.split("\r\n");
        const statusLine = lines[0] ?? "";
        const m = /^HTTP\/1\.[01]\s+(\d{3})(?:\s+(.*))?$/.exec(statusLine);
        if (!m) {
          fail();
          return false;
        }
        const status = Number(m[1]);
        const reason = (m[2] ?? "").trim();
        // Skip interim 1xx responses (e.g., 100 Continue).
        if (status >= 100 && status < 200) {
          start = hdrEnd + 4;
          continue;
        }
        const headers: Record<string, string> = {};
        for (let i = 1; i < lines.length; i++) {
          const line = lines[i]!;
          const c = line.indexOf(":");
          if (c <= 0) continue;
          const hk = line.slice(0, c).trim().toLowerCase();
          const hv = line.slice(c + 1).trim();
          headers[hk] = hk in headers ? `${headers[hk]}, ${hv}` : hv;
        }
        const noBody = method === "HEAD" || status === 204 || status === 304;
        const te = (headers["transfer-encoding"] ?? "").toLowerCase();
        const isChunked = !noBody && te.includes("chunked");
        let expectedLen: number | null = null;
        if (!noBody && !isChunked && "content-length" in headers) {
          const clRaw = headers["content-length"]!.trim();
          if (!/^\d+$/.test(clRaw)) {
            fail();
            return false;
          }
          expectedLen = Number(clRaw);
        }
        parsedHead = {
          status,
          reason,
          headers,
          bodyOffset: hdrEnd + 4,
          expectedLen,
          isChunked,
          noBody,
        };
        return true;
      }
    };

    const tryFinish = (isEof: boolean) => {
      if (settled) return;
      if (parsedHead === null) {
        const combined = chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks, totalBytes);
        if (!tryParseHead(combined)) {
          if (isEof) fail();
          return;
        }
      }
      if (settled || parsedHead === null) return;
      if (parsedHead.noBody) {
        succeed({
          status: parsedHead.status,
          reason: parsedHead.reason,
          headers: parsedHead.headers,
          body: Buffer.alloc(0),
        });
        return;
      }
      const receivedBodyBytes = totalBytes - parsedHead.bodyOffset;
      if (parsedHead.expectedLen !== null) {
        if (receivedBodyBytes >= parsedHead.expectedLen) {
          const combined = chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks, totalBytes);
          const exactBody = Buffer.from(
            combined.subarray(parsedHead.bodyOffset, parsedHead.bodyOffset + parsedHead.expectedLen)
          );
          succeed({
            status: parsedHead.status,
            reason: parsedHead.reason,
            headers: parsedHead.headers,
            body: exactBody,
          });
        } else if (isEof) {
          // Premature EOF / mid-stream truncation: reject cleanly as transport fault!
          fail();
        }
        return;
      }
      if (parsedHead.isChunked) {
        if (!isEof && totalBytes < parsedHead.bodyOffset + 5) return;
        const combined = chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks, totalBytes);
        const rawBody = combined.subarray(parsedHead.bodyOffset);
        const decoded = decodeChunkedBody(rawBody);
        if (decoded.ok) {
          succeed({
            status: parsedHead.status,
            reason: parsedHead.reason,
            headers: parsedHead.headers,
            body: decoded.body,
          });
        } else if (isEof) {
          fail();
        }
        return;
      }
      if (isEof) {
        const combined = chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks, totalBytes);
        succeed({
          status: parsedHead.status,
          reason: parsedHead.reason,
          headers: parsedHead.headers,
          body: Buffer.from(combined.subarray(parsedHead.bodyOffset)),
        });
      }
    };

    sock.on("connect", () => {
      if (settled) return;
      sock.write(reqHead);
      if (body.length > 0) {
        sock.write(body);
      }
    });

    sock.on("data", (chunk: Buffer) => {
      if (settled) return;
      chunks.push(chunk);
      totalBytes += chunk.length;
      tryFinish(false);
    });

    sock.on("end", () => tryFinish(true));
    sock.on("error", () => fail());
    sock.on("close", (hadError: boolean) => {
      if (settled) return;
      if (hadError) fail();
      else tryFinish(true);
    });
  });
}

function escapeUri(uri: string): string {
  return encodeURIComponent(uri).replace(
    /[!'()*]/g,
    (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`
  );
}

function encodeQueryString(query?: Record<string, string | string[] | null | undefined>): string {
  if (!query) return "";
  const parts: string[] = [];
  for (const rawKey of Object.keys(query).sort()) {
    const val = query[rawKey];
    const k = escapeUri(rawKey);
    if (Array.isArray(val)) {
      for (const item of val) {
        parts.push(`${k}=${escapeUri(item)}`);
      }
    } else if (val !== undefined && val !== null) {
      parts.push(`${k}=${escapeUri(val)}`);
    } else {
      parts.push(k);
    }
  }
  return parts.join("&");
}

async function bodyToBuffer(body: unknown): Promise<Buffer> {
  if (body === undefined || body === null) return Buffer.alloc(0);
  if (Buffer.isBuffer(body)) return body;
  if (body instanceof Uint8Array) {
    return Buffer.from(body.buffer, body.byteOffset, body.byteLength);
  }
  if (typeof body === "string") return Buffer.from(body, "utf8");
  if (typeof body === "object" && Symbol.asyncIterator in body) {
    const parts: Buffer[] = [];
    for await (const chunk of body as AsyncIterable<Uint8Array | string>) {
      if (typeof chunk === "string") parts.push(Buffer.from(chunk, "utf8"));
      else if (Buffer.isBuffer(chunk)) parts.push(chunk);
      else parts.push(Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength));
    }
    return Buffer.concat(parts);
  }
  return Buffer.from(String(body), "utf8");
}

/**
 * Custom AWS SDK v3 `HttpHandler` backed by `rawHttpRequest` (`node:net`),
 * eliminating Bun 1.2.9's `node:http` / `fetch` mid-stream retry-splice bug.
 */
export class RawNetHttpHandler {
  readonly metadata = { handlerProtocol: "http/1.1" };

  destroy(): void {
    // No persistent sockets to tear down.
  }

  updateHttpClientConfig(): void {
    // Stateless per-request TCP handler.
  }

  httpHandlerConfigs(): Record<string, unknown> {
    return {};
  }

  async handle(
    request: {
      hostname: string;
      port?: number;
      method: string;
      path: string;
      query?: Record<string, string | string[] | null | undefined>;
      headers: Record<string, string>;
      body?: unknown;
    },
    handlerOptions?: { abortSignal?: SignalLike; requestTimeout?: number }
  ): Promise<{
    response: {
      statusCode: number;
      reason?: string;
      headers: Record<string, string>;
      body: Readable;
    };
  }> {
    const qs = encodeQueryString(request.query);
    const target = qs.length > 0 ? `${request.path}?${qs}` : request.path;
    const bodyBuf = await bodyToBuffer(request.body);
    const res = await rawHttpRequest({
      host: request.hostname,
      port: request.port ?? 80,
      method: request.method,
      target,
      headers: request.headers ?? {},
      body: bodyBuf,
      timeoutMs: handlerOptions?.requestTimeout ?? (handlerOptions?.abortSignal ? 30_000 : REQUEST_TIMEOUT_MS),
      signal: handlerOptions?.abortSignal,
    });
    if (res === null) {
      const err = new Error(`RawNetHttpHandler transport failure on ${request.method} ${target}`);
      err.name = handlerOptions?.abortSignal?.aborted ? "AbortError" : "NetworkingError";
      throw err;
    }
    return {
      response: {
        statusCode: res.status,
        reason: res.reason,
        headers: res.headers,
        body: Readable.from([res.body]),
      },
    };
  }
}

export function signedRawRequest(opts: {
  node: NodeTarget;
  method: string;
  path: string;
  query?: string;
  body?: Buffer;
  accessKey?: string;
  secretKey?: string;
  sessionToken?: string;
  extraHeaders?: Record<string, string>;
  timeoutMs?: number;
}): Promise<RawHttpResult | null> {
  const hdrs = buildSigV4Headers({
    method: opts.method,
    path: opts.path,
    query: opts.query,
    hostHeader: opts.node.hostHeader,
    body: opts.body,
    date: new Date(),
    accessKey: opts.accessKey,
    secretKey: opts.secretKey,
    sessionToken: opts.sessionToken,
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
    timeoutMs: opts.timeoutMs,
  });
}

export function assertAllowedHttpStatus(op: string, node: NodeTarget, status: number | undefined, err: unknown): void {
  if (status === undefined) return;
  if (isClockSkewError(err)) {
    savescum.reachable("s3_sigv4_clock_skew_403");
    return;
  }
  const ok = status < 500 || status === 503;
  savescum.always("s3_no_unexpected_5xx", ok, {
    title: "S3 operations never return unexpected 5xx",
    description: "Every S3 HTTP response must be < 500 or transient 503 ServiceUnavailable.",
    tags: ["s3", "http"],
    message: ok ? undefined : `unexpected HTTP ${status} on ${op} (${node.nodeId})`,
    expected: "HTTP < 500 or 503",
    actual: `HTTP ${status}`,
    details: {
      op,
      node: node.nodeId,
      status,
      error: errorNameOf(err),
    },
  });
}

export interface ParsedHttpFrame {
  result: RawHttpResult;
  bytesConsumed: number;
}

/**
 * Pure incremental HTTP/1.1 response frame parser for `Connection: keep-alive` sockets.
 * Returns `null` when more bytes are needed, `"invalid"` on malformed framing, or the
 * parsed `RawHttpResult` with exact `bytesConsumed` so the next response on the same
 * socket starts cleanly at `buf.subarray(bytesConsumed)`.
 */
export function tryConsumeHttpResponseFrame(
  buf: Buffer,
  method: string
): ParsedHttpFrame | "invalid" | null {
  let start = 0;
  while (true) {
    const hdrEnd = buf.indexOf(CRLF2, start);
    if (hdrEnd === -1) return null;
    const headText = buf.subarray(start, hdrEnd).toString("latin1");
    const lines = headText.split("\r\n");
    const statusLine = lines[0] ?? "";
    const m = /^HTTP\/1\.[01]\s+(\d{3})(?:\s+(.*))?$/.exec(statusLine);
    if (!m) return "invalid";
    const status = Number(m[1]);
    const reason = (m[2] ?? "").trim();
    if (status >= 100 && status < 200) {
      start = hdrEnd + 4;
      continue;
    }
    const headers: Record<string, string> = {};
    for (let i = 1; i < lines.length; i++) {
      const line = lines[i]!;
      const c = line.indexOf(":");
      if (c <= 0) continue;
      const hk = line.slice(0, c).trim().toLowerCase();
      const hv = line.slice(c + 1).trim();
      headers[hk] = hk in headers ? `${headers[hk]}, ${hv}` : hv;
    }
    const bodyOffset = hdrEnd + 4;
    const noBody = method.toUpperCase() === "HEAD" || status === 204 || status === 304;
    if (noBody) {
      return {
        result: { status, reason, headers, body: Buffer.alloc(0) },
        bytesConsumed: bodyOffset,
      };
    }
    const te = (headers["transfer-encoding"] ?? "").toLowerCase();
    if (te.includes("chunked")) {
      const out: Buffer[] = [];
      let off = bodyOffset;
      while (true) {
        const lineEnd = buf.indexOf(CRLF, off);
        if (lineEnd === -1) return null;
        const sizeLine = buf.subarray(off, lineEnd).toString("ascii").split(";")[0]!.trim();
        if (sizeLine.length === 0 || !/^[0-9a-fA-F]+$/.test(sizeLine)) return "invalid";
        const chunkLen = parseInt(sizeLine, 16);
        off = lineEnd + 2;
        if (chunkLen === 0) {
          if (buf.length < off + 2) return null;
          if (buf[off] === 13 && buf[off + 1] === 10) {
            return {
              result: { status, reason, headers, body: Buffer.concat(out) },
              bytesConsumed: off + 2,
            };
          }
          const trailerEnd = buf.indexOf(CRLF2, off);
          if (trailerEnd === -1) return null;
          return {
            result: { status, reason, headers, body: Buffer.concat(out) },
            bytesConsumed: trailerEnd + 4,
          };
        }
        if (buf.length < off + chunkLen + 2) return null;
        out.push(buf.subarray(off, off + chunkLen));
        off += chunkLen;
        if (buf[off] !== 13 || buf[off + 1] !== 10) return "invalid";
        off += 2;
      }
    }
    if ("content-length" in headers) {
      const clRaw = headers["content-length"]!.trim();
      if (!/^\d+$/.test(clRaw)) return "invalid";
      const expectedLen = Number(clRaw);
      if (buf.length < bodyOffset + expectedLen) return null;
      return {
        result: {
          status,
          reason,
          headers,
          body: Buffer.from(buf.subarray(bodyOffset, bodyOffset + expectedLen)),
        },
        bytesConsumed: bodyOffset + expectedLen,
      };
    }
    return "invalid";
  }
}

/**
 * Sends a deliberately truncated upload over raw TCP (`partialBody.length < declaredLength`)
 * and forcefully closes the socket mid-stream to exercise server upload-budget cleanup.
 */
export function rawTruncatedUpload(opts: {
  host: string;
  port: number;
  method: string;
  target: string;
  headers: Record<string, string>;
  declaredLength: number;
  partialBody: Buffer;
  timeoutMs?: number;
}): Promise<boolean> {
  return new Promise((resolve) => {
    const headerLines: string[] = [`${opts.method.toUpperCase()} ${opts.target} HTTP/1.1`];
    let hasHost = false;
    for (const [k, v] of Object.entries(opts.headers)) {
      const kl = k.toLowerCase();
      if (kl === "connection" || kl === "content-length") continue;
      if (kl === "host") hasHost = true;
      headerLines.push(`${k}: ${v}`);
    }
    if (!hasHost) headerLines.push(`Host: ${opts.host}:${opts.port}`);
    headerLines.push("Connection: close");
    headerLines.push(`Content-Length: ${opts.declaredLength}`);
    const reqHead = Buffer.from(`${headerLines.join("\r\n")}\r\n\r\n`, "latin1");

    const sock = net.createConnection({ host: opts.host, port: opts.port });
    let settled = false;
    const finish = (ok: boolean, reset = false) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (reset && typeof (sock as { resetAndDestroy?: () => void }).resetAndDestroy === "function") {
        (sock as { resetAndDestroy: () => void }).resetAndDestroy();
      } else {
        sock.destroy();
      }
      resolve(ok);
    };
    const timer = setTimeout(() => finish(false), opts.timeoutMs ?? REQUEST_TIMEOUT_MS);

    sock.on("connect", () => {
      if (settled) return;
      sock.write(reqHead);
      sock.write(opts.partialBody, () => {
        // Brief pause so server reads into streaming upload pipeline before aborting the socket.
        setTimeout(() => finish(true, true), 25);
      });
    });
    sock.on("error", () => finish(false));
    sock.on("close", () => finish(false));
  });
}

export interface KeepAliveStepRequest {
  method: string;
  target: string;
  headers: Record<string, string>;
  body?: Buffer;
}

export type KeepAliveSequenceResult =
  | { kind: "ok"; responses: RawHttpResult[] }
  | { kind: "transport" }
  | { kind: "framing_violation"; step: number; reason: string; preview: string };

/**
 * Executes a sequential (non-pipelined) series of HTTP/1.1 requests over ONE persistent
 * `Connection: keep-alive` TCP socket, distinguishing transport faults (`transport`) from
 * HTTP framing violations (`framing_violation`, including malformed headers or unexpected
 * surplus bytes after a completed response such as a stray HEAD body).
 */
export function rawKeepAliveSequence(opts: {
  host: string;
  port: number;
  requests: readonly KeepAliveStepRequest[];
  timeoutMs?: number;
}): Promise<KeepAliveSequenceResult> {
  return new Promise((resolve) => {
    if (opts.requests.length === 0) {
      resolve({ kind: "ok", responses: [] });
      return;
    }

    const sock = net.createConnection({ host: opts.host, port: opts.port });
    let settled = false;
    let stepIdx = 0;
    let recvBuf: Buffer = Buffer.alloc(0);
    const results: RawHttpResult[] = [];

    const finish = (res: KeepAliveSequenceResult) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      sock.destroy();
      resolve(res);
    };

    const timer = setTimeout(() => finish({ kind: "transport" }), opts.timeoutMs ?? REQUEST_TIMEOUT_MS * 2);

    const sendCurrentStep = () => {
      const req = opts.requests[stepIdx]!;
      const body = req.body ?? Buffer.alloc(0);
      const isLast = stepIdx + 1 === opts.requests.length;
      const lines: string[] = [`${req.method.toUpperCase()} ${req.target} HTTP/1.1`];
      let hasHost = false;
      let hasCl = false;
      for (const [k, v] of Object.entries(req.headers)) {
        const kl = k.toLowerCase();
        if (kl === "connection") continue;
        if (kl === "host") hasHost = true;
        if (kl === "content-length") hasCl = true;
        lines.push(`${k}: ${v}`);
      }
      if (!hasHost) lines.push(`Host: ${opts.host}:${opts.port}`);
      lines.push(isLast ? "Connection: close" : "Connection: keep-alive");
      if (!hasCl) lines.push(`Content-Length: ${body.length}`);
      const head = Buffer.from(`${lines.join("\r\n")}\r\n\r\n`, "latin1");
      sock.write(head);
      if (body.length > 0) sock.write(body);
    };

    sock.on("connect", () => {
      if (!settled) sendCurrentStep();
    });

    sock.on("data", (chunk: Buffer) => {
      if (settled) return;
      recvBuf = recvBuf.length === 0 ? chunk : Buffer.concat([recvBuf, chunk]);
      const req = opts.requests[stepIdx]!;
      const parsed = tryConsumeHttpResponseFrame(recvBuf, req.method);
      if (parsed === null) return;
      if (parsed === "invalid") {
        finish({
          kind: "framing_violation",
          step: stepIdx,
          reason: "malformed_http_frame",
          preview: recvBuf.subarray(0, 120).toString("latin1"),
        });
        return;
      }
      results.push(parsed.result);
      recvBuf = recvBuf.subarray(parsed.bytesConsumed);
      // Because requests are sent strictly sequentially (non-pipelined), any leftover bytes
      // already sitting in `recvBuf` right after a completed response indicate framing desync
      // (e.g. stray body emitted on HEAD or surplus bytes past Content-Length).
      if (recvBuf.length > 0) {
        finish({
          kind: "framing_violation",
          step: stepIdx,
          reason: "unexpected_trailing_bytes",
          preview: recvBuf.subarray(0, 120).toString("latin1"),
        });
        return;
      }
      stepIdx += 1;
      if (stepIdx >= opts.requests.length) {
        finish({ kind: "ok", responses: results });
        return;
      }
      const connHdr = (parsed.result.headers["connection"] ?? "").toLowerCase();
      if (connHdr.includes("close")) {
        // Server legitimately closed connection (e.g. during 503/shutdown); treat as transport inconclusive.
        finish({ kind: "transport" });
        return;
      }
      sendCurrentStep();
    });

    sock.on("end", () => finish({ kind: "transport" }));
    sock.on("error", () => finish({ kind: "transport" }));
    sock.on("close", () => finish({ kind: "transport" }));
  });
}
