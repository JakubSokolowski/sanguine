import { describe, expect, test } from "bun:test";
import net from "node:net";
import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import ts from "typescript";
import {
  compositeEtag,
  crc32cBase64,
  md5Base64,
  md5Etag,
  sha256Hex,
} from "./crypto";
import { milestoneBucket, parseClusterHealthHeader } from "./health";
import { rawKeepAliveSequence, tryConsumeHttpResponseFrame } from "./http-raw";
import { checkRegisterLinearizability, type RegisterHistoryOp } from "./linearizability";
import {
  BOUNDARY_PAYLOAD_SIZES,
  buildExactBytes,
  buildSizedPayload,
  verifyPayloadFraming,
} from "./payload";
import { buildSigV4Headers, formatAmzDate, sigv4Encode } from "./sigv4";

function collectSourceFiles(dir: string): string[] {
  const results: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...collectSourceFiles(full));
    } else if (entry.name.endsWith(".ts") && !entry.name.endsWith(".test.ts")) {
      results.push(full);
    }
  }
  results.sort();
  return results;
}

function lineOf(sf: ts.SourceFile, node: ts.Node): number {
  return sf.getLineAndCharacterOfPosition(node.getStart(sf)).line + 1;
}

function findOutboundFetchViolations(source: string, fileName = "check.ts"): number[] {
  const sf = ts.createSourceFile(fileName, source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
  const badLines: number[] = [];

  const visit = (node: ts.Node): void => {
    if (ts.isCallExpression(node)) {
      const expr = node.expression;
      if (ts.isIdentifier(expr) && expr.text === "fetch") {
        badLines.push(lineOf(sf, node));
      } else if (
        ts.isPropertyAccessExpression(expr) &&
        expr.name.text === "fetch" &&
        ts.isIdentifier(expr.expression) &&
        (expr.expression.text === "globalThis" ||
          expr.expression.text === "window" ||
          expr.expression.text === "self")
      ) {
        badLines.push(lineOf(sf, node));
      }
    }
    ts.forEachChild(node, visit);
  };

  visit(sf);
  return badLines;
}

function isCryptoSpecifier(spec: string): boolean {
  return spec === "crypto" || spec === "node:crypto";
}

function findDirectCryptoImportViolations(source: string, fileName = "check.ts"): number[] {
  const sf = ts.createSourceFile(fileName, source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
  const badLines: number[] = [];

  const visit = (node: ts.Node): void => {
    if (
      (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) &&
      node.moduleSpecifier &&
      ts.isStringLiteral(node.moduleSpecifier) &&
      isCryptoSpecifier(node.moduleSpecifier.text)
    ) {
      badLines.push(lineOf(sf, node));
    } else if (
      ts.isImportEqualsDeclaration(node) &&
      ts.isExternalModuleReference(node.moduleReference) &&
      ts.isStringLiteral(node.moduleReference.expression) &&
      isCryptoSpecifier(node.moduleReference.expression.text)
    ) {
      badLines.push(lineOf(sf, node));
    } else if (ts.isCallExpression(node)) {
      const expr = node.expression;
      const isRequireOrDynImport =
        expr.kind === ts.SyntaxKind.ImportKeyword ||
        (ts.isIdentifier(expr) && expr.text === "require");
      if (
        isRequireOrDynImport &&
        node.arguments.length >= 1 &&
        ts.isStringLiteralLike(node.arguments[0]!) &&
        isCryptoSpecifier(node.arguments[0]!.text)
      ) {
        badLines.push(lineOf(sf, node));
      }
    }
    ts.forEachChild(node, visit);
  };

  visit(sf);
  return badLines;
}

describe("driver static boundaries", () => {
  const srcRoot = import.meta.dir;
  const files = collectSourceFiles(srcRoot);

  test("discovers non-empty driver source set", () => {
    expect(files.length).toBeGreaterThan(10);
  });

  test("bans outbound fetch() across calls, globals, regexes, and template expressions", () => {
    expect(findOutboundFetchViolations("await fetch(url);")).toEqual([1]);
    expect(findOutboundFetchViolations("await globalThis.fetch(url);")).toEqual([1]);
    expect(findOutboundFetchViolations("const x = `${await fetch(url)}`;")).toEqual([1]);
    expect(
      findOutboundFetchViolations("const re = /\"/;\nawait fetch(url);")
    ).toEqual([2]);
    expect(
      findOutboundFetchViolations("Bun.serve({ async fetch(req) { return new Response(); } });")
    ).toEqual([]);
    expect(
      findOutboundFetchViolations("// fetch(url)\nconst s = 'fetch(url)';")
    ).toEqual([]);

    const violations: string[] = [];
    for (const file of files) {
      const content = readFileSync(file, "utf8");
      const hits = findOutboundFetchViolations(content, file);
      if (hits.length > 0) {
        violations.push(`${relative(srcRoot, file)}:${hits.join(",")}`);
      }
    }
    expect(violations).toEqual([]);
  });

  test("bans direct node:crypto or crypto imports (single-line, multi-line, dynamic) outside crypto.ts", () => {
    expect(findDirectCryptoImportViolations('import { createHash } from "node:crypto";')).toEqual([1]);
    expect(
      findDirectCryptoImportViolations('import {\n  createHash,\n} from "node:crypto";')
    ).toEqual([1]);
    expect(findDirectCryptoImportViolations('import crypto from "crypto";')).toEqual([1]);
    expect(findDirectCryptoImportViolations('const c = require("crypto");')).toEqual([1]);
    expect(findDirectCryptoImportViolations('const c = await import("node:crypto");')).toEqual([1]);
    expect(findDirectCryptoImportViolations('import { sha256Hex } from "./crypto";')).toEqual([]);

    const violations: string[] = [];
    for (const file of files) {
      const rel = relative(srcRoot, file);
      if (rel === "crypto.ts") continue;
      const content = readFileSync(file, "utf8");
      const hits = findDirectCryptoImportViolations(content, file);
      if (hits.length > 0) {
        violations.push(`${rel}:${hits.join(",")}`);
      }
    }
    expect(violations).toEqual([]);
  });
});

describe("driver crypto and sigv4 helpers", () => {
  test("computes RFC/AWS test vectors accurately", () => {
    expect(crc32cBase64("123456789")).toBe("4waSgw==");
    expect(sha256Hex("")).toBe(
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    expect(md5Base64("hello")).toBe("XUFAKrxLKna5cZ2REBfFkg==");
    expect(md5Etag("hello")).toBe('"5d41402abc4b2a76b9719d911017c592"');
    const p1 = md5Etag("part1");
    const p2 = md5Etag("part2");
    expect(compositeEtag([p1, p2])).toMatch(/^"[0-9a-f]{32}-2"$/);
  });

  test("encodes SigV4 paths and produces deterministic Authorization header", () => {
    expect(sigv4Encode("/bucket/hello world+1.txt", false)).toBe(
      "/bucket/hello%20world%2B1.txt"
    );
    expect(sigv4Encode("a/b", true)).toBe("a%2Fb");
    const fixedDate = new Date("2026-01-15T12:34:56.789Z");
    expect(formatAmzDate(fixedDate)).toEqual({
      amzDate: "20260115T123456Z",
      dateStamp: "20260115",
    });

    const headers = buildSigV4Headers({
      method: "PUT",
      path: "/demo/key.txt",
      hostHeader: "127.0.0.1:9000",
      body: Buffer.from("payload", "utf8"),
      date: fixedDate,
      accessKey: "ak-test",
      secretKey: "sk-test",
    });
    expect(headers["x-amz-date"]).toBe("20260115T123456Z");
    expect(headers.Authorization).toStartWith(
      "AWS4-HMAC-SHA256 Credential=ak-test/20260115/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature="
    );
    expect(headers.Authorization).toMatch(/Signature=[0-9a-f]{64}$/);
  });
});

describe("driver payload sizing and health helpers", () => {
  test("buildSizedPayload meets minimum byte target and passes framing verification", () => {
    for (const target of [1_024, 16_384, 36_864, 40_960]) {
      const key = "churn/c0.dat";
      const payload = buildSizedPayload(key, 7, target);
      expect(Buffer.byteLength(payload, "utf8")).toBeGreaterThanOrEqual(target);
      expect(verifyPayloadFraming(payload, key)).toBe(true);
    }
  });

  test("buildExactBytes produces deterministic buffers matching boundary sizes", () => {
    expect(BOUNDARY_PAYLOAD_SIZES).toContain(0);
    expect(BOUNDARY_PAYLOAD_SIZES).toContain(16_384);
    expect(BOUNDARY_PAYLOAD_SIZES).toContain(65_536);
    expect(BOUNDARY_PAYLOAD_SIZES).toContain(131_072);
    expect(BOUNDARY_PAYLOAD_SIZES).toContain(262_144);
    for (const sz of [0, 1, 16_383, 65_536, 131_073]) {
      const a = buildExactBytes(sz, 42);
      const b = buildExactBytes(sz, 42);
      expect(a.length).toBe(sz);
      expect(a.equals(b)).toBe(true);
    }
  });

  test("parseClusterHealthHeader and milestoneBucket classify health telemetry cleanly", () => {
    expect(parseClusterHealthHeader("healthy")).toBe("healthy");
    expect(parseClusterHealthHeader("degraded")).toBe("degraded");
    expect(parseClusterHealthHeader("unavailable")).toBe("unavailable");
    expect(parseClusterHealthHeader("unknown")).toBeUndefined();
    expect(parseClusterHealthHeader(undefined)).toBeUndefined();

    expect(milestoneBucket(0, 2, 10)).toBe("0");
    expect(milestoneBucket(1, 2, 10)).toBe("1_to_1");
    expect(milestoneBucket(5, 2, 10)).toBe("2_to_9");
    expect(milestoneBucket(10, 2, 10)).toBe("10_plus");
  });
});

describe("Wing-Gong register linearizability checker", () => {
  test("accepts valid concurrent PUT, CAS, idempotent DELETE, and indeterminate write histories", () => {
    const validOps: RegisterHistoryOp[] = [
      // Idempotent DELETE on initially-absent key
      { id: 1, clientId: "n1", kind: "delete", outcome: "ok", invokeNs: 1, completeNs: 5 },
      // Concurrent If-None-Match race: op 2 wins, op 3 gets 412
      { id: 2, clientId: "n1", kind: "cas_create", outcome: "ok", value: "v1", invokeNs: 10, completeNs: 20 },
      { id: 3, clientId: "n2", kind: "cas_create", outcome: "precondition_failed", value: "v2", invokeNs: 12, completeNs: 22 },
      // Indeterminate PUT that DOES take effect and is read by op 5
      { id: 4, clientId: "n2", kind: "put", outcome: "indeterminate", value: "v3", invokeNs: 25, completeNs: 35 },
      { id: 5, clientId: "n3", kind: "get", outcome: "ok", observedValue: "v3", invokeNs: 30, completeNs: 40 },
      // Indeterminate PUT that NEVER takes effect
      { id: 6, clientId: "n1", kind: "put", outcome: "indeterminate", value: "v4", invokeNs: 41, completeNs: 45 },
      // If-Match update from v3 -> v5 succeeds
      { id: 7, clientId: "n3", kind: "cas_update", outcome: "ok", expectedValue: "v3", value: "v5", invokeNs: 42, completeNs: 50 },
      { id: 8, clientId: "n1", kind: "get", outcome: "ok", observedValue: "v5", invokeNs: 51, completeNs: 55 },
    ];
    const res = checkRegisterLinearizability(validOps);
    expect(res.kind).toBe("ok");
  });

  test("rejects stale read after confirmed overwrite", () => {
    const staleOps: RegisterHistoryOp[] = [
      { id: 1, clientId: "n1", kind: "put", outcome: "ok", value: "v1", invokeNs: 1, completeNs: 10 },
      { id: 2, clientId: "n2", kind: "put", outcome: "ok", value: "v2", invokeNs: 11, completeNs: 20 },
      { id: 3, clientId: "n3", kind: "get", outcome: "ok", observedValue: "v1", invokeNs: 21, completeNs: 30 },
    ];
    expect(checkRegisterLinearizability(staleOps).kind).toBe("violation");
  });

  test("rejects read-to-read inversion involving an indeterminate write", () => {
    // R1 sees indeterminate W2 (forcing W2 after W1), then strictly later R2 sees W1!
    const inversionOps: RegisterHistoryOp[] = [
      { id: 1, clientId: "n1", kind: "put", outcome: "ok", value: "v1", invokeNs: 1, completeNs: 10 },
      { id: 2, clientId: "n2", kind: "put", outcome: "indeterminate", value: "v2", invokeNs: 11, completeNs: 15 },
      { id: 3, clientId: "n3", kind: "get", outcome: "ok", observedValue: "v2", invokeNs: 12, completeNs: 20 },
      { id: 4, clientId: "n1", kind: "get", outcome: "ok", observedValue: "v1", invokeNs: 21, completeNs: 30 },
    ];
    expect(checkRegisterLinearizability(inversionOps).kind).toBe("violation");
  });

  test("rejects resurrection after confirmed DELETE", () => {
    const resOps: RegisterHistoryOp[] = [
      { id: 1, clientId: "n1", kind: "put", outcome: "ok", value: "v1", invokeNs: 1, completeNs: 10 },
      { id: 2, clientId: "n2", kind: "delete", outcome: "ok", invokeNs: 11, completeNs: 20 },
      { id: 3, clientId: "n3", kind: "get", outcome: "ok", observedValue: "v1", invokeNs: 21, completeNs: 30 },
    ];
    expect(checkRegisterLinearizability(resOps).kind).toBe("violation");
  });

  test("rejects double-winner If-None-Match and bogus 412 on empty key", () => {
    const doubleWin: RegisterHistoryOp[] = [
      { id: 1, clientId: "n1", kind: "cas_create", outcome: "ok", value: "v1", invokeNs: 1, completeNs: 10 },
      { id: 2, clientId: "n2", kind: "cas_create", outcome: "ok", value: "v2", invokeNs: 2, completeNs: 12 },
    ];
    expect(checkRegisterLinearizability(doubleWin).kind).toBe("violation");

    const bogus412: RegisterHistoryOp[] = [
      { id: 1, clientId: "n1", kind: "cas_create", outcome: "precondition_failed", value: "v1", invokeNs: 1, completeNs: 10 },
    ];
    expect(checkRegisterLinearizability(bogus412).kind).toBe("violation");
  });

  test("rejects If-Match succeeding against wrong state and phantom values", () => {
    const badIfMatch: RegisterHistoryOp[] = [
      { id: 1, clientId: "n1", kind: "put", outcome: "ok", value: "v1", invokeNs: 1, completeNs: 10 },
      { id: 2, clientId: "n2", kind: "cas_update", outcome: "ok", expectedValue: "v_wrong", value: "v2", invokeNs: 11, completeNs: 20 },
    ];
    expect(checkRegisterLinearizability(badIfMatch).kind).toBe("violation");

    const phantom: RegisterHistoryOp[] = [
      { id: 1, clientId: "n1", kind: "get", outcome: "ok", observedValue: "ghost", invokeNs: 1, completeNs: 10 },
    ];
    expect(checkRegisterLinearizability(phantom).kind).toBe("violation");
  });
});

describe("HTTP/1.1 keep-alive frame parser", () => {
  test("consumes Content-Length, HEAD, and chunked frames cleanly from one buffer", () => {
    const stream = Buffer.from(
      "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nETag: \"abc\"\r\n\r\nhello" +
        "HTTP/1.1 200 OK\r\nContent-Length: 99\r\n\r\n" +
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nfoo\r\n3\r\nbar\r\n0\r\n\r\n",
      "latin1"
    );

    const f1 = tryConsumeHttpResponseFrame(stream, "GET");
    expect(f1).not.toBeNull();
    expect(f1).not.toBe("invalid");
    if (f1 && f1 !== "invalid") {
      expect(f1.result.status).toBe(200);
      expect(f1.result.body.toString("utf8")).toBe("hello");
      const rem1 = stream.subarray(f1.bytesConsumed);

      const f2 = tryConsumeHttpResponseFrame(rem1, "HEAD");
      expect(f2).not.toBeNull();
      expect(f2).not.toBe("invalid");
      if (f2 && f2 !== "invalid") {
        expect(f2.result.status).toBe(200);
        expect(f2.result.headers["content-length"]).toBe("99");
        expect(f2.result.body.length).toBe(0);
        const rem2 = rem1.subarray(f2.bytesConsumed);

        const f3 = tryConsumeHttpResponseFrame(rem2, "GET");
        expect(f3).not.toBeNull();
        expect(f3).not.toBe("invalid");
        if (f3 && f3 !== "invalid") {
          expect(f3.result.status).toBe(200);
          expect(f3.result.body.toString("utf8")).toBe("foobar");
          expect(f3.bytesConsumed).toBe(rem2.length);
        }
      }
    }
  });

  test("returns null on truncated frame and invalid on malformed status line", () => {
    const partial = Buffer.from("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort", "latin1");
    expect(tryConsumeHttpResponseFrame(partial, "GET")).toBeNull();

    const garbage = Buffer.from("NOT-HTTP\r\n\r\n", "latin1");
    expect(tryConsumeHttpResponseFrame(garbage, "GET")).toBe("invalid");
  });

  test("rawKeepAliveSequence flags stray HEAD body and trailing bytes as framing_violation", async () => {
    const startMockServer = (replyFn: (step: number) => string) =>
      new Promise<{ server: net.Server; port: number }>((resolve) => {
        const srv = net.createServer((sock) => {
          let reqCount = 0;
          sock.on("data", () => {
            const resp = replyFn(reqCount);
            reqCount += 1;
            sock.write(resp);
          });
        });
        srv.listen(0, "127.0.0.1", () => {
          const addr = srv.address() as net.AddressInfo;
          resolve({ server: srv, port: addr.port });
        });
      });

    // Case 1: Server illegally writes body bytes on HEAD -> framing_violation (not transport!)
    const badHead = await startMockServer((step) =>
      step === 0
        ? "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello"
        : "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
    );
    try {
      const res = await rawKeepAliveSequence({
        host: "127.0.0.1",
        port: badHead.port,
        requests: [
          { method: "HEAD", target: "/a", headers: {} },
          { method: "GET", target: "/a", headers: {} },
        ],
        timeoutMs: 1000,
      });
      expect(res.kind).toBe("framing_violation");
    } finally {
      badHead.server.close();
    }

    // Case 2: Surplus trailing bytes after final Content-Length response -> framing_violation
    const extraTail = await startMockServer(
      () => "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nokEXTRA"
    );
    try {
      const res = await rawKeepAliveSequence({
        host: "127.0.0.1",
        port: extraTail.port,
        requests: [{ method: "GET", target: "/b", headers: {} }],
        timeoutMs: 1000,
      });
      expect(res.kind).toBe("framing_violation");
    } finally {
      extraTail.server.close();
    }

    // Case 3: Clean sequential HEAD + GET over one persistent socket -> ok
    const clean = await startMockServer((step) =>
      step === 0
        ? "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n"
        : "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello"
    );
    try {
      const res = await rawKeepAliveSequence({
        host: "127.0.0.1",
        port: clean.port,
        requests: [
          { method: "HEAD", target: "/c", headers: {} },
          { method: "GET", target: "/c", headers: {} },
        ],
        timeoutMs: 1000,
      });
      expect(res.kind).toBe("ok");
      if (res.kind === "ok") {
        expect(res.responses.length).toBe(2);
        expect(res.responses[0]!.body.length).toBe(0);
        expect(res.responses[1]!.body.toString("utf8")).toBe("hello");
      }
    } finally {
      clean.server.close();
    }
  });
});
