import { describe, expect, test } from "bun:test";
import net from "node:net";
import { mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, relative } from "node:path";
import { createSdk } from "@savescum/sdk";
import ts from "typescript";
import {
  AFTER_HEAL_ASSERTION_CATALOG,
  BOOLEAN_ASSERTION_CATALOG,
  BOUND_LTE_ASSERTION_CATALOG,
  STATIC_REACHABLE_CATALOG,
  buildDriverAssertionDefinitions,
  nodeHealthzReachableId,
  nodeServedReachableId,
  oracleOpts,
  registerDriverAssertions,
  runWithActionOp,
  setActiveSwarmFeatureNames,
  type assertAlways,
  type assertAlwaysLte,
} from "./assertions";
import {
  compositeEtag,
  crc32cBase64,
  md5Base64,
  md5Etag,
  sha256Hex,
} from "./crypto";
import { GOLDEN_ENTRY_IDS } from "./golden-ids";
import { milestoneBucket, parseClusterHealthHeader } from "./health";
import { rawKeepAliveSequence, tryConsumeHttpResponseFrame } from "./http-raw";
import {
  checkRegisterLinearizability,
  isLinearizabilityCoverageVerified,
  type RegisterHistoryOp,
} from "./linearizability";
import {
  evaluateDurableGet,
  evaluateNoDeleteResurrection,
  type KeyTracker,
} from "./oracles/object-operations";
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

  test("reports completedOps=0 for all-indeterminate histories so coverage witness is never vacuous", () => {
    const allIndeterminate: RegisterHistoryOp[] = Array.from({ length: 7 }, (_, i) => ({
      id: i + 1,
      clientId: `n${(i % 3) + 1}`,
      kind: "put" as const,
      outcome: "indeterminate" as const,
      value: `v${i + 1}`,
      invokeNs: i * 10 + 1,
      completeNs: i * 10 + 5,
    }));
    const res = checkRegisterLinearizability(allIndeterminate);
    expect(res.kind).toBe("ok");
    expect(res.checkedOps).toBe(7);
    expect(res.completedOps).toBe(0);
    expect(isLinearizabilityCoverageVerified(res)).toBe(false);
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

const BANNED_DIRECT_SDK_ASSERTION_METHODS = new Set([
  "always",
  "alwaysLte",
  "alwaysGte",
  "alwaysOrUnreachable",
  "alwaysSome",
  "sometimes",
  "sometimesAll",
  "sometimesGte",
  "sometimesLte",
  "reachable",
  "unreachable",
  "afterHealInvariant",
  "eventuallyWithin",
  "defineAssertion",
  "defineAssertions",
  "declareAssertions",
]);

describe("Savescum assertion catalog and AST guardrails", () => {
  const srcRoot = import.meta.dir;
  const files = collectSourceFiles(srcRoot);

  test("bans direct @savescum/sdk assertion calls or named imports outside assertions.ts", () => {
    const violations: string[] = [];
    for (const file of files) {
      const rel = relative(srcRoot, file);
      if (rel === "assertions.ts") continue;
      const content = readFileSync(file, "utf8");
      const sf = ts.createSourceFile(file, content, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
      const sdkNamespaces = new Set<string>();

      const visit = (node: ts.Node) => {
        if (
          ts.isImportDeclaration(node) &&
          ts.isStringLiteral(node.moduleSpecifier) &&
          node.moduleSpecifier.text === "@savescum/sdk"
        ) {
          const clause = node.importClause;
          if (clause?.namedBindings) {
            if (ts.isNamespaceImport(clause.namedBindings)) {
              sdkNamespaces.add(clause.namedBindings.name.text);
            } else if (ts.isNamedImports(clause.namedBindings)) {
              for (const spec of clause.namedBindings.elements) {
                const imported = spec.propertyName?.text ?? spec.name.text;
                if (BANNED_DIRECT_SDK_ASSERTION_METHODS.has(imported)) {
                  const line = sf.getLineAndCharacterOfPosition(spec.getStart(sf)).line + 1;
                  violations.push(`${rel}:${line} direct named import '${imported}' from @savescum/sdk`);
                }
              }
            }
          }
        }
        if (
          ts.isCallExpression(node) &&
          ts.isPropertyAccessExpression(node.expression) &&
          ts.isIdentifier(node.expression.expression) &&
          sdkNamespaces.has(node.expression.expression.text) &&
          BANNED_DIRECT_SDK_ASSERTION_METHODS.has(node.expression.name.text)
        ) {
          const line = sf.getLineAndCharacterOfPosition(node.getStart(sf)).line + 1;
          violations.push(
            `${rel}:${line} direct ${node.expression.expression.text}.${node.expression.name.text}()`
          );
        }
        ts.forEachChild(node, visit);
      };
      visit(sf);
    }
    expect(violations).toEqual([]);
  });

  test("validates every catalog definition has unique ID, trimmed title/description, valid tags, and topology filtering", () => {
    const clusterDefs = buildDriverAssertionDefinitions({
      nodeIndices: [1, 2, 3, 4],
      singleNodeMode: false,
      storageMode: "ec-2+1",
    });
    const threeNodeDefs = buildDriverAssertionDefinitions({
      nodeIndices: [1, 2, 3],
      singleNodeMode: false,
      storageMode: "ec-2+1",
    });
    const fiveNodeDefs = buildDriverAssertionDefinitions({
      nodeIndices: [1, 2, 3, 4, 5],
      singleNodeMode: false,
      storageMode: "ec-2+1",
    });
    const singleDefs = buildDriverAssertionDefinitions({
      nodeIndices: [1],
      singleNodeMode: true,
      storageMode: "replicated",
    });

    for (const defs of [clusterDefs, threeNodeDefs, fiveNodeDefs, singleDefs]) {
      const seenIds = new Set<string>();
      for (const def of defs) {
        expect(def.id).toMatch(/^[a-z0-9_]{1,120}$/);
        expect(seenIds.has(def.id)).toBe(false);
        seenIds.add(def.id);
        expect(typeof def.title).toBe("string");
        expect(def.title!.trim().length).toBeGreaterThan(0);
        expect(typeof def.description).toBe("string");
        expect(def.description!.trim().length).toBeGreaterThan(0);
        expect(Array.isArray(def.tags)).toBe(true);
        expect(def.tags!.length).toBeGreaterThan(0);
        const tagSet = new Set<string>();
        for (const t of def.tags!) {
          expect(t).toMatch(/^[a-z0-9_.:/-]{1,48}$/);
          expect(tagSet.has(t)).toBe(false);
          tagSet.add(t);
        }
        expect(def.origin === "oracle" || def.origin === "workload").toBe(true);
        expect(def.provenance).toBe("explicitly_declared");
      }
    }

    const clusterIds = new Set(clusterDefs.map((d) => d.id));
    const threeNodeIds = new Set(threeNodeDefs.map((d) => d.id));
    const fiveNodeIds = new Set(fiveNodeDefs.map((d) => d.id));
    const singleIds = new Set(singleDefs.map((d) => d.id));

    // Single-node vs multi-node vs quorum vs 4-node vs 5-node topology filtering.
    expect(singleIds.has("s3_wal_inline_put_etag_exact")).toBe(true);
    expect(clusterIds.has("s3_wal_inline_put_etag_exact")).toBe(false);
    expect(singleIds.has("s3_cas_c16_healthy_no_503_storm")).toBe(false);
    expect(singleIds.has("s3_cas_c16_if_match_healthy_no_503_storm")).toBe(false);
    expect(singleIds.has("s3_cas_c16_inm_clean_ok")).toBe(true);
    expect(singleIds.has("s3_cas_c16_if_match_clean_ok")).toBe(true);
    expect(singleIds.has("s3_adv_cas_mpu_unique_winner")).toBe(false);
    expect(threeNodeIds.has("s3_adv_cas_mpu_unique_winner")).toBe(true);
    expect(threeNodeIds.has("s3_cas_c16_healthy_no_503_storm")).toBe(true);
    expect(threeNodeIds.has("s3_cross_node_linearizable_get")).toBe(true);
    expect(threeNodeIds.has("admin_shards_transfer_no_5xx")).toBe(true);
    expect(threeNodeIds.has("raft_member_add_valid")).toBe(false);
    expect(clusterIds.has("raft_member_add_valid")).toBe(true);
    expect(singleIds.has("raft_member_add_valid")).toBe(false);
    expect(clusterIds.has("ec_object_committed")).toBe(true);
    expect(singleIds.has("ec_object_committed")).toBe(false);
    expect(clusterIds.has("healthz_node_4_ok")).toBe(true);
    expect(singleIds.has("healthz_node_4_ok")).toBe(false);
    expect(singleIds.has("healthz_node_1_ok")).toBe(true);
    expect(fiveNodeIds.has("healthz_node_5_ok")).toBe(true);
    expect(fiveNodeIds.has("s3_node_5_served")).toBe(true);
    expect(nodeHealthzReachableId(5)).toBe("healthz_node_5_ok");
    expect(nodeServedReachableId(5)).toBe("s3_node_5_served");
    // Golden entry family expansion covers all 9 concrete entries (including versioned_v1/v2).
    for (const entryId of GOLDEN_ENTRY_IDS) {
      expect(clusterIds.has(`s3_golden_scrub_${entryId}_ok`)).toBe(true);
      expect(singleIds.has(`s3_golden_scrub_${entryId}_ok`)).toBe(true);
    }
  });

  test("verifies 100% bidirectional source-to-catalog alignment and zero failure-only always(id, false) IDs", () => {
    const usedBoolean = new Set<string>();
    const usedBoundLte = new Set<string>();
    const usedAfterHeal = new Set<string>();
    const usedReachable = new Set<string>();
    const alwaysConds = new Map<string, Set<string>>();

    for (const file of files) {
      const rel = relative(srcRoot, file);
      if (rel === "assertions.ts") continue;
      const content = readFileSync(file, "utf8");
      const sf = ts.createSourceFile(file, content, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);

      const visit = (node: ts.Node) => {
        if (ts.isCallExpression(node) && ts.isIdentifier(node.expression)) {
          const fn = node.expression.text;
          const arg0 = node.arguments[0];
          if (fn === "assertAlways" && arg0 && ts.isStringLiteral(arg0)) {
            usedBoolean.add(arg0.text);
            const arg1 = node.arguments[1];
            const condKind =
              arg1?.kind === ts.SyntaxKind.FalseKeyword
                ? "false"
                : arg1?.kind === ts.SyntaxKind.TrueKeyword
                  ? "true"
                  : "expr";
            let set = alwaysConds.get(arg0.text);
            if (!set) {
              set = new Set();
              alwaysConds.set(arg0.text, set);
            }
            set.add(condKind);
          } else if (fn === "assertAlwaysLte" && arg0 && ts.isStringLiteral(arg0)) {
            usedBoundLte.add(arg0.text);
          } else if (fn === "assertAfterHealInvariant" && arg0 && ts.isStringLiteral(arg0)) {
            usedAfterHeal.add(arg0.text);
          } else if (fn === "markReachable" && arg0) {
            if (ts.isStringLiteral(arg0)) {
              usedReachable.add(arg0.text);
            } else if (ts.isCallExpression(arg0) && ts.isIdentifier(arg0.expression)) {
              const helper = arg0.expression.text;
              if (helper === "nodeHealthzReachableId") {
                for (const i of [1, 2, 3, 4]) usedReachable.add(`healthz_node_${i}_ok`);
              } else if (helper === "nodeServedReachableId") {
                for (const i of [1, 2, 3, 4]) usedReachable.add(`s3_node_${i}_served`);
              } else if (helper === "goldenScrubReachableId") {
                for (const id of GOLDEN_ENTRY_IDS) usedReachable.add(`s3_golden_scrub_${id}_ok`);
              }
            }
          }
        }
        ts.forEachChild(node, visit);
      };
      visit(sf);
    }

    const catBoolean = new Set(Object.keys(BOOLEAN_ASSERTION_CATALOG));
    const catBoundLte = new Set(Object.keys(BOUND_LTE_ASSERTION_CATALOG));
    const catAfterHeal = new Set(Object.keys(AFTER_HEAL_ASSERTION_CATALOG));
    const catStaticReachable = new Set(Object.keys(STATIC_REACHABLE_CATALOG));
    const catAllReachable = new Set<string>([
      ...catStaticReachable,
      ...[1, 2, 3, 4].map((i) => `healthz_node_${i}_ok`),
      ...[1, 2, 3, 4].map((i) => `s3_node_${i}_served`),
      ...GOLDEN_ENTRY_IDS.map((id) => `s3_golden_scrub_${id}_ok`),
    ]);

    expect([...usedBoolean].sort()).toEqual([...catBoolean].sort());
    expect([...usedBoundLte].sort()).toEqual([...catBoundLte].sort());
    expect([...usedAfterHeal].sort()).toEqual([...catAfterHeal].sort());
    expect([...usedReachable].sort()).toEqual([...catAllReachable].sort());

    const falseOnly = [...alwaysConds.entries()]
      .filter(([, kinds]) => kinds.size === 1 && kinds.has("false"))
      .map(([id]) => id);
    expect(falseOnly).toEqual([]);
  });
});

describe("core KV durability and resurrection verdict helpers", () => {
  const presentState = {
    kind: "present" as const,
    seq: 1,
    payload: "SANGUINE|obj/k1|1|1234",
    etag: '"abc"',
    size: 22,
  };
  const absentState = { kind: "absent" as const };

  test("evaluateNoDeleteResurrection is conclusive only on confirmed absence with zero indeterminate writes", () => {
    const cleanAbsent: KeyTracker = {
      confirmed: absentState,
      indeterminate: new Map(),
      everConfirmedPut: true,
    };
    expect(evaluateNoDeleteResurrection(cleanAbsent, absentState)).toBe("pass");
    expect(evaluateNoDeleteResurrection(cleanAbsent, presentState)).toBe("fail");

    // In-flight indeterminate PUT makes both 200 and 404 inconclusive.
    const inflightPut: KeyTracker = {
      confirmed: absentState,
      indeterminate: new Map([["present:1", presentState]]),
      everConfirmedPut: true,
    };
    expect(evaluateNoDeleteResurrection(inflightPut, absentState)).toBe("inconclusive");
    expect(evaluateNoDeleteResurrection(inflightPut, presentState)).toBe("inconclusive");

    // Unrelated confirmed-present GET must NOT satisfy delete-resurrection.
    const cleanPresent: KeyTracker = {
      confirmed: presentState,
      indeterminate: new Map(),
      everConfirmedPut: true,
    };
    expect(evaluateNoDeleteResurrection(cleanPresent, presentState)).toBe("inconclusive");
    expect(evaluateNoDeleteResurrection(cleanPresent, absentState)).toBe("inconclusive");
  });

  test("evaluateDurableGet is conclusive only when confirmed present without indeterminate delete", () => {
    const cleanPresent: KeyTracker = {
      confirmed: presentState,
      indeterminate: new Map(),
      everConfirmedPut: true,
    };
    expect(evaluateDurableGet(cleanPresent, presentState)).toBe("pass");
    expect(evaluateDurableGet(cleanPresent, absentState)).toBe("fail");

    // In-flight indeterminate DELETE makes both 200 and 404 inconclusive.
    const inflightDel: KeyTracker = {
      confirmed: presentState,
      indeterminate: new Map([["absent", absentState]]),
      everConfirmedPut: true,
    };
    expect(evaluateDurableGet(inflightDel, presentState)).toBe("inconclusive");
    expect(evaluateDurableGet(inflightDel, absentState)).toBe("inconclusive");

    // Confirmed absent is inconclusive for durable-get.
    const cleanAbsent: KeyTracker = {
      confirmed: absentState,
      indeterminate: new Map(),
      everConfirmedPut: true,
    };
    expect(evaluateDurableGet(cleanAbsent, absentState)).toBe("inconclusive");
  });
});

describe("Savescum SDK wire-level assertions, stack frames, and concurrent attribution", () => {
  test("emits define metadata, preserves caller stack location, strips pass details, and isolates concurrent ops", async () => {
    const dir = mkdtempSync(join(tmpdir(), "sanguine-sdk-wire-"));
    const channelPath = join(dir, "sdk.channel");
    try {
      const sdk = createSdk({
        sdkSockPath: null,
        channelPath,
        createChannel: true,
        captureCallStack: true,
      });

      const defs = registerDriverAssertions(sdk, {
        nodeIndices: [1, 2, 3, 4],
        singleNodeMode: false,
        storageMode: "ec-2+1",
      });
      sdk.setupComplete();
      await sdk.flush();

      setActiveSwarmFeatureNames(["core_kv_and_cas", "sharding_and_membership"]);

      const localAlways: typeof assertAlways = sdk.always;
      const localAlwaysLte: typeof assertAlwaysLte = sdk.alwaysLte;

      // 1. Passing evaluation omits details/message/expected/actual and carries lean origin + context.
      await runWithActionOp("pass_op", async () => {
        localAlways(
          "s3_policy_fanout_deny_enforced",
          true,
          undefined,
          oracleOpts(true, () => ({
            message: "should never be evaluated on pass",
            details: { huge: "payload" },
          }))
        );
      });

      // 2. Failing evaluation preserves exact caller file (guardrails.test.ts, NOT assertions.ts)
      //    and emits expected/actual/message/details/context.
      await runWithActionOp("fail_op", async () => {
        localAlways(
          "s3_policy_fanout_deny_enforced",
          false,
          undefined,
          oracleOpts(false, () => ({
            message: "anon GET returned 200 after Deny",
            expected: "HTTP 403",
            actual: "HTTP 200",
            details: { bucket: "sanguine-fanout-1", anonStatus: 200 },
          }))
        );
      });

      // 3. Bound-LTE failing evaluation emits bound_lte guidance with left/right + diagnostics.
      await runWithActionOp("cas_op", async () => {
        localAlwaysLte(
          "s3_cas_c16_unique_winner",
          2,
          1,
          undefined,
          oracleOpts(false, () => ({
            expected: "winners <= 1",
            actual: "winners=2",
            details: { winners: 2 },
          }))
        );
      });

      // 4. Concurrent AsyncLocalStorage action attribution across interleaved awaits.
      await Promise.all([
        runWithActionOp("concurrent_alpha", async () => {
          await Bun.sleep(15);
          localAlways(
            "s3_put_etag_valid",
            false,
            undefined,
            oracleOpts(false, () => ({ details: { task: "alpha" } }))
          );
        }),
        runWithActionOp("concurrent_beta", async () => {
          await Bun.sleep(5);
          localAlways(
            "s3_copy_object_etag",
            false,
            undefined,
            oracleOpts(false, () => ({ details: { task: "beta" } }))
          );
        }),
      ]);

      await sdk.flush();

      const lines = readFileSync(channelPath, "utf8")
        .trim()
        .split("\n")
        .filter((l) => l.length > 0);

      const defineRecords = lines
        .filter((l) => l.startsWith("sdk define "))
        .map((l) => JSON.parse(l.slice("sdk define ".length)) as Record<string, unknown>);
      const assertRecords = lines
        .filter((l) => l.startsWith("sdk assert "))
        .map((l) => JSON.parse(l.slice("sdk assert ".length)) as Record<string, unknown>);

      // Every registered definition appeared with description and tags.
      expect(defineRecords.length).toBeGreaterThanOrEqual(defs.length);
      const policyFanoutDef = defineRecords.find((d) => d.id === "s3_policy_fanout_deny_enforced");
      expect(policyFanoutDef).toBeDefined();
      expect(policyFanoutDef!.title).toBe(
        BOOLEAN_ASSERTION_CATALOG.s3_policy_fanout_deny_enforced.title
      );
      expect(policyFanoutDef!.description).toBe(
        BOOLEAN_ASSERTION_CATALOG.s3_policy_fanout_deny_enforced.description
      );
      expect(policyFanoutDef!.origin).toBe("oracle");

      // Passing evaluation omitted details/message/expected/actual.
      const passRec = assertRecords.find(
        (a) => a.id === "s3_policy_fanout_deny_enforced" && a.ok === true
      );
      expect(passRec).toBeDefined();
      expect(passRec!.details).toBeUndefined();
      expect(passRec!.message).toBeUndefined();
      expect(passRec!.origin).toBe("oracle");

      // Failing evaluation points to guardrails.test.ts (zero wrapper frame!) and has full context.
      const failRec = assertRecords.find(
        (a) => a.id === "s3_policy_fanout_deny_enforced" && a.ok === false
      );
      expect(failRec).toBeDefined();
      expect(failRec!.message).toBe("anon GET returned 200 after Deny");
      expect(failRec!.expected).toBe("HTTP 403");
      expect(failRec!.actual).toBe("HTTP 200");
      expect(failRec!.origin).toBe("oracle");
      expect((failRec!.location as { file?: string })?.file).toContain("guardrails.test.ts");
      expect((failRec!.location as { file?: string })?.file).not.toContain("assertions.ts");
      expect(failRec!.context).toEqual({
        op: "fail_op",
        features: ["core_kv_and_cas", "sharding_and_membership"],
      });

      // Bound-LTE failure carries bound_lte guidance + left/right.
      const lteFail = assertRecords.find((a) => a.id === "s3_cas_c16_unique_winner");
      expect(lteFail).toBeDefined();
      expect(lteFail!.guidance).toBe("bound_lte");
      expect(lteFail!.left).toBe(2);
      expect(lteFail!.right).toBe(1);
      expect((lteFail!.context as { op?: string })?.op).toBe("cas_op");

      // Concurrent Promise.all tasks preserved distinct AsyncLocalStorage ops + swarm features.
      const alphaRec = assertRecords.find((a) => a.id === "s3_put_etag_valid");
      const betaRec = assertRecords.find((a) => a.id === "s3_copy_object_etag");
      expect(alphaRec?.context).toEqual({
        op: "concurrent_alpha",
        features: ["core_kv_and_cas", "sharding_and_membership"],
      });
      expect(betaRec?.context).toEqual({
        op: "concurrent_beta",
        features: ["core_kv_and_cas", "sharding_and_membership"],
      });
    } finally {
      setActiveSwarmFeatureNames([]);
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
