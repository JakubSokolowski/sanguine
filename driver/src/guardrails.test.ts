import { describe, expect, test } from "bun:test";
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
