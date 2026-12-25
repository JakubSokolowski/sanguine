import { createHmac } from "node:crypto";
import { ACCESS_KEY, REGION, SECRET_KEY } from "./config";
import { hmacSha256, sha256Hex } from "./crypto";

export function deriveSigningKey(secretKey: string, dateStamp: string, region = REGION): Buffer {
  const kDate = hmacSha256(`AWS4${secretKey}`, dateStamp);
  const kRegion = hmacSha256(kDate, region);
  const kService = hmacSha256(kRegion, "s3");
  return hmacSha256(kService, "aws4_request");
}

export function formatAmzDate(date: Date): { amzDate: string; dateStamp: string } {
  const iso = date.toISOString().replace(/[-:]/g, "").replace(/\.\d{3}Z$/, "Z");
  return { amzDate: iso, dateStamp: iso.slice(0, 8) };
}

export function sigv4Encode(s: string, encodeSlash: boolean): string {
  let out = "";
  for (const b of Buffer.from(s, "utf8")) {
    const ch = String.fromCharCode(b);
    const unreserved =
      (b >= 0x41 && b <= 0x5a) ||
      (b >= 0x61 && b <= 0x7a) ||
      (b >= 0x30 && b <= 0x39) ||
      ch === "-" ||
      ch === "_" ||
      ch === "." ||
      ch === "~" ||
      (!encodeSlash && ch === "/");
    out += unreserved ? ch : `%${b.toString(16).toUpperCase().padStart(2, "0")}`;
  }
  return out;
}

export function buildSigV4Headers(opts: {
  method: string;
  path: string;
  query?: string;
  hostHeader: string;
  body?: Buffer;
  date: Date;
  accessKey?: string;
  secretKey?: string;
  sessionToken?: string;
  extraHeaders?: Record<string, string>;
  omitFromSignedHeaders?: string[];
}): Record<string, string> {
  const ak = opts.accessKey ?? ACCESS_KEY;
  const sk = opts.secretKey ?? SECRET_KEY;
  const body = opts.body ?? Buffer.alloc(0);
  const { amzDate, dateStamp } = formatAmzDate(opts.date);
  const payloadHash = sha256Hex(body);
  const canonUri = sigv4Encode(opts.path, false);
  const canonQuery = opts.query ?? "";
  const lowerMap: Record<string, string> = {
    host: opts.hostHeader,
    "x-amz-content-sha256": payloadHash,
    "x-amz-date": amzDate,
  };
  if (opts.sessionToken) {
    lowerMap["x-amz-security-token"] = opts.sessionToken;
  }
  if (opts.extraHeaders) {
    for (const [k, v] of Object.entries(opts.extraHeaders)) {
      lowerMap[k.toLowerCase()] = v.trim();
    }
  }
  const omitSet = new Set((opts.omitFromSignedHeaders ?? []).map((h) => h.toLowerCase()));
  const sortedKeys = Object.keys(lowerMap)
    .filter((k) => !omitSet.has(k))
    .sort();
  const canonHdrs = sortedKeys.map((k) => `${k}:${lowerMap[k]}\n`).join("");
  const signedHdrs = sortedKeys.join(";");
  const canonReq = `${opts.method}\n${canonUri}\n${canonQuery}\n${canonHdrs}\n${signedHdrs}\n${payloadHash}`;
  const scope = `${dateStamp}/${REGION}/s3/aws4_request`;
  const sts = `AWS4-HMAC-SHA256\n${amzDate}\n${scope}\n${sha256Hex(canonReq)}`;
  const kSigning = deriveSigningKey(sk, dateStamp);
  const sig = createHmac("sha256", kSigning).update(sts, "utf8").digest("hex");
  const out: Record<string, string> = {
    ...(opts.extraHeaders ?? {}),
    Host: opts.hostHeader,
    "x-amz-date": amzDate,
    "x-amz-content-sha256": payloadHash,
    Authorization: `AWS4-HMAC-SHA256 Credential=${ak}/${scope}, SignedHeaders=${signedHdrs}, Signature=${sig}`,
  };
  if (opts.sessionToken) {
    out["x-amz-security-token"] = opts.sessionToken;
  }
  return out;
}

export function buildPresignedQuery(opts: {
  method: string;
  path: string;
  hostHeader: string;
  date: Date;
  expiresSec: number;
  extraParams?: Array<[string, string]>;
  accessKey?: string;
  secretKey?: string;
}): string {
  const ak = opts.accessKey ?? ACCESS_KEY;
  const sk = opts.secretKey ?? SECRET_KEY;
  const { amzDate, dateStamp } = formatAmzDate(opts.date);
  const scope = `${dateStamp}/${REGION}/s3/aws4_request`;
  const params: Array<[string, string]> = [
    ["X-Amz-Algorithm", "AWS4-HMAC-SHA256"],
    ["X-Amz-Credential", `${ak}/${scope}`],
    ["X-Amz-Date", amzDate],
    ["X-Amz-Expires", String(opts.expiresSec)],
    ["X-Amz-SignedHeaders", "host"],
    ...(opts.extraParams ?? []),
  ];
  params.sort((a, b) =>
    a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0
  );
  const canonQuery = params
    .map(([k, v]) => `${sigv4Encode(k, true)}=${sigv4Encode(v, true)}`)
    .join("&");
  const canonUri = sigv4Encode(opts.path, false);
  const canonReq = `${opts.method}\n${canonUri}\n${canonQuery}\nhost:${opts.hostHeader}\n\nhost\nUNSIGNED-PAYLOAD`;
  const sts = `AWS4-HMAC-SHA256\n${amzDate}\n${scope}\n${sha256Hex(canonReq)}`;
  const kSigning = deriveSigningKey(sk, dateStamp);
  const sig = createHmac("sha256", kSigning).update(sts, "utf8").digest("hex");
  return `${canonQuery}&X-Amz-Signature=${sig}`;
}
