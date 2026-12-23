import { createHash } from "node:crypto";

export function buildPayload(key: string, seq: number, repeat: number): string {
  const unit = `v${seq}:${key}`;
  const body = unit.repeat(repeat);
  const checksum = createHash("sha256").update(body, "utf8").digest("hex").slice(0, 16);
  return `SANG|${key}|${seq}|${body.length}|${checksum}|${body}|END`;
}

export function verifyPayloadFraming(payload: string, expectedKey: string): boolean {
  if (!payload.startsWith("SANG|") || !payload.endsWith("|END")) {
    return false;
  }
  const inner = payload.slice(5, -4);
  const parts = inner.split("|");
  if (parts.length < 5) return false;
  const [key, seqRaw, lenRaw, checksum, ...rest] = parts;
  if (key !== expectedKey) return false;
  const body = rest.join("|");
  const expectedLen = Number(lenRaw);
  if (!Number.isFinite(expectedLen) || body.length !== expectedLen) return false;
  if (!/^\d+$/.test(seqRaw ?? "")) return false;
  const actualHash = createHash("sha256").update(body, "utf8").digest("hex").slice(0, 16);
  return actualHash === checksum;
}
