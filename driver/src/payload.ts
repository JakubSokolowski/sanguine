import { sha256Hex } from "./crypto";

/**
 * Explicit Sanguine boundary sizes targeting:
 * - 0 B / 1 B empty & minimal payloads
 * - 16 KiB ± 1 (WAL_INLINE_MAX_BYTES)
 * - 64 KiB ± 1 (PACK_BLOCK_BYTES CRC32C block boundary)
 * - 128 KiB ± 1 (EC 2+1 64 KiB per-shard boundary)
 * - 256 KiB ± 1 (SANGUINE_CHUNK_SIZE streaming chunk boundary)
 */
export const BOUNDARY_PAYLOAD_SIZES: readonly number[] = [
  0,
  1,
  16_383,
  16_384,
  16_385,
  65_535,
  65_536,
  65_537,
  131_071,
  131_072,
  131_073,
  262_143,
  262_144,
  262_145,
];

export function buildPayload(key: string, seq: number, repeat: number): string {
  const unit = `v${seq}:${key}`;
  const body = unit.repeat(repeat);
  const checksum = sha256Hex(body).slice(0, 16);
  return `SANG|${key}|${seq}|${body.length}|${checksum}|${body}|END`;
}

/**
 * Builds a framed payload whose UTF-8 byte length is at least `targetBytes`
 * (and passes `verifyPayloadFraming`), avoiding accidental under-sizing from
 * repeat-count assumptions.
 */
export function buildSizedPayload(key: string, seq: number, targetBytes: number): string {
  const unit = `v${seq}:${key}`;
  // Exact minimal framing length: "SANG|" (5) + key + "|" + seq + "|" + len(>=1) + "|" + hash(16) + "|" + "|END" (4)
  const minOverhead = 29 + key.length + String(seq).length + 1;
  const neededBody = Math.max(unit.length, targetBytes - minOverhead);
  const repeat = Math.max(1, Math.ceil(neededBody / unit.length));
  return buildPayload(key, seq, repeat);
}

/** Deterministic binary buffer of exact byte length `size` (supports 0 bytes). */
export function buildExactBytes(size: number, seed: number): Buffer {
  if (size <= 0) return Buffer.alloc(0);
  const buf = Buffer.allocUnsafe(size);
  let x = (seed >>> 0) || 1;
  for (let i = 0; i < size; i += 4) {
    x ^= (x << 13) >>> 0;
    x ^= x >>> 17;
    x ^= (x << 5) >>> 0;
    const rem = Math.min(4, size - i);
    for (let j = 0; j < rem; j++) {
      buf[i + j] = (x >>> (j * 8)) & 0xff;
    }
  }
  return buf;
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
  const actualHash = sha256Hex(body).slice(0, 16);
  return actualHash === checksum;
}
