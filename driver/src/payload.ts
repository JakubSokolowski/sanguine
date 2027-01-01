import { sha256Hex } from "./crypto";

const WAL_INLINE_MAX_BYTES = 16_384;
const PACK_BLOCK_BYTES = 65_536;
const EC_TWO_PLUS_ONE_STRIPE_BOUNDARY_BYTES = 131_072;
const STREAMING_CHUNK_BYTES = 262_144;

const PAYLOAD_PREFIX = "SANG|";
const PAYLOAD_SUFFIX = "|END";
const PAYLOAD_CHECKSUM_HEX_LEN = 16;
const PAYLOAD_FIELD_SEPARATORS_LEN = 4;
const MIN_BODY_LENGTH_DIGITS = 1;

function aroundBoundary(boundaryBytes: number): readonly [number, number, number] {
  return [boundaryBytes - 1, boundaryBytes, boundaryBytes + 1];
}

export const BOUNDARY_PAYLOAD_SIZES: readonly number[] = [
  0,
  1,
  ...aroundBoundary(WAL_INLINE_MAX_BYTES),
  ...aroundBoundary(PACK_BLOCK_BYTES),
  ...aroundBoundary(EC_TWO_PLUS_ONE_STRIPE_BOUNDARY_BYTES),
  ...aroundBoundary(STREAMING_CHUNK_BYTES),
];

export function buildPayload(key: string, seq: number, repeat: number): string {
  const unit = `v${seq}:${key}`;
  const body = unit.repeat(repeat);
  const checksum = sha256Hex(body).slice(0, PAYLOAD_CHECKSUM_HEX_LEN);
  return `${PAYLOAD_PREFIX}${key}|${seq}|${body.length}|${checksum}|${body}${PAYLOAD_SUFFIX}`;
}

export function buildSizedPayload(key: string, seq: number, targetBytes: number): string {
  const unit = `v${seq}:${key}`;
  const fixedFrameBytes =
    PAYLOAD_PREFIX.length +
    PAYLOAD_FIELD_SEPARATORS_LEN +
    PAYLOAD_CHECKSUM_HEX_LEN +
    PAYLOAD_SUFFIX.length;
  const minFrameOverheadBytes =
    fixedFrameBytes + key.length + String(seq).length + MIN_BODY_LENGTH_DIGITS;
  const neededBody = Math.max(unit.length, targetBytes - minFrameOverheadBytes);
  const repeat = Math.max(1, Math.ceil(neededBody / unit.length));
  return buildPayload(key, seq, repeat);
}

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
  if (!payload.startsWith(PAYLOAD_PREFIX) || !payload.endsWith(PAYLOAD_SUFFIX)) {
    return false;
  }
  const inner = payload.slice(PAYLOAD_PREFIX.length, -PAYLOAD_SUFFIX.length);
  const parts = inner.split("|");
  if (parts.length < 5) return false;
  const [key, seqRaw, lenRaw, checksum, ...rest] = parts;
  if (key !== expectedKey) return false;
  const body = rest.join("|");
  const expectedLen = Number(lenRaw);
  if (!Number.isFinite(expectedLen) || body.length !== expectedLen) return false;
  if (!/^\d+$/.test(seqRaw ?? "")) return false;
  const actualHash = sha256Hex(body).slice(0, PAYLOAD_CHECKSUM_HEX_LEN);
  return actualHash === checksum;
}
