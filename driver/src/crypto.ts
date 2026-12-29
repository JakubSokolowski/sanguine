import { createHash, createHmac } from "node:crypto";

export function md5HexBuf(buf: Buffer): string {
  return createHash("md5").update(buf).digest("hex");
}

export function md5Base64(data: string | Buffer): string {
  const buf = typeof data === "string" ? Buffer.from(data, "utf8") : data;
  return createHash("md5").update(buf).digest("base64");
}

export function md5Etag(payload: string | Buffer): string {
  const buf = typeof payload === "string" ? Buffer.from(payload, "utf8") : payload;
  return `"${md5HexBuf(buf)}"`;
}

export function compositeEtag(partEtags: string[]): string {
  const raw = Buffer.concat(
    partEtags.map((et) => Buffer.from(et.replace(/^"|"$/g, ""), "hex"))
  );
  return `"${md5HexBuf(raw)}-${partEtags.length}"`;
}

export function sha256Hex(data: string | Buffer): string {
  return createHash("sha256").update(data).digest("hex");
}

export function sha256Raw(data: string | Buffer): Buffer {
  return createHash("sha256").update(data).digest();
}

export function sha256Base64(data: string | Buffer): string {
  return sha256Raw(data).toString("base64");
}

const CRC32C_TABLE: Uint32Array = (() => {
  const tbl = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let j = 0; j < 8; j++) {
      c = (c & 1) !== 0 ? (c >>> 1) ^ 0x82f63b78 : c >>> 1;
    }
    tbl[i] = c >>> 0;
  }
  return tbl;
})();

export function crc32cRaw(data: string | Buffer): Buffer {
  const buf = typeof data === "string" ? Buffer.from(data, "utf8") : data;
  let crc = 0xffffffff;
  for (let i = 0; i < buf.length; i++) {
    crc = (crc >>> 8) ^ CRC32C_TABLE[(crc ^ buf[i]!) & 0xff]!;
  }
  const out = Buffer.alloc(4);
  out.writeUInt32BE((crc ^ 0xffffffff) >>> 0, 0);
  return out;
}

export function crc32cBase64(data: string | Buffer): string {
  return crc32cRaw(data).toString("base64");
}

export function compositeSha256Base64(parts: Buffer[]): string {
  const concat = Buffer.concat(parts.map((p) => sha256Raw(p)));
  return `${sha256Raw(concat).toString("base64")}-${parts.length}`;
}

export function hmacSha256(key: string | Buffer, data: string): Buffer {
  return createHmac("sha256", key).update(data, "utf8").digest();
}

export function hmacSha256Hex(key: string | Buffer, data: string): string {
  return hmacSha256(key, data).toString("hex");
}
