export const rawEndpoints =
  process.env.SANGUINE_ENDPOINTS ??
  "http://sanguine-1:9000,http://sanguine-2:9000,http://sanguine-3:9000,http://sanguine-4:9000";

export const ACCESS_KEY = process.env.SANGUINE_ACCESS_KEY ?? "sanguine-dev";
export const SECRET_KEY = process.env.SANGUINE_SECRET_KEY ?? "sanguine-dev-secret";
export const REGION = "us-east-1";

export const DRIVER_MAX_ROUNDS = Number(process.env.DRIVER_MAX_ROUNDS ?? "0");
export const REQUEST_TIMEOUT_MS = Number(process.env.DRIVER_TIMEOUT_MS ?? "2500");
export const LARGE_TIMEOUT_MS = Number(process.env.DRIVER_LARGE_TIMEOUT_MS ?? "6000");

export const DATA_BUCKET = "sanguine-data";
export const EPHEMERAL_BUCKET = "sanguine-ephem";
export const VERSIONED_BUCKET = "sanguine-ver";
export const LIFECYCLE_BUCKET = "sanguine-lc";
export const SUSPENDED_BUCKET = "sanguine-susp";
export const CORS_BUCKET = "sanguine-cors";
export const SENTINEL_KEY = "sentinel/keep.txt";
export const SENTINEL_BODY = "sanguine-data-bucket-guard";
export const KEY_SLOTS = 8;

export const endpoints = rawEndpoints
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter((s) => s.length > 0);

if (endpoints.length === 0) {
  throw new Error("SANGUINE_ENDPOINTS must contain at least one endpoint");
}

export const SINGLE_NODE_MODE = endpoints.length === 1;
export const MIN_EXPECTED_VOTERS = SINGLE_NODE_MODE ? 1 : 3;
export const EXPECTED_STORAGE_MODE =
  process.env.SANGUINE_EXPECTED_STORAGE_MODE ?? (SINGLE_NODE_MODE ? "replicated" : "ec-2+1");
