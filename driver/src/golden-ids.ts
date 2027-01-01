/**
 * Canonical Golden Registry entry identifiers shared between the assertion catalog
 * (`assertions.ts`) and the Golden Registry oracle (`oracles/golden-registry.ts`).
 *
 * Kept dependency-free so `assertions.ts` can enumerate every concrete
 * `s3_golden_scrub_<id>_ok` reachable witness without introducing import cycles.
 */
export const GOLDEN_ENTRY_IDS = [
  "small_256b",
  "ec_medium_40k",
  "ec_shard_boundary_128k",
  "chunked_stream_320k",
  "multipart_2x40k",
  "checksum_crc32c_20k",
  "versioned_v1_noncurrent",
  "versioned_v2_current",
  "worm_compliance",
] as const;

export type GoldenEntryId = (typeof GOLDEN_ENTRY_IDS)[number];

export type GoldenScrubReachableId = `s3_golden_scrub_${GoldenEntryId}_ok`;

export function goldenScrubReachableId(id: GoldenEntryId): GoldenScrubReachableId {
  return `s3_golden_scrub_${id}_ok`;
}
