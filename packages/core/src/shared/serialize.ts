/**
 * Payload (de)serialization. Drivers store job data, options, progress, and
 * return values as opaque strings; this module is the single place that decides
 * the wire format. JSON today; the seam allows msgpack later without touching
 * driver code.
 */

/** Serialize an arbitrary JSON-compatible value to a storable string. */
export function serialize(value: unknown): string {
  return JSON.stringify(value ?? null)
}

/** Inverse of {@link serialize}. Returns `null` for null/empty input. */
export function deserialize<T = unknown>(blob: string | null | undefined): T | null {
  if (blob == null || blob === '') return null
  return JSON.parse(blob) as T
}
