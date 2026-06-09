/**
 * Deduplication helper. Translates a job's `deduplication` option into the
 * `dedupKey` / `dedupUntil` columns the driver enforces (via its unique index).
 * Idempotent `jobId` is handled separately (it's just the primary key).
 */
import type { JobOptions } from '../shared/types.ts'

export interface DedupColumns {
  dedupKey: string | null
  dedupUntil: number | null
}

/** Resolve dedup columns for an enqueue happening at `now`. */
export function resolveDedup(opts: JobOptions, now: number): DedupColumns {
  const dedup = opts.deduplication
  if (!dedup) return { dedupKey: null, dedupUntil: null }
  return {
    dedupKey: dedup.id,
    dedupUntil: dedup.ttl != null ? now + dedup.ttl : null,
  }
}
