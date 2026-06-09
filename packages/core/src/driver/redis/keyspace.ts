/**
 * Redis keyspace and hash ↔ JobRecord mapping.
 *
 * One driver instance owns one queue, rooted at `base = {prefix}:{queue}`.
 * Per-state sorted sets give O(log n) reserve ordering and trivial counts:
 *   {base}:waiting          ZSET score = seq                 (priority 0, FIFO)
 *   {base}:prioritized      ZSET score = priority*1e9 + seq  (priority > 0)
 *   {base}:delayed          ZSET score = delayUntil
 *   {base}:active           ZSET score = lockedUntil         (stalled scan)
 *   {base}:completed|failed|dead  ZSET score = finishedOn    (retention/clean)
 *   {base}:j:{id}           HASH  the job record
 *   {base}:j:{id}:logs      LIST  JSON {ts,message}
 *   {base}:dedup:{key}      STRING id  (native PX TTL)
 *   {base}:scheduler:{id}   HASH; {base}:schedulers ZSET score = nextRun
 *   {base}:metrics:{kind}   HASH  field = bucket, value = count
 *   {base}:meta             HASH  paused/seq/global_concurrency/rate_limit/…
 */

import { deserialize } from '../../shared/serialize.ts'
import type { JobState } from '../../shared/types.ts'
import type { JobRecord } from '../driver.ts'

export function baseKey(prefix: string, queue: string): string {
  return `${prefix}:${queue}`
}

/** A flat HGETALL result (all values are strings). */
export type Hash = Record<string, string>

function num(v: string | undefined): number | null {
  return v == null || v === '' ? null : Number(v)
}
function str(v: string | undefined): string | null {
  return v == null || v === '' ? null : v
}

/** Map a job HGETALL object to a JobRecord. Returns null for an empty hash. */
export function mapHash(hash: Hash, id: string, queue: string): JobRecord | null {
  if (!hash || Object.keys(hash).length === 0) return null
  return {
    id,
    queue: hash.queue ?? queue,
    name: hash.name ?? '',
    data: deserialize(hash.data),
    opts: deserialize(hash.opts) ?? {},
    state: (hash.state ?? 'waiting') as JobState,
    priority: Number(hash.priority ?? 0),
    seq: Number(hash.seq ?? 0),
    attemptsMade: Number(hash.attempts_made ?? 0),
    attemptsAllowed: Number(hash.attempts_allowed ?? 1),
    delayUntil: num(hash.delay_until),
    lockToken: str(hash.lock_token),
    lockedUntil: num(hash.locked_until),
    processedBy: str(hash.processed_by),
    stalledCount: Number(hash.stalled_count ?? 0),
    progress: deserialize(hash.progress),
    returnValue: deserialize(hash.return_value),
    failedReason: str(hash.failed_reason),
    stacktrace: deserialize<string[]>(hash.stacktrace),
    dedupKey: str(hash.dedup_key),
    dedupUntil: num(hash.dedup_until),
    parentId: str(hash.parent_id),
    parentQueue: str(hash.parent_queue),
    pendingChildren: Number(hash.pending_children ?? 0),
    createdAt: Number(hash.created_at ?? 0),
    processedOn: num(hash.processed_on),
    finishedOn: num(hash.finished_on),
  }
}
