/**
 * Row ↔ JobRecord mapping. The single place that knows the on-disk column
 * shape, so the rest of the driver works in domain terms.
 */

import { deserialize, serialize } from '../../shared/serialize.ts'
import type { JobState } from '../../shared/types.ts'
import type { JobInsert, JobRecord } from '../driver.ts'

/** Raw column shape as returned by `SELECT *` on `jobs`. */
export interface JobRow {
  id: string
  queue: string
  name: string
  state: string
  priority: number
  seq: number
  data: string | null
  opts: string | null
  attempts_made: number
  attempts_allowed: number
  delay_until: number | null
  lock_token: string | null
  locked_until: number | null
  processed_by: string | null
  stalled_count: number
  progress: string | null
  return_value: string | null
  failed_reason: string | null
  stacktrace: string | null
  dedup_key: string | null
  dedup_until: number | null
  parent_id: string | null
  parent_queue: string | null
  pending_children: number
  created_at: number
  processed_on: number | null
  finished_on: number | null
}

export function mapRow(row: JobRow): JobRecord {
  return {
    id: row.id,
    queue: row.queue,
    name: row.name,
    data: deserialize(row.data),
    opts: deserialize(row.opts) ?? {},
    state: row.state as JobState,
    priority: row.priority,
    seq: row.seq,
    attemptsMade: row.attempts_made,
    attemptsAllowed: row.attempts_allowed,
    delayUntil: row.delay_until,
    lockToken: row.lock_token,
    lockedUntil: row.locked_until,
    processedBy: row.processed_by,
    stalledCount: row.stalled_count,
    progress: deserialize(row.progress),
    returnValue: deserialize(row.return_value),
    failedReason: row.failed_reason,
    stacktrace: deserialize<string[]>(row.stacktrace),
    dedupKey: row.dedup_key,
    dedupUntil: row.dedup_until,
    parentId: row.parent_id,
    parentQueue: row.parent_queue,
    pendingChildren: row.pending_children,
    createdAt: row.created_at,
    processedOn: row.processed_on,
    finishedOn: row.finished_on,
  }
}

/** Compute the initial state for a freshly enqueued job. */
export function initialState(job: JobInsert): JobState {
  if (job.parentId != null) {
    // A child enqueued as part of a flow is still runnable; the *parent* is the
    // one that waits. (Parent-side waiting-children is set by enqueueFlow.)
  }
  if (job.delayUntil != null && job.delayUntil > job.createdAt) return 'delayed'
  if (job.priority > 0) return 'prioritized'
  return 'waiting'
}

/** Serialize the insert payload columns for binding. */
export function insertParams(job: JobInsert, seq: number, state: JobState) {
  return {
    $id: job.id,
    $queue: job.queue,
    $name: job.name,
    $state: state,
    $priority: job.priority,
    $seq: seq,
    $data: serialize(job.data),
    $opts: serialize(job.opts),
    $attempts_allowed: job.attemptsAllowed,
    $delay_until: job.delayUntil,
    $dedup_key: job.dedupKey,
    $dedup_until: job.dedupUntil,
    $parent_id: job.parentId,
    $parent_queue: job.parentQueue,
    $created_at: job.createdAt,
  }
}
