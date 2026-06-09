/**
 * Public domain types shared across every layer (api → engine → driver). These
 * sit at the bottom of the dependency graph so any module may import them.
 */

/** The lifecycle states a job can occupy. */
export type JobState =
  | 'waiting'
  | 'prioritized'
  | 'delayed'
  | 'active'
  | 'completed'
  | 'failed'
  | 'dead' // dead-letter queue
  | 'waiting-children' // parent awaiting child completion (flows)

/** Count of jobs per state, as returned by introspection. */
export type JobCounts = Partial<Record<JobState, number>> & {
  waiting: number
  active: number
  completed: number
  failed: number
  delayed: number
}

/** Backoff configuration for retries. */
export interface BackoffOptions {
  type: 'fixed' | 'exponential' | 'custom'
  /** Base delay in milliseconds. */
  delay: number
  /** Randomization fraction in [0, 1]; spreads retries to avoid thundering herds. */
  jitter?: number
  /** Custom strategy: return ms to wait, or -1 to stop retrying. */
  strategy?: (attempt: number, err: Error) => number
  /** Upper bound on computed delay (for exponential growth). */
  maxDelay?: number
}

/** How long to keep finished jobs around. */
export type RetentionPolicy = boolean | number | { age?: number; count?: number }

/** Deduplication / idempotency configuration for an enqueue. */
export interface DeduplicationOptions {
  /** The dedup key; while live, duplicate enqueues collapse. */
  id: string
  /** Time-to-live in ms; key clears on TTL or terminal job state. */
  ttl?: number
  /** `ignore` (default) returns the existing job; `replace` updates pending data. */
  mode?: 'ignore' | 'replace'
}

/** Per-job options accepted by enqueue and as task/queue defaults. */
export interface JobOptions {
  /** Explicit id for idempotent enqueue (same id ⇒ returns existing job). */
  jobId?: string
  /** 0 = highest priority (default). Higher number = lower priority. */
  priority?: number
  /** Milliseconds to defer before the job becomes runnable. */
  delay?: number
  /** Total number of attempts (default 1 = no retry). */
  attempts?: number
  /** Fixed delay (ms) or a full backoff strategy. */
  backoff?: number | BackoffOptions
  /** Retention for successful jobs. */
  removeOnComplete?: RetentionPolicy
  /** Retention for failed jobs. */
  removeOnFail?: RetentionPolicy
  /** Keep at most this many log lines. */
  keepLogs?: number
  /** Collapse duplicate enqueues sharing a key. */
  deduplication?: DeduplicationOptions
  /** Route to a dead-letter queue on final failure instead of `failed`. */
  deadLetter?: boolean | { queue: string }
  /** Parent linkage (flows). */
  parent?: { id: string; queue: string }
  /** Reject the payload if its serialized size exceeds this many bytes. */
  sizeLimit?: number
  /** Per-job durability override. */
  durability?: 'durable' | 'fast'
}

/** Repeatable/cron scheduling options. */
export interface RepeatOptions {
  /** Cron expression (mutually exclusive with `every`). */
  pattern?: string
  /** Fixed interval in ms (mutually exclusive with `pattern`). */
  every?: number
  /** IANA timezone for cron evaluation. */
  tz?: string
  /** Don't fire before this time. */
  startDate?: Date | number
  /** Don't fire after this time. */
  endDate?: Date | number
  /** Maximum number of occurrences. */
  limit?: number
}

/** Token-bucket rate limit: at most `max` reserves per `duration` ms. */
export interface RateLimit {
  max: number
  duration: number
}

/** A half-open index range `[start, end)` for paginated reads. */
export interface Range {
  start: number
  end: number
}

/** A time window in epoch milliseconds. */
export interface TimeRange {
  start: number
  end: number
}

/** A single log line attached to a job. */
export interface LogEntry {
  ts: number
  message: string
}

/** A time-series of per-bucket counts (e.g. per-minute completed jobs). */
export interface MetricSeries {
  kind: 'completed' | 'failed'
  /** Bucket size in ms (e.g. 60_000 for per-minute). */
  bucketMs: number
  /** `[bucketStartMs, count]` pairs, ascending. */
  points: Array<[number, number]>
}

/** Connection configuration; omit entirely for zero-config sqlite. */
export type Connection =
  | { driver: 'sqlite'; path?: string; durability?: 'durable' | 'fast' }
  | { driver: 'redis'; url?: string; prefix?: string }
  | { driver: 'remote'; url: string; token?: string }

/** A persisted repeatable-scheduler definition. */
export interface SchedulerRecord {
  id: string
  name: string
  data: unknown
  repeat: RepeatOptions
  opts: JobOptions
  /** Next epoch-ms the scheduler should fire. */
  nextRun: number
  /** Occurrences produced so far (for `limit`). */
  count: number
}
