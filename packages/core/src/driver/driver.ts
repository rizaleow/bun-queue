/**
 * The storage seam. Every backend (SQLite now; Redis and Remote later)
 * implements {@link QueueDriver}. Each method is atomic at its boundary — the
 * engine and API layers never see partial state transitions.
 *
 * This interface intentionally declares the full M0–M4 surface (including flow
 * methods and parent linkage on {@link JobRecord}) up front, so adding the
 * Redis driver or flows later doesn't churn the contract. M0–M2 drivers may
 * leave flow paths inert.
 */

import type { SerializedError } from '../shared/errors.ts'
import type {
  JobCounts,
  JobOptions,
  JobState,
  LogEntry,
  MetricSeries,
  Range,
  RateLimit,
  RepeatOptions,
  RetentionPolicy,
  SchedulerRecord,
  TimeRange,
} from '../shared/types.ts'

export type JobId = string
export type Token = string
export type Unsubscribe = () => void

/** The canonical, backend-agnostic representation of a stored job. */
export interface JobRecord {
  id: JobId
  queue: string
  name: string
  data: unknown
  opts: JobOptions
  state: JobState
  priority: number
  /** Monotonic insertion sequence; FIFO tiebreak within a priority. */
  seq: number
  attemptsMade: number
  attemptsAllowed: number
  delayUntil: number | null
  lockToken: Token | null
  lockedUntil: number | null
  processedBy: string | null
  stalledCount: number
  progress: number | object | null
  returnValue: unknown | null
  failedReason: string | null
  stacktrace: string[] | null
  dedupKey: string | null
  /** Epoch-ms after which the dedup key is considered expired (sqlite TTL). */
  dedupUntil: number | null
  parentId: JobId | null
  parentQueue: string | null
  /** Number of children not yet completed (parent jobs / flows). */
  pendingChildren: number
  createdAt: number
  processedOn: number | null
  finishedOn: number | null
}

/** A job to be inserted. The driver computes initial state and assigns seq. */
export interface JobInsert {
  id: JobId
  queue: string
  name: string
  data: unknown
  opts: JobOptions
  attemptsAllowed: number
  priority: number
  /** Absolute epoch-ms to run at, or null for immediate. */
  delayUntil: number | null
  dedupKey: string | null
  dedupUntil: number | null
  parentId: JobId | null
  parentQueue: string | null
  createdAt: number
}

/** Outcome of an enqueue: a new job, or a dedup/idempotency hit. */
export interface EnqueueResult {
  id: JobId
  state: JobState | 'deduped'
  /** True when an existing job was returned instead of inserting a new one. */
  deduplicated: boolean
}

/** Options controlling a single reserve attempt. */
export interface ReserveOpts {
  /** Worker identity, recorded as `processedBy`. */
  worker: string
  /** Fresh lock token to stamp on the reserved job. */
  token: Token
  /** Lock duration in ms; sets `lockedUntil = now + lockDuration`. */
  lockDuration: number
  /** Current time (injected clock). */
  now: number
  /** Restrict to these task names; null/empty = any. */
  names?: string[] | null
}

/** A job handed to a worker after a successful reserve. */
export interface ReservedJob {
  record: JobRecord
  token: Token
  /** Epoch-ms the lock expires unless renewed. */
  lockedUntil: number
}

export interface CompleteParams {
  id: JobId
  token: Token
  result: unknown
  now: number
  removeOnComplete: RetentionPolicy | undefined
}

export interface FailParams {
  id: JobId
  token: Token
  error: SerializedError
  now: number
  /** If set, retry: move to delayed until this epoch-ms. Null = terminal. */
  retryDelayUntil: number | null
  removeOnFail: RetentionPolicy | undefined
  /** Dead-letter target for terminal failures, if configured. */
  deadLetter: boolean | { queue: string } | undefined
  /**
   * When true, this "failure" doesn't consume an attempt (e.g. a RateLimitError
   * re-queue): the driver decrements attemptsMade and doesn't record a reason.
   * Only meaningful together with `retryDelayUntil`.
   */
  restoreAttempt?: boolean
}

/** What happened to a job after fail() resolved it. */
export interface FailOutcome {
  state: 'delayed' | 'failed' | 'dead'
  /** Parent ids whose pendingChildren reached zero as a result, if any. */
  resolvedParents: JobId[]
}

export interface StalledParams {
  now: number
  /** Max times a job may stall before it is failed/dead-lettered. */
  maxStalledCount: number
  /** Cap on jobs recovered per scan. */
  limit: number
}

/** Result of recovering a single stalled job. */
export interface StalledOutcome {
  id: JobId
  /** Where the stalled job ended up. */
  state: 'waiting' | 'failed' | 'dead'
}

/** Definition to upsert a repeatable scheduler. */
export interface SchedulerInsert {
  id: string
  name: string
  data: unknown
  repeat: RepeatOptions
  opts: JobOptions
  nextRun: number
}

/** A node in a flow tree (parent with children); used by enqueueFlow. */
export interface FlowNode {
  queue: string
  name: string
  data: unknown
  opts?: JobOptions
  children?: FlowNode[]
}

/** Result of enqueuing a flow tree: the created job ids, mirroring the tree. */
export interface FlowResult {
  id: JobId
  queue: string
  children: FlowResult[]
}

/** A driver-originated signal delivered to subscribers. */
export type DriverMessage = { channel: 'wakeup' } | { channel: 'events'; event: QueueEventPayload }

/** A lifecycle event emitted by the engine and fanned out via the driver. */
export interface QueueEventPayload {
  event: 'added' | 'active' | 'completed' | 'failed' | 'progress' | 'stalled' | 'removed'
  jobId: JobId
  data?: unknown
  ts: number
}

/**
 * The storage contract. All state-moving methods are atomic at their boundary.
 */
export interface QueueDriver {
  readonly kind: 'sqlite' | 'redis' | 'remote'

  // ── lifecycle ──────────────────────────────────────────────────────────
  enqueue(job: JobInsert): Promise<EnqueueResult>
  enqueueBulk(jobs: JobInsert[]): Promise<EnqueueResult[]>
  reserve(opts: ReserveOpts): Promise<ReservedJob | null>
  complete(params: CompleteParams): Promise<void>
  fail(params: FailParams): Promise<FailOutcome>
  extendLock(id: JobId, token: Token, lockedUntil: number): Promise<boolean>

  // ── scheduling & recovery ─────────────────────────────────────────────
  promoteDelayed(now: number, limit: number): Promise<number>
  recoverStalled(params: StalledParams): Promise<StalledOutcome[]>
  upsertScheduler(s: SchedulerInsert): Promise<SchedulerRecord>
  dueSchedulers(now: number, limit: number): Promise<SchedulerRecord[]>
  advanceScheduler(id: string, nextRun: number, incrementCount: boolean): Promise<void>
  removeScheduler(id: string): Promise<void>
  getSchedulers(): Promise<SchedulerRecord[]>

  // ── single-job control ────────────────────────────────────────────────
  getJob(id: JobId): Promise<JobRecord | null>
  removeJob(id: JobId): Promise<boolean>
  retryJob(id: JobId, now: number): Promise<boolean>
  promoteJob(id: JobId): Promise<boolean>
  changePriority(id: JobId, priority: number): Promise<void>
  changeDelay(id: JobId, delayUntil: number): Promise<void>
  updateData(id: JobId, data: unknown): Promise<void>
  updateProgress(id: JobId, progress: number | object): Promise<void>
  appendLog(id: JobId, message: string, ts: number): Promise<void>
  getJobLogs(id: JobId, range: Range): Promise<LogEntry[]>

  // ── flows (inert until M4) ────────────────────────────────────────────
  enqueueFlow(tree: FlowNode, now: number): Promise<FlowResult>

  // ── queue control ─────────────────────────────────────────────────────
  pause(): Promise<void>
  resume(): Promise<void>
  isPaused(): Promise<boolean>
  setGlobalConcurrency(n: number | null): Promise<void>
  setRateLimit(rl: RateLimit | null): Promise<void>

  // ── introspection ─────────────────────────────────────────────────────
  getCounts(states?: JobState[]): Promise<JobCounts>
  getJobs(state: JobState, range: Range): Promise<JobRecord[]>
  getMetrics(kind: 'completed' | 'failed', range: TimeRange): Promise<MetricSeries>

  // ── maintenance ───────────────────────────────────────────────────────
  clean(state: JobState, olderThanMs: number, now: number, limit: number): Promise<JobId[]>
  obliterate(): Promise<void>
  drain(): Promise<void>

  // ── signaling ─────────────────────────────────────────────────────────
  subscribe(channel: 'wakeup' | 'events', cb: (msg: DriverMessage) => void): Unsubscribe
  publishEvent(ev: QueueEventPayload): Promise<void>
  close(): Promise<void>
}
