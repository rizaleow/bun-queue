/**
 * SQLite-backed {@link QueueDriver}. The zero-config default backend.
 *
 * Every state-moving operation runs inside a `BEGIN IMMEDIATE` transaction so
 * the engine never observes partial transitions and concurrent reservers can't
 * grab the same job. One driver instance owns one queue's database file
 * (single-writer); multi-process access is unsupported — use the standalone
 * server or the Redis driver for that.
 */
import { Database } from 'bun:sqlite'
import { mkdirSync } from 'node:fs'
import { dirname } from 'node:path'
import { BunQueueError } from '../../shared/errors.ts'
import { deserialize, serialize } from '../../shared/serialize.ts'
import type { Clock } from '../../shared/time.ts'
import type {
  JobCounts,
  JobState,
  LogEntry,
  MetricSeries,
  Range,
  RateLimit,
  RetentionPolicy,
  SchedulerRecord,
  TimeRange,
} from '../../shared/types.ts'
import type {
  CompleteParams,
  DriverMessage,
  EnqueueResult,
  FailOutcome,
  FailParams,
  FlowNode,
  FlowResult,
  JobId,
  JobInsert,
  JobRecord,
  QueueDriver,
  QueueEventPayload,
  ReservedJob,
  ReserveOpts,
  SchedulerInsert,
  StalledOutcome,
  StalledParams,
  Token,
  Unsubscribe,
} from '../driver.ts'
import { WakeupBus } from '../wakeup-bus.ts'
import { applyPragmas } from './pragmas.ts'
import { initialState, insertParams, type JobRow, mapRow } from './rows.ts'
import { SCHEMA_SQL } from './schema.sql.ts'
import { WriteBuffer } from './write-buffer.ts'

const METRIC_BUCKET_MS = 60_000

export interface SqliteDriverOptions {
  path: string
  queue?: string
  durability?: 'durable' | 'fast'
}

const INSERT_SQL = `INSERT INTO jobs (
  id, queue, name, state, priority, seq, data, opts, attempts_allowed,
  delay_until, dedup_key, dedup_until, parent_id, parent_queue, created_at
) VALUES (
  $id, $queue, $name, $state, $priority, $seq, $data, $opts, $attempts_allowed,
  $delay_until, $dedup_key, $dedup_until, $parent_id, $parent_queue, $created_at
)`

export class SqliteDriver implements QueueDriver {
  readonly kind = 'sqlite' as const

  private readonly db: Database
  private readonly queue: string
  private readonly durability: 'durable' | 'fast'
  private readonly bus = new WakeupBus()
  private readonly buffer: WriteBuffer
  private closed = false

  constructor(opts: SqliteDriverOptions, _clock: Clock) {
    const memory = opts.path === ':memory:'
    if (!memory) {
      // Ensure the parent directory exists (zero-config writes to ./.bun-queue/).
      mkdirSync(dirname(opts.path), { recursive: true })
    }
    this.db = new Database(opts.path, { create: true })
    this.queue = opts.queue ?? 'default'
    this.durability = opts.durability ?? 'durable'
    applyPragmas(this.db, { memory })
    this.db.exec(SCHEMA_SQL)
    this.db.query("INSERT OR IGNORE INTO meta (key, value) VALUES ('seq', '0')").run()
    this.buffer = new WriteBuffer({
      runInTransaction: (fn) => this.immediate(fn),
    })
  }

  // ── transaction helper ─────────────────────────────────────────────────
  /** Run `fn` inside a single BEGIN IMMEDIATE transaction. */
  private immediate<T>(fn: () => T): T {
    return (this.db.transaction(fn) as unknown as { immediate: () => T }).immediate()
  }

  // ── meta helpers ────────────────────────────────────────────────────────
  private getMeta(key: string): string | null {
    const row = this.db.query('SELECT value FROM meta WHERE key = ?').get(key) as {
      value: string
    } | null
    return row?.value ?? null
  }
  private setMeta(key: string, value: string): void {
    this.db
      .query(
        'INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value',
      )
      .run(key, value)
  }
  private delMeta(key: string): void {
    this.db.query('DELETE FROM meta WHERE key = ?').run(key)
  }
  private nextSeq(): number {
    const row = this.db
      .query("UPDATE meta SET value = CAST(value AS INTEGER) + 1 WHERE key = 'seq' RETURNING value")
      .get() as { value: string }
    return Number(row.value)
  }

  // ── enqueue ───────────────────────────────────────────────────────────
  async enqueue(job: JobInsert): Promise<EnqueueResult> {
    if (this.durability === 'fast') return this.enqueueFast(job)
    const result = this.immediate(() => this.enqueueInTx(job))
    if (!result.deduplicated && isRunnable(result.state)) this.announceAdd(result.id)
    return result
  }

  async enqueueBulk(jobs: JobInsert[]): Promise<EnqueueResult[]> {
    if (this.durability === 'fast') return Promise.all(jobs.map((j) => this.enqueueFast(j)))
    const results = this.immediate(() => jobs.map((j) => this.enqueueInTx(j)))
    for (const r of results) if (!r.deduplicated && isRunnable(r.state)) this.announceAdd(r.id)
    return results
  }

  private enqueueInTx(job: JobInsert): EnqueueResult {
    // Idempotent jobId: same id ⇒ return the existing job.
    const byId = this.db.query('SELECT state FROM jobs WHERE id = ?').get(job.id) as {
      state: string
    } | null
    if (byId) return { id: job.id, state: 'deduped', deduplicated: true }

    // Deduplication key: collapse while a live key exists.
    if (job.dedupKey != null) {
      const dup = this.db
        .query('SELECT id, dedup_until FROM jobs WHERE dedup_key = ?')
        .get(job.dedupKey) as { id: string; dedup_until: number | null } | null
      if (dup) {
        const live = dup.dedup_until == null || dup.dedup_until > job.createdAt
        if (live) return { id: dup.id, state: 'deduped', deduplicated: true }
        // expired → release the key so the new job can claim it
        this.db.query('UPDATE jobs SET dedup_key = NULL WHERE id = ?').run(dup.id)
      }
    }

    const seq = this.nextSeq()
    const state = initialState(job)
    this.db.query(INSERT_SQL).run(insertParams(job, seq, state))
    return { id: job.id, state, deduplicated: false }
  }

  /** Fast-path enqueue: defer the INSERT to a batched flush. */
  private enqueueFast(job: JobInsert): EnqueueResult {
    const state = initialState(job)
    this.buffer.add({
      apply: () => {
        const seq = this.nextSeq()
        // OR IGNORE so a dedup/id collision in the batch doesn't abort the flush.
        this.db
          .query(INSERT_SQL.replace('INSERT INTO', 'INSERT OR IGNORE INTO'))
          .run(insertParams(job, seq, state))
      },
    })
    if (isRunnable(state)) this.bus.wakeup()
    return { id: job.id, state, deduplicated: false }
  }

  private announceAdd(id: JobId): void {
    this.bus.wakeup()
    this.bus.publish({ event: 'added', jobId: id, ts: 0 })
  }

  // ── reserve ─────────────────────────────────────────────────────────────
  async reserve(opts: ReserveOpts): Promise<ReservedJob | null> {
    const row = this.immediate(() => this.reserveInTx(opts))
    if (!row) return null
    return { record: mapRow(row), token: opts.token, lockedUntil: row.locked_until! }
  }

  private reserveInTx(opts: ReserveOpts): JobRow | null {
    if (this.getMeta('paused') === '1') return null

    const candidateId = this.findCandidate(opts.names)
    if (candidateId == null) return null

    // Global concurrency cap.
    const gc = this.getMeta('global_concurrency')
    if (gc != null) {
      const active = this.db.query("SELECT COUNT(*) c FROM jobs WHERE state = 'active'").get() as {
        c: number
      }
      if (active.c >= Number(gc)) return null
    }

    // Rate limit (token bucket over a sliding window).
    const rlRaw = this.getMeta('rate_limit')
    let nextWindow: { start: number; count: number } | null = null
    if (rlRaw) {
      const rl = JSON.parse(rlRaw) as RateLimit
      const winStart = Number(this.getMeta('rl_window_start') ?? opts.now)
      const count = Number(this.getMeta('rl_count') ?? '0')
      const expired = opts.now - winStart >= rl.duration
      if (!expired && count >= rl.max) return null
      nextWindow = expired ? { start: opts.now, count: 1 } : { start: winStart, count: count + 1 }
    }

    const row = this.db
      .query(
        `UPDATE jobs SET state = 'active', lock_token = $tok, locked_until = $lu,
           processed_by = $worker, attempts_made = attempts_made + 1, processed_on = $now
         WHERE id = $id RETURNING *`,
      )
      .get({
        $tok: opts.token,
        $lu: opts.now + opts.lockDuration,
        $worker: opts.worker,
        $now: opts.now,
        $id: candidateId,
      }) as JobRow | null

    if (row && nextWindow) {
      this.setMeta('rl_window_start', String(nextWindow.start))
      this.setMeta('rl_count', String(nextWindow.count))
    }
    return row
  }

  private findCandidate(names: string[] | null | undefined): string | null {
    const base = "SELECT id FROM jobs WHERE state IN ('waiting','prioritized')"
    const order = ' ORDER BY priority ASC, seq ASC LIMIT 1'
    if (names && names.length > 0) {
      const placeholders = names.map(() => '?').join(',')
      const row = this.db.query(`${base} AND name IN (${placeholders})${order}`).get(...names) as {
        id: string
      } | null
      return row?.id ?? null
    }
    const row = this.db.query(base + order).get() as { id: string } | null
    return row?.id ?? null
  }

  // ── complete ─────────────────────────────────────────────────────────────
  async complete(p: CompleteParams): Promise<void> {
    const resolvedParents = this.immediate(() => this.completeInTx(p))
    this.bus.publish({ event: 'completed', jobId: p.id, data: p.result, ts: p.now })
    for (const parentId of resolvedParents) this.bus.wakeup()
  }

  private completeInTx(p: CompleteParams): JobId[] {
    const row = this.requireLocked(p.id, p.token)
    this.recordMetric('completed', p.now)
    const resolvedParents = this.resolveParent(row, p.now)

    if (p.removeOnComplete === true) {
      this.db.query('DELETE FROM jobs WHERE id = ?').run(p.id)
      return resolvedParents
    }
    this.db
      .query(
        `UPDATE jobs SET state = 'completed', return_value = $rv, finished_on = $now,
           failed_reason = NULL, lock_token = NULL, locked_until = NULL WHERE id = $id`,
      )
      .run({ $rv: serialize(p.result), $now: p.now, $id: p.id })
    this.applyCountRetention('completed', p.removeOnComplete)
    return resolvedParents
  }

  // ── fail ───────────────────────────────────────────────────────────────
  async fail(p: FailParams): Promise<FailOutcome> {
    const outcome = this.immediate(() => this.failInTx(p))
    this.bus.publish({ event: 'failed', jobId: p.id, data: p.error.message, ts: p.now })
    return outcome
  }

  private failInTx(p: FailParams): FailOutcome {
    this.requireLocked(p.id, p.token)
    const reason = p.error.message
    const stack = serialize(p.error.stack)

    if (p.retryDelayUntil != null) {
      if (p.restoreAttempt) {
        // Rate-limit re-queue: don't consume the attempt or record a reason.
        this.db
          .query(
            `UPDATE jobs SET state = 'delayed', delay_until = $d,
               attempts_made = MAX(attempts_made - 1, 0),
               lock_token = NULL, locked_until = NULL WHERE id = $id`,
          )
          .run({ $d: p.retryDelayUntil, $id: p.id })
      } else {
        this.db
          .query(
            `UPDATE jobs SET state = 'delayed', delay_until = $d, failed_reason = $r,
               stacktrace = $s, lock_token = NULL, locked_until = NULL WHERE id = $id`,
          )
          .run({ $d: p.retryDelayUntil, $r: reason, $s: stack, $id: p.id })
      }
      return { state: 'delayed', resolvedParents: [] }
    }

    this.recordMetric('failed', p.now)
    const terminal: JobState = p.deadLetter ? 'dead' : 'failed'

    if (terminal === 'failed' && p.removeOnFail === true) {
      this.db.query('DELETE FROM jobs WHERE id = ?').run(p.id)
    } else {
      this.db
        .query(
          `UPDATE jobs SET state = $state, failed_reason = $r, stacktrace = $s,
             finished_on = $now, lock_token = NULL, locked_until = NULL WHERE id = $id`,
        )
        .run({ $state: terminal, $r: reason, $s: stack, $now: p.now, $id: p.id })
      if (terminal === 'failed') this.applyCountRetention('failed', p.removeOnFail)
    }
    return { state: terminal, resolvedParents: [] }
  }

  // ── locks ────────────────────────────────────────────────────────────────
  async extendLock(id: JobId, token: Token, lockedUntil: number): Promise<boolean> {
    const res = this.db
      .query('UPDATE jobs SET locked_until = ? WHERE id = ? AND lock_token = ?')
      .run(lockedUntil, id, token)
    return res.changes > 0
  }

  // ── scheduling & recovery ─────────────────────────────────────────────────
  async promoteDelayed(now: number, limit: number): Promise<number> {
    const n = this.immediate(() => {
      const res = this.db
        .query(
          `UPDATE jobs SET state = CASE WHEN priority > 0 THEN 'prioritized' ELSE 'waiting' END,
             delay_until = NULL
           WHERE id IN (SELECT id FROM jobs WHERE state = 'delayed' AND delay_until <= ?
                        ORDER BY delay_until LIMIT ?)`,
        )
        .run(now, limit)
      return res.changes
    })
    if (n > 0) this.bus.wakeup()
    return n
  }

  async recoverStalled(p: StalledParams): Promise<StalledOutcome[]> {
    const { outcomes, woke } = this.immediate(() => {
      const rows = this.db
        .query(
          "SELECT id, stalled_count FROM jobs WHERE state = 'active' AND locked_until < ? LIMIT ?",
        )
        .all(p.now, p.limit) as Array<{ id: string; stalled_count: number }>
      const result: StalledOutcome[] = []
      let anyWaiting = false
      for (const r of rows) {
        const newCount = r.stalled_count + 1
        if (newCount > p.maxStalledCount) {
          this.db
            .query(
              `UPDATE jobs SET state = 'failed', failed_reason = 'stalled too many times',
                 finished_on = $now, stalled_count = $c, lock_token = NULL, locked_until = NULL
               WHERE id = $id`,
            )
            .run({ $now: p.now, $c: newCount, $id: r.id })
          this.recordMetric('failed', p.now)
          result.push({ id: r.id, state: 'failed' })
        } else {
          this.db
            .query(
              `UPDATE jobs SET state = 'waiting', stalled_count = $c, lock_token = NULL,
                 locked_until = NULL, processed_by = NULL WHERE id = $id`,
            )
            .run({ $c: newCount, $id: r.id })
          result.push({ id: r.id, state: 'waiting' })
          anyWaiting = true
        }
      }
      return { outcomes: result, woke: anyWaiting }
    })
    for (const o of outcomes) this.bus.publish({ event: 'stalled', jobId: o.id, ts: p.now })
    if (woke) this.bus.wakeup()
    return outcomes
  }

  async upsertScheduler(s: SchedulerInsert): Promise<SchedulerRecord> {
    this.db
      .query(
        `INSERT INTO schedulers (id, name, data, repeat, opts, next_run, count)
         VALUES ($id, $name, $data, $repeat, $opts, $next_run, 0)
         ON CONFLICT(id) DO UPDATE SET name = excluded.name, data = excluded.data,
           repeat = excluded.repeat, opts = excluded.opts, next_run = excluded.next_run`,
      )
      .run({
        $id: s.id,
        $name: s.name,
        $data: serialize(s.data),
        $repeat: serialize(s.repeat),
        $opts: serialize(s.opts),
        $next_run: s.nextRun,
      })
    return (await this.getScheduler(s.id))!
  }

  async dueSchedulers(now: number, limit: number): Promise<SchedulerRecord[]> {
    const rows = this.db
      .query('SELECT * FROM schedulers WHERE next_run <= ? ORDER BY next_run LIMIT ?')
      .all(now, limit) as SchedulerRow[]
    return rows.map(mapScheduler)
  }

  async advanceScheduler(id: string, nextRun: number, incrementCount: boolean): Promise<void> {
    this.db
      .query(`UPDATE schedulers SET next_run = ?, count = count + ? WHERE id = ?`)
      .run(nextRun, incrementCount ? 1 : 0, id)
  }

  async removeScheduler(id: string): Promise<void> {
    this.db.query('DELETE FROM schedulers WHERE id = ?').run(id)
  }

  async getSchedulers(): Promise<SchedulerRecord[]> {
    const rows = this.db.query('SELECT * FROM schedulers ORDER BY next_run').all() as SchedulerRow[]
    return rows.map(mapScheduler)
  }

  private async getScheduler(id: string): Promise<SchedulerRecord | null> {
    const row = this.db
      .query('SELECT * FROM schedulers WHERE id = ?')
      .get(id) as SchedulerRow | null
    return row ? mapScheduler(row) : null
  }

  // ── single-job control ─────────────────────────────────────────────────
  async getJob(id: JobId): Promise<JobRecord | null> {
    const row = this.db.query('SELECT * FROM jobs WHERE id = ?').get(id) as JobRow | null
    return row ? mapRow(row) : null
  }

  async removeJob(id: JobId): Promise<boolean> {
    const res = this.immediate(() => {
      this.db.query('DELETE FROM job_logs WHERE job_id = ?').run(id)
      return this.db.query('DELETE FROM jobs WHERE id = ?').run(id)
    })
    return res.changes > 0
  }

  async retryJob(id: JobId, _now: number): Promise<boolean> {
    const res = this.db
      .query(
        `UPDATE jobs SET state = 'waiting', failed_reason = NULL, stacktrace = NULL,
           finished_on = NULL, lock_token = NULL, locked_until = NULL
         WHERE id = ? AND state IN ('failed','dead')`,
      )
      .run(id)
    if (res.changes > 0) this.bus.wakeup()
    return res.changes > 0
  }

  async promoteJob(id: JobId): Promise<boolean> {
    const res = this.db
      .query(
        `UPDATE jobs SET state = CASE WHEN priority > 0 THEN 'prioritized' ELSE 'waiting' END,
           delay_until = NULL WHERE id = ? AND state = 'delayed'`,
      )
      .run(id)
    if (res.changes > 0) this.bus.wakeup()
    return res.changes > 0
  }

  async changePriority(id: JobId, priority: number): Promise<void> {
    this.db
      .query(
        `UPDATE jobs SET priority = $p,
           state = CASE
             WHEN $p > 0 AND state = 'waiting' THEN 'prioritized'
             WHEN $p = 0 AND state = 'prioritized' THEN 'waiting'
             ELSE state END
         WHERE id = $id`,
      )
      .run({ $p: priority, $id: id })
  }

  async changeDelay(id: JobId, delayUntil: number): Promise<void> {
    this.db
      .query(
        `UPDATE jobs SET state = 'delayed', delay_until = ?
         WHERE id = ? AND state IN ('waiting','prioritized','delayed')`,
      )
      .run(delayUntil, id)
  }

  async updateData(id: JobId, data: unknown): Promise<void> {
    this.db.query('UPDATE jobs SET data = ? WHERE id = ?').run(serialize(data), id)
  }

  async updateProgress(id: JobId, progress: number | object): Promise<void> {
    this.db.query('UPDATE jobs SET progress = ? WHERE id = ?').run(serialize(progress), id)
    this.bus.publish({ event: 'progress', jobId: id, data: progress, ts: 0 })
  }

  async appendLog(id: JobId, message: string, ts: number): Promise<void> {
    this.db
      .query(
        `INSERT INTO job_logs (job_id, ts, seq, message)
         VALUES ($id, $ts, (SELECT COALESCE(MAX(seq), 0) + 1 FROM job_logs WHERE job_id = $id), $msg)`,
      )
      .run({ $id: id, $ts: ts, $msg: message })
  }

  async getJobLogs(id: JobId, range: Range): Promise<LogEntry[]> {
    const limit = Math.max(0, range.end - range.start)
    const rows = this.db
      .query('SELECT ts, message FROM job_logs WHERE job_id = ? ORDER BY seq LIMIT ? OFFSET ?')
      .all(id, limit, range.start) as Array<{ ts: number; message: string }>
    return rows.map((r) => ({ ts: r.ts, message: r.message }))
  }

  // ── flows (M4) ─────────────────────────────────────────────────────────
  async enqueueFlow(_tree: FlowNode, _now: number): Promise<FlowResult> {
    throw new BunQueueError('Flows are not implemented yet (planned for M4)')
  }

  // ── queue control ────────────────────────────────────────────────────────
  async pause(): Promise<void> {
    this.setMeta('paused', '1')
  }
  async resume(): Promise<void> {
    this.setMeta('paused', '0')
    this.bus.wakeup()
  }
  async isPaused(): Promise<boolean> {
    return this.getMeta('paused') === '1'
  }
  async setGlobalConcurrency(n: number | null): Promise<void> {
    if (n == null) this.delMeta('global_concurrency')
    else this.setMeta('global_concurrency', String(n))
  }
  async setRateLimit(rl: RateLimit | null): Promise<void> {
    if (rl == null) {
      this.delMeta('rate_limit')
      this.delMeta('rl_window_start')
      this.delMeta('rl_count')
    } else {
      this.setMeta('rate_limit', JSON.stringify(rl))
      this.delMeta('rl_window_start')
      this.delMeta('rl_count')
    }
  }

  // ── introspection ────────────────────────────────────────────────────────
  async getCounts(states?: JobState[]): Promise<JobCounts> {
    const rows = this.db.query('SELECT state, COUNT(*) c FROM jobs GROUP BY state').all() as Array<{
      state: JobState
      c: number
    }>
    const counts: JobCounts = {
      waiting: 0,
      active: 0,
      completed: 0,
      failed: 0,
      delayed: 0,
      prioritized: 0,
      dead: 0,
      'waiting-children': 0,
    }
    for (const r of rows) counts[r.state] = r.c
    if (states) {
      const filtered = {} as JobCounts
      for (const s of states) filtered[s] = counts[s] ?? 0
      return filtered
    }
    return counts
  }

  async getJobs(state: JobState, range: Range): Promise<JobRecord[]> {
    const limit = Math.max(0, range.end - range.start)
    const rows = this.db
      .query('SELECT * FROM jobs WHERE state = ? ORDER BY priority ASC, seq ASC LIMIT ? OFFSET ?')
      .all(state, limit, range.start) as JobRow[]
    return rows.map(mapRow)
  }

  async getMetrics(kind: 'completed' | 'failed', range: TimeRange): Promise<MetricSeries> {
    const rows = this.db
      .query(
        'SELECT bucket, count FROM metrics WHERE kind = ? AND bucket >= ? AND bucket <= ? ORDER BY bucket',
      )
      .all(kind, range.start, range.end) as Array<{ bucket: number; count: number }>
    return {
      kind,
      bucketMs: METRIC_BUCKET_MS,
      points: rows.map((r) => [r.bucket, r.count] as [number, number]),
    }
  }

  // ── maintenance ──────────────────────────────────────────────────────────
  async clean(state: JobState, olderThanMs: number, now: number, limit: number): Promise<JobId[]> {
    const cutoff = now - olderThanMs
    return this.immediate(() => {
      const rows = this.db
        .query(
          'SELECT id FROM jobs WHERE state = ? AND finished_on IS NOT NULL AND finished_on <= ? LIMIT ?',
        )
        .all(state, cutoff, limit) as Array<{ id: string }>
      const ids = rows.map((r) => r.id)
      for (const id of ids) {
        this.db.query('DELETE FROM jobs WHERE id = ?').run(id)
        this.db.query('DELETE FROM job_logs WHERE job_id = ?').run(id)
      }
      return ids
    })
  }

  async obliterate(): Promise<void> {
    this.immediate(() => {
      this.db.query('DELETE FROM jobs').run()
      this.db.query('DELETE FROM job_logs').run()
      this.db.query('DELETE FROM schedulers').run()
      this.db.query('DELETE FROM metrics').run()
      this.setMeta('seq', '0')
    })
  }

  async drain(): Promise<void> {
    this.db.query("DELETE FROM jobs WHERE state IN ('waiting','prioritized','delayed')").run()
  }

  // ── signaling ────────────────────────────────────────────────────────────
  subscribe(channel: 'wakeup' | 'events', cb: (msg: DriverMessage) => void): Unsubscribe {
    return this.bus.subscribe(channel, cb)
  }
  async publishEvent(ev: QueueEventPayload): Promise<void> {
    this.bus.publish(ev)
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    this.buffer.flushNow() // never lose acknowledged fast-path writes
    this.bus.close()
    this.db.close()
  }

  // ── private helpers ──────────────────────────────────────────────────────
  /** Load a job and verify the caller still holds its lock; throw otherwise. */
  private requireLocked(id: JobId, token: Token): JobRow {
    const row = this.db.query('SELECT * FROM jobs WHERE id = ?').get(id) as JobRow | null
    if (!row) throw new BunQueueError(`Job ${id} not found`)
    if (row.lock_token !== token) {
      throw new BunQueueError(`Stale lock token for job ${id}`)
    }
    return row
  }

  private recordMetric(kind: 'completed' | 'failed', now: number): void {
    const bucket = Math.floor(now / METRIC_BUCKET_MS) * METRIC_BUCKET_MS
    this.db
      .query(
        'INSERT INTO metrics (bucket, kind, count) VALUES (?, ?, 1) ON CONFLICT(bucket, kind) DO UPDATE SET count = count + 1',
      )
      .run(bucket, kind)
  }

  /** Keep at most N finished jobs of `state` (newest by finish time). */
  private applyCountRetention(state: JobState, policy: RetentionPolicy | undefined): void {
    const count =
      typeof policy === 'number' ? policy : typeof policy === 'object' ? policy.count : undefined
    if (count == null) return
    this.db
      .query(
        `DELETE FROM jobs WHERE state = $s AND id NOT IN (
           SELECT id FROM jobs WHERE state = $s ORDER BY finished_on DESC, seq DESC LIMIT $n)`,
      )
      .run({ $s: state, $n: count })
  }

  /** Flow parent resolution (inert until flows ship; safe no-op otherwise). */
  private resolveParent(row: JobRow, _now: number): JobId[] {
    if (row.parent_id == null) return []
    const res = this.db
      .query(
        `UPDATE jobs SET pending_children = pending_children - 1 WHERE id = ? AND pending_children > 0`,
      )
      .run(row.parent_id)
    if (res.changes === 0) return []
    const parent = this.db
      .query('SELECT pending_children, state FROM jobs WHERE id = ?')
      .get(row.parent_id) as { pending_children: number; state: string } | null
    if (parent && parent.pending_children === 0 && parent.state === 'waiting-children') {
      this.db.query("UPDATE jobs SET state = 'waiting' WHERE id = ?").run(row.parent_id)
      return [row.parent_id]
    }
    return []
  }
}

// ── scheduler row mapping ──────────────────────────────────────────────────
interface SchedulerRow {
  id: string
  name: string
  data: string | null
  repeat: string
  opts: string | null
  next_run: number
  count: number
}

function mapScheduler(row: SchedulerRow): SchedulerRecord {
  return {
    id: row.id,
    name: row.name,
    data: deserialize(row.data),
    repeat: deserialize(row.repeat) ?? {},
    opts: deserialize(row.opts) ?? {},
    nextRun: row.next_run,
    count: row.count,
  }
}

function isRunnable(state: JobState | 'deduped'): boolean {
  return state === 'waiting' || state === 'prioritized'
}
