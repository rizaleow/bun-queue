/**
 * Redis-backed {@link QueueDriver} via `Bun.redis`. The multi-writer,
 * multi-machine backend.
 *
 * Every state-moving operation runs as one atomic Lua `EVAL` (see scripts.ts);
 * reads use plain commands. Wakeups fan out locally through an in-process bus
 * (synchronous, like SQLite) and cross-process through a Redis pub/sub channel
 * — each driver tags its own publishes so it ignores its own echo.
 *
 * One instance owns one queue, rooted at `{prefix}:{queue}`.
 */
import { RedisClient } from 'bun'
import { BunQueueError } from '../../shared/errors.ts'
import { createTokenFactory } from '../../shared/id.ts'
import { cryptoRng } from '../../shared/rng.ts'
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
import { baseKey, type Hash, mapHash } from './keyspace.ts'
import * as L from './scripts.ts'

const METRIC_BUCKET_MS = 60_000
const COUNT_STATES: JobState[] = [
  'waiting',
  'prioritized',
  'delayed',
  'active',
  'completed',
  'failed',
  'dead',
  'waiting-children',
]

export interface RedisDriverOptions {
  url: string
  prefix: string
  queue?: string
}

export class RedisDriver implements QueueDriver {
  readonly kind = 'redis' as const

  private readonly client: RedisClient
  private readonly base: string
  private readonly queue: string
  private readonly bus = new WakeupBus()
  private readonly instanceId: string
  private subscriber: RedisClient | null = null
  private subscriberSetup: Promise<void> | null = null
  private closed = false

  constructor(opts: RedisDriverOptions, _clock: Clock) {
    this.client = new RedisClient(opts.url)
    this.queue = opts.queue ?? 'default'
    this.base = baseKey(opts.prefix, this.queue)
    this.instanceId = createTokenFactory(cryptoRng)()
  }

  // ── helpers ──────────────────────────────────────────────────────────────
  private jk(id: string): string {
    return `${this.base}:j:${id}`
  }
  private setKey(state: string): string {
    return `${this.base}:${state}`
  }
  private eval(script: string, argv: Array<string | number>): Promise<unknown> {
    return this.client.send('EVAL', [script, '1', this.base, ...argv.map(String)])
  }
  /** cjson encodes an empty Lua table as `{}`; coerce such results to `[]`. */
  private static parseArray<T>(raw: unknown): T[] {
    if (raw == null) return []
    const parsed = JSON.parse(raw as string)
    return Array.isArray(parsed) ? (parsed as T[]) : []
  }

  // ── enqueue ────────────────────────────────────────────────────────────
  async enqueue(job: JobInsert): Promise<EnqueueResult> {
    const raw = await this.eval(L.ENQUEUE, [
      job.id,
      JSON.stringify(buildFields(job)),
      job.createdAt,
    ])
    const res = JSON.parse(raw as string) as { id: string; state: JobState; deduplicated: number }
    const result: EnqueueResult = {
      id: res.id,
      state: res.state,
      deduplicated: res.deduplicated === 1,
    }
    if (!result.deduplicated && isRunnable(result.state)) this.announceAdd(result.id)
    return result
  }

  async enqueueBulk(jobs: JobInsert[]): Promise<EnqueueResult[]> {
    const out: EnqueueResult[] = []
    for (const job of jobs) out.push(await this.enqueue(job))
    return out
  }

  private announceAdd(id: JobId): void {
    this.bus.wakeup()
    this.bus.publish({ event: 'added', jobId: id, ts: 0 })
    this.publishWake()
  }

  // ── reserve ──────────────────────────────────────────────────────────────
  async reserve(opts: ReserveOpts): Promise<ReservedJob | null> {
    const namesJson = opts.names && opts.names.length ? JSON.stringify(opts.names) : ''
    const raw = await this.eval(L.RESERVE, [
      opts.now,
      opts.token,
      opts.lockDuration,
      opts.worker,
      namesJson,
    ])
    if (raw == null) return null
    const hash = JSON.parse(raw as string) as Hash
    const record = mapHash(hash, hash.id!, this.queue)!
    return { record, token: opts.token, lockedUntil: record.lockedUntil! }
  }

  // ── complete / fail ────────────────────────────────────────────────────
  async complete(p: CompleteParams): Promise<void> {
    const raw = await this.eval(L.COMPLETE, [
      p.id,
      p.token,
      serialize(p.result),
      p.now,
      retentionArg(p.removeOnComplete),
    ])
    const res = JSON.parse(raw as string) as { err?: string; resolvedParents?: JobId[] }
    throwIfErr(res.err, p.id)
    this.bus.publish({ event: 'completed', jobId: p.id, data: p.result, ts: p.now })
    if (res.resolvedParents && res.resolvedParents.length > 0) {
      this.bus.wakeup()
      this.publishWake()
    }
  }

  async fail(p: FailParams): Promise<FailOutcome> {
    const raw = await this.eval(L.FAIL, [
      p.id,
      p.token,
      p.error.message,
      serialize(p.error.stack),
      p.now,
      p.retryDelayUntil ?? '',
      retentionArg(p.removeOnFail),
      deadLetterArg(p.deadLetter),
      p.restoreAttempt ? '1' : '0',
    ])
    const res = JSON.parse(raw as string) as { err?: string; state?: FailOutcome['state'] }
    throwIfErr(res.err, p.id)
    this.bus.publish({ event: 'failed', jobId: p.id, data: p.error.message, ts: p.now })
    if (res.state === 'delayed') this.publishWake()
    return { state: res.state!, resolvedParents: [] }
  }

  async extendLock(id: JobId, token: Token, lockedUntil: number): Promise<boolean> {
    return (await this.eval(L.EXTEND_LOCK, [id, token, lockedUntil])) === 1
  }

  // ── scheduling & recovery ─────────────────────────────────────────────────
  async promoteDelayed(now: number, limit: number): Promise<number> {
    const n = (await this.eval(L.PROMOTE_DELAYED, [now, limit])) as number
    if (n > 0) {
      this.bus.wakeup()
      this.publishWake()
    }
    return n
  }

  async recoverStalled(p: StalledParams): Promise<StalledOutcome[]> {
    const raw = await this.eval(L.RECOVER_STALLED, [p.now, p.maxStalledCount, p.limit])
    const pairs = RedisDriver.parseArray<[string, StalledOutcome['state']]>(raw)
    const outcomes = pairs.map(([id, state]) => ({ id, state }))
    let woke = false
    for (const o of outcomes) {
      this.bus.publish({ event: 'stalled', jobId: o.id, ts: p.now })
      if (o.state === 'waiting') woke = true
    }
    if (woke) {
      this.bus.wakeup()
      this.publishWake()
    }
    return outcomes
  }

  async upsertScheduler(s: SchedulerInsert): Promise<SchedulerRecord> {
    await this.eval(L.UPSERT_SCHEDULER, [
      s.id,
      s.name,
      serialize(s.data),
      serialize(s.repeat),
      serialize(s.opts),
      s.nextRun,
    ])
    return (await this.getScheduler(s.id))!
  }

  async dueSchedulers(now: number, limit: number): Promise<SchedulerRecord[]> {
    const ids = (await this.client.send('ZRANGEBYSCORE', [
      `${this.base}:schedulers`,
      '-inf',
      String(now),
      'LIMIT',
      '0',
      String(limit),
    ])) as string[]
    return Promise.all(ids.map((id) => this.getScheduler(id))).then((rs) =>
      rs.filter((r): r is SchedulerRecord => r != null),
    )
  }

  async advanceScheduler(id: string, nextRun: number, incrementCount: boolean): Promise<void> {
    await this.eval(L.ADVANCE_SCHEDULER, [id, nextRun, incrementCount ? '1' : '0'])
  }

  async removeScheduler(id: string): Promise<void> {
    await this.client.send('DEL', [`${this.base}:scheduler:${id}`])
    await this.client.send('ZREM', [`${this.base}:schedulers`, id])
  }

  async getSchedulers(): Promise<SchedulerRecord[]> {
    const ids = (await this.client.send('ZRANGE', [
      `${this.base}:schedulers`,
      '0',
      '-1',
    ])) as string[]
    return Promise.all(ids.map((id) => this.getScheduler(id))).then((rs) =>
      rs.filter((r): r is SchedulerRecord => r != null),
    )
  }

  private async getScheduler(id: string): Promise<SchedulerRecord | null> {
    const h = (await this.client.send('HGETALL', [`${this.base}:scheduler:${id}`])) as Hash
    if (!h || Object.keys(h).length === 0) return null
    return {
      id,
      name: h.name ?? '',
      data: deserialize(h.data),
      repeat: deserialize(h.repeat) ?? {},
      opts: deserialize(h.opts) ?? {},
      nextRun: Number(h.next_run ?? 0),
      count: Number(h.count ?? 0),
    }
  }

  // ── single-job control ─────────────────────────────────────────────────
  async getJob(id: JobId): Promise<JobRecord | null> {
    const h = (await this.client.send('HGETALL', [this.jk(id)])) as Hash
    return mapHash(h, id, this.queue)
  }

  async removeJob(id: JobId): Promise<boolean> {
    return (await this.eval(L.REMOVE_JOB, [id])) === 1
  }

  async retryJob(id: JobId, _now: number): Promise<boolean> {
    const ok = (await this.eval(L.RETRY_JOB, [id])) === 1
    if (ok) {
      this.bus.wakeup()
      this.publishWake()
    }
    return ok
  }

  async promoteJob(id: JobId): Promise<boolean> {
    const ok = (await this.eval(L.PROMOTE_JOB, [id])) === 1
    if (ok) {
      this.bus.wakeup()
      this.publishWake()
    }
    return ok
  }

  async changePriority(id: JobId, priority: number): Promise<void> {
    await this.eval(L.CHANGE_PRIORITY, [id, priority])
  }

  async changeDelay(id: JobId, delayUntil: number): Promise<void> {
    await this.eval(L.CHANGE_DELAY, [id, delayUntil])
  }

  async updateData(id: JobId, data: unknown): Promise<void> {
    await this.client.send('HSET', [this.jk(id), 'data', serialize(data)])
  }

  async updateProgress(id: JobId, progress: number | object): Promise<void> {
    await this.client.send('HSET', [this.jk(id), 'progress', serialize(progress)])
    this.bus.publish({ event: 'progress', jobId: id, data: progress, ts: 0 })
  }

  async appendLog(id: JobId, message: string, ts: number): Promise<void> {
    await this.client.send('RPUSH', [`${this.jk(id)}:logs`, JSON.stringify({ ts, message })])
  }

  async getJobLogs(id: JobId, range: Range): Promise<LogEntry[]> {
    const stop = range.end - 1
    if (stop < range.start) return []
    const raw = (await this.client.send('LRANGE', [
      `${this.jk(id)}:logs`,
      String(range.start),
      String(stop),
    ])) as string[]
    return raw.map((s) => JSON.parse(s) as LogEntry)
  }

  // ── flows (M4) ─────────────────────────────────────────────────────────
  async enqueueFlow(_tree: FlowNode, _now: number): Promise<FlowResult> {
    throw new BunQueueError('Flows are not implemented yet (planned for M4)')
  }

  // ── queue control ────────────────────────────────────────────────────────
  async pause(): Promise<void> {
    await this.client.send('HSET', [`${this.base}:meta`, 'paused', '1'])
  }
  async resume(): Promise<void> {
    await this.client.send('HSET', [`${this.base}:meta`, 'paused', '0'])
    this.bus.wakeup()
    this.publishWake()
  }
  async isPaused(): Promise<boolean> {
    return (await this.client.send('HGET', [`${this.base}:meta`, 'paused'])) === '1'
  }
  async setGlobalConcurrency(n: number | null): Promise<void> {
    if (n == null) await this.client.send('HDEL', [`${this.base}:meta`, 'global_concurrency'])
    else await this.client.send('HSET', [`${this.base}:meta`, 'global_concurrency', String(n)])
  }
  async setRateLimit(rl: RateLimit | null): Promise<void> {
    const meta = `${this.base}:meta`
    if (rl == null) {
      await this.client.send('HDEL', [meta, 'rate_limit', 'rl_window_start', 'rl_count'])
    } else {
      await this.client.send('HSET', [meta, 'rate_limit', JSON.stringify(rl)])
      await this.client.send('HDEL', [meta, 'rl_window_start', 'rl_count'])
    }
  }

  // ── introspection ────────────────────────────────────────────────────────
  async getCounts(states?: JobState[]): Promise<JobCounts> {
    const want = states ?? COUNT_STATES
    const cards = await Promise.all(
      want.map((s) => this.client.send('ZCARD', [this.setKey(s)]) as Promise<number>),
    )
    const counts = {
      waiting: 0,
      active: 0,
      completed: 0,
      failed: 0,
      delayed: 0,
    } as JobCounts
    want.forEach((s, i) => {
      counts[s] = cards[i] ?? 0
    })
    return counts
  }

  async getJobs(state: JobState, range: Range): Promise<JobRecord[]> {
    const stop = range.end - 1
    if (stop < range.start) return []
    const ids = (await this.client.send('ZRANGE', [
      this.setKey(state),
      String(range.start),
      String(stop),
    ])) as string[]
    const recs = await Promise.all(ids.map((id) => this.getJob(id)))
    return recs.filter((r): r is JobRecord => r != null)
  }

  async getMetrics(kind: 'completed' | 'failed', range: TimeRange): Promise<MetricSeries> {
    const obj = (await this.client.send('HGETALL', [`${this.base}:metrics:${kind}`])) as Hash
    const points = Object.entries(obj ?? {})
      .map(([b, c]) => [Number(b), Number(c)] as [number, number])
      .filter(([b]) => b >= range.start && b <= range.end)
      .sort((a, b) => a[0] - b[0])
    return { kind, bucketMs: METRIC_BUCKET_MS, points }
  }

  // ── maintenance ──────────────────────────────────────────────────────────
  async clean(state: JobState, olderThanMs: number, now: number, limit: number): Promise<JobId[]> {
    const raw = await this.eval(L.CLEAN, [state, now - olderThanMs, limit])
    return RedisDriver.parseArray<JobId>(raw)
  }

  async obliterate(): Promise<void> {
    let cursor = '0'
    do {
      const res = (await this.client.send('SCAN', [
        cursor,
        'MATCH',
        `${this.base}:*`,
        'COUNT',
        '500',
      ])) as [string, string[]]
      cursor = res[0]
      if (res[1].length > 0) await this.client.send('DEL', res[1])
    } while (cursor !== '0')
    await this.client.send('HSET', [`${this.base}:meta`, 'seq', '0'])
  }

  async drain(): Promise<void> {
    await this.eval(L.DRAIN, [])
  }

  // ── signaling ────────────────────────────────────────────────────────────
  subscribe(channel: 'wakeup' | 'events', cb: (msg: DriverMessage) => void): Unsubscribe {
    if (channel === 'wakeup') void this.ensureRedisSubscriber()
    return this.bus.subscribe(channel, cb)
  }
  async publishEvent(ev: QueueEventPayload): Promise<void> {
    this.bus.publish(ev)
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    this.bus.close()
    // Closing may race with in-flight commands; teardown must never throw or
    // surface an unhandled rejection (close() may return a rejecting promise).
    closeQuietly(this.subscriber)
    closeQuietly(this.client)
  }

  // ── cross-process wakeup ──────────────────────────────────────────────────
  /** Notify other processes that work is available (we ignore our own echo). */
  private publishWake(): void {
    void this.client.send('PUBLISH', [`${this.base}:wakeup`, this.instanceId]).catch(() => {})
  }

  private async ensureRedisSubscriber(): Promise<void> {
    if (this.subscriberSetup) return this.subscriberSetup
    this.subscriberSetup = (async () => {
      const sub = await this.client.duplicate()
      this.subscriber = sub
      await sub.subscribe(`${this.base}:wakeup`, (message: string) => {
        if (message !== this.instanceId && !this.closed) this.bus.wakeup()
      })
    })()
    return this.subscriberSetup
  }
}

// ── pure helpers ─────────────────────────────────────────────────────────────
/** Close a Redis client without throwing or leaking an unhandled rejection. */
function closeQuietly(client: RedisClient | null): void {
  if (!client) return
  try {
    const r = client.close() as unknown
    if (r && typeof (r as Promise<unknown>).catch === 'function') {
      ;(r as Promise<unknown>).catch(() => {})
    }
  } catch {
    // already closing
  }
}

function isRunnable(state: JobState | 'deduped'): boolean {
  return state === 'waiting' || state === 'prioritized'
}

/** Build the non-null insert fields (Lua omits absent fields → null on read). */
function buildFields(job: JobInsert): Record<string, string | number> {
  const f: Record<string, string | number> = {
    id: job.id,
    queue: job.queue,
    name: job.name,
    data: serialize(job.data),
    opts: serialize(job.opts),
    attempts_allowed: job.attemptsAllowed,
    priority: job.priority,
    created_at: job.createdAt,
  }
  if (job.delayUntil != null) f.delay_until = job.delayUntil
  if (job.dedupKey != null) f.dedup_key = job.dedupKey
  if (job.dedupUntil != null) f.dedup_until = job.dedupUntil
  if (job.parentId != null) f.parent_id = job.parentId
  if (job.parentQueue != null) f.parent_queue = job.parentQueue
  return f
}

function retentionArg(policy: RetentionPolicy | undefined): string {
  return policy === undefined ? '' : JSON.stringify(policy)
}

function deadLetterArg(dl: boolean | { queue: string } | undefined): string {
  if (dl == null || dl === false) return ''
  return dl === true ? 'true' : dl.queue
}

function throwIfErr(err: string | undefined, id: string): void {
  if (!err) return
  if (err === 'stale_token') throw new BunQueueError(`Stale lock token for job ${id}`)
  throw new BunQueueError(`Job ${id} not found`)
}
