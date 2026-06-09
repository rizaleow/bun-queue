/**
 * `createQueue` — the producer/admin handle. Enqueues typed jobs, exposes
 * introspection and control, and serves as the {@link JobHost} for the `Job`
 * facades it returns.
 */

import type { JobInsert, QueueDriver, QueueEventPayload } from '../driver/driver.ts'
import { resolveDedup } from '../engine/deduper.ts'
import { computeNextRun } from '../engine/scheduler.ts'
import { createUlid, type IdFactory } from '../shared/id.ts'
import { cryptoRng } from '../shared/rng.ts'
import { validate } from '../shared/standard-schema.ts'
import type { Clock } from '../shared/time.ts'
import { systemClock } from '../shared/time.ts'
import type {
  Connection,
  JobCounts,
  JobOptions,
  JobState,
  MetricSeries,
  Range,
  RateLimit,
  RepeatOptions,
  SchedulerRecord,
  TimeRange,
} from '../shared/types.ts'
import { resolveConnection } from '../transport/connection.ts'
import { acquireDriver, type DriverHandle } from '../transport/embedded.ts'
import type { Task } from './define-task.ts'
import { Job, type JobHost } from './job.ts'
import { mergeJobOptions } from './options.ts'
import { TaskRegistry } from './registry.ts'

export type ValidateMode = 'enqueue' | 'process' | 'both' | 'off'

export interface QueueOptions {
  name?: string
  tasks?: ReadonlyArray<Task<any, any>>
  connection?: Connection
  durability?: 'durable' | 'fast'
  defaultJobOptions?: JobOptions
  validate?: ValidateMode
  /** Test seam: inject a clock. Defaults to the system clock. */
  clock?: Clock
}

export class Queue implements JobHost {
  readonly name: string
  readonly driver: QueueDriver
  readonly clock: Clock

  private readonly handle: DriverHandle
  private readonly registry: TaskRegistry
  private readonly defaults: JobOptions | undefined
  private readonly validateMode: ValidateMode
  private readonly ulid: IdFactory
  private eventUnsub: (() => void) | null = null
  private readonly eventCbs = new Set<(ev: QueueEventPayload) => void>()
  private closed = false

  constructor(opts: QueueOptions = {}) {
    this.name = opts.name ?? 'default'
    this.clock = opts.clock ?? systemClock
    this.registry = new TaskRegistry(opts.tasks ?? [])
    this.defaults = opts.defaultJobOptions
    this.validateMode = opts.validate ?? 'both'
    this.ulid = createUlid(this.clock, cryptoRng)

    const conn = resolveConnection(this.name, applyDurability(opts.connection, opts.durability))
    this.handle = acquireDriver(conn, this.clock, this.name)
    this.driver = this.handle.driver
  }

  // ── enqueue ───────────────────────────────────────────────────────────
  async enqueue<I, R>(task: Task<I, R>, data: I, opts?: JobOptions): Promise<Job<I, R>> {
    const validated = this.maybeValidateOnEnqueue(task, data)
    const merged = mergeJobOptions(task.defaultJobOptions, this.defaults, opts)
    const res = await this.driver.enqueue(this.buildInsert(task.name, validated, merged))
    return this.hydrate<I, R>(res.id)
  }

  async enqueueBulk<I, R>(
    task: Task<I, R>,
    items: ReadonlyArray<{ data: I; opts?: JobOptions }>,
  ): Promise<Job<I, R>[]> {
    const inserts = items.map((item) => {
      const validated = this.maybeValidateOnEnqueue(task, item.data)
      const merged = mergeJobOptions(task.defaultJobOptions, this.defaults, item.opts)
      return this.buildInsert(task.name, validated, merged)
    })
    const results = await this.driver.enqueueBulk(inserts)
    return Promise.all(results.map((r) => this.hydrate<I, R>(r.id)))
  }

  /** Untyped escape hatch — enqueue by task name without compile-time types. */
  async add(name: string, data: unknown, opts?: JobOptions): Promise<Job> {
    const merged = mergeJobOptions(undefined, this.defaults, opts)
    const res = await this.driver.enqueue(this.buildInsert(name, data, merged))
    return this.hydrate(res.id)
  }

  // ── repeatable schedulers ─────────────────────────────────────────────
  /** Upsert a repeatable (cron / fixed-interval) schedule for a task. */
  async schedule<I, R>(
    task: Task<I, R>,
    data: I,
    repeat: RepeatOptions,
    opts?: JobOptions,
  ): Promise<SchedulerRecord> {
    const validated = this.maybeValidateOnEnqueue(task, data)
    const merged = mergeJobOptions(task.defaultJobOptions, this.defaults, opts)
    const nextRun = computeNextRun(repeat, this.clock.now())
    if (nextRun == null) {
      throw new Error('Cannot schedule: the repeat options yield no upcoming occurrences')
    }
    const id = opts?.jobId ?? schedulerId(task.name, repeat)
    return this.driver.upsertScheduler({
      id,
      name: task.name,
      data: validated,
      repeat,
      opts: merged,
      nextRun,
    })
  }

  getSchedulers(): Promise<SchedulerRecord[]> {
    return this.driver.getSchedulers()
  }

  removeScheduler(id: string): Promise<void> {
    return this.driver.removeScheduler(id)
  }

  // ── introspection ─────────────────────────────────────────────────────
  async getJob(id: string): Promise<Job | null> {
    const rec = await this.driver.getJob(id)
    return rec ? new Job(rec, this) : null
  }

  async getJobs(state: JobState, range: Range = { start: 0, end: 100 }): Promise<Job[]> {
    const recs = await this.driver.getJobs(state, range)
    return recs.map((r) => new Job(r, this))
  }

  getCounts(...states: JobState[]): Promise<JobCounts> {
    return this.driver.getCounts(states.length ? states : undefined)
  }

  getMetrics(kind: 'completed' | 'failed', range: TimeRange): Promise<MetricSeries> {
    return this.driver.getMetrics(kind, range)
  }

  // ── control ─────────────────────────────────────────────────────────────
  pause(): Promise<void> {
    return this.driver.pause()
  }
  resume(): Promise<void> {
    return this.driver.resume()
  }
  isPaused(): Promise<boolean> {
    return this.driver.isPaused()
  }
  clean(state: JobState, olderThanMs: number, limit = 1000): Promise<string[]> {
    return this.driver.clean(state, olderThanMs, this.clock.now(), limit)
  }
  drain(): Promise<void> {
    return this.driver.drain()
  }
  obliterate(): Promise<void> {
    return this.driver.obliterate()
  }
  setGlobalConcurrency(n: number): Promise<void> {
    return this.driver.setGlobalConcurrency(n)
  }
  setRateLimit(limit: RateLimit | null): Promise<void> {
    return this.driver.setRateLimit(limit)
  }

  // ── JobHost ──────────────────────────────────────────────────────────────
  onEvent(cb: (ev: QueueEventPayload) => void): () => void {
    this.ensureEventSubscription()
    this.eventCbs.add(cb)
    return () => this.eventCbs.delete(cb)
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    this.eventUnsub?.()
    this.eventCbs.clear()
    await this.handle.release()
  }

  // ── internals ─────────────────────────────────────────────────────────────
  private ensureEventSubscription(): void {
    if (this.eventUnsub) return
    this.eventUnsub = this.driver.subscribe('events', (msg) => {
      if (msg.channel !== 'events') return
      for (const cb of [...this.eventCbs]) cb(msg.event)
    })
  }

  private maybeValidateOnEnqueue<I, R>(task: Task<I, R>, data: I): I {
    if ((this.validateMode === 'enqueue' || this.validateMode === 'both') && task.input) {
      return validate(task.input, data) as I
    }
    return data
  }

  private buildInsert(name: string, data: unknown, opts: JobOptions): JobInsert {
    const now = this.clock.now()
    const { dedupKey, dedupUntil } = resolveDedup(opts, now)
    return {
      id: opts.jobId ?? this.ulid(),
      queue: this.name,
      name,
      data,
      opts,
      attemptsAllowed: opts.attempts ?? 1,
      priority: opts.priority ?? 0,
      delayUntil: opts.delay ? now + opts.delay : null,
      dedupKey,
      dedupUntil,
      parentId: opts.parent?.id ?? null,
      parentQueue: opts.parent?.queue ?? null,
      createdAt: now,
    }
  }

  private async hydrate<I, R>(id: string): Promise<Job<I, R>> {
    const rec = await this.driver.getJob(id)
    if (!rec) throw new Error(`Job ${id} vanished immediately after enqueue`)
    return new Job<I, R>(rec, this)
  }
}

/** Fold a top-level `durability` option into the connection config. */
function applyDurability(
  connection: Connection | undefined,
  durability: 'durable' | 'fast' | undefined,
): Connection | undefined {
  if (!durability) return connection
  if (!connection) return { driver: 'sqlite', durability }
  if (connection.driver === 'sqlite') return { ...connection, durability }
  return connection
}

/** Stable scheduler id derived from the task name and repeat spec. */
function schedulerId(name: string, repeat: RepeatOptions): string {
  const key =
    repeat.pattern != null ? `cron:${repeat.pattern}:${repeat.tz ?? ''}` : `every:${repeat.every}`
  return `sched:${name}:${key}`
}

export function createQueue(opts: QueueOptions = {}): Queue {
  return new Queue(opts)
}
