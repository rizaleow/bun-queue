/**
 * `createWorker` — reserves jobs, runs their task handlers, and reports results
 * back to the driver. Owns the reserve loop, lock renewal, retry/backoff
 * decisions, delayed-job promotion, and graceful shutdown.
 */

import type { QueueDriver, ReservedJob } from '../driver/driver.ts'
import { computeBackoff } from '../engine/backoff.ts'
import { resolveDeadLetter } from '../engine/dlq.ts'
import { LockManager } from '../engine/lock-manager.ts'
import { TokenBucket } from '../engine/rate-limiter.ts'
import { Scheduler } from '../engine/scheduler.ts'
import { StalledMonitor } from '../engine/stalled-monitor.ts'
import { type Listener, TypedEmitter } from '../shared/emitter.ts'
import { RateLimitError, serializeError, UnrecoverableError } from '../shared/errors.ts'
import { createTokenFactory, type IdFactory } from '../shared/id.ts'
import { cryptoRng, type Rng, seededRng } from '../shared/rng.ts'
import type { Clock } from '../shared/time.ts'
import { systemClock } from '../shared/time.ts'
import type { Connection, RateLimit } from '../shared/types.ts'
import { resolveConnection } from '../transport/connection.ts'
import { acquireDriver, type DriverHandle } from '../transport/embedded.ts'
import type { Task, TaskContext } from './define-task.ts'
import { Job, type JobHost } from './job.ts'
import { type NormalizedWorkerConfig, normalizeWorkerConfig } from './options.ts'
import { TaskRegistry } from './registry.ts'

/** Any registered task, regardless of its input/result types. */
type AnyTask = Task<any, any>
/** Extract a task's input payload type. */
type TaskInput<T> = T extends Task<infer I, any> ? I : never
/** Extract a task's handler result type. */
type TaskResult<T> = T extends Task<any, infer R> ? R : never

export interface WorkerOptions<T extends AnyTask = AnyTask> {
  tasks: ReadonlyArray<T>
  name?: string
  connection?: Connection
  durability?: 'durable' | 'fast'
  concurrency?: number
  lockDuration?: number
  lockRenewTime?: number
  stalledInterval?: number
  maxStalledCount?: number
  prefetch?: number
  rateLimit?: RateLimit
  autorun?: boolean
  /** Test seam: inject a clock. */
  clock?: Clock
  /** Test seam: deterministic jitter RNG. Defaults to crypto RNG. */
  jitterRng?: Rng
  /** How often to promote due delayed jobs (ms). Internal/testing knob. */
  maintenanceIntervalMs?: number
}

/**
 * Public event signatures, specialized to the worker's task set `T`. A worker
 * is heterogeneous — it may run several tasks — so `job`/`result` are typed as
 * the union across `T`. With a single registered task they collapse to that
 * task's exact input/result types; for a precise per-job typed result, prefer
 * the producer side (`job.waitUntilFinished()` off `queue.enqueue`).
 */
type WorkerEvents<T extends AnyTask> = {
  active: (job: Job<TaskInput<T>, TaskResult<T>>) => void
  completed: (job: Job<TaskInput<T>, TaskResult<T>>, result: TaskResult<T>) => void
  failed: (job: Job<TaskInput<T>, TaskResult<T>>, error: Error) => void
  progress: (job: Job<TaskInput<T>, TaskResult<T>>, progress: number | object) => void
  stalled: (jobId: string) => void
  error: (err: Error) => void
  drained: () => void
  ready: () => void
  closing: () => void
}

const MAX_IDLE_SLEEP = 5_000
const MIN_IDLE_SLEEP = 5

export class Worker<T extends AnyTask = AnyTask> implements JobHost {
  readonly driver: QueueDriver
  readonly clock: Clock

  private readonly handle: DriverHandle
  private readonly registry: TaskRegistry
  private config: NormalizedWorkerConfig
  private readonly token: IdFactory
  private readonly jitterRng: Rng
  // Internally untyped over the task union (jobs are built from raw records);
  // the public `on`/`off` re-impose `WorkerEvents<T>` at the call site.
  private readonly emitter = new TypedEmitter<WorkerEvents<AnyTask>>()
  private readonly names: string[]
  private readonly maintenanceIntervalMs: number
  private readonly scheduler: Scheduler
  private readonly stalledMonitor: StalledMonitor
  /** Worker-local rate limiter (queue-global limiting lives in the driver). */
  private readonly bucket: TokenBucket | null

  private running = false
  private localPaused = false
  private closing = false
  private inFlight = 0
  private slotLoops: Promise<void>[] = []
  private maintenanceTimer: ReturnType<typeof setInterval> | null = null
  private wakeUnsub: (() => void) | null = null
  private wakeWaiters: Array<() => void> = []

  constructor(opts: WorkerOptions<T>) {
    this.clock = opts.clock ?? systemClock
    this.registry = new TaskRegistry(opts.tasks)
    this.names = this.registry.names()
    this.config = normalizeWorkerConfig(opts)
    this.token = createTokenFactory(cryptoRng)
    this.jitterRng = opts.jitterRng ?? seededRng(0xc0ffee)
    this.maintenanceIntervalMs = opts.maintenanceIntervalMs ?? 250
    this.bucket = opts.rateLimit ? new TokenBucket(opts.rateLimit) : null

    const name = opts.name ?? 'default'
    const conn = resolveConnection(
      name,
      opts.connection ??
        (opts.durability ? { driver: 'sqlite', durability: opts.durability } : undefined),
    )
    this.handle = acquireDriver(conn, this.clock, name)
    this.driver = this.handle.driver
    this.scheduler = new Scheduler(this.driver, this.clock, name)
    this.stalledMonitor = new StalledMonitor(
      this.driver,
      this.clock,
      { maxStalledCount: this.config.maxStalledCount },
      (id) => this.emitter.emit('stalled', id),
    )

    if (opts.autorun !== false) void this.run()
  }

  get concurrency(): number {
    return this.config.concurrency
  }

  setConcurrency(n: number): void {
    this.config = { ...this.config, concurrency: n }
  }

  on<E extends keyof WorkerEvents<T>>(event: E, cb: WorkerEvents<T>[E]): this {
    this.emitter.on(event as keyof WorkerEvents<AnyTask>, cb as Listener)
    return this
  }
  off<E extends keyof WorkerEvents<T>>(event: E, cb: WorkerEvents<T>[E]): this {
    this.emitter.off(event as keyof WorkerEvents<AnyTask>, cb as Listener)
    return this
  }

  onEvent(): () => void {
    // Workers don't expose the queue event bus to jobs; no-op host hook.
    return () => {}
  }

  /** Start the reserve loops and maintenance ticker (idempotent). */
  run(): Promise<void> {
    if (this.running) return Promise.resolve()
    this.running = true
    this.subscribeWakeups()
    this.startMaintenance()
    this.slotLoops = Array.from({ length: this.config.concurrency }, () => this.slotLoop())
    this.emitter.emit('ready')
    return Promise.resolve()
  }

  pause(): Promise<void> {
    this.localPaused = true
    return Promise.resolve()
  }
  resume(): void {
    this.localPaused = false
    this.wakeAll()
  }

  /** Stop reserving; let in-flight jobs finish (graceful) up to `timeout`. */
  async close(opts: { graceful?: boolean; timeout?: number } = {}): Promise<void> {
    if (this.closing) return
    this.closing = true
    this.running = false
    this.emitter.emit('closing')
    this.wakeAll()

    if (this.maintenanceTimer) clearInterval(this.maintenanceTimer)
    this.wakeUnsub?.()

    const graceful = opts.graceful ?? true
    if (graceful) {
      const deadline = this.clock.now() + (opts.timeout ?? 30_000)
      // Wait for the slot loops to exit (they observe running=false).
      await Promise.race([
        Promise.all(this.slotLoops),
        sleep(Math.max(0, deadline - this.clock.now())),
      ])
    }
    await this.handle.release()
  }

  // ── reserve loop ─────────────────────────────────────────────────────────
  private async slotLoop(): Promise<void> {
    while (this.running) {
      if (this.localPaused) {
        await this.waitForWake(100)
        continue
      }
      // Worker-local rate limit: consume a token up front so concurrent slots
      // can't all slip past the check before any of them consumes.
      if (this.bucket && !this.bucket.consume(this.clock.now())) {
        await this.waitForWake(this.bucket.msUntilNext(this.clock.now()))
        continue
      }
      let reserved: ReservedJob | null = null
      try {
        reserved = await this.driver.reserve({
          worker: 'embedded',
          token: this.token(),
          lockDuration: this.config.lockDuration,
          now: this.clock.now(),
          names: this.names,
        })
      } catch (err) {
        this.emitter.emit('error', err as Error)
      }

      if (!reserved) {
        this.emitter.emit('drained')
        await this.waitForWake(MIN_IDLE_SLEEP)
        continue
      }
      await this.process(reserved)
    }
  }

  private async process(reserved: ReservedJob): Promise<void> {
    this.inFlight++
    const job = new Job(reserved.record, this)
    const task = this.registry.get(job.name)
    const controller = this.lockManager().track(job.id, reserved.token)

    try {
      this.emitter.emit('active', job)
      if (!task) {
        throw new UnrecoverableError(`No registered task named "${job.name}"`)
      }
      const ctx: TaskContext = {
        signal: controller.signal,
        updateProgress: async (p) => {
          await job.updateProgress(p)
          this.emitter.emit('progress', job, p)
        },
        log: (msg) => job.log(msg),
      }
      const result = await task.handler(job, ctx)

      this.lockManager().release(job.id)
      await this.driver.complete({
        id: job.id,
        token: reserved.token,
        result,
        now: this.clock.now(),
        removeOnComplete: job.opts.removeOnComplete,
      })
      this.emitter.emit('completed', job, result)
    } catch (err) {
      this.lockManager().release(job.id)
      await this.handleFailure(job, reserved.token, err as Error)
    } finally {
      this.inFlight--
    }
  }

  private async handleFailure(job: Job, token: string, err: Error): Promise<void> {
    const now = this.clock.now()

    // Rate-limited: re-queue without consuming the attempt.
    if (err instanceof RateLimitError) {
      const until = now + (err.retryAfterMs ?? 0)
      await this.driver.fail({
        id: job.id,
        token,
        error: serializeError(err),
        now,
        retryDelayUntil: until,
        removeOnFail: undefined,
        deadLetter: undefined,
        restoreAttempt: true,
      })
      return
    }

    const rec = job.raw
    const canRetry =
      !job.discarded &&
      !(err instanceof UnrecoverableError) &&
      rec.attemptsMade < rec.attemptsAllowed

    let retryDelayUntil: number | null = null
    if (canRetry) {
      const backoff = computeBackoff(rec.opts.backoff, rec.attemptsMade, err, this.jitterRng)
      if (backoff != null) retryDelayUntil = now + backoff
    }

    const outcome = await this.driver.fail({
      id: job.id,
      token,
      error: serializeError(err),
      now,
      retryDelayUntil,
      removeOnFail: job.opts.removeOnFail,
      deadLetter: resolveDeadLetter(job.opts),
    })

    if (outcome.state !== 'delayed') {
      this.emitter.emit('failed', job, err)
    }
  }

  // ── maintenance: promote delayed, generate cron, recover stalled ─────────
  private startMaintenance(): void {
    const tick = async () => {
      if (!this.running) return
      try {
        await this.scheduler.tick() // promote due delayed + generate cron occurrences
        await this.stalledMonitor.scan()
      } catch (err) {
        this.emitter.emit('error', err as Error)
      }
    }
    this.maintenanceTimer = setInterval(() => void tick(), this.maintenanceIntervalMs)
    this.maintenanceTimer.unref?.()
  }

  // ── wakeups ──────────────────────────────────────────────────────────────
  private subscribeWakeups(): void {
    this.wakeUnsub = this.driver.subscribe('wakeup', () => this.wakeAll())
  }
  private wakeAll(): void {
    const waiters = this.wakeWaiters
    this.wakeWaiters = []
    for (const w of waiters) w()
  }
  /** Sleep up to `ms`, returning early if a wakeup arrives. */
  private waitForWake(ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
      let done = false
      const finish = () => {
        if (done) return
        done = true
        resolve()
      }
      this.wakeWaiters.push(finish)
      const timer = setTimeout(finish, Math.min(ms, MAX_IDLE_SLEEP))
      timer.unref?.()
    })
  }

  // Lazily build the lock manager once (depends on config).
  private _lockManager: LockManager | null = null
  private lockManager(): LockManager {
    if (!this._lockManager) {
      this._lockManager = new LockManager(this.driver, this.clock, {
        lockDuration: this.config.lockDuration,
        lockRenewTime: this.config.lockRenewTime,
      })
    }
    return this._lockManager
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => {
    const t = setTimeout(r, ms)
    t.unref?.()
  })
}

export function createWorker<const T extends AnyTask>(opts: WorkerOptions<T>): Worker<T> {
  return new Worker(opts)
}
