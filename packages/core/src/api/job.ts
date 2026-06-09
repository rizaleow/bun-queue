/**
 * The `Job` facade — a friendly, mutable handle over a stored {@link JobRecord}.
 * All mutations delegate to the driver; the local record is a cached snapshot
 * refreshed where it matters.
 */
import type { JobRecord, QueueDriver, QueueEventPayload } from '../driver/driver.ts'
import type { Clock } from '../shared/time.ts'
import type { JobOptions, JobState, LogEntry, Range } from '../shared/types.ts'

/** What a Job needs from its owning queue: a driver, a clock, and events. */
export interface JobHost {
  readonly driver: QueueDriver
  readonly clock: Clock
  /** Subscribe to lifecycle events (used by waitUntilFinished). */
  onEvent(cb: (ev: QueueEventPayload) => void): () => void
}

export class Job<I = unknown, R = unknown> {
  /** Set by `discard()`: suppress the next retry on failure. */
  discarded = false

  constructor(
    private record: JobRecord,
    private readonly host: JobHost,
  ) {}

  get id(): string {
    return this.record.id
  }
  get name(): string {
    return this.record.name
  }
  get data(): I {
    return this.record.data as I
  }
  get opts(): JobOptions {
    return this.record.opts
  }
  get attemptsMade(): number {
    return this.record.attemptsMade
  }
  get progress(): number | object | null {
    return this.record.progress
  }
  get returnValue(): R | null {
    return this.record.returnValue as R | null
  }
  get failedReason(): string | null {
    return this.record.failedReason
  }
  /** The underlying snapshot (read-only view for the worker). */
  get raw(): JobRecord {
    return this.record
  }

  async updateProgress(progress: number | object): Promise<void> {
    await this.host.driver.updateProgress(this.id, progress)
    this.record = { ...this.record, progress }
  }

  async updateData(data: Partial<I>): Promise<void> {
    const merged = { ...(this.record.data as object), ...(data as object) }
    await this.host.driver.updateData(this.id, merged)
    this.record = { ...this.record, data: merged }
  }

  async log(message: string): Promise<void> {
    await this.host.driver.appendLog(this.id, message, this.host.clock.now())
  }

  getLogs(range: Range = { start: 0, end: 100 }): Promise<LogEntry[]> {
    return this.host.driver.getJobLogs(this.id, range)
  }

  async moveToDelayed(untilMs: number): Promise<void> {
    await this.host.driver.changeDelay(this.id, untilMs)
  }

  async changePriority(priority: number): Promise<void> {
    await this.host.driver.changePriority(this.id, priority)
    this.record = { ...this.record, priority }
  }

  /** Re-enqueue a failed/dead job. */
  async retry(): Promise<void> {
    await this.host.driver.retryJob(this.id, this.host.clock.now())
  }

  /** Promote a delayed job to runnable now. */
  async promote(): Promise<void> {
    await this.host.driver.promoteJob(this.id)
  }

  async remove(): Promise<void> {
    await this.host.driver.removeJob(this.id)
  }

  /** Mark so the next failure is terminal regardless of remaining attempts. */
  discard(): void {
    this.discarded = true
  }

  async getState(): Promise<JobState> {
    const fresh = await this.host.driver.getJob(this.id)
    return fresh?.state ?? this.record.state
  }

  async isCompleted(): Promise<boolean> {
    return (await this.getState()) === 'completed'
  }
  async isFailed(): Promise<boolean> {
    const s = await this.getState()
    return s === 'failed' || s === 'dead'
  }

  /** Refresh the cached snapshot from the driver. */
  async refresh(): Promise<this> {
    const fresh = await this.host.driver.getJob(this.id)
    if (fresh) this.record = fresh
    return this
  }

  /**
   * Resolve when the job completes, reject when it fails. Uses the in-process
   * event bus; `timeoutMs` (if given) rejects after the deadline.
   */
  waitUntilFinished(timeoutMs?: number): Promise<R> {
    return new Promise<R>((resolve, reject) => {
      let settled = false
      let timer: ReturnType<typeof setTimeout> | null = null

      const finish = (fn: () => void) => {
        if (settled) return
        settled = true
        if (timer) clearTimeout(timer)
        unsub()
        fn()
      }

      const unsub = this.host.onEvent((ev) => {
        if (ev.jobId !== this.id) return
        if (ev.event === 'completed') {
          finish(() => resolve(ev.data as R))
        } else if (ev.event === 'failed') {
          finish(() => reject(new Error(String(ev.data ?? 'job failed'))))
        }
      })

      // Guard against having already finished before we subscribed. These are
      // best-effort reads; if the connection is closing, ignore the rejection.
      void this.getState()
        .then((state) => {
          if (state === 'completed') {
            void this.host.driver
              .getJob(this.id)
              .then((rec) => finish(() => resolve((rec?.returnValue ?? null) as R)))
              .catch(() => {})
          } else if (state === 'failed' || state === 'dead') {
            finish(() => reject(new Error(this.record.failedReason ?? 'job failed')))
          }
        })
        .catch(() => {})

      if (timeoutMs != null) {
        timer = setTimeout(
          () => finish(() => reject(new Error(`waitUntilFinished timed out after ${timeoutMs}ms`))),
          timeoutMs,
        )
        timer.unref?.()
      }
    })
  }
}
