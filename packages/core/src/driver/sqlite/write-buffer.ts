/**
 * Write buffer for `durability: 'fast'`.
 *
 * In fast mode, enqueues are batched and flushed together (on a short timer, a
 * size threshold, or `close()`), trading a small crash-loss window for much
 * higher enqueue throughput. Only enqueue is buffered — reserve/complete/fail
 * are always durable. Flush errors propagate (never silently swallowed), and
 * `flushNow()` is synchronous so `close()` cannot lose acknowledged writes.
 */
export interface BufferedWrite {
  /** Run the actual INSERT(s). Called inside one IMMEDIATE transaction. */
  apply(): void
}

export interface WriteBufferOptions {
  flushIntervalMs?: number
  flushMaxJobs?: number
  /** Runs `fn` inside a single IMMEDIATE transaction. */
  runInTransaction(fn: () => void): void
}

export class WriteBuffer {
  private pending: BufferedWrite[] = []
  private timer: ReturnType<typeof setTimeout> | null = null
  private readonly intervalMs: number
  private readonly maxJobs: number
  private readonly runInTransaction: (fn: () => void) => void

  constructor(opts: WriteBufferOptions) {
    this.intervalMs = opts.flushIntervalMs ?? 50
    this.maxJobs = opts.flushMaxJobs ?? 1000
    this.runInTransaction = opts.runInTransaction
  }

  /** Queue a write; flushes immediately if the size threshold is hit. */
  add(write: BufferedWrite): void {
    this.pending.push(write)
    if (this.pending.length >= this.maxJobs) {
      this.flushNow()
    } else {
      this.scheduleFlush()
    }
  }

  private scheduleFlush(): void {
    if (this.timer != null) return
    this.timer = setTimeout(() => this.flushNow(), this.intervalMs)
    // Don't keep the process alive solely for a pending flush.
    this.timer.unref?.()
  }

  /** Flush all buffered writes synchronously in one transaction. */
  flushNow(): void {
    if (this.timer != null) {
      clearTimeout(this.timer)
      this.timer = null
    }
    if (this.pending.length === 0) return
    const batch = this.pending
    this.pending = []
    this.runInTransaction(() => {
      for (const w of batch) w.apply()
    })
  }

  get size(): number {
    return this.pending.length
  }
}
