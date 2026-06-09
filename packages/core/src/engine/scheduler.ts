/**
 * Scheduling engine: promotes due delayed jobs and generates occurrences for
 * repeatable (cron / fixed-interval) schedulers.
 *
 * Cron parsing uses `croner`, always evaluated relative to the injected clock
 * (`new Date(clock.now())`) so behaviour is deterministic in tests. Only one
 * authority should generate occurrences at a time; in embedded mode that's the
 * single writer, so we just guard against overlapping ticks. The Redis driver
 * (M3) will make `dueSchedulers` atomic with a short-TTL lock for multi-process
 * safety — generated jobs also carry a deterministic id as a duplicate
 * backstop.
 */
import { Cron } from 'croner'
import type { JobInsert, QueueDriver } from '../driver/driver.ts'
import type { Clock } from '../shared/time.ts'
import type { RepeatOptions, SchedulerRecord } from '../shared/types.ts'

function toMs(d: Date | number | undefined): number | undefined {
  if (d == null) return undefined
  return typeof d === 'number' ? d : d.getTime()
}

/**
 * Compute the next occurrence at or after `from`, or null if the schedule has
 * no more occurrences. Throws if the repeat config is invalid.
 */
export function computeNextRun(repeat: RepeatOptions, from: number): number | null {
  const hasEvery = repeat.every != null
  const hasPattern = repeat.pattern != null
  if (hasEvery === hasPattern) {
    throw new Error('RepeatOptions must specify exactly one of `pattern` or `every`')
  }

  const start = toMs(repeat.startDate)
  const end = toMs(repeat.endDate)

  if (hasEvery) {
    let next = from + repeat.every!
    if (start != null && next < start) next = start
    if (end != null && next > end) return null
    return next
  }

  const cron = new Cron(repeat.pattern!, {
    timezone: repeat.tz,
    startAt: start != null ? new Date(start) : undefined,
    stopAt: end != null ? new Date(end) : undefined,
  })
  const next = cron.nextRun(new Date(from))
  return next ? next.getTime() : null
}

/** Build the JobInsert for a scheduler occurrence (deterministic id = dedup). */
export function occurrenceInsert(
  scheduler: SchedulerRecord,
  queue: string,
  now: number,
): JobInsert {
  const opts = scheduler.opts ?? {}
  return {
    id: `sched:${scheduler.id}:${scheduler.nextRun}`,
    queue,
    name: scheduler.name,
    data: scheduler.data,
    opts,
    attemptsAllowed: opts.attempts ?? 1,
    priority: opts.priority ?? 0,
    delayUntil: null,
    dedupKey: null,
    dedupUntil: null,
    parentId: null,
    parentQueue: null,
    createdAt: now,
  }
}

export class Scheduler {
  private ticking = false

  constructor(
    private readonly driver: QueueDriver,
    private readonly clock: Clock,
    private readonly queueName: string,
  ) {}

  /** Promote due delayed jobs and generate due repeatable occurrences. */
  async tick(): Promise<void> {
    if (this.ticking) return // guard against overlapping ticks
    this.ticking = true
    try {
      const now = this.clock.now()
      await this.driver.promoteDelayed(now, 1000)
      await this.generateDue(now)
    } finally {
      this.ticking = false
    }
  }

  private async generateDue(now: number): Promise<void> {
    const due = await this.driver.dueSchedulers(now, 100)
    for (const s of due) {
      // Idempotent enqueue keyed by (scheduler, occurrence time).
      await this.driver.enqueue(occurrenceInsert(s, this.queueName, now))

      const reachedLimit = s.repeat.limit != null && s.count + 1 >= s.repeat.limit
      const next = reachedLimit ? null : computeNextRun(s.repeat, now)
      if (next == null) await this.driver.removeScheduler(s.id)
      else await this.driver.advanceScheduler(s.id, next, true)
    }
  }
}
