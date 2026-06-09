/**
 * Stalled-job recovery. Jobs whose locks expired (because the worker crashed or
 * stalled) are moved back to `waiting` so another worker can pick them up. A job
 * that stalls more than `maxStalledCount` times is failed — the at-least-once
 * safety net's poison-message guard.
 */
import type { QueueDriver, StalledOutcome } from '../driver/driver.ts'
import type { Clock } from '../shared/time.ts'

export class StalledMonitor {
  constructor(
    private readonly driver: QueueDriver,
    private readonly clock: Clock,
    private readonly opts: { maxStalledCount: number },
    private readonly onStalled: (jobId: string) => void = () => {},
  ) {}

  /** Recover any stalled jobs; returns what happened to each. */
  async scan(): Promise<StalledOutcome[]> {
    const outcomes = await this.driver.recoverStalled({
      now: this.clock.now(),
      maxStalledCount: this.opts.maxStalledCount,
      limit: 1000,
    })
    for (const o of outcomes) this.onStalled(o.id)
    return outcomes
  }
}
