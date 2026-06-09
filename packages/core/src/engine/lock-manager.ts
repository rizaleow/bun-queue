/**
 * Lock renewal. While a worker processes a job it holds a lock with a finite
 * `lockDuration`; the {@link LockManager} renews it every `lockRenewTime` ms.
 * If a renewal fails (the job was reclaimed as stalled, or the row vanished),
 * the job's AbortController is fired so the handler can bail out.
 */
import type { JobId, QueueDriver, Token } from '../driver/driver.ts'
import type { Clock } from '../shared/time.ts'

interface Tracked {
  controller: AbortController
  timer: ReturnType<typeof setInterval>
}

export class LockManager {
  private readonly tracked = new Map<JobId, Tracked>()

  constructor(
    private readonly driver: QueueDriver,
    private readonly clock: Clock,
    private readonly opts: { lockDuration: number; lockRenewTime: number },
  ) {}

  /**
   * Begin renewing the lock on `id`. Returns an AbortController whose signal is
   * passed to the handler and fired if the lock is ever lost.
   */
  track(id: JobId, token: Token): AbortController {
    const controller = new AbortController()
    const timer = setInterval(() => {
      void this.renew(id, token, controller)
    }, this.opts.lockRenewTime)
    timer.unref?.()
    this.tracked.set(id, { controller, timer })
    return controller
  }

  private async renew(id: JobId, token: Token, controller: AbortController): Promise<void> {
    try {
      const ok = await this.driver.extendLock(id, token, this.clock.now() + this.opts.lockDuration)
      if (!ok) {
        this.release(id)
        if (!controller.signal.aborted) controller.abort(new Error(`Lock lost for job ${id}`))
      }
    } catch (err) {
      this.release(id)
      if (!controller.signal.aborted) controller.abort(err)
    }
  }

  /** Stop renewing the lock on `id`. */
  release(id: JobId): void {
    const t = this.tracked.get(id)
    if (!t) return
    clearInterval(t.timer)
    this.tracked.delete(id)
  }

  releaseAll(): void {
    for (const id of [...this.tracked.keys()]) this.release(id)
  }
}
