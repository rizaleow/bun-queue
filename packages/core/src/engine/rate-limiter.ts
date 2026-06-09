/**
 * Token-bucket rate limiter over a sliding window: at most `max` acquisitions
 * per `duration` ms. Pure and clock-driven.
 *
 * This is the *worker-local* limiter (checked before a reserve). The
 * queue-*global* limiter is enforced inside the driver's `reserve` so it can
 * coordinate across workers; both share these exact semantics.
 */
import type { RateLimit } from '../shared/types.ts'

export class TokenBucket {
  private windowStart = Number.NEGATIVE_INFINITY
  private count = 0

  constructor(private readonly limit: RateLimit) {}

  /** Roll the window forward if it has elapsed. */
  private roll(now: number): void {
    if (now - this.windowStart >= this.limit.duration) {
      this.windowStart = now
      this.count = 0
    }
  }

  /** True if a token is available right now (without consuming it). */
  canAcquire(now: number): boolean {
    this.roll(now)
    return this.count < this.limit.max
  }

  /** Consume a token. Returns false if none was available. */
  consume(now: number): boolean {
    if (!this.canAcquire(now)) return false
    this.count++
    return true
  }

  /** Milliseconds until the next token frees (0 if available now). */
  msUntilNext(now: number): number {
    if (this.canAcquire(now)) return 0
    return Math.max(0, this.windowStart + this.limit.duration - now)
  }
}
