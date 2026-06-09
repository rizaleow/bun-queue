/**
 * Retry backoff computation. Pure and deterministic given an injected RNG, so
 * the exact retry delay is reproducible in tests.
 */

import type { Rng } from '../shared/rng.ts'
import type { BackoffOptions } from '../shared/types.ts'

/**
 * Compute the delay (ms) before the next attempt, or `null` to stop retrying.
 *
 * @param backoff   the job's backoff config (a number is shorthand for fixed)
 * @param attemptsMade  attempts made so far, including the one that just failed
 * @param err       the error thrown by the handler (for custom strategies)
 * @param rng       randomness source for jitter
 */
export function computeBackoff(
  backoff: number | BackoffOptions | undefined,
  attemptsMade: number,
  err: Error,
  rng: Rng,
): number | null {
  if (backoff == null) return 0 // no backoff configured → retry immediately
  const opts: BackoffOptions =
    typeof backoff === 'number' ? { type: 'fixed', delay: backoff } : backoff

  let base: number
  switch (opts.type) {
    case 'fixed':
      base = opts.delay
      break
    case 'exponential': {
      // delay * 2^(attemptsMade - 1), guarding against overflow at high counts.
      const exp = Math.min(attemptsMade - 1, 31)
      base = opts.delay * 2 ** exp
      break
    }
    case 'custom': {
      if (!opts.strategy) return opts.delay
      const ms = opts.strategy(attemptsMade, err)
      if (ms < 0) return null // strategy asked to stop
      base = ms
      break
    }
    default: {
      const exhaustive: never = opts.type
      throw new Error(`Unknown backoff type: ${String(exhaustive)}`)
    }
  }

  if (opts.maxDelay != null) base = Math.min(base, opts.maxDelay)
  return applyJitter(base, opts.jitter, rng)
}

/** Spread `base` by ±jitter fraction, never returning a negative delay. */
function applyJitter(base: number, jitter: number | undefined, rng: Rng): number {
  if (!jitter || jitter <= 0) return Math.max(0, Math.round(base))
  const fraction = Math.min(jitter, 1)
  const delta = base * fraction * (rng() * 2 - 1)
  return Math.max(0, Math.round(base + delta))
}
