/**
 * Injectable clock.
 *
 * Nothing in `src/` may call `Date.now()` directly — time always flows through
 * a {@link Clock}. Production code uses {@link systemClock}; tests use
 * {@link manualClock} so they can advance time deterministically instead of
 * sleeping.
 */
export interface Clock {
  /** Current time in milliseconds since the Unix epoch. */
  now(): number
}

/** A clock backed by the real wall clock. */
export const systemClock: Clock = {
  now: () => Date.now(),
}

/** A {@link Clock} whose time can be advanced or set explicitly, for tests. */
export interface ManualClock extends Clock {
  /** Advance the clock by `ms` milliseconds and return the new time. */
  advance(ms: number): number
  /** Set the clock to an absolute `ms` timestamp. */
  set(ms: number): void
}

/**
 * Create a {@link ManualClock} starting at `start` (default 0). Time only moves
 * when {@link ManualClock.advance} or {@link ManualClock.set} is called.
 */
export function manualClock(start = 0): ManualClock {
  let t = start
  return {
    now: () => t,
    advance(ms: number) {
      t += ms
      return t
    },
    set(ms: number) {
      t = ms
    },
  }
}
