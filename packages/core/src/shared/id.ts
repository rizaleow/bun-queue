/**
 * ULID generation and opaque token helpers.
 *
 * Job ids are ULIDs: 48-bit millisecond timestamp + 80-bit randomness, encoded
 * in Crockford base32. They are lexicographically sortable by creation time,
 * which gives us a cheap FIFO tiebreak alongside the per-queue `seq` counter.
 */

import type { Rng } from './rng.ts'
import type { Clock } from './time.ts'

/** Crockford base32 alphabet (no I, L, O, U to avoid ambiguity). */
const ENCODING = '0123456789ABCDEFGHJKMNPQRSTVWXYZ'
const TIME_LEN = 10 // 48 bits
const RAND_LEN = 16 // 80 bits
const ENCODING_LEN = ENCODING.length

/** A function that mints a fresh, monotonic ULID each call. */
export type IdFactory = () => string

function encodeTime(now: number): string {
  let t = now
  let out = ''
  for (let i = TIME_LEN - 1; i >= 0; i--) {
    const mod = t % ENCODING_LEN
    out = ENCODING[mod]! + out
    t = (t - mod) / ENCODING_LEN
  }
  return out
}

function randomChars(rng: Rng, len: number): string {
  let out = ''
  for (let i = 0; i < len; i++) {
    out += ENCODING[Math.floor(rng() * ENCODING_LEN)]!
  }
  return out
}

/**
 * Increment a Crockford-base32 string by one, propagating carry. Used to keep
 * ULIDs monotonic when several are minted within the same millisecond: rather
 * than regenerate the random component (which could sort backwards), we bump
 * the previous one. Returns null on overflow (all 'Z'), which is astronomically
 * unlikely and triggers a fresh random draw.
 */
function incrementBase32(s: string): string | null {
  const chars = s.split('')
  for (let i = chars.length - 1; i >= 0; i--) {
    const idx = ENCODING.indexOf(chars[i]!)
    if (idx < ENCODING_LEN - 1) {
      chars[i] = ENCODING[idx + 1]!
      return chars.join('')
    }
    chars[i] = ENCODING[0]!
  }
  return null
}

/**
 * Create a monotonic ULID factory bound to a {@link Clock} and {@link Rng}.
 * Within the same millisecond, successive ids increment the random component so
 * they remain strictly increasing (and thus sort in creation order).
 */
export function createUlid(clock: Clock, rng: Rng): IdFactory {
  let lastTime = -1
  let lastRand = ''
  return () => {
    const now = clock.now()
    if (now === lastTime) {
      const next = incrementBase32(lastRand)
      lastRand = next ?? randomChars(rng, RAND_LEN)
    } else {
      lastTime = now
      lastRand = randomChars(rng, RAND_LEN)
    }
    return encodeTime(now) + lastRand
  }
}

/**
 * Create a factory for opaque lock tokens. Tokens are unguessable and only need
 * uniqueness + unpredictability, so we draw from the (crypto) {@link Rng}.
 */
export function createTokenFactory(rng: Rng): IdFactory {
  return () => randomChars(rng, 24)
}
