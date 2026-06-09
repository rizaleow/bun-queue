/**
 * Deterministic, seedable pseudo-random number generators.
 *
 * Nothing in `src/` may call `Math.random()` directly — randomness (ULID
 * entropy, backoff jitter) always flows through an injected `Rng` so behaviour
 * is reproducible in tests.
 */

/** Returns a float in the half-open interval [0, 1). */
export type Rng = () => number

/**
 * mulberry32 — a tiny, fast 32-bit PRNG with a full 2^32 period. Good enough
 * for jitter and ULID entropy; not cryptographically secure (don't use for
 * tokens — see {@link createTokenFactory}).
 */
export function seededRng(seed: number): Rng {
  let a = seed >>> 0
  return () => {
    a |= 0
    a = (a + 0x6d2b79f5) | 0
    let t = Math.imul(a ^ (a >>> 15), 1 | a)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

/**
 * Cryptographically strong RNG backed by the platform CSPRNG. Use for the
 * default ULID/lock-token entropy in production.
 */
export const cryptoRng: Rng = () => {
  const buf = new Uint32Array(1)
  crypto.getRandomValues(buf)
  return buf[0]! / 4294967296
}
