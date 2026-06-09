import { expect, test } from 'bun:test'
import { seededRng } from '../shared/rng.ts'
import { computeBackoff } from './backoff.ts'

const noJitter = seededRng(1)
const err = new Error('x')

test('undefined backoff retries immediately', () => {
  expect(computeBackoff(undefined, 1, err, noJitter)).toBe(0)
})

test('number shorthand is a fixed delay', () => {
  expect(computeBackoff(1000, 1, err, noJitter)).toBe(1000)
  expect(computeBackoff(1000, 5, err, noJitter)).toBe(1000)
})

test('exponential doubles each attempt', () => {
  const b = { type: 'exponential' as const, delay: 100 }
  expect(computeBackoff(b, 1, err, noJitter)).toBe(100) // 100 * 2^0
  expect(computeBackoff(b, 2, err, noJitter)).toBe(200) // 100 * 2^1
  expect(computeBackoff(b, 3, err, noJitter)).toBe(400) // 100 * 2^2
})

test('exponential respects maxDelay', () => {
  const b = { type: 'exponential' as const, delay: 100, maxDelay: 250 }
  expect(computeBackoff(b, 10, err, noJitter)).toBe(250)
})

test('exponential does not overflow at high attempt counts', () => {
  const b = { type: 'exponential' as const, delay: 1000, maxDelay: 60_000 }
  expect(computeBackoff(b, 1000, err, noJitter)).toBe(60_000)
})

test('custom strategy result is used', () => {
  const b = { type: 'custom' as const, delay: 0, strategy: (n: number) => n * 50 }
  expect(computeBackoff(b, 4, err, noJitter)).toBe(200)
})

test('custom strategy returning -1 stops retries', () => {
  const b = { type: 'custom' as const, delay: 0, strategy: () => -1 }
  expect(computeBackoff(b, 1, err, noJitter)).toBeNull()
})

test('jitter is bounded and deterministic per rng', () => {
  const b = { type: 'fixed' as const, delay: 1000, jitter: 0.5 }
  const a = computeBackoff(b, 1, err, seededRng(99))
  const c = computeBackoff(b, 1, err, seededRng(99))
  expect(a).toBe(c as number) // deterministic given seed
  expect(a!).toBeGreaterThanOrEqual(500) // within ±50%
  expect(a!).toBeLessThanOrEqual(1500)
})

test('jitter never produces a negative delay', () => {
  const b = { type: 'fixed' as const, delay: 10, jitter: 1 }
  for (let seed = 0; seed < 50; seed++) {
    expect(computeBackoff(b, 1, err, seededRng(seed))!).toBeGreaterThanOrEqual(0)
  }
})
