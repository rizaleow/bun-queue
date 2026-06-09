import { expect, test } from 'bun:test'
import { TokenBucket } from './rate-limiter.ts'

test('allows up to max within a window', () => {
  const b = new TokenBucket({ max: 2, duration: 1000 })
  expect(b.consume(0)).toBe(true)
  expect(b.consume(0)).toBe(true)
  expect(b.consume(0)).toBe(false) // exhausted
})

test('refills after the window elapses', () => {
  const b = new TokenBucket({ max: 1, duration: 1000 })
  expect(b.consume(0)).toBe(true)
  expect(b.consume(500)).toBe(false)
  expect(b.consume(1000)).toBe(true) // new window
})

test('canAcquire does not consume', () => {
  const b = new TokenBucket({ max: 1, duration: 1000 })
  expect(b.canAcquire(0)).toBe(true)
  expect(b.canAcquire(0)).toBe(true)
  expect(b.consume(0)).toBe(true)
  expect(b.canAcquire(0)).toBe(false)
})

test('msUntilNext reports the wait', () => {
  const b = new TokenBucket({ max: 1, duration: 1000 })
  expect(b.msUntilNext(0)).toBe(0)
  b.consume(0)
  expect(b.msUntilNext(200)).toBe(800)
})
