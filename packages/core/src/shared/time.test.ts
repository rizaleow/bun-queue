import { expect, test } from 'bun:test'
import { manualClock, systemClock } from './time.ts'

test('manualClock starts at the given time and stays put', () => {
  const clock = manualClock(1000)
  expect(clock.now()).toBe(1000)
  expect(clock.now()).toBe(1000)
})

test('manualClock defaults to 0', () => {
  expect(manualClock().now()).toBe(0)
})

test('advance moves time forward and returns the new value', () => {
  const clock = manualClock(100)
  expect(clock.advance(50)).toBe(150)
  expect(clock.now()).toBe(150)
})

test('set jumps to an absolute timestamp', () => {
  const clock = manualClock(100)
  clock.set(5000)
  expect(clock.now()).toBe(5000)
})

test('systemClock reflects wall time', () => {
  const before = Date.now()
  const t = systemClock.now()
  expect(t).toBeGreaterThanOrEqual(before)
})
