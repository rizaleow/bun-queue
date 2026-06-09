import { expect, test } from 'bun:test'
import { computeNextRun } from './scheduler.ts'

const JAN_1_2030 = Date.UTC(2030, 0, 1, 0, 0, 0) // a Tuesday, midnight UTC

test('fixed interval advances by `every`', () => {
  expect(computeNextRun({ every: 1000 }, 5000)).toBe(6000)
})

test('fixed interval clamps to startDate', () => {
  expect(computeNextRun({ every: 1000, startDate: 10_000 }, 5000)).toBe(10_000)
})

test('fixed interval returns null past endDate', () => {
  expect(computeNextRun({ every: 1000, endDate: 5500 }, 5000)).toBeNull()
})

test('cron pattern computes the next occurrence (UTC)', () => {
  // Every day at 00:00 UTC; from Jan 1 00:00 → next is Jan 2 00:00.
  const next = computeNextRun({ pattern: '0 0 0 * * *', tz: 'UTC' }, JAN_1_2030)
  expect(next).toBe(JAN_1_2030 + 24 * 60 * 60 * 1000)
})

test('cron is timezone-aware', () => {
  // Same wall-clock pattern in two zones yields different UTC instants.
  const utc = computeNextRun({ pattern: '0 0 12 * * *', tz: 'UTC' }, JAN_1_2030)
  const tokyo = computeNextRun({ pattern: '0 0 12 * * *', tz: 'Asia/Tokyo' }, JAN_1_2030)
  expect(utc).not.toBe(tokyo)
})

test('rejects specifying both pattern and every', () => {
  expect(() => computeNextRun({ pattern: '* * * * *', every: 1000 }, 0)).toThrow(/exactly one/)
})

test('rejects specifying neither', () => {
  expect(() => computeNextRun({}, 0)).toThrow(/exactly one/)
})
