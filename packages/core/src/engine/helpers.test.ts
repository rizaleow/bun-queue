import { expect, test } from 'bun:test'
import { resolveDedup } from './deduper.ts'
import { resolveDeadLetter } from './dlq.ts'
import { bucketFor, totalCount } from './metrics.ts'

test('resolveDedup: no option → null columns', () => {
  expect(resolveDedup({}, 1000)).toEqual({ dedupKey: null, dedupUntil: null })
})

test('resolveDedup: key + ttl computes dedupUntil from now', () => {
  expect(resolveDedup({ deduplication: { id: 'k', ttl: 500 } }, 1000)).toEqual({
    dedupKey: 'k',
    dedupUntil: 1500,
  })
})

test('resolveDedup: key without ttl → no expiry', () => {
  expect(resolveDedup({ deduplication: { id: 'k' } }, 1000)).toEqual({
    dedupKey: 'k',
    dedupUntil: null,
  })
})

test('resolveDeadLetter normalizes', () => {
  expect(resolveDeadLetter({})).toBeUndefined()
  expect(resolveDeadLetter({ deadLetter: false })).toBeUndefined()
  expect(resolveDeadLetter({ deadLetter: true })).toBe(true)
  expect(resolveDeadLetter({ deadLetter: { queue: 'dlq' } })).toEqual({ queue: 'dlq' })
})

test('bucketFor floors to the minute', () => {
  expect(bucketFor(60_000 + 12_345)).toBe(60_000)
  expect(bucketFor(0)).toBe(0)
})

test('totalCount sums series points', () => {
  expect(
    totalCount({
      kind: 'completed',
      bucketMs: 60_000,
      points: [
        [0, 2],
        [60_000, 3],
      ],
    }),
  ).toBe(5)
})
