import { expect, test } from 'bun:test'
import { createTokenFactory, createUlid } from './id.ts'
import { seededRng } from './rng.ts'
import { manualClock } from './time.ts'

test('ULID is 26 Crockford-base32 chars', () => {
  const ulid = createUlid(manualClock(1700000000000), seededRng(1))
  const id = ulid()
  expect(id).toHaveLength(26)
  expect(id).toMatch(/^[0-9A-HJKMNP-TV-Z]{26}$/)
})

test('ULIDs in the same ms are strictly increasing (monotonic)', () => {
  const ulid = createUlid(manualClock(1700000000000), seededRng(7))
  const ids = Array.from({ length: 100 }, () => ulid())
  const sorted = [...ids].sort()
  expect(ids).toEqual(sorted)
  expect(new Set(ids).size).toBe(ids.length) // all unique
})

test('ULIDs across advancing time sort by time', () => {
  const clock = manualClock(1000)
  const ulid = createUlid(clock, seededRng(3))
  const a = ulid()
  clock.advance(1)
  const b = ulid()
  clock.advance(1000)
  const c = ulid()
  expect(a < b).toBe(true)
  expect(b < c).toBe(true)
})

test('ULID factory is deterministic given clock + rng', () => {
  const make = () => createUlid(manualClock(42), seededRng(99))
  const a = make()
  const b = make()
  expect([a(), a(), a()]).toEqual([b(), b(), b()])
})

test('token factory produces unique 24-char tokens', () => {
  const token = createTokenFactory(seededRng(5))
  const tokens = Array.from({ length: 50 }, () => token())
  for (const t of tokens) expect(t).toHaveLength(24)
  expect(new Set(tokens).size).toBe(tokens.length)
})
