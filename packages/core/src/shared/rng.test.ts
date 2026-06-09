import { expect, test } from 'bun:test'
import { cryptoRng, seededRng } from './rng.ts'

test('seededRng is deterministic for a given seed', () => {
  const a = seededRng(42)
  const b = seededRng(42)
  const seqA = [a(), a(), a(), a()]
  const seqB = [b(), b(), b(), b()]
  expect(seqA).toEqual(seqB)
})

test('different seeds diverge', () => {
  const a = seededRng(1)
  const b = seededRng(2)
  expect(a()).not.toBe(b())
})

test('output is always in [0, 1)', () => {
  const r = seededRng(123)
  for (let i = 0; i < 1000; i++) {
    const v = r()
    expect(v).toBeGreaterThanOrEqual(0)
    expect(v).toBeLessThan(1)
  }
})

test('cryptoRng yields values in [0, 1)', () => {
  for (let i = 0; i < 100; i++) {
    const v = cryptoRng()
    expect(v).toBeGreaterThanOrEqual(0)
    expect(v).toBeLessThan(1)
  }
})
