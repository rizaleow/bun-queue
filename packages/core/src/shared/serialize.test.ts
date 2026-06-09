import { expect, test } from 'bun:test'
import { deserialize, serialize } from './serialize.ts'

test('round-trips primitives and objects', () => {
  const cases: unknown[] = [
    42,
    'hello',
    true,
    { a: 1, b: [2, 3], c: { d: 'x' } },
    [1, 'two', { three: 3 }],
  ]
  for (const c of cases) {
    expect(deserialize(serialize(c))).toEqual(c as never)
  }
})

test('undefined serializes to null', () => {
  expect(deserialize(serialize(undefined))).toBeNull()
})

test('deserialize handles null/empty input', () => {
  expect(deserialize(null)).toBeNull()
  expect(deserialize(undefined)).toBeNull()
  expect(deserialize('')).toBeNull()
})
