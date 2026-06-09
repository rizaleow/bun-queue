import { expect, test } from 'bun:test'
import { ConnectionError } from '../shared/errors.ts'
import { defaultSqlitePath, resolveConnection } from './connection.ts'

const noEnv = {} as Record<string, string | undefined>

test('zero-config resolves to sqlite at the default path', () => {
  const c = resolveConnection('emails', undefined, noEnv)
  expect(c).toEqual({
    driver: 'sqlite',
    path: defaultSqlitePath('emails'),
    durability: 'durable',
  })
})

test('explicit connection takes precedence over env', () => {
  const env = { BUN_QUEUE_URL: 'redis://example:6379' }
  const c = resolveConnection('q', { driver: 'sqlite', path: '/tmp/x.sqlite' }, env)
  expect(c.driver).toBe('sqlite')
  if (c.driver === 'sqlite') expect(c.path).toBe('/tmp/x.sqlite')
})

test('explicit sqlite defaults durability to durable', () => {
  const c = resolveConnection('q', { driver: 'sqlite' }, noEnv)
  if (c.driver === 'sqlite') {
    expect(c.durability).toBe('durable')
    expect(c.path).toBe(defaultSqlitePath('q'))
  }
})

test('explicit fast durability is preserved', () => {
  const c = resolveConnection('q', { driver: 'sqlite', durability: 'fast' }, noEnv)
  if (c.driver === 'sqlite') expect(c.durability).toBe('fast')
})

test('BUN_QUEUE_URL redis is parsed', () => {
  const c = resolveConnection('q', undefined, { BUN_QUEUE_URL: 'redis://h:6379' })
  expect(c).toEqual({ driver: 'redis', url: 'redis://h:6379', prefix: 'bq' })
})

test('BUN_QUEUE_URL sqlite is parsed', () => {
  const c = resolveConnection('q', undefined, { BUN_QUEUE_URL: 'sqlite:///data/q.sqlite' })
  if (c.driver === 'sqlite') expect(c.path).toBe('/data/q.sqlite')
})

test('BUN_QUEUE_URL http maps to remote', () => {
  const c = resolveConnection('q', undefined, { BUN_QUEUE_URL: 'https://q.example/api' })
  expect(c).toEqual({ driver: 'remote', url: 'https://q.example/api', token: undefined })
})

test('remote connection requires a url', () => {
  expect(() => resolveConnection('q', { driver: 'remote', url: '' }, noEnv)).toThrow(
    ConnectionError,
  )
})

test('malformed BUN_QUEUE_URL throws ConnectionError', () => {
  expect(() => resolveConnection('q', undefined, { BUN_QUEUE_URL: 'ftp://nope' })).toThrow(
    ConnectionError,
  )
})
