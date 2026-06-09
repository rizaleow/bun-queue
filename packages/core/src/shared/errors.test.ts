import { expect, test } from 'bun:test'
import {
  BunQueueError,
  ConnectionError,
  LockLostError,
  RateLimitError,
  serializeError,
  UnrecoverableError,
  ValidationError,
  WaitingChildrenError,
} from './errors.ts'

test('all errors extend BunQueueError and Error', () => {
  const errs = [
    new ValidationError('v'),
    new UnrecoverableError('u'),
    new RateLimitError(),
    new WaitingChildrenError('w'),
    new ConnectionError('c'),
    new LockLostError('job1'),
  ]
  for (const e of errs) {
    expect(e).toBeInstanceOf(BunQueueError)
    expect(e).toBeInstanceOf(Error)
  }
})

test('error names are set correctly', () => {
  expect(new ValidationError('x').name).toBe('ValidationError')
  expect(new UnrecoverableError('x').name).toBe('UnrecoverableError')
  expect(new RateLimitError().name).toBe('RateLimitError')
  expect(new LockLostError('j').name).toBe('LockLostError')
})

test('RateLimitError carries retryAfterMs', () => {
  expect(new RateLimitError(500).retryAfterMs).toBe(500)
  expect(new RateLimitError().retryAfterMs).toBeUndefined()
})

test('ValidationError carries issues', () => {
  const err = new ValidationError('bad', [{ message: 'required', path: ['name'] }])
  expect(err.issues[0]?.message).toBe('required')
})

test('LockLostError carries jobId', () => {
  expect(new LockLostError('abc').jobId).toBe('abc')
})

test('serializeError handles Error and non-Error', () => {
  const a = serializeError(new TypeError('boom'))
  expect(a.name).toBe('TypeError')
  expect(a.message).toBe('boom')
  expect(Array.isArray(a.stack)).toBe(true)

  const b = serializeError('just a string')
  expect(b.name).toBe('Error')
  expect(b.message).toBe('just a string')
  expect(b.stack).toBeNull()
})
