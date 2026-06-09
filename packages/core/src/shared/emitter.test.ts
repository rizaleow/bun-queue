import { expect, test } from 'bun:test'
import { TypedEmitter } from './emitter.ts'

interface Events {
  ping: (n: number) => void
  done: () => void
}

test('on/emit delivers typed payloads', () => {
  const em = new TypedEmitter<Events>()
  let received = 0
  em.on('ping', (n) => (received = n))
  expect(em.emit('ping', 7)).toBe(true)
  expect(received).toBe(7)
})

test('emit with no listeners returns false', () => {
  const em = new TypedEmitter<Events>()
  expect(em.emit('done')).toBe(false)
})

test('off removes a listener', () => {
  const em = new TypedEmitter<Events>()
  let count = 0
  const fn = () => count++
  em.on('ping', fn)
  em.off('ping', fn)
  em.emit('ping', 1)
  expect(count).toBe(0)
})

test('once fires exactly once', () => {
  const em = new TypedEmitter<Events>()
  let count = 0
  em.once('ping', () => count++)
  em.emit('ping', 1)
  em.emit('ping', 2)
  expect(count).toBe(1)
})

test('listener removing itself mid-emit does not break iteration', () => {
  const em = new TypedEmitter<Events>()
  const seen: number[] = []
  const a = () => {
    seen.push(1)
    em.off('ping', a)
  }
  const b = () => seen.push(2)
  em.on('ping', a)
  em.on('ping', b)
  em.emit('ping', 0)
  expect(seen).toEqual([1, 2])
})

test('removeAll clears listeners', () => {
  const em = new TypedEmitter<Events>()
  em.on('ping', () => {})
  em.on('done', () => {})
  expect(em.listenerCount('ping')).toBe(1)
  em.removeAll('ping')
  expect(em.listenerCount('ping')).toBe(0)
  expect(em.listenerCount('done')).toBe(1)
  em.removeAll()
  expect(em.listenerCount('done')).toBe(0)
})
