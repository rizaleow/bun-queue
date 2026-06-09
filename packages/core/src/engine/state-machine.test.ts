import { expect, test } from 'bun:test'
import type { JobState } from '../shared/types.ts'
import { assertTransition, canTransition, isTerminal } from './state-machine.ts'

test('representative legal transitions', () => {
  expect(canTransition('waiting', 'active')).toBe(true)
  expect(canTransition('active', 'completed')).toBe(true)
  expect(canTransition('active', 'failed')).toBe(true)
  expect(canTransition('active', 'delayed')).toBe(true) // retry backoff
  expect(canTransition('delayed', 'waiting')).toBe(true) // promotion
  expect(canTransition('failed', 'waiting')).toBe(true) // retry
  expect(canTransition('waiting-children', 'waiting')).toBe(true) // children done
  expect(canTransition('dead', 'waiting')).toBe(true) // dlq retry
})

test('representative illegal transitions', () => {
  expect(canTransition('completed', 'active')).toBe(false) // terminal
  expect(canTransition('completed', 'waiting')).toBe(false)
  expect(canTransition('waiting', 'waiting-children')).toBe(false)
})

test('identity transitions are illegal', () => {
  const states: JobState[] = [
    'waiting',
    'prioritized',
    'delayed',
    'active',
    'completed',
    'failed',
    'dead',
    'waiting-children',
  ]
  for (const s of states) expect(canTransition(s, s)).toBe(false)
})

test('completed is terminal', () => {
  expect(isTerminal('completed')).toBe(true)
  expect(isTerminal('failed')).toBe(false)
  expect(isTerminal('dead')).toBe(false)
})

test('assertTransition throws on illegal', () => {
  expect(() => assertTransition('completed', 'active')).toThrow(/Illegal job state transition/)
  expect(() => assertTransition('waiting', 'active')).not.toThrow()
})
