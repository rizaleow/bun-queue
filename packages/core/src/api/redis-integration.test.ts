/**
 * End-to-end integration over the Redis driver via the public API. Proves the
 * embedded wiring (shared driver, reserve loop, scheduler, wakeups) works on
 * Redis, not just the driver in isolation. Uses logical DB 15 with a unique
 * prefix per test and flushes it afterwards.
 *
 * Requires a reachable Redis. Set BUN_QUEUE_TEST_REDIS to override.
 */
import { afterAll, expect, test } from 'bun:test'
import { RedisClient } from 'bun'
import type { Connection } from '../shared/types.ts'
import { defineTask } from './define-task.ts'
import { createQueue } from './queue.ts'
import { createWorker } from './worker.ts'

const URL = Bun.env.BUN_QUEUE_TEST_REDIS ?? 'redis://localhost:6379/15'
let counter = 0
function conn(): Connection {
  return { driver: 'redis', url: URL, prefix: `bqit-${++counter}` }
}

async function until<T>(fn: () => T | Promise<T>, timeoutMs = 4000): Promise<T> {
  const start = Date.now()
  for (;;) {
    const v = await fn()
    if (v) return v
    if (Date.now() - start > timeoutMs) throw new Error('until() timed out')
    await Bun.sleep(5)
  }
}

afterAll(async () => {
  const c = new RedisClient(URL)
  await c.send('FLUSHDB', [])
  c.close()
})

test('redis: enqueue → process → completed', async () => {
  const connection = conn()
  const task = defineTask<{ n: number }, number>({
    name: 'double',
    handler: (job) => job.data.n * 2,
  })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task] })

  const results: number[] = []
  worker.on('completed', (_j, r) => results.push(r as number))

  await queue.enqueue(task, { n: 21 })
  await until(() => results.length === 1)
  expect(results[0]).toBe(42)

  await worker.close()
  await queue.close()
})

test('redis: retries then succeeds', async () => {
  const connection = conn()
  let attempts = 0
  const task = defineTask({
    name: 'flaky',
    handler: () => {
      if (++attempts < 3) throw new Error('transient')
      return 'ok'
    },
  })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task], maintenanceIntervalMs: 20 })

  const completed: unknown[] = []
  worker.on('completed', (_j, r) => completed.push(r))
  await queue.enqueue(task, {}, { attempts: 3, backoff: 10 })
  await until(() => completed.length === 1)
  expect(attempts).toBe(3)

  await worker.close()
  await queue.close()
})

test('redis: waitUntilFinished resolves with the value', async () => {
  const connection = conn()
  const task = defineTask<{ x: number }, string>({
    name: 'stringify',
    handler: (job) => `got ${job.data.x}`,
  })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task] })

  const job = await queue.enqueue(task, { x: 9 })
  expect(await job.waitUntilFinished(4000)).toBe('got 9')

  await worker.close()
  await queue.close()
})

test('redis: fixed-interval scheduler generates occurrences', async () => {
  const connection = conn()
  let runs = 0
  const task = defineTask({ name: 'beat', handler: () => void runs++ })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task], maintenanceIntervalMs: 20 })

  await queue.schedule(task, {}, { every: 40 })
  await until(() => runs >= 2)
  expect(runs).toBeGreaterThanOrEqual(2)

  await worker.close()
  await queue.close()
})

test('redis: deduplication collapses duplicates', async () => {
  const connection = conn()
  const task = defineTask({ name: 'dedup', handler: () => 'ok' })
  const queue = createQueue({ connection, tasks: [task] })

  const a = await queue.enqueue(task, {}, { deduplication: { id: 'once' } })
  const b = await queue.enqueue(task, {}, { deduplication: { id: 'once' } })
  expect(b.id).toBe(a.id)
  expect((await queue.getCounts()).waiting).toBe(1)

  await queue.close()
})
