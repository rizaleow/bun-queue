/**
 * End-to-end integration tests: real createQueue + createWorker against a real
 * SQLite file, sharing one in-process driver. These use wall-clock time (the
 * worker's timers are real), so they keep work fast and waits bounded.
 */
import { afterEach, expect, test } from 'bun:test'
import { rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { UnrecoverableError } from '../shared/errors.ts'
import type { Connection } from '../shared/types.ts'
import { defineTask } from './define-task.ts'
import { createQueue } from './queue.ts'
import { createWorker } from './worker.ts'

const files: string[] = []
function tmpConn(): Connection {
  const path = join(tmpdir(), `bq-it-${Bun.nanoseconds()}.sqlite`)
  files.push(path)
  return { driver: 'sqlite', path }
}

afterEach(() => {
  for (const f of files.splice(0)) {
    for (const s of ['', '-shm', '-wal']) {
      try {
        rmSync(f + s)
      } catch {
        // ignore
      }
    }
  }
})

/** Wait until `fn()` is truthy, polling briefly. */
async function until<T>(fn: () => T | Promise<T>, timeoutMs = 3000): Promise<T> {
  const start = Date.now()
  for (;;) {
    const v = await fn()
    if (v) return v
    if (Date.now() - start > timeoutMs) throw new Error('until() timed out')
    await Bun.sleep(5)
  }
}

test('enqueue → process → completed', async () => {
  const connection = tmpConn()
  const task = defineTask<{ n: number }, number>({
    name: 'double',
    handler: (job) => job.data.n * 2,
  })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task] })

  const results: number[] = []
  worker.on('completed', (_job, r) => results.push(r as number))

  await queue.enqueue(task, { n: 21 })
  await until(() => results.length === 1)
  expect(results[0]).toBe(42)

  await worker.close()
  await queue.close()
})

test('waitUntilFinished resolves with the return value', async () => {
  const connection = tmpConn()
  const task = defineTask<{ x: number }, string>({
    name: 'stringify',
    handler: (job) => `got ${job.data.x}`,
  })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task] })

  const job = await queue.enqueue(task, { x: 7 })
  const result = await job.waitUntilFinished(3000)
  expect(result).toBe('got 7')

  await worker.close()
  await queue.close()
})

test('retries with backoff then succeeds', async () => {
  const connection = tmpConn()
  let attempts = 0
  const task = defineTask({
    name: 'flaky',
    handler: () => {
      attempts++
      if (attempts < 3) throw new Error('transient')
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
  expect(completed[0]).toBe('ok')

  await worker.close()
  await queue.close()
})

test('exhausted retries land in failed', async () => {
  const connection = tmpConn()
  const task = defineTask({
    name: 'always-fails',
    handler: () => {
      throw new Error('nope')
    },
  })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task], maintenanceIntervalMs: 20 })

  const failed: string[] = []
  worker.on('failed', (job) => failed.push(job.id))

  const job = await queue.enqueue(task, {}, { attempts: 2, backoff: 10 })
  await until(async () => (await queue.getCounts('failed')).failed === 1)
  expect(failed).toContain(job.id)

  await worker.close()
  await queue.close()
})

test('UnrecoverableError fails immediately without retrying', async () => {
  const connection = tmpConn()
  let attempts = 0
  const task = defineTask({
    name: 'fatal',
    handler: () => {
      attempts++
      throw new UnrecoverableError('do not retry')
    },
  })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task], maintenanceIntervalMs: 20 })

  await queue.enqueue(task, {}, { attempts: 5, backoff: 10 })
  await until(async () => (await queue.getCounts('failed')).failed === 1)
  expect(attempts).toBe(1) // never retried

  await worker.close()
  await queue.close()
})

test('priority ordering is honored', async () => {
  const connection = tmpConn()
  const order: string[] = []
  const task = defineTask<{ tag: string }, void>({
    name: 'ordered',
    handler: (job) => {
      order.push(job.data.tag)
    },
  })
  const queue = createQueue({ connection, tasks: [task] })
  // Enqueue before starting the worker so all are waiting together.
  await queue.enqueue(task, { tag: 'low' }, { priority: 10 })
  await queue.enqueue(task, { tag: 'high' }, { priority: 1 })

  const worker = createWorker({ connection, tasks: [task], concurrency: 1 })
  await until(() => order.length === 2)
  expect(order[0]).toBe('high')

  await worker.close()
  await queue.close()
})

test('delayed job runs after its delay', async () => {
  const connection = tmpConn()
  const task = defineTask({ name: 'later', handler: () => 'done' })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task], maintenanceIntervalMs: 20 })

  const completed: unknown[] = []
  worker.on('completed', (_j, r) => completed.push(r))

  await queue.enqueue(task, {}, { delay: 80 })
  expect((await queue.getCounts('delayed')).delayed).toBe(1)
  await until(() => completed.length === 1)
  expect(completed[0]).toBe('done')

  await worker.close()
  await queue.close()
})
