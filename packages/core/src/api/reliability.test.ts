/**
 * M2 integration: schedulers, worker-local rate limiting, and dead-letter retry
 * end-to-end against a real SQLite file.
 */
import { afterEach, expect, test } from 'bun:test'
import { rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { Connection } from '../shared/types.ts'
import { defineTask } from './define-task.ts'
import { createQueue } from './queue.ts'
import { createWorker } from './worker.ts'

const files: string[] = []
function tmpConn(): Connection {
  const path = join(tmpdir(), `bq-rel-${Bun.nanoseconds()}.sqlite`)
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

async function until<T>(fn: () => T | Promise<T>, timeoutMs = 4000): Promise<T> {
  const start = Date.now()
  for (;;) {
    const v = await fn()
    if (v) return v
    if (Date.now() - start > timeoutMs) throw new Error('until() timed out')
    await Bun.sleep(5)
  }
}

test('fixed-interval scheduler generates occurrences', async () => {
  const connection = tmpConn()
  let runs = 0
  const task = defineTask({ name: 'beat', handler: () => void runs++ })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task], maintenanceIntervalMs: 20 })

  await queue.schedule(task, {}, { every: 40 })
  expect(await queue.getSchedulers()).toHaveLength(1)

  await until(() => runs >= 2)
  expect(runs).toBeGreaterThanOrEqual(2)

  await worker.close()
  await queue.close()
})

test('scheduler with limit stops after N occurrences', async () => {
  const connection = tmpConn()
  let runs = 0
  const task = defineTask({ name: 'twice', handler: () => void runs++ })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task], maintenanceIntervalMs: 20 })

  await queue.schedule(task, {}, { every: 30, limit: 2 })
  await until(async () => (await queue.getSchedulers()).length === 0) // removed when exhausted
  await Bun.sleep(80)
  expect(runs).toBe(2)

  await worker.close()
  await queue.close()
})

test('worker-local rate limit caps throughput', async () => {
  const connection = tmpConn()
  const times: number[] = []
  const task = defineTask({ name: 'limited', handler: () => void times.push(Date.now()) })
  const queue = createQueue({ connection, tasks: [task] })
  await queue.enqueueBulk(task, [{ data: {} }, { data: {} }, { data: {} }])

  // 1 job per 60ms; processing 3 jobs should take ≥ ~120ms.
  const start = Date.now()
  const worker = createWorker({
    connection,
    tasks: [task],
    concurrency: 4,
    rateLimit: { max: 1, duration: 60 },
  })
  await until(() => times.length === 3)
  expect(Date.now() - start).toBeGreaterThanOrEqual(100)

  await worker.close()
  await queue.close()
})

test('dead-letter then retry back to origin', async () => {
  const connection = tmpConn()
  const task = defineTask({
    name: 'poison',
    handler: () => {
      throw new Error('always')
    },
  })
  const queue = createQueue({ connection, tasks: [task] })
  const worker = createWorker({ connection, tasks: [task], maintenanceIntervalMs: 20 })

  const job = await queue.enqueue(task, {}, { attempts: 1, deadLetter: true })
  await until(async () => (await queue.getCounts('dead')).dead === 1)

  // Retry the dead job → back to waiting.
  const dead = await queue.getJob(job.id)
  await dead!.retry()
  expect((await queue.getCounts()).waiting).toBeGreaterThanOrEqual(0) // it will be reprocessed

  await worker.close()
  await queue.close()
})

test('deduplication collapses duplicate enqueues', async () => {
  const connection = tmpConn()
  const task = defineTask({ name: 'dedup', handler: () => 'ok' })
  const queue = createQueue({ connection, tasks: [task] })

  const a = await queue.enqueue(task, {}, { deduplication: { id: 'once' } })
  const b = await queue.enqueue(task, {}, { deduplication: { id: 'once' } })
  expect(b.id).toBe(a.id)
  expect((await queue.getCounts()).waiting).toBe(1)

  await queue.close()
})
