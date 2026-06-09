/**
 * SQLite-driver-specific behaviour not covered by the shared conformance suite:
 * pragmas on a real file, and the `durability: 'fast'` write buffer.
 */

import { Database } from 'bun:sqlite'
import { afterEach, expect, test } from 'bun:test'
import { rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { manualClock } from '../../shared/time.ts'
import { SqliteDriver } from './index.ts'
import { applyPragmas } from './pragmas.ts'

const tmpFiles: string[] = []
function tmpPath(name: string): string {
  const p = join(tmpdir(), `bq-${name}-${Bun.nanoseconds()}.sqlite`)
  tmpFiles.push(p)
  return p
}

afterEach(() => {
  for (const f of tmpFiles.splice(0)) {
    for (const suffix of ['', '-shm', '-wal']) {
      try {
        rmSync(f + suffix)
      } catch {
        // ignore missing
      }
    }
  }
})

test('applyPragmas enables WAL + NORMAL on a file db', () => {
  const path = tmpPath('pragmas')
  const db = new Database(path, { create: true })
  applyPragmas(db, { memory: false })
  const journal = db.query('PRAGMA journal_mode').get() as { journal_mode: string }
  const sync = db.query('PRAGMA synchronous').get() as { synchronous: number }
  expect(journal.journal_mode).toBe('wal')
  expect(sync.synchronous).toBe(1) // NORMAL
  db.close()
})

test('durable enqueue is visible immediately', async () => {
  const driver = new SqliteDriver({ path: ':memory:' }, manualClock(0))
  await driver.enqueue({
    id: 'j',
    queue: 'default',
    name: 't',
    data: {},
    opts: {},
    attemptsAllowed: 1,
    priority: 0,
    delayUntil: null,
    dedupKey: null,
    dedupUntil: null,
    parentId: null,
    parentQueue: null,
    createdAt: 0,
  })
  expect((await driver.getCounts()).waiting).toBe(1)
  await driver.close()
})

test('fast-path enqueues flush on close (no lost writes)', async () => {
  const path = tmpPath('fast-close')
  const clock = manualClock(0)
  const driver = new SqliteDriver({ path, durability: 'fast' }, clock)
  for (let i = 0; i < 10; i++) {
    await driver.enqueue({
      id: `j${i}`,
      queue: 'default',
      name: 't',
      data: {},
      opts: {},
      attemptsAllowed: 1,
      priority: 0,
      delayUntil: null,
      dedupKey: null,
      dedupUntil: null,
      parentId: null,
      parentQueue: null,
      createdAt: 0,
    })
  }
  await driver.close() // must flush synchronously

  // Re-open the same file and confirm all 10 survived.
  const reopened = new SqliteDriver({ path }, clock)
  expect((await reopened.getCounts()).waiting).toBe(10)
  await reopened.close()
})

test('fast-path enqueues flush at the size threshold', async () => {
  const path = tmpPath('fast-threshold')
  const clock = manualClock(0)
  const driver = new SqliteDriver({ path, durability: 'fast' }, clock)
  // Default flushMaxJobs is 1000; push past it and verify they land without close.
  for (let i = 0; i < 1000; i++) {
    await driver.enqueue({
      id: `j${i}`,
      queue: 'default',
      name: 't',
      data: {},
      opts: {},
      attemptsAllowed: 1,
      priority: 0,
      delayUntil: null,
      dedupKey: null,
      dedupUntil: null,
      parentId: null,
      parentQueue: null,
      createdAt: 0,
    })
  }
  expect((await driver.getCounts()).waiting).toBe(1000)
  await driver.close()
})
