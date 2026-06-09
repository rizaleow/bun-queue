/**
 * Embedded transport: the driver factory for in-process use.
 *
 * Drivers are shared and ref-counted per resolved connection so that a queue
 * and a worker created against the same database in one process use a single
 * connection (SQLite is single-writer) and a single in-process wakeup bus
 * (so enqueues wake the worker immediately). Releasing the last reference
 * closes the underlying driver.
 */
import type { QueueDriver } from '../driver/driver.ts'
import { RedisDriver } from '../driver/redis/index.ts'
import { SqliteDriver } from '../driver/sqlite/index.ts'
import { ConnectionError } from '../shared/errors.ts'
import type { Clock } from '../shared/time.ts'
import type { ResolvedConnection } from './connection.ts'

interface Entry {
  driver: QueueDriver
  refs: number
}

const shared = new Map<string, Entry>()

/** A handle to a (possibly shared) driver; call `release()` when done. */
export interface DriverHandle {
  driver: QueueDriver
  release(): Promise<void>
}

function key(conn: ResolvedConnection, queueName: string): string | null {
  if (conn.driver === 'sqlite') {
    // :memory: databases are private to a single Database handle; never share.
    return conn.path === ':memory:' ? null : `sqlite:${conn.path}`
  }
  // One driver per queue: include the queue name so distinct queues sharing a
  // Redis URL + prefix don't collapse onto the same (queue-scoped) driver.
  if (conn.driver === 'redis') return `redis:${conn.url}:${conn.prefix}:${queueName}`
  return `remote:${conn.url}:${queueName}`
}

/** Acquire a driver for `conn`, sharing an existing one when possible. */
export function acquireDriver(
  conn: ResolvedConnection,
  clock: Clock,
  queueName: string,
): DriverHandle {
  const k = key(conn, queueName)
  if (k) {
    const existing = shared.get(k)
    if (existing) {
      existing.refs++
      return makeHandle(existing.driver, k)
    }
  }

  const driver = instantiate(conn, clock, queueName)
  if (k) {
    shared.set(k, { driver, refs: 1 })
    return makeHandle(driver, k)
  }
  // Unshared (e.g. :memory:) — caller owns it outright.
  return {
    driver,
    release: () => driver.close(),
  }
}

function makeHandle(driver: QueueDriver, k: string): DriverHandle {
  let released = false
  return {
    driver,
    async release() {
      if (released) return
      released = true
      const entry = shared.get(k)
      if (!entry) return
      entry.refs--
      if (entry.refs <= 0) {
        shared.delete(k)
        await entry.driver.close()
      }
    },
  }
}

function instantiate(conn: ResolvedConnection, clock: Clock, queueName: string): QueueDriver {
  switch (conn.driver) {
    case 'sqlite':
      return new SqliteDriver(
        { path: conn.path, queue: queueName, durability: conn.durability },
        clock,
      )
    case 'redis':
      return new RedisDriver({ url: conn.url, prefix: conn.prefix, queue: queueName }, clock)
    case 'remote':
      throw new ConnectionError('The Remote driver is not implemented yet (planned for M5).')
    default: {
      const exhaustive: never = conn
      throw new ConnectionError(`Unknown driver: ${JSON.stringify(exhaustive)}`)
    }
  }
}
