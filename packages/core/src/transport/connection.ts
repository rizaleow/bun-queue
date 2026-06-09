/**
 * Connection resolution. Turns an optional {@link Connection} (or the
 * `BUN_QUEUE_URL` environment variable, or nothing at all) into a concrete,
 * normalized configuration. This module only resolves config — it never opens
 * a database or socket; the driver factory (transport/embedded) does that.
 */

import { ConnectionError } from '../shared/errors.ts'
import type { Connection } from '../shared/types.ts'

/** A fully-resolved, normalized connection ready for a driver factory. */
export type ResolvedConnection =
  | { driver: 'sqlite'; path: string; durability: 'durable' | 'fast' }
  | { driver: 'redis'; url: string; prefix: string }
  | { driver: 'remote'; url: string; token: string | undefined }

const DEFAULT_REDIS_URL = 'redis://localhost:6379'
const DEFAULT_PREFIX = 'bq'

/** Default on-disk location for the zero-config sqlite database for a queue. */
export function defaultSqlitePath(queueName: string): string {
  return `./.bun-queue/${queueName}.sqlite`
}

/**
 * Resolve a connection for `queueName`. Precedence:
 *   1. explicit `connection` argument
 *   2. `BUN_QUEUE_URL` environment variable
 *   3. zero-config sqlite at `./.bun-queue/<queue>.sqlite`
 */
export function resolveConnection(
  queueName: string,
  connection?: Connection,
  env: Record<string, string | undefined> = Bun.env,
): ResolvedConnection {
  if (connection) return normalize(connection, queueName)

  const url = env.BUN_QUEUE_URL
  if (url) return parseUrl(url, queueName)

  return { driver: 'sqlite', path: defaultSqlitePath(queueName), durability: 'durable' }
}

function normalize(connection: Connection, queueName: string): ResolvedConnection {
  switch (connection.driver) {
    case 'sqlite':
      return {
        driver: 'sqlite',
        path: connection.path ?? defaultSqlitePath(queueName),
        durability: connection.durability ?? 'durable',
      }
    case 'redis':
      return {
        driver: 'redis',
        url: connection.url ?? DEFAULT_REDIS_URL,
        prefix: connection.prefix ?? DEFAULT_PREFIX,
      }
    case 'remote':
      if (!connection.url) throw new ConnectionError('remote connection requires a url')
      return { driver: 'remote', url: connection.url, token: connection.token }
    default: {
      const exhaustive: never = connection
      throw new ConnectionError(`Unknown driver: ${JSON.stringify(exhaustive)}`)
    }
  }
}

/** Parse a connection string from `BUN_QUEUE_URL`. */
function parseUrl(url: string, queueName: string): ResolvedConnection {
  if (url.startsWith('redis://') || url.startsWith('rediss://')) {
    return { driver: 'redis', url, prefix: DEFAULT_PREFIX }
  }
  if (url.startsWith('sqlite://')) {
    const path = url.slice('sqlite://'.length) || defaultSqlitePath(queueName)
    return { driver: 'sqlite', path, durability: 'durable' }
  }
  if (url.startsWith('http://') || url.startsWith('https://')) {
    return { driver: 'remote', url, token: undefined }
  }
  throw new ConnectionError(
    `Cannot parse BUN_QUEUE_URL "${url}": expected redis://, sqlite://, or http(s)://`,
  )
}
