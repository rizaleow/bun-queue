/**
 * Runs the *identical* shared conformance suite against the Redis driver — the
 * parity proof. Uses Redis logical DB 15 with a unique prefix per test, and
 * flushes that DB afterwards so a developer's default DB is never touched.
 *
 * Requires a reachable Redis (e.g. `brew services start redis`). Set
 * BUN_QUEUE_TEST_REDIS to override the URL.
 */
import { afterAll } from 'bun:test'
import { RedisClient } from 'bun'
import { manualClock } from '../../shared/time.ts'
import { runDriverConformance } from '../conformance.ts'
import { RedisDriver } from './index.ts'

const URL = Bun.env.BUN_QUEUE_TEST_REDIS ?? 'redis://localhost:6379/15'

let prefixCounter = 0

runDriverConformance({
  label: 'redis',
  async makeDriver() {
    const clock = manualClock(0)
    const prefix = `bqtest-${++prefixCounter}`
    const driver = new RedisDriver({ url: URL, prefix, queue: 'default' }, clock)
    await driver.obliterate() // start from a clean slate
    return { driver, clock }
  },
})

afterAll(async () => {
  const client = new RedisClient(URL)
  await client.send('FLUSHDB', [])
  client.close()
})
