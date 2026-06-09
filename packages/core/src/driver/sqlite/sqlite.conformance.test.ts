/**
 * Runs the shared driver conformance suite against the SQLite driver. When the
 * Redis driver lands (M3) it re-uses this exact suite via the same harness.
 */

import { manualClock } from '../../shared/time.ts'
import { runDriverConformance } from '../conformance.ts'
import { SqliteDriver } from './index.ts'

runDriverConformance({
  label: 'sqlite',
  async makeDriver() {
    const clock = manualClock(0)
    // Each test gets a private in-memory database.
    const driver = new SqliteDriver({ path: ':memory:' }, clock)
    return { driver, clock }
  },
})
