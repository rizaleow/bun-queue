import { expect, test } from 'bun:test'
import type { QueueDriver } from '../driver/driver.ts'
import { systemClock } from '../shared/time.ts'
import { LockManager } from './lock-manager.ts'

/** Minimal driver stub exposing only extendLock with a programmable result. */
function stubDriver(extendLock: QueueDriver['extendLock']): QueueDriver {
  return { extendLock } as unknown as QueueDriver
}

test('renews the lock on an interval', async () => {
  const calls: number[] = []
  const driver = stubDriver(async (_id, _tok, lockedUntil) => {
    calls.push(lockedUntil)
    return true
  })
  const lm = new LockManager(driver, systemClock, { lockDuration: 50, lockRenewTime: 5 })
  const ctrl = lm.track('j', 'tok')

  await Bun.sleep(30) // ~6 renewals at 5ms
  lm.release('j')
  expect(calls.length).toBeGreaterThanOrEqual(2)
  expect(ctrl.signal.aborted).toBe(false)
})

test('aborts the controller when renewal fails (lock lost)', async () => {
  const driver = stubDriver(async () => false) // lock was reclaimed
  const lm = new LockManager(driver, systemClock, { lockDuration: 50, lockRenewTime: 5 })
  const ctrl = lm.track('j', 'tok')

  await Bun.sleep(20)
  expect(ctrl.signal.aborted).toBe(true)
})

test('release stops further renewals', async () => {
  let count = 0
  const driver = stubDriver(async () => {
    count++
    return true
  })
  const lm = new LockManager(driver, systemClock, { lockDuration: 50, lockRenewTime: 5 })
  lm.track('j', 'tok')
  await Bun.sleep(12)
  lm.release('j')
  const snapshot = count
  await Bun.sleep(20)
  expect(count).toBe(snapshot) // no more calls after release
})
