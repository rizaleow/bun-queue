/**
 * Shared driver conformance suite — the parity proof.
 *
 * A single exported function, {@link runDriverConformance}, exercises the full
 * behavioural contract of {@link QueueDriver}. The SQLite driver runs it today;
 * the Redis and Remote drivers will run the *identical* suite later. Any
 * backend that passes is interchangeable.
 *
 * All time is injected via a ManualClock — tests advance the clock rather than
 * sleeping, so they are deterministic and fast.
 */
import { afterEach, beforeEach, describe, expect, test } from 'bun:test'
import { serializeError } from '../shared/errors.ts'
import type { ManualClock } from '../shared/time.ts'
import type { JobId, JobInsert, QueueDriver } from './driver.ts'

/** What a backend must provide to be conformance-tested. */
export interface ConformanceHarness {
  /** Build a fresh, isolated driver + the clock it reads from. */
  makeDriver(): Promise<{ driver: QueueDriver; clock: ManualClock }>
  /** Human label, e.g. "sqlite" or "redis". */
  label: string
}

let _seq = 0

/** Build a JobInsert with sensible defaults; override any field. */
function job(overrides: Partial<JobInsert> = {}): JobInsert {
  return {
    id: overrides.id ?? `job-${++_seq}`,
    queue: 'default',
    name: 'test-task',
    data: { x: 1 },
    opts: {},
    attemptsAllowed: 1,
    priority: 0,
    delayUntil: null,
    dedupKey: null,
    dedupUntil: null,
    parentId: null,
    parentQueue: null,
    createdAt: 0,
    ...overrides,
  }
}

export function runDriverConformance(harness: ConformanceHarness): void {
  describe(`QueueDriver conformance [${harness.label}]`, () => {
    let driver: QueueDriver
    let clock: ManualClock

    beforeEach(async () => {
      const made = await harness.makeDriver()
      driver = made.driver
      clock = made.clock
    })

    afterEach(async () => {
      await driver.close()
    })

    let tokenSeq = 0
    const reserveOpts = (over: Partial<Parameters<QueueDriver['reserve']>[0]> = {}) => ({
      worker: 'w1',
      token: `tok-${++tokenSeq}`,
      lockDuration: 30_000,
      now: clock.now(),
      names: null,
      ...over,
    })

    // ── enqueue ────────────────────────────────────────────────────────
    describe('enqueue', () => {
      test('plain job lands in waiting', async () => {
        const r = await driver.enqueue(job({ createdAt: clock.now() }))
        expect(r.state).toBe('waiting')
        expect(r.deduplicated).toBe(false)
        const rec = await driver.getJob(r.id)
        expect(rec?.state).toBe('waiting')
      })

      test('priority > 0 lands in prioritized', async () => {
        const r = await driver.enqueue(job({ priority: 5, createdAt: clock.now() }))
        expect(r.state).toBe('prioritized')
      })

      test('delay lands in delayed', async () => {
        const r = await driver.enqueue(
          job({ delayUntil: clock.now() + 1000, createdAt: clock.now() }),
        )
        expect(r.state).toBe('delayed')
      })

      test('bulk enqueue inserts all', async () => {
        const rs = await driver.enqueueBulk([job(), job(), job()])
        expect(rs).toHaveLength(3)
        const counts = await driver.getCounts()
        expect(counts.waiting).toBe(3)
      })

      test('seq is monotonic and reflects insertion order', async () => {
        const a = await driver.enqueue(job())
        const b = await driver.enqueue(job())
        const ra = await driver.getJob(a.id)
        const rb = await driver.getJob(b.id)
        expect(rb!.seq).toBeGreaterThan(ra!.seq)
      })
    })

    // ── dedup & idempotency ──────────────────────────────────────────────
    describe('deduplication', () => {
      test('ignore mode returns existing job, no new insert', async () => {
        const a = await driver.enqueue(job({ dedupKey: 'k1', dedupUntil: clock.now() + 10_000 }))
        const b = await driver.enqueue(job({ dedupKey: 'k1', dedupUntil: clock.now() + 10_000 }))
        expect(b.deduplicated).toBe(true)
        expect(b.id).toBe(a.id)
        expect((await driver.getCounts()).waiting).toBe(1)
      })

      test('idempotent jobId returns existing job', async () => {
        const a = await driver.enqueue(job({ id: 'fixed' }))
        const b = await driver.enqueue(job({ id: 'fixed' }))
        expect(b.id).toBe(a.id)
        expect(b.deduplicated).toBe(true)
        expect((await driver.getCounts()).waiting).toBe(1)
      })
    })

    // ── reserve ───────────────────────────────────────────────────────
    describe('reserve', () => {
      test('returns null when empty', async () => {
        expect(await driver.reserve(reserveOpts())).toBeNull()
      })

      test('reserves a waiting job, moves it to active with a lock', async () => {
        await driver.enqueue(job({ id: 'j1' }))
        const r = await driver.reserve(reserveOpts({ token: 'tokA' }))
        expect(r?.record.id).toBe('j1')
        expect(r?.record.state).toBe('active')
        expect(r?.token).toBe('tokA')
        expect(r?.record.attemptsMade).toBe(1)
        expect(r?.lockedUntil).toBe(clock.now() + 30_000)
      })

      test('FIFO within the same priority', async () => {
        await driver.enqueue(job({ id: 'a' }))
        await driver.enqueue(job({ id: 'b' }))
        await driver.enqueue(job({ id: 'c' }))
        const ids = [
          (await driver.reserve(reserveOpts()))?.record.id,
          (await driver.reserve(reserveOpts()))?.record.id,
          (await driver.reserve(reserveOpts()))?.record.id,
        ]
        expect(ids).toEqual(['a', 'b', 'c'])
      })

      test('higher priority (lower number) reserved first', async () => {
        await driver.enqueue(job({ id: 'low', priority: 10 }))
        await driver.enqueue(job({ id: 'high', priority: 1 }))
        const first = await driver.reserve(reserveOpts())
        expect(first?.record.id).toBe('high')
      })

      test('no double-reserve under concurrency', async () => {
        const N = 20
        await driver.enqueueBulk(Array.from({ length: N }, (_, i) => job({ id: `j${i}` })))
        const results = await Promise.all(
          Array.from({ length: N + 5 }, () => driver.reserve(reserveOpts())),
        )
        const ids = results.filter(Boolean).map((r) => r!.record.id)
        expect(ids).toHaveLength(N)
        expect(new Set(ids).size).toBe(N) // all distinct
      })

      test('paused queue reserves nothing', async () => {
        await driver.enqueue(job())
        await driver.pause()
        expect(await driver.reserve(reserveOpts())).toBeNull()
        await driver.resume()
        expect(await driver.reserve(reserveOpts())).not.toBeNull()
      })

      test('names filter restricts which tasks are reserved', async () => {
        await driver.enqueue(job({ id: 'e', name: 'email' }))
        await driver.enqueue(job({ id: 'r', name: 'report' }))
        const r = await driver.reserve(reserveOpts({ names: ['report'] }))
        expect(r?.record.id).toBe('r')
      })
    })

    // ── complete ─────────────────────────────────────────────────────
    describe('complete', () => {
      test('stores result and moves to completed', async () => {
        await driver.enqueue(job({ id: 'j' }))
        const r = await driver.reserve(reserveOpts({ token: 't' }))
        await driver.complete({
          id: 'j',
          token: r!.token,
          result: { ok: true },
          now: clock.now(),
          removeOnComplete: undefined,
        })
        const rec = await driver.getJob('j')
        expect(rec?.state).toBe('completed')
        expect(rec?.returnValue).toEqual({ ok: true })
        expect(rec?.finishedOn).toBe(clock.now())
      })

      test('removeOnComplete:true deletes the job', async () => {
        await driver.enqueue(job({ id: 'j' }))
        const r = await driver.reserve(reserveOpts({ token: 't' }))
        await driver.complete({
          id: 'j',
          token: r!.token,
          result: 1,
          now: clock.now(),
          removeOnComplete: true,
        })
        expect(await driver.getJob('j')).toBeNull()
      })

      test('removeOnComplete:count keeps only the newest N', async () => {
        for (const id of ['a', 'b', 'c']) {
          await driver.enqueue(job({ id }))
          const r = await driver.reserve(reserveOpts())
          await driver.complete({
            id: r!.record.id,
            token: r!.token,
            result: 1,
            now: clock.advance(1),
            removeOnComplete: 2,
          })
        }
        const completed = await driver.getCounts(['completed'])
        expect(completed.completed).toBe(2)
      })

      test('stale token is rejected', async () => {
        await driver.enqueue(job({ id: 'j' }))
        await driver.reserve(reserveOpts({ token: 'real' }))
        await expect(
          driver.complete({
            id: 'j',
            token: 'wrong',
            result: 1,
            now: clock.now(),
            removeOnComplete: undefined,
          }),
        ).rejects.toThrow()
      })
    })

    // ── fail ───────────────────────────────────────────────────────────
    describe('fail', () => {
      test('with retry delay → delayed', async () => {
        await driver.enqueue(job({ id: 'j', attemptsAllowed: 3 }))
        const r = await driver.reserve(reserveOpts({ token: 't' }))
        const out = await driver.fail({
          id: 'j',
          token: r!.token,
          error: serializeError(new Error('boom')),
          now: clock.now(),
          retryDelayUntil: clock.now() + 5000,
          removeOnFail: undefined,
          deadLetter: undefined,
        })
        expect(out.state).toBe('delayed')
        expect((await driver.getJob('j'))?.state).toBe('delayed')
      })

      test('exhausted → failed, stores reason', async () => {
        await driver.enqueue(job({ id: 'j' }))
        const r = await driver.reserve(reserveOpts({ token: 't' }))
        const out = await driver.fail({
          id: 'j',
          token: r!.token,
          error: serializeError(new Error('nope')),
          now: clock.now(),
          retryDelayUntil: null,
          removeOnFail: undefined,
          deadLetter: undefined,
        })
        expect(out.state).toBe('failed')
        const rec = await driver.getJob('j')
        expect(rec?.state).toBe('failed')
        expect(rec?.failedReason).toBe('nope')
      })

      test('restoreAttempt re-queues without consuming an attempt', async () => {
        await driver.enqueue(job({ id: 'j', attemptsAllowed: 3 }))
        const r = await driver.reserve(reserveOpts({ token: 't' }))
        expect(r?.record.attemptsMade).toBe(1)
        const out = await driver.fail({
          id: 'j',
          token: r!.token,
          error: serializeError(new Error('rate')),
          now: clock.now(),
          retryDelayUntil: clock.now() + 1000,
          removeOnFail: undefined,
          deadLetter: undefined,
          restoreAttempt: true,
        })
        expect(out.state).toBe('delayed')
        const rec = await driver.getJob('j')
        expect(rec?.attemptsMade).toBe(0) // attempt was given back
        expect(rec?.failedReason).toBeNull() // no failure recorded
      })

      test('deadLetter routes terminal failure to dead', async () => {
        await driver.enqueue(job({ id: 'j' }))
        const r = await driver.reserve(reserveOpts({ token: 't' }))
        const out = await driver.fail({
          id: 'j',
          token: r!.token,
          error: serializeError(new Error('x')),
          now: clock.now(),
          retryDelayUntil: null,
          removeOnFail: undefined,
          deadLetter: true,
        })
        expect(out.state).toBe('dead')
        expect((await driver.getJob('j'))?.state).toBe('dead')
      })
    })

    // ── locks ──────────────────────────────────────────────────────────
    describe('extendLock', () => {
      test('token-checked renewal', async () => {
        await driver.enqueue(job({ id: 'j' }))
        const r = await driver.reserve(reserveOpts({ token: 't' }))
        expect(await driver.extendLock('j', 't', clock.now() + 60_000)).toBe(true)
        expect((await driver.getJob('j'))?.lockedUntil).toBe(clock.now() + 60_000)
        expect(await driver.extendLock('j', 'wrong', clock.now() + 99_000)).toBe(false)
      })
    })

    // ── delayed promotion ───────────────────────────────────────────────
    describe('promoteDelayed', () => {
      test('promotes due delayed jobs to runnable', async () => {
        await driver.enqueue(job({ id: 'soon', delayUntil: clock.now() + 1000 }))
        await driver.enqueue(job({ id: 'later', delayUntil: clock.now() + 100_000 }))
        clock.advance(1000)
        const n = await driver.promoteDelayed(clock.now(), 100)
        expect(n).toBe(1)
        expect((await driver.getJob('soon'))?.state).toBe('waiting')
        expect((await driver.getJob('later'))?.state).toBe('delayed')
      })

      test('promoted priority job becomes prioritized', async () => {
        await driver.enqueue(job({ id: 'p', priority: 3, delayUntil: clock.now() + 10 }))
        clock.advance(10)
        await driver.promoteDelayed(clock.now(), 100)
        expect((await driver.getJob('p'))?.state).toBe('prioritized')
      })
    })

    // ── stalled recovery ─────────────────────────────────────────────────
    describe('recoverStalled', () => {
      test('expired-lock active job recovered to waiting, stalledCount++', async () => {
        await driver.enqueue(job({ id: 'j' }))
        await driver.reserve(reserveOpts({ token: 't', lockDuration: 1000 }))
        clock.advance(2000)
        const out = await driver.recoverStalled({ now: clock.now(), maxStalledCount: 1, limit: 10 })
        expect(out).toEqual([{ id: 'j', state: 'waiting' }])
        expect((await driver.getJob('j'))?.stalledCount).toBe(1)
      })

      test('over maxStalledCount → failed', async () => {
        await driver.enqueue(job({ id: 'j' }))
        await driver.reserve(reserveOpts({ token: 't1', lockDuration: 1000 }))
        clock.advance(2000)
        await driver.recoverStalled({ now: clock.now(), maxStalledCount: 1, limit: 10 })
        // second stall exceeds the cap
        await driver.reserve(reserveOpts({ token: 't2', lockDuration: 1000, now: clock.now() }))
        clock.advance(2000)
        const out = await driver.recoverStalled({ now: clock.now(), maxStalledCount: 1, limit: 10 })
        expect(out[0]?.state).toBe('failed')
      })
    })

    // ── single-job control ───────────────────────────────────────────────
    describe('single-job control', () => {
      test('removeJob deletes', async () => {
        const r = await driver.enqueue(job())
        expect(await driver.removeJob(r.id)).toBe(true)
        expect(await driver.getJob(r.id)).toBeNull()
      })

      test('retryJob moves failed → waiting', async () => {
        await driver.enqueue(job({ id: 'j' }))
        const r = await driver.reserve(reserveOpts({ token: 't' }))
        await driver.fail({
          id: 'j',
          token: r!.token,
          error: serializeError(new Error('x')),
          now: clock.now(),
          retryDelayUntil: null,
          removeOnFail: undefined,
          deadLetter: undefined,
        })
        expect(await driver.retryJob('j', clock.now())).toBe(true)
        expect((await driver.getJob('j'))?.state).toBe('waiting')
      })

      test('promoteJob moves delayed → waiting', async () => {
        await driver.enqueue(job({ id: 'j', delayUntil: clock.now() + 100_000 }))
        expect(await driver.promoteJob('j')).toBe(true)
        expect((await driver.getJob('j'))?.state).toBe('waiting')
      })

      test('updateProgress and appendLog persist', async () => {
        await driver.enqueue(job({ id: 'j' }))
        await driver.updateProgress('j', 50)
        await driver.appendLog('j', 'step 1', clock.now())
        await driver.appendLog('j', 'step 2', clock.now() + 1)
        expect((await driver.getJob('j'))?.progress).toBe(50)
        const logs = await driver.getJobLogs('j', { start: 0, end: 10 })
        expect(logs.map((l) => l.message)).toEqual(['step 1', 'step 2'])
      })

      test('changePriority and changeDelay', async () => {
        await driver.enqueue(job({ id: 'j' }))
        await driver.changePriority('j', 7)
        expect((await driver.getJob('j'))?.priority).toBe(7)
        await driver.changeDelay('j', clock.now() + 5000)
        expect((await driver.getJob('j'))?.state).toBe('delayed')
      })
    })

    // ── introspection ───────────────────────────────────────────────────
    describe('introspection', () => {
      test('getCounts reflects states', async () => {
        await driver.enqueue(job())
        await driver.enqueue(job({ priority: 1 }))
        await driver.enqueue(job({ delayUntil: clock.now() + 1000 }))
        const c = await driver.getCounts()
        expect(c.waiting).toBe(1)
        expect(c.prioritized).toBe(1)
        expect(c.delayed).toBe(1)
      })

      test('getJobs returns a page for a state', async () => {
        await driver.enqueueBulk([job({ id: 'a' }), job({ id: 'b' }), job({ id: 'c' })])
        const page = await driver.getJobs('waiting', { start: 0, end: 2 })
        expect(page).toHaveLength(2)
      })
    })

    // ── maintenance ─────────────────────────────────────────────────────
    describe('maintenance', () => {
      test('clean removes finished jobs older than age', async () => {
        await driver.enqueue(job({ id: 'j' }))
        const r = await driver.reserve(reserveOpts({ token: 't' }))
        await driver.complete({
          id: 'j',
          token: r!.token,
          result: 1,
          now: clock.now(),
          removeOnComplete: undefined,
        })
        clock.advance(10_000)
        const removed = await driver.clean('completed', 5000, clock.now(), 100)
        expect(removed).toContain('j')
        expect(await driver.getJob('j')).toBeNull()
      })

      test('obliterate empties everything', async () => {
        await driver.enqueueBulk([job(), job()])
        await driver.obliterate()
        expect((await driver.getCounts()).waiting).toBe(0)
      })

      test('drain removes waiting and delayed only', async () => {
        await driver.enqueue(job({ id: 'w' }))
        await driver.enqueue(job({ id: 'd', delayUntil: clock.now() + 9999 }))
        await driver.enqueue(job({ id: 'done' }))
        const r = await driver.reserve(reserveOpts({ token: 't' }))
        await driver.complete({
          id: r!.record.id,
          token: r!.token,
          result: 1,
          now: clock.now(),
          removeOnComplete: undefined,
        })
        await driver.drain()
        const c = await driver.getCounts()
        expect(c.waiting).toBe(0)
        expect(c.delayed).toBe(0)
        expect(c.completed).toBe(1)
      })
    })

    // ── schedulers ───────────────────────────────────────────────────────
    describe('schedulers', () => {
      test('upsert, list, advance, remove', async () => {
        await driver.upsertScheduler({
          id: 's1',
          name: 'task',
          data: {},
          repeat: { every: 1000 },
          opts: {},
          nextRun: clock.now() + 1000,
        })
        expect(await driver.getSchedulers()).toHaveLength(1)

        clock.advance(1000)
        const due = await driver.dueSchedulers(clock.now(), 10)
        expect(due[0]?.id).toBe('s1')

        await driver.advanceScheduler('s1', clock.now() + 1000, true)
        expect(await driver.dueSchedulers(clock.now(), 10)).toHaveLength(0)
        expect((await driver.getSchedulers())[0]?.count).toBe(1)

        await driver.removeScheduler('s1')
        expect(await driver.getSchedulers()).toHaveLength(0)
      })

      test('upsert is idempotent by id', async () => {
        const ins = { id: 's', name: 't', data: {}, repeat: { every: 1 }, opts: {}, nextRun: 1 }
        await driver.upsertScheduler(ins)
        await driver.upsertScheduler({ ...ins, nextRun: 99 })
        const all = await driver.getSchedulers()
        expect(all).toHaveLength(1)
        expect(all[0]?.nextRun).toBe(99)
      })
    })

    // ── rate limit & global concurrency ─────────────────────────────────
    describe('rate limit & global concurrency', () => {
      test('rate limit blocks reserve once max reached in window', async () => {
        await driver.setRateLimit({ max: 2, duration: 1000 })
        await driver.enqueueBulk([job({ id: 'a' }), job({ id: 'b' }), job({ id: 'c' })])
        expect(await driver.reserve(reserveOpts())).not.toBeNull()
        expect(await driver.reserve(reserveOpts())).not.toBeNull()
        expect(await driver.reserve(reserveOpts())).toBeNull() // limited
        clock.advance(1000)
        expect(await driver.reserve(reserveOpts({ now: clock.now() }))).not.toBeNull()
      })

      test('global concurrency caps active jobs', async () => {
        await driver.setGlobalConcurrency(1)
        await driver.enqueueBulk([job({ id: 'a' }), job({ id: 'b' })])
        expect(await driver.reserve(reserveOpts())).not.toBeNull()
        expect(await driver.reserve(reserveOpts())).toBeNull() // at cap
      })
    })

    // ── metrics ──────────────────────────────────────────────────────────
    describe('metrics', () => {
      test('completed metrics accumulate per bucket', async () => {
        await driver.enqueue(job({ id: 'j' }))
        const r = await driver.reserve(reserveOpts({ token: 't' }))
        await driver.complete({
          id: 'j',
          token: r!.token,
          result: 1,
          now: clock.now(),
          removeOnComplete: undefined,
        })
        const series = await driver.getMetrics('completed', {
          start: clock.now() - 60_000,
          end: clock.now() + 60_000,
        })
        const total = series.points.reduce((s, [, c]) => s + c, 0)
        expect(total).toBe(1)
      })
    })

    // ── events / wakeup ───────────────────────────────────────────────────
    describe('signaling', () => {
      test('wakeup subscribers are notified on enqueue', async () => {
        let woke = 0
        const unsub = driver.subscribe('wakeup', () => woke++)
        await driver.enqueue(job())
        expect(woke).toBeGreaterThan(0)
        unsub()
      })
    })
  })
}

export type { JobId, JobInsert }
