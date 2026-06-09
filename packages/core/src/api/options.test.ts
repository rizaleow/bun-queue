import { expect, test } from 'bun:test'
import { defaultConcurrency, mergeJobOptions, normalizeWorkerConfig } from './options.ts'

test('mergeJobOptions: call wins over queue wins over task', () => {
  const merged = mergeJobOptions({ attempts: 1, priority: 9 }, { attempts: 3 }, { priority: 0 })
  expect(merged).toEqual({ attempts: 3, priority: 0 })
})

test('defaultConcurrency is clamped to [1, 16]', () => {
  const c = defaultConcurrency()
  expect(c).toBeGreaterThanOrEqual(1)
  expect(c).toBeLessThanOrEqual(16)
})

test('derives lockRenewTime and stalledInterval', () => {
  const cfg = normalizeWorkerConfig({ lockDuration: 30_000 })
  expect(cfg.lockRenewTime).toBe(15_000)
  expect(cfg.stalledInterval).toBe(30_000)
})

test('prefetch defaults to concurrency', () => {
  const cfg = normalizeWorkerConfig({ concurrency: 8, lockDuration: 10_000 })
  expect(cfg.prefetch).toBe(8)
})

test('rejects lockRenewTime >= lockDuration', () => {
  expect(() => normalizeWorkerConfig({ lockDuration: 1000, lockRenewTime: 1000 })).toThrow(
    /lockRenewTime/,
  )
})

test('rejects stalledInterval < lockDuration', () => {
  expect(() => normalizeWorkerConfig({ lockDuration: 30_000, stalledInterval: 10_000 })).toThrow(
    /stalledInterval/,
  )
})

test('rejects concurrency < 1', () => {
  expect(() => normalizeWorkerConfig({ concurrency: 0 })).toThrow(/concurrency/)
})
