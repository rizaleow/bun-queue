/**
 * Option normalization. Merges per-call options over queue and task defaults,
 * and derives worker timing from a few knobs while enforcing the critical
 * lock-timing invariant.
 */
import type { JobOptions } from '../shared/types.ts'

/** Merge job options: task defaults ← queue defaults ← per-call (call wins). */
export function mergeJobOptions(
  taskDefaults: JobOptions | undefined,
  queueDefaults: JobOptions | undefined,
  call: JobOptions | undefined,
): JobOptions {
  return { ...taskDefaults, ...queueDefaults, ...call }
}

/** Available CPU parallelism, clamped to a sane worker concurrency default. */
export function defaultConcurrency(): number {
  const cpus =
    typeof navigator !== 'undefined' && navigator.hardwareConcurrency
      ? navigator.hardwareConcurrency
      : 4
  return Math.min(Math.max(cpus, 1), 16)
}

export interface WorkerConfigInput {
  concurrency?: number
  lockDuration?: number
  lockRenewTime?: number
  stalledInterval?: number
  maxStalledCount?: number
  prefetch?: number
  autorun?: boolean
}

export interface NormalizedWorkerConfig {
  concurrency: number
  lockDuration: number
  lockRenewTime: number
  stalledInterval: number
  maxStalledCount: number
  prefetch: number
  autorun: boolean
}

const DEFAULT_LOCK_DURATION = 30_000

/**
 * Normalize worker options, deriving timing defaults and asserting the
 * invariant that keeps a healthy worker from being mistaken for a stalled one:
 *
 *   lockRenewTime < lockDuration ≤ stalledInterval
 */
export function normalizeWorkerConfig(input: WorkerConfigInput): NormalizedWorkerConfig {
  const concurrency = input.concurrency ?? defaultConcurrency()
  const lockDuration = input.lockDuration ?? DEFAULT_LOCK_DURATION
  const lockRenewTime = input.lockRenewTime ?? Math.floor(lockDuration / 2)
  const stalledInterval = input.stalledInterval ?? lockDuration
  const maxStalledCount = input.maxStalledCount ?? 1
  const prefetch = input.prefetch ?? concurrency

  if (lockRenewTime >= lockDuration) {
    throw new Error(
      `lockRenewTime (${lockRenewTime}) must be < lockDuration (${lockDuration}); ` +
        'a healthy worker must renew before its lock can expire.',
    )
  }
  if (stalledInterval < lockDuration) {
    throw new Error(
      `stalledInterval (${stalledInterval}) must be ≥ lockDuration (${lockDuration}); ` +
        'otherwise active jobs are reclaimed before their locks expire.',
    )
  }
  if (concurrency < 1) throw new Error('concurrency must be ≥ 1')

  return {
    concurrency,
    lockDuration,
    lockRenewTime,
    stalledInterval,
    maxStalledCount,
    prefetch,
    autorun: input.autorun ?? true,
  }
}
