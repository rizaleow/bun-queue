/**
 * `@bun-queue/core` — public API barrel.
 *
 * The friendly `bun-queue` meta package re-exports everything here. The surface
 * grows as milestones land; M0 exposes the shared types and error taxonomy,
 * M1 adds defineTask/createQueue/createWorker/Job, M2 adds schedulers, etc.
 */

export type { SandboxOptions, Task, TaskContext, TaskHandler } from './api/define-task.ts'
// ── API layer ──────────────────────────────────────────────────────────────
export { defineTask } from './api/define-task.ts'
export { Job } from './api/job.ts'
export type { QueueOptions, ValidateMode } from './api/queue.ts'
export { createQueue, Queue } from './api/queue.ts'
export type { WorkerOptions } from './api/worker.ts'
export { createWorker, Worker } from './api/worker.ts'
export { bucketFor, totalCount } from './engine/metrics.ts'
export { TokenBucket } from './engine/rate-limiter.ts'
// Engine bits useful to embedders / tooling.
export { computeNextRun } from './engine/scheduler.ts'
export type { SerializedError } from './shared/errors.ts'
// Error taxonomy (handlers throw these to signal intent).
export {
  BunQueueError,
  ConnectionError,
  LockLostError,
  RateLimitError,
  UnrecoverableError,
  ValidationError,
  WaitingChildrenError,
} from './shared/errors.ts'
// Standard Schema helpers.
export type { InferInput, InferOutput, StandardSchemaV1 } from './shared/standard-schema.ts'
// Time / RNG injection points (useful for testing and advanced embedding).
export type { Clock } from './shared/time.ts'
export { systemClock } from './shared/time.ts'
// Public domain types.
export type {
  BackoffOptions,
  Connection,
  DeduplicationOptions,
  JobCounts,
  JobOptions,
  JobState,
  LogEntry,
  MetricSeries,
  Range,
  RateLimit,
  RepeatOptions,
  RetentionPolicy,
  SchedulerRecord,
  TimeRange,
} from './shared/types.ts'
