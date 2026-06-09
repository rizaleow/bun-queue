/**
 * Typed task definitions. A {@link Task} pairs a name with a handler and an
 * optional Standard Schema for its input. Tasks are the unit registered with
 * queues and workers — the registry maps a job's name back to its task.
 */

import type { InferOutput, StandardSchemaV1 } from '../shared/standard-schema.ts'
import type { JobOptions } from '../shared/types.ts'
import type { Job } from './job.ts'

/** Per-task sandbox configuration (sandboxing itself lands in M7). */
export interface SandboxOptions {
  pool?: number
  timeout?: number
  module?: string
}

/** Context passed to a handler alongside the job. */
export interface TaskContext {
  /** Aborted if the job's lock is lost mid-processing. */
  readonly signal: AbortSignal
  /** Shortcut for `job.updateProgress`. */
  updateProgress(progress: number | object): Promise<void>
  /** Shortcut for `job.log`. */
  log(message: string): Promise<void>
}

/** A handler: receives the typed job and context, returns its result. */
export type TaskHandler<I, R> = (job: Job<I, R>, ctx: TaskContext) => Promise<R> | R

/** A registered task. The `__types` brand carries I/R for typed enqueue.
 *
 * `handler` is declared as a method (not a function-typed property) on purpose:
 * method parameters are checked bivariantly, so a `Task<X, never>` (from a
 * throw-only handler) is still assignable to `Task<any, any>` in registries.
 */
export interface Task<I = unknown, R = unknown> {
  readonly name: string
  readonly input?: StandardSchemaV1<unknown, I>
  handler(job: Job<I, R>, ctx: TaskContext): Promise<R> | R
  readonly defaultJobOptions?: JobOptions
  readonly concurrency?: number
  readonly sandbox?: boolean | SandboxOptions
  /** Phantom field for type inference only; never present at runtime. */
  readonly __types?: { input: I; result: R }
}

interface TaskDefWithSchema<S extends StandardSchemaV1, R> {
  name: string
  input: S
  handler: TaskHandler<InferOutput<S>, R>
  defaultJobOptions?: JobOptions
  concurrency?: number
  sandbox?: boolean | SandboxOptions
}

interface TaskDefNoSchema<I, R> {
  name: string
  input?: undefined
  handler: TaskHandler<I, R>
  defaultJobOptions?: JobOptions
  concurrency?: number
  sandbox?: boolean | SandboxOptions
}

/** Define a task whose input type is inferred from its Standard Schema. */
export function defineTask<S extends StandardSchemaV1, R = unknown>(
  def: TaskDefWithSchema<S, R>,
): Task<InferOutput<S>, R>
/** Define a task with explicit (or default `unknown`) input/result types. */
export function defineTask<I = unknown, R = unknown>(def: TaskDefNoSchema<I, R>): Task<I, R>
export function defineTask(def: {
  name: string
  input?: StandardSchemaV1
  handler: TaskHandler<unknown, unknown>
  defaultJobOptions?: JobOptions
  concurrency?: number
  sandbox?: boolean | SandboxOptions
}): Task<unknown, unknown> {
  return {
    name: def.name,
    input: def.input,
    handler: def.handler,
    defaultJobOptions: def.defaultJobOptions,
    concurrency: def.concurrency,
    sandbox: def.sandbox,
  }
}
