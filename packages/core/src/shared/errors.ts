/**
 * Error taxonomy. Each class signals a distinct intent to the engine — handlers
 * throw these to control retry/failure behaviour (see job-lifecycle spec §4).
 */

/** Base class for every error this library raises. */
export class BunQueueError extends Error {
  override name = 'BunQueueError'
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
  }
}

/** Payload failed Standard Schema validation. */
export class ValidationError extends BunQueueError {
  override name = 'ValidationError'
  /** The raw issues reported by the schema, if available. */
  readonly issues: ReadonlyArray<{ message: string; path?: ReadonlyArray<PropertyKey> }>
  constructor(
    message: string,
    issues: ReadonlyArray<{ message: string; path?: ReadonlyArray<PropertyKey> }> = [],
  ) {
    super(message)
    this.issues = issues
  }
}

/** Thrown by a handler to fail a job immediately with no further retries. */
export class UnrecoverableError extends BunQueueError {
  override name = 'UnrecoverableError'
}

/**
 * Thrown by a handler when it is being rate-limited downstream. The job is
 * re-queued without consuming an attempt; `retryAfterMs` optionally delays it.
 */
export class RateLimitError extends BunQueueError {
  override name = 'RateLimitError'
  readonly retryAfterMs: number | undefined
  constructor(retryAfterMs?: number) {
    super(retryAfterMs != null ? `Rate limited; retry after ${retryAfterMs}ms` : 'Rate limited')
    this.retryAfterMs = retryAfterMs
  }
}

/** Thrown by a parent handler to defer until its children complete (flows). */
export class WaitingChildrenError extends BunQueueError {
  override name = 'WaitingChildrenError'
}

/** A backend connection failed or could not be resolved. */
export class ConnectionError extends BunQueueError {
  override name = 'ConnectionError'
}

/** The lock on an active job expired mid-processing (worker too slow / stalled). */
export class LockLostError extends BunQueueError {
  override name = 'LockLostError'
  readonly jobId: string
  constructor(jobId: string) {
    super(`Lock lost for job ${jobId}`)
    this.jobId = jobId
  }
}

/** Shape of an error after it has been serialized for storage/transport. */
export interface SerializedError {
  name: string
  message: string
  stack: string[] | null
}

/** Convert an unknown thrown value into a storable {@link SerializedError}. */
export function serializeError(err: unknown): SerializedError {
  if (err instanceof Error) {
    return {
      name: err.name,
      message: err.message,
      stack: err.stack ? err.stack.split('\n').map((l) => l.trimEnd()) : null,
    }
  }
  return { name: 'Error', message: String(err), stack: null }
}
