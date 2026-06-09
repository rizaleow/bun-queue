/**
 * Dead-letter routing helper. Decides whether a terminally-failed job should be
 * dead-lettered (kept for inspection / manual retry) rather than marked
 * `failed`. The driver performs the actual routing in `fail()`.
 */
import type { JobOptions } from '../shared/types.ts'

/** Normalize the `deadLetter` option, or `undefined` if not dead-lettering. */
export function resolveDeadLetter(opts: JobOptions): boolean | { queue: string } | undefined {
  const dl = opts.deadLetter
  if (dl == null || dl === false) return undefined
  return dl
}
