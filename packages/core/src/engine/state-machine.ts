/**
 * The job state machine. This is the single source of truth for which
 * transitions are legal; drivers must never produce a transition this table
 * rejects, and the conformance suite asserts as much.
 *
 * Pure and backend-agnostic — no I/O, no clock.
 */
import type { JobState } from '../shared/types.ts'

/** States from which no further transition is allowed. */
const TERMINAL: ReadonlySet<JobState> = new Set<JobState>(['completed'])

/** Legal transitions: from-state → set of allowed to-states. */
const TRANSITIONS: Readonly<Record<JobState, ReadonlySet<JobState>>> = {
  // Freshly enqueued, immediately runnable.
  waiting: new Set<JobState>(['active', 'delayed', 'prioritized', 'completed', 'failed', 'dead']),
  // Enqueued with priority > 0; reserved like waiting.
  prioritized: new Set<JobState>(['active', 'delayed', 'waiting', 'completed', 'failed', 'dead']),
  // Deferred; promoted to waiting/prioritized when due.
  delayed: new Set<JobState>(['waiting', 'prioritized', 'active', 'completed', 'failed', 'dead']),
  // Reserved by a worker.
  active: new Set<JobState>(['completed', 'failed', 'delayed', 'waiting', 'dead']),
  // Parent awaiting children (flows); becomes runnable when the last child finishes.
  'waiting-children': new Set<JobState>(['waiting', 'prioritized', 'failed', 'dead']),
  // Terminal-ish: may be retried (→ waiting) or dead-lettered.
  failed: new Set<JobState>(['waiting', 'delayed', 'dead']),
  // Dead-letter: may be retried back to origin.
  dead: new Set<JobState>(['waiting', 'delayed']),
  // Fully terminal.
  completed: new Set<JobState>([]),
}

/** Is `to` a legal next state from `from`? (Identity transitions are illegal.) */
export function canTransition(from: JobState, to: JobState): boolean {
  if (from === to) return false
  return TRANSITIONS[from]?.has(to) ?? false
}

/** True if no further transition is allowed from this state. */
export function isTerminal(state: JobState): boolean {
  return TERMINAL.has(state)
}

/** Throw unless `from → to` is a legal transition. */
export function assertTransition(from: JobState, to: JobState): void {
  if (!canTransition(from, to)) {
    throw new Error(`Illegal job state transition: ${from} → ${to}`)
  }
}
