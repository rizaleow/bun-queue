/**
 * A tiny, fully-typed event emitter. Avoids a dependency on Node's `events` and
 * keeps payload types checked at call sites. Used for worker events and the
 * in-process wakeup bus.
 *
 * `EventMap` maps each event name to its listener signature.
 */
export type Listener = (...args: any[]) => void

export class TypedEmitter<EventMap extends Record<keyof EventMap, Listener>> {
  private readonly listeners = new Map<keyof EventMap, Set<Listener>>()

  on<E extends keyof EventMap>(event: E, fn: EventMap[E]): this {
    let set = this.listeners.get(event)
    if (!set) {
      set = new Set()
      this.listeners.set(event, set)
    }
    set.add(fn)
    return this
  }

  off<E extends keyof EventMap>(event: E, fn: EventMap[E]): this {
    this.listeners.get(event)?.delete(fn)
    return this
  }

  once<E extends keyof EventMap>(event: E, fn: EventMap[E]): this {
    const wrapper = ((...args: unknown[]) => {
      this.off(event, wrapper as EventMap[E])
      ;(fn as Listener)(...args)
    }) as EventMap[E]
    return this.on(event, wrapper)
  }

  emit<E extends keyof EventMap>(event: E, ...args: Parameters<EventMap[E]>): boolean {
    const set = this.listeners.get(event)
    if (!set || set.size === 0) return false
    // Copy so listeners that remove themselves mid-emit don't corrupt iteration.
    for (const fn of [...set]) fn(...args)
    return true
  }

  /** Remove all listeners for an event, or all events if none given. */
  removeAll(event?: keyof EventMap): this {
    if (event === undefined) this.listeners.clear()
    else this.listeners.delete(event)
    return this
  }

  listenerCount(event: keyof EventMap): number {
    return this.listeners.get(event)?.size ?? 0
  }
}
