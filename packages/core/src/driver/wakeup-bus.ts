/**
 * In-process wakeup + event bus, shared by drivers.
 *
 * Notifies same-process subscribers (workers waiting to reserve, `QueueEvents`
 * listeners) synchronously via a plain emitter. The SQLite driver relies on this
 * alone; the Redis driver layers cross-process pub/sub on top for multi-machine
 * wakeups, while still using this bus for local, synchronous notification.
 */
import { TypedEmitter } from '../shared/emitter.ts'
import type { DriverMessage, QueueEventPayload, Unsubscribe } from './driver.ts'

interface BusEvents {
  wakeup: () => void
  events: (ev: QueueEventPayload) => void
}

export class WakeupBus {
  private readonly emitter = new TypedEmitter<BusEvents>()

  wakeup(): void {
    this.emitter.emit('wakeup')
  }

  publish(ev: QueueEventPayload): void {
    this.emitter.emit('events', ev)
  }

  subscribe(channel: 'wakeup' | 'events', cb: (msg: DriverMessage) => void): Unsubscribe {
    if (channel === 'wakeup') {
      const fn = () => cb({ channel: 'wakeup' })
      this.emitter.on('wakeup', fn)
      return () => this.emitter.off('wakeup', fn)
    }
    const fn = (ev: QueueEventPayload) => cb({ channel: 'events', event: ev })
    this.emitter.on('events', fn)
    return () => this.emitter.off('events', fn)
  }

  close(): void {
    this.emitter.removeAll()
  }
}
