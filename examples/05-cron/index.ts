/**
 * Repeatable / cron scheduler example.
 *
 *   bun run examples/05-cron/index.ts
 *
 * Schedules a task to run on a fixed interval and a cron pattern. The worker is
 * the scheduling authority — it promotes due jobs and generates occurrences.
 */
import { createQueue, createWorker, defineTask } from 'bun-queue'

const heartbeat = defineTask({
  name: 'heartbeat',
  handler: () => {
    console.log(`💓 heartbeat at ${new Date().toLocaleTimeString()}`)
  },
})

const queue = createQueue({ tasks: [heartbeat] })
const worker = createWorker({ tasks: [heartbeat] })

// Every 2 seconds (fixed interval).
await queue.schedule(heartbeat, {}, { every: 2000 })

// …or with a cron pattern (every minute on the minute):
//   await queue.schedule(heartbeat, {}, { pattern: "0 * * * * *", tz: "UTC" });

console.log('Scheduler running — press Ctrl+C to stop.')
console.log(
  'Active schedulers:',
  (await queue.getSchedulers()).map((s) => s.id),
)

// Stop cleanly after ~7 seconds for the demo.
setTimeout(async () => {
  await worker.close()
  await queue.close()
  console.log('Stopped.')
}, 7000)
