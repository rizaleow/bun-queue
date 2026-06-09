/**
 * Zero-config example.
 *
 *   bun run examples/01-zero-config/index.ts
 *
 * No Redis, no server, no config — just `bun-queue` on bun:sqlite. The database
 * is created under ./.bun-queue/ automatically.
 */
import { createQueue, createWorker, defineTask } from 'bun-queue'

// 1. Define a typed task.
const sendEmail = defineTask({
  name: 'send-email',
  handler: async (job) => {
    console.log(`→ sending email to ${(job.data as { to: string }).to}`)
    await Bun.sleep(50) // pretend to do work
    return { delivered: true }
  },
})

// 2. Create a queue and enqueue some work.
const queue = createQueue({ tasks: [sendEmail] })
await queue.enqueue(sendEmail, { to: 'ada@example.com' })
await queue.enqueue(sendEmail, { to: 'alan@example.com' })

// 3. Process it with a worker.
const worker = createWorker({ tasks: [sendEmail] })

let done = 0
worker.on('completed', (job, result) => {
  console.log(`✓ ${job.id} completed:`, result)
  if (++done === 2) void shutdown()
})

async function shutdown() {
  await worker.close()
  await queue.close()
  console.log('All done.')
}
