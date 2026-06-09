/**
 * Redis backend example.
 *
 *   bun run examples/02-redis/index.ts
 *
 * Identical code to the zero-config example — only the `connection` changes.
 * Point it at any Redis (defaults to localhost). Requires a running Redis, e.g.
 * `brew services start redis`.
 */

import type { Connection } from 'bun-queue'
import { createQueue, createWorker, defineTask } from 'bun-queue'

const connection: Connection = {
  driver: 'redis',
  url: process.env.REDIS_URL ?? 'redis://localhost:6379',
}

const resize = defineTask({
  name: 'resize-image',
  handler: async (job) => {
    const { src } = job.data as { src: string }
    console.log(`→ resizing ${src}`)
    await Bun.sleep(30)
    return { ok: true, src }
  },
})

const queue = createQueue({ connection, tasks: [resize] })
const worker = createWorker({ connection, tasks: [resize] })

let done = 0
worker.on('completed', (job, result) => {
  console.log(`✓ ${job.id}`, result)
  if (++done === 3) void shutdown()
})

await queue.enqueueBulk(resize, [
  { data: { src: 'a.png' } },
  { data: { src: 'b.png' } },
  { data: { src: 'c.png' } },
])

async function shutdown() {
  await worker.close()
  await queue.close()
  console.log('Done.')
  process.exit(0)
}
