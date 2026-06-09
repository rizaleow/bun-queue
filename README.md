# bun-queue

A zero-config, type-safe job queue for Bun. Define a task once, enqueue typed jobs, and process them with a worker. Runs on `bun:sqlite` out of the box — no Redis, no server, no config — and scales to `Bun.redis` by changing only the connection.

Type-safe end to end. Optional input validation through any [Standard Schema](https://standardschema.dev) library (Zod, Valibot, …).

## Install

```bash
bun add bun-queue
```

`bun-queue` is the installable library; it re-exports [`@bun-queue/core`](packages/core), so the two are interchangeable (`import … from 'bun-queue'` ≡ `from '@bun-queue/core'`).

## Usage

```ts
import { createQueue, createWorker, defineTask } from 'bun-queue'

// 1. Define a typed task — the generics type its payload and result.
const sendEmail = defineTask<{ to: string }, { delivered: boolean }>({
  name: 'send-email',
  handler: async (job) => {
    console.log(`→ sending email to ${job.data.to}`) // job.data is { to: string }
    await Bun.sleep(50) // pretend to do work
    return { delivered: true }
  },
})

// 2. Create a queue and enqueue some work — the payload is checked against the task.
const queue = createQueue({ tasks: [sendEmail] })
await queue.enqueue(sendEmail, { to: 'ada@example.com' })

// 3. Process it with a worker — `result` is typed as { delivered: boolean }.
const worker = createWorker({ tasks: [sendEmail] })
worker.on('completed', (job, result) => {
  console.log(`✓ ${job.id} delivered: ${result.delivered}`)
})
```

No database to provision — the SQLite file is created under `./.bun-queue/` automatically.

### Scheduling (cron / fixed interval)

The worker is the scheduling authority: it promotes due jobs and generates occurrences.

```ts
// every 2 seconds
await queue.schedule(heartbeat, {}, { every: 2000 })

// …or with a cron pattern (every minute on the minute)
await queue.schedule(heartbeat, {}, { pattern: '0 * * * * *', tz: 'UTC' })
```

### Scaling to Redis

Identical code — only the `connection` changes. Point it at any Redis (or set `BUN_QUEUE_URL`).

```ts
import type { Connection } from 'bun-queue'

const connection: Connection = {
  driver: 'redis',
  url: process.env.REDIS_URL ?? 'redis://localhost:6379',
}

const queue = createQueue({ connection, tasks: [resize] })
const worker = createWorker({ connection, tasks: [resize] })
```

## Examples

Runnable examples live in [`examples/`](examples):

```bash
bun run example:zero-config   # queue + worker on bun:sqlite
bun run example:cron          # repeatable / cron scheduler
bun run examples/02-redis/index.ts   # redis backend (needs a running Redis)
```

## Drivers

`bun-queue` is backend-agnostic behind a single `QueueDriver` contract. SQLite (embedded, default) and Redis (scale-out) implement the same interface and pass the same conformance suite, so any backend that passes is interchangeable. Driver authors can import the contract and the suite directly:

```ts
import type { QueueDriver } from '@bun-queue/core/driver'
import { runDriverConformance } from '@bun-queue/core/conformance'
```

## License

MIT
