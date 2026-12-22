# Getting Started with Modulq

This guide walks you through installing Modulq, creating your first job, adding retries, scheduling delayed work, and upgrading backends.

## Installation

Modulq requires Node.js 20+ and uses ESM modules.

The `@modulq` packages are not published to npm, so clone and build the repository, then add them to an app inside the workspace:

```bash
git clone https://github.com/DragonUncaged/modulq.git
cd modulq && pnpm install && pnpm build

# Your app: core package + SQLite backend (zero-infra)
mkdir examples/my-app && cd examples/my-app
npm init -y && npm pkg set type=module
pnpm add --workspace @modulq/core @modulq/backend-sqlite
```

Run the later `pnpm add --workspace` commands from the same folder.

## Your First Job

Create a file `worker.ts`:

```typescript
import { Modulq } from '@modulq/core'
import { sqlite } from '@modulq/backend-sqlite'

// 1. Create the queue with a SQLite backend
const q = new Modulq()
q.use(sqlite({ path: './jobs.db' }))

// 2. Register a job handler
q.handle('email.send', async (ctx) => {
  const { to, subject } = ctx.job.payload as { to: string; subject: string }
  ctx.log.info(`Sending email to ${to}: ${subject}`)

  // Your email sending logic here
  await sendEmail(to, subject)

  return { sent: true, to }
})

// 3. Start the queue
await q.start()

// 4. Enqueue a job
const jobId = await q.enqueue('email.send', {
  to: 'alice@example.com',
  subject: 'Welcome to our platform',
})

console.log(`Enqueued job: ${jobId}`)

// 5. Process it
const processed = await q.processNext('email.send')
console.log(`Job processed: ${processed}`) // true

// 6. Graceful shutdown
await q.stop()
```

Key points:
- The `queue` (second argument) defaults to the job name if not specified.
- `processNext` dequeues one job, runs the handler, and acks/nacks automatically.
- The `ctx.log` logger prefixes messages with the job ID.

## Typed Jobs

Define a job once with a schema and use the definition in place of its name. The payload is checked when the job is queued and typed inside the handler, with no cast:

```typescript
import { defineJob } from '@modulq/core'
import { z } from 'zod'

const sendEmail = defineJob(
  'email.send',
  z.object({
    to: z.string().email(),
    subject: z.string().default('Hello'),
  }),
  { maxRetries: 5 }, // optional default enqueue options
)

q.handle(sendEmail, async (ctx) => {
  const { to, subject } = ctx.job.payload // { to: string; subject: string }
})

await q.enqueue(sendEmail, { to: 'alice@example.com' })
await q.enqueue(sendEmail, { to: 42 }) // compile error
```

The schema can come from any library that implements [Standard Schema](https://standardschema.dev), such as zod, valibot or arktype. Definitions also work in `q.enqueueBulk` items (`{ name: sendEmail, payload }`) and in `ctx.enqueue`.

A bad payload throws a `PayloadValidationError` before any middleware runs or anything is stored:

```typescript
import { PayloadValidationError } from '@modulq/core'

try {
  await q.enqueue(sendEmail, untrustedInput)
} catch (err) {
  if (err instanceof PayloadValidationError) {
    err.code    // 'INVALID_PAYLOAD'
    err.jobName // 'email.send'
    err.issues  // [{ path: ['to'], received: 'string' }]
  }
}
```

Good to know:
- The schema's output is stored, so defaults and transforms run once, at enqueue. The worker does not validate again.
- Leave payload objects unchanged until the `enqueue` or `enqueueBulk` promise resolves.
- Payloads are stored as JSON. Keep the output JSON-safe: a schema that outputs a `Date` gives the handler a string.
- Issues leave out the rejected values and the library's own messages, which often quote those values. Record and map keys can appear in reported paths, so avoid using private data as keys. To see the messages while debugging, run the schema yourself.
- Jobs queued under the plain string name are not validated.

See the runnable [typed jobs example](../examples/17-typed-jobs/index.ts).

## Production Worker Mode

For production use, `startWorker()` launches a continuous worker pool that automatically dequeues and processes jobs. It uses blocking reads (BRPOPLPUSH) for Redis backends and polling for SQLite/Postgres.

```typescript
import { Modulq } from '@modulq/core'
import { redis } from '@modulq/backend-redis'

const q = new Modulq()
q.use(redis({ host: 'localhost', port: 6379 }))

q.handle('email.send', async (ctx) => {
  const { to, subject } = ctx.job.payload as { to: string; subject: string }
  await sendEmail(to, subject)
  return { sent: true }
})

await q.start()

// Start a worker pool with 10 concurrent handlers
q.startWorker('email.send', {
  concurrency: 10,      // Max parallel handlers (default: 1)
  pollInterval: 50,     // Poll interval for non-blocking backends in ms (default: 50)
  blockTimeout: 5000,   // Blocking dequeue timeout in ms (default: 5000)
  batchSize: 20,        // Jobs to pre-fetch per cycle (default: 2x concurrency)
})

// Enqueue jobs -- the worker picks them up automatically
await q.enqueue('email.send', { to: 'alice@example.com', subject: 'Hello' })

// Graceful shutdown: running jobs get up to 25 seconds, unstarted ones go back to the queue
await q.stop()
```

To stop on SIGTERM, change the time limit or pause a single queue, see [Shutdown and Pausing](deployment.md#shutdown-and-pausing).

**When to use which:**

| Method | Use Case |
|--------|----------|
| `processNext(queue)` | Tests, scripts, one-off processing, simple loops |
| `startWorker(queue, opts)` | Production services, high-throughput processing |

`startWorker()` manages the dequeue loop for you -- it uses a single loop with semaphore-controlled concurrency, pre-fetches jobs into a local buffer to reduce Redis round-trips, and uses `ackAndFetch` fusion when available to ack the current job and dequeue the next in a single Redis call.

## Adding Retry Logic

Modulq retries failed jobs automatically. The default is 3 retries with exponential backoff.

```typescript
// Override retry settings per job
const jobId = await q.enqueue('payment.charge', {
  customerId: 'cus_123',
  amount: 4999,
}, {
  maxRetries: 5,                // retry up to 5 times
  backoff: 'exponential',       // exponential, linear, or fixed
  backoffBase: 2000,            // start at 2 seconds
  backoffCap: 60_000,           // max delay: 60 seconds
  backoffJitter: true,          // +/- 25% jitter (default: true)
  timeout: 10_000,              // fail if handler takes > 10s
})
```

### Error Classification

Modulq automatically classifies errors to decide retry behavior:

| Category | Retryable | Detection |
|----------|-----------|-----------|
| `transient` | Yes | `timeout`, `ECONNREFUSED`, `ECONNRESET` in message |
| `rate-limit` | Yes | `rate limit` in message |
| `validation` | No | `validation`, `invalid` in message |
| `fatal` | No | Error has `category: 'fatal'` |
| `unknown` | Yes | Default for unrecognized errors |

You can set the category explicitly on errors:

```typescript
const err = new Error('Bad input')
;(err as any).category = 'validation' // won't retry
throw err
```

### Dead Letter Queue

When retries are exhausted (or a non-retryable error occurs), jobs move to the dead letter queue.

```typescript
// List dead-lettered jobs
const dead = await q.deadLetter.list({ queue: 'payment.charge' })

// Replay a specific job
await q.deadLetter.replay(jobId)

// Replay all dead-lettered jobs
const count = await q.deadLetter.replayAll({ queue: 'payment.charge' })

// Purge old dead letters
await q.deadLetter.purge({ before: new Date('2025-01-01') })
```

## Scheduling Delayed Jobs

Install the scheduler plugin:

```bash
pnpm add --workspace @modulq/plugin-scheduler
```

```typescript
import { scheduler } from '@modulq/plugin-scheduler'

const q = new Modulq()
q.use(sqlite({ path: './jobs.db' }))
q.use(scheduler({ pollInterval: 1000 }))

await q.start()

// Schedule a job to run 30 minutes from now
await q.enqueue('report.generate', { type: 'daily' }, {
  runAt: new Date(Date.now() + 30 * 60 * 1000),
})

// Schedule a recurring cron job
await q.enqueue('cleanup.expired', {}, {
  cron: '0 2 * * *', // every day at 2:00 AM
})
```

The scheduler plugin polls for due jobs and moves them from `scheduled` to `pending`. Cron jobs are automatically re-scheduled after each completion.

## Adding Priority

Jobs have a default priority of `0`. Higher values are dequeued first.

```typescript
// High-priority job
await q.enqueue('notification.push', { userId: '123' }, {
  priority: 10,
})

// Low-priority background job
await q.enqueue('analytics.sync', { batch: 42 }, {
  priority: -5,
})
```

For deadline-aware priority boosting, see the [deadline-priority plugin](plugins/scheduling.md#deadline-priority).

## Bulk Enqueue

For inserting many jobs at once, use `enqueueBulk` which uses the backend's atomic batch insert:

```typescript
const ids = await q.enqueueBulk([
  { name: 'email.send', payload: { to: 'alice@example.com' } },
  { name: 'email.send', payload: { to: 'bob@example.com' } },
  { name: 'email.send', payload: { to: 'carol@example.com' } },
])
```

## Monitoring with the Dashboard

Install the dashboard plugin:

```bash
pnpm add --workspace @modulq/dashboard
```

```typescript
import { dashboard } from '@modulq/dashboard'

q.use(dashboard({ port: 3001 }))

await q.start()
// Dashboard available at http://localhost:3001
```

Optionally add authentication:

```typescript
q.use(dashboard({
  port: 3001,
  auth: { type: 'bearer', credentials: 'my-secret-token' },
}))
```

## Listening to Events

Modulq emits events for every lifecycle transition:

```typescript
q.events.on('job:completed', (event) => {
  const { jobId, name, result } = event.data as any
  console.log(`Job ${jobId} (${name}) completed:`, result)
})

q.events.on('job:failed', (event) => {
  const { jobId, error } = event.data as any
  console.error(`Job ${jobId} failed:`, error)
})

// Wildcard: listen to all job events
q.events.on('job:*', (event) => {
  console.log(`[${event.type}]`, event.data)
})
```

## Custom Middleware

Add your own middleware to any lifecycle event:

```typescript
// Log every job before processing
q.pipeline('process', async (ctx, next) => {
  console.log(`Processing: ${ctx.job.name} [${ctx.job.id}]`)
  const start = Date.now()
  await next()
  console.log(`Done in ${Date.now() - start}ms`)
}, { phase: 'observe' })

// Validate payloads before enqueue
q.pipeline('enqueue', async (ctx, next) => {
  if (!ctx.job.payload) {
    ctx.deadLetter('Empty payload')
    return
  }
  await next()
}, { phase: 'validate' })
```

## Upgrading to Redis

When you outgrow SQLite, switch to Redis without changing any application code:

```bash
pnpm add --workspace @modulq/backend-redis
```

```typescript
import { redis } from '@modulq/backend-redis'

const q = new Modulq()
q.use(redis({
  host: 'localhost',
  port: 6379,
  password: 'secret',
  db: 0,
}))

// Everything else stays the same
q.handle('email.send', async (ctx) => { /* ... */ })
await q.start()
```

Or use Postgres for ACID compliance:

```bash
pnpm add --workspace @modulq/backend-postgres
```

```typescript
import { postgres } from '@modulq/backend-postgres'

q.use(postgres({
  connectionString: 'postgresql://user:pass@localhost:5432/modulq',
}))
```

## Next Steps

- Read the [Architecture Guide](architecture.md) to understand the kernel, middleware pipeline, and plugin system.
- Browse [Plugin Guides](plugins/) for detailed configuration of every plugin.
- Check the [API Reference](api-reference.md) for the full Modulq API.
- See the [Comparison Guide](comparison.md) for how Modulq stacks up against BullMQ, Celery, and Temporal.
