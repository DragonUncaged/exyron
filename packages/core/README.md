# exyron

> Micro-kernel distributed job queue platform where everything is a plugin.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @exyron/core
```

## Quick Start

```typescript
import { Exyron } from '@exyron/core'
import { sqlite } from '@exyron/backend-sqlite'

const q = new Exyron()
q.use(sqlite({ path: ':memory:' }))

q.handle('email.send', async (ctx) => {
  const { to, subject } = ctx.job.payload as any
  await sendEmail(to, subject)
  return { sent: true }
})

await q.start()
await q.enqueue('email.send', { to: 'alice@example.com', subject: 'Hello' })

// Simple: process one job at a time
await q.processNext('email.send')

// Production: start a continuous worker pool
q.startWorker('email.send', { concurrency: 10 })

await q.stop()
```

## Typed Jobs

Define a job once with a schema. Its payload is checked when the job is queued and typed inside the handler:

```typescript
import { defineJob } from '@exyron/core'
import { z } from 'zod'

const sendEmail = defineJob('email.send', z.object({
  to: z.string().email(),
  subject: z.string().default('Hello'),
}))

q.handle(sendEmail, async (ctx) => {
  ctx.job.payload.subject // string, no cast
})

await q.enqueue(sendEmail, { to: 'alice@example.com' })
await q.enqueue(sendEmail, { to: 'nope' }) // throws PayloadValidationError, nothing is stored
```

Works with any [Standard Schema](https://standardschema.dev) library (zod, valibot, arktype and others). See [Typed Jobs](../../docs/getting-started.md#typed-jobs) for details.

## Core API

| Method | Description |
|--------|-------------|
| `new Exyron()` | Create a new queue instance |
| `Exyron.from(preset)` | Create from a preset (`'lite'`, `'saas'`, `'enterprise'`) |
| `defineJob(name, schema, defaults?)` | Define a typed job; pass it wherever a job name is accepted |
| `q.use(plugin)` | Register a plugin (chainable) |
| `q.handle(name, handler)` | Register a job handler |
| `q.enqueue(name, payload, opts?)` | Enqueue a job |
| `q.enqueueBulk(items)` | Bulk enqueue jobs |
| `q.processNext(queue)` | Dequeue and process the next job |
| `q.startWorker(queue, opts?)` | Start a continuous worker pool for a queue |
| `q.stopWorkers(opts?)` | Stop all running worker pools |
| `q.pause(queue)` / `q.resume(queue)` | Pause or resume one queue in every process |
| `q.isPaused(queue)` | Whether a queue is paused |
| `q.pipeline(event, fn, opts?)` | Register middleware |
| `q.start()` | Start the queue |
| `q.stop(opts?)` | Stop the queue and its workers; running jobs get a limited time to finish |
| `q.stopOnSignals(opts?)` | Call `q.stop()` on SIGTERM and SIGINT |
| `q.events` | Event bus for lifecycle events |
| `q.deadLetter` | Dead letter queue management |

## Shutdown and Pausing

```typescript
// Running jobs get up to 10 seconds; the rest go back to the queue for another worker
const { finished, returned } = await q.stop({ timeout: 10_000 })

// Hold one queue in every process that uses it, across restarts
await q.pause('email.send')
await q.resume('email.send')
```

See [Shutdown and Pausing](../../docs/deployment.md#shutdown-and-pausing).

## Exports

- `Exyron` -- Main class
- `EventBus` -- Event bus implementation
- `PluginRegistry` -- Plugin registry
- `MiddlewarePipeline` -- Middleware pipeline
- `defineJob` -- Typed job definitions
- `createJob`, `generateId` -- Job creation utilities
- `createContext` -- Context factory
- `presets` -- Preset configurations
- All types and error classes

## Documentation

See the [full documentation](../../docs/getting-started.md) for detailed guides, plugin references, and architecture overview.

## License

MIT
