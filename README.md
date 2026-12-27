# Exyron

A job queue for Node.js and TypeScript that starts with a file and no server. When SQLite is no longer enough, change one line and the same code runs on Redis or Postgres.

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

```typescript
import { Exyron, defineJob } from '@exyron/core'
import { sqlite } from '@exyron/backend-sqlite'
import { z } from 'zod'

const sendEmail = defineJob(
  'email.send',
  z.object({ to: z.string().email(), subject: z.string().default('Hello') }),
  { maxRetries: 5 },
)

const q = new Exyron()
q.use(sqlite({ path: './jobs.db' }))

q.handle(sendEmail, async (ctx) => {
  const { to, subject } = ctx.job.payload // typed by the schema
  console.log(`Sending "${subject}" to ${to}`)
})

await q.start()
q.startWorker('email.send', { concurrency: 10 })
q.stopOnSignals({ onStopped: () => process.exit(0) })

await q.enqueue(sendEmail, { to: 'alice@example.com' })
```

A wrong payload, such as `{ to: 42 }`, does not compile. If one arrives at run time, `enqueue` throws and stores nothing.

> Exyron is at version 0.1.0 and not on npm yet. You build it from source, and the API can still change.

## What the core gives you

- **Typed jobs.** One definition holds the name, the payload schema and the default options. Any [Standard Schema](https://standardschema.dev) library works, such as zod, valibot or arktype.
- **Retries.** A failed job runs again with a fixed, linear or exponential delay. After its last retry it goes to the dead letter queue, where you can list and replay it.
- **Time limits.** A handler has 30 seconds unless you say otherwise. `ctx.signal` aborts when the time is up, so you can pass it to `fetch` and stop waiting.
- **Crash recovery.** If a process dies, its jobs are back in the queue within 90 seconds, on every store. A running worker on that queue does this, no plugin needed.
- **A clean stop.** On SIGTERM, running jobs get up to 25 seconds to finish. Everything else goes back to the queue for another worker.
- **Pausing.** Pause one queue from any process and every worker on it stops taking jobs until you resume it.

Exyron runs a job at least once. After a crash or a timeout, a job can run a second time, so write handlers that can safely repeat.

## Get started

You need Node.js 20 or later and pnpm.

```bash
git clone https://github.com/DragonUncaged/exyron.git
cd exyron && pnpm install && pnpm build

mkdir examples/my-app && cd examples/my-app
npm init -y && npm pkg set type=module
pnpm add --workspace @exyron/core @exyron/backend-sqlite
pnpm add zod
```

Save the code from the top of this page as `app.ts` and run it:

```bash
npx tsx app.ts
```

[Getting started](docs/getting-started.md) goes on from there. The [examples](examples/README.md) folder has 18 numbered programs that need no server.

## Choose a store

| Store | Use it for | Keep in mind |
|-------|------------|--------------|
| SQLite | Development, tests, an app on one machine | Processes can share the file, but only one writes at a time |
| Redis | Many workers and many jobs | You run a Redis server |
| Postgres | Apps that already have Postgres, and jobs you want to query with SQL | A worker polls for new jobs instead of being woken up |

Only this line changes:

```typescript
q.use(sqlite({ path: './jobs.db' }))
q.use(redis({ url: process.env.REDIS_URL }))
q.use(postgres({ connectionString: process.env.DATABASE_URL }))
```

Switching stores does not move the jobs that are already waiting. Let the old store run empty first.

## Everyday tasks

```typescript
// Run in 30 minutes
await q.enqueue('report.build', { month: 'May' }, {
  runAt: new Date(Date.now() + 30 * 60_000),
})

// Run every day at 2:00, with @exyron/plugin-scheduler installed
await q.enqueue('cleanup', {}, { cron: '0 2 * * *' })

// Run before other waiting jobs, and allow five minutes
await q.enqueue('invoice.create', { id: 7 }, { priority: 10, timeout: 5 * 60_000 })

// Store many jobs in one step
await q.enqueueBulk([
  { name: 'email.send', payload: { to: 'alice@example.com' } },
  { name: 'email.send', payload: { to: 'bob@example.com' } },
])

// Look at jobs that failed for good, and run them again
const dead = await q.deadLetter.list({ queue: 'email.send' })
await q.deadLetter.replayAll({ queue: 'email.send' })

// Hold a queue, in every process that shares the store
await q.pause('email.send')
await q.resume('email.send')
```

A job goes to the queue named after it, unless you set `queue`.

## Look inside from the terminal

The command-line tool reads the store directly, so your app does not have to be running.

```console
$ export EXYRON_STORE=./queue.db
$ exyron queues
QUEUE    PENDING  SCHEDULED  ACTIVE  COMPLETED  FAILED  DEAD  PAUSED
emails         5          2       1          3       1     3  no
imports        2          0       0          0       0  1030  no
reports        1          0       0          1       0     0  yes
```

It can also show one job, retry failed jobs and replay dead ones. `--dry-run` shows what would change, and `--json` prints output for scripts. Until the package is on npm, `exyron` stands for `node packages/cli/dist/index.js`. The [tool guide](docs/cli.md) has every command.

## Plugins

The core stays small, and you add the rest with `q.use()`. These plugins do their job today:

| Plugin | What it does |
|--------|--------------|
| `plugin-scheduler` | Runs jobs on a cron schedule and starts delayed jobs on time |
| `plugin-workflows` | Runs steps that depend on each other, with branches and conditions |
| `plugin-saga` | Undoes the finished steps, last one first, when a workflow fails |
| `plugin-tenancy` | Limits how many jobs each customer can add in a time window |
| `plugin-exactly-once` | Skips a job if one with the same idempotency key was added recently |
| `plugin-circuit-breaker` | Stops calling a failing service for a while |
| `plugin-job-fusion` | Combines many similar jobs into one |
| `plugin-schema-versioning` | Upgrades old payloads to a newer zod schema |
| `plugin-crash-recovery` | Puts back the jobs of a crashed process when it restarts, instead of after 90 seconds |
| `plugin-http-workers` | Hands jobs to workers in any language over HTTP. The worker decides whether a failed job runs again |
| `plugin-metrics` | Counts and times jobs for Prometheus |
| `dashboard` | Shows queues and jobs on a web page, once you [start its server](docs/plugins/observability.md#dashboard). The page does not work with `auth` turned on yet, so keep it on a private network |

Most of them keep their state in the memory of one process. That covers workflow progress, customer limits, idempotency keys and jobs waiting to be combined. A restart clears it, and a second process does not see it.

These are early, and do less than their names suggest:

| Plugin | What it does so far |
|--------|---------------------|
| `plugin-deadline-priority` | Reports jobs that are close to their deadline and can reject late ones. It does not reorder the queue |
| `plugin-backpressure` | Reports pressure from numbers you feed it. It does not slow workers down |
| `plugin-otel-tracing` | Writes OpenTelemetry spans to the console or to memory. It has no network exporter |
| `plugin-audit-log` | Writes a hash-chained log of job events. It can only check entries made since the process started and kept in memory |
| `plugin-grpc-workers` | Hands jobs to workers over gRPC on the same machine only |
| `plugin-offline-sync` | Keeps new jobs aside while the store is unreachable and adds them later, without some of their options |
| `plugin-chaos` | Slows jobs down or makes them fail, for tests |

A plugin is a plain object with a name, a version and an `init` function, so you can write your own. [Architecture](docs/architecture.md) shows how.

## One format for every language

Exyron writes down how it stores a job. The [`spec`](spec/FORMAT.md) folder holds the Redis scripts, the SQL schemas and test data with the expected result of each step. Every store carries the version of its format, and a program built for another major version stops before it writes.

So a program in another language can share queues with your Node.js app. A Go version built on this format is in progress.

## Documentation

- [Getting started](docs/getting-started.md), from the first job to retries and schedules
- [Installation](docs/installation.md) and [deployment](docs/deployment.md)
- [API reference](docs/api-reference.md)
- [Architecture](docs/architecture.md)
- [Command-line tool](docs/cli.md)
- Plugins: [stores](docs/plugins/backends.md), [scheduling](docs/plugins/scheduling.md), [workflows](docs/plugins/workflows.md), [customer limits](docs/plugins/tenancy.md), [reliability](docs/plugins/reliability.md), [monitoring](docs/plugins/observability.md), [remote workers](docs/plugins/transport.md), [advanced](docs/plugins/advanced.md)

## Work on Exyron

```bash
pnpm install
pnpm build
pnpm test
```

The tests for Redis and Postgres run only when `REDIS_URL` and `POSTGRES_URL` are set. Point both at throwaway servers, because the tests change and delete data there. [Installation](docs/installation.md) shows how to start them. Most scripts in `benchmarks` empty the Redis server on port 6381.

Issues and pull requests are welcome.

## License

[MIT](LICENSE)
