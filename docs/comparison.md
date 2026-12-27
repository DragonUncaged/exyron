# Exyron and other job queues

Which queue fits depends mostly on what you already run. This page says what each one is built on, when to take another one, and how to move over from BullMQ or pg-boss.

The facts about the other projects come from their own documentation, read on 28 December 2026. They change, so check the links before you decide.

## At a glance

| | Exyron | [BullMQ](https://docs.bullmq.io) | [pg-boss](https://github.com/timgit/pg-boss) | [Celery](https://docs.celeryq.dev) | [Temporal](https://docs.temporal.io) |
|---|---|---|---|---|---|
| **Languages** | TypeScript, a Go version is in progress | Node.js, Python, Elixir, .NET, Rust, PHP | Node.js, and most operations through SQL | Python | Go, Java, Python, TypeScript, .NET, Ruby, PHP |
| **Keeps jobs in** | SQLite, Redis or Postgres | Redis, or [Postgres](https://docs.bullmq.io/guide/postgresql) since version 6 | Postgres and databases built on it | RabbitMQ, Redis or Amazon SQS | Its own server, on Cassandra, MySQL or PostgreSQL |
| **To try it, you need** | A file | A Redis or Postgres server | Postgres, or PGlite inside your process | A broker | Its development server, one command |
| **Repeating jobs** | Plugin | Built in | Built in | Celery beat | Built in |
| **Jobs that depend on each other** | Plugin, with undo steps | Flows | Job dependencies | Canvas | Its main purpose |

## Where Exyron is behind

- It is at version 0.1.0 and not on npm. The API can still change.
- It is new. The other projects have years of use in production.
- Most plugins keep their state in the memory of one process. That covers workflow progress, customer limits and idempotency keys. A restart clears it, and a second process does not see it.
- The tracing plugin has no network exporter. BullMQ and pg-boss support OpenTelemetry.

## Speed

This page makes no claim about speed. It once named a factor against BullMQ, which came from one run without a record of the machine or the versions.

[`benchmarks/comparison.ts`](../benchmarks/comparison.ts) runs the same empty job through Exyron and BullMQ on one Redis, so you can measure on your own machine. Give it a throwaway server on port 6381. With real jobs, the handler usually takes far longer than the queue.

## When to choose what

**Exyron** if you

- want to start with a file and move to Redis or Postgres later by changing one line,
- want payloads that the compiler and a schema check,
- want only the parts you use, each as a plugin,
- can live with a young project.

**BullMQ** if you want a widely used queue on Redis, or need workers in several languages today.

**pg-boss** if you already run Postgres and want to add a job in the same transaction as your own data.

**Celery** if your stack is Python.

**Temporal** if your work consists of long workflows that must survive a restart at any step, and you can run a server for them or pay for one.

## Moving from BullMQ

| BullMQ | Exyron |
|--------|--------|
| `new Queue('email')` | `new Exyron()`, one for all queues |
| `queue.add('send', data)` | `q.enqueue('send', data, { queue: 'email' })` |
| `queue.addBulk([...])` | `q.enqueueBulk([...])` |
| `new Worker('email', handler, { concurrency: 10 })` | `q.handle('send', handler)` and `q.startWorker('email', { concurrency: 10 })` |
| `worker.on('completed', ...)` | `q.events.on('job:completed', ...)` |
| `{ delay: 5000 }` | `{ runAt: new Date(Date.now() + 5000) }` |
| `queue.upsertJobScheduler(id, { pattern: '0 2 * * *' })` | `{ cron: '0 2 * * *' }`, with `@exyron/plugin-scheduler` |
| `{ jobId: 'unique' }` | `{ idempotencyKey: 'unique' }`, with `@exyron/plugin-exactly-once` |
| `FlowProducer` | `workflow()`, with `@exyron/plugin-workflows` |

What works differently:

- A BullMQ worker has one function for all jobs of its queue. In Exyron each job name has a handler, and a worker runs every handler whose jobs arrive in its queue.
- A job without a `queue` option goes to the queue named after the job.
- `job:completed` reaches only the process that ran the job. Use [`QueueEvents`](api-reference.md#queueevents) to hear about jobs of other processes.

## Moving from pg-boss

| pg-boss | Exyron |
|---------|--------|
| `new PgBoss(url)` | `new Exyron()` and `q.use(postgres({ connectionString: url }))` |
| `boss.createQueue('email')` | Not needed |
| `boss.send('email', data)` | `q.enqueue('email', data)` |
| `boss.work('email', async ([job]) => ...)` | `q.handle('email', async (ctx) => ...)` and `q.startWorker('email')` |
| `boss.schedule('email', '0 2 * * *')` | `q.enqueue('email', {}, { cron: '0 2 * * *' })`, with `@exyron/plugin-scheduler` |

What works differently:

- pg-boss can add a job inside your own database transaction. Exyron cannot.
- Exyron keeps its jobs in tables of its own, so jobs that wait in pg-boss do not move over. Let the old queue run empty first.
