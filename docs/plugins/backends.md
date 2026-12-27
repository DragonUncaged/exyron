# Backend Plugins

Exyron supports three storage backends. All implement the same `BackendAdapter` interface, so you can swap between them without changing application code.

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../installation.md#quick-install) first.

## When to Use Which

| Backend | Best For | Tradeoffs |
|---------|----------|-----------|
| **SQLite** | Development, prototyping, single-process apps, edge/embedded | No network setup. Processes on one machine can share a file, one writing at a time. |
| **Redis** | High-throughput production, multi-worker setups | Requires Redis server. No ACID transactions across jobs. |
| **Postgres** | Enterprise, audit requirements, ACID compliance, complex queries | Slightly higher latency than Redis. Requires Postgres server. |

---

## SQLite Backend

Embedded storage using [better-sqlite3](https://github.com/WiseLibs/better-sqlite3). No external infrastructure required.

### Installation

```bash
pnpm add --workspace @exyron/backend-sqlite
```

### Configuration

```typescript
import { sqlite } from '@exyron/backend-sqlite'

q.use(sqlite({
  path: './jobs.db',     // File path, or ':memory:' for in-memory
}))
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `path` | `string` | *required* | SQLite database file path. Use `':memory:'` for in-memory databases (useful for testing). |

### When to Use

- Local development and prototyping
- Single-process applications
- Edge computing or embedded scenarios
- Tests (use `:memory:` for fast, isolated tests)

### Limitations

- Single-writer: only one process can write at a time
- Not suitable for horizontally-scaled worker pools
- Data lives on a single machine

### Sharing the File

- The tables are called `exyron_jobs`, `exyron_locks`, `exyron_paused_queues` and `exyron_meta`, and the indexes start with `idx_exyron_`, so the file can also hold the tables of your application.
- Several processes can work one file. A write waits up to five seconds for the write of another process, and a fetch does not fail because another process wrote in between.

---

## Redis Backend

High-performance backend using [ioredis](https://github.com/redis/ioredis). Designed for production multi-worker deployments.

### Installation

```bash
pnpm add --workspace @exyron/backend-redis
```

### Configuration

```typescript
import { redis } from '@exyron/backend-redis'

// Option 1: Individual settings
q.use(redis({
  host: 'localhost',
  port: 6379,
  password: 'secret',
  db: 0,
  keyPrefix: 'exyron',
}))

// Option 2: Connection URL
q.use(redis({
  url: 'redis://:secret@localhost:6379/0',
}))
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `host` | `string` | `'localhost'` | Redis host |
| `port` | `number` | `6379` | Redis port |
| `password` | `string` | - | Redis password |
| `db` | `number` | `0` | Redis database number |
| `url` | `string` | - | Full Redis connection URL. Overrides host/port/password/db. |
| `keyPrefix` | `string` | `'exyron'` | Redis namespace prefix |
| `skipSchemaSetup` | `boolean` | `false` | Read and check the [format marker](../../spec/FORMAT.md#the-format-marker) and never write it. For a program that only looks at a store. |

Every key and Pub/Sub channel starts with `<prefix>:`. A Redis ACL user restricted by pattern needs the keys `<prefix>:*` and the channels `<prefix>:*`, and nothing else. The [storage format](../../spec/FORMAT.md#redis-keys) lists the keys.

### When to Use

- Production multi-worker deployments
- High-throughput job processing (7,989 jobs/sec with concurrency:10 -- 1.29x faster than BullMQ)
- When you already have Redis in your infrastructure
- Real-time applications needing sub-millisecond dequeue latency

### Architecture

The Redis backend uses a **hybrid list + sorted-set model** optimized for throughput:

**Hybrid dequeue model:**
- Newly ready priority-zero jobs use a Redis list. Other priorities and jobs handed back by a worker use a sorted set.
- Redis claims jobs of one priority in arrival order across both ready structures. With several workers, a later job can start and finish before an earlier job another worker has claimed but has yet to start. Hand-backs keep their original arrival number, and jobs due at the same time are promoted in scheduling order.

**BRPOPLPUSH for blocking dequeue:**
- With `startWorker()`, the Redis backend checks both ready sources before blocking on BRPOPLPUSH and again after a timeout. Only ready-list arrivals wake a blocked connection.
- A dedicated blocking client connection is created for this purpose, separate from the command connection.

**Hash field packing (hot/cold split):**
- Each job is stored as a Redis hash with 14 fields instead of about 30 when it is enqueued.
- Hot fields (id, queue, name, payload, status, priority, attempt, max_retries, completion_token, created_at, started_at, completed_at, _arrival) stay as individual hash fields for fast Lua script access.
- Cold fields (backoff settings, workflow IDs, tenant IDs, trace IDs, metadata, etc.) are packed into a single `_ext` JSON blob.
- A result, an error, a retry time or changed metadata recorded later gets a hash field of its own, and reading a job returns it. A NACK with an explicit completion token applies only to the matching active claim. Administrative operations such as dead-letter replay and purge have no token and name the states they act on. They clear the job's old token.
- The Redis NACK script requires a token argument or a source status list. The job keeps the id of its last NACK, so a NACK that is sent again after a lost reply applies once. Only if another NACK of the job came in between is it taken for a new call.
- The adapter dead-letters a claimed hash with no payload or a mismatched id, using the index id and claim token and recording the broken field in the reason.
- Bulk adds report an already-taken id even if a lost reply causes the client to resend a batch containing that id twice. The other jobs can still be stored.

**ackAndFetch fusion:**
- A single Lua script acks the current job AND dequeues the next job atomically. This reduces per-job Redis round-trips from 3 to 2, similar to BullMQ's `moveToFinished` optimization.
- The adapter refuses `job` and `lock` as fetch queues before acknowledging the current job.

**Active jobs and dead workers:**
- Active jobs are tracked in a sorted set, scored with the time their holder last confirmed them. Each process confirms the jobs it holds every 20 seconds.
- A worker puts back the jobs nobody has confirmed for 60 seconds, and jobs that stayed in the processing list after an interrupted or failed activation. It keeps unreadable entries for a later attempt and continues recovering other jobs. Recovery never queues a job again only because it is slow; how long a handler may run is set by the job's [`timeout`](../getting-started.md#job-timeouts). The [package README](../../packages/backend-redis/README.md#recovering-the-jobs-of-a-dead-worker) says what this cannot detect.
- `releaseLock()` deletes a lock only if it still holds the token it was taken with.

### Performance

| Metric | Exyron Redis | BullMQ Redis |
|--------|---------------|-------------|
| Processing throughput | **7,989 jobs/sec** | 6,187 jobs/sec |

Benchmark: 5,000 jobs, concurrency:10, no-op handler, measured after ack.

### Features

- Atomic operations via Lua scripts (enqueue, dequeue, ack, nack, ackAndFetch)
- Locks with a token and an expiry (`acquireLock`, `releaseLock`)
- Hybrid list + sorted set for priority-based dequeue
- Blocking dequeue (BRPOPLPUSH) for zero-latency job pickup
- Batch dequeue for reduced round-trips
- Pub/sub that tells [other processes](../api-reference.md#queueevents) which jobs ended

---

## Postgres Backend

ACID-compliant relational backend using [pg](https://node-postgres.com/). Best for enterprise workloads with audit requirements. Needs Postgres 13 or later.

### Installation

```bash
pnpm add --workspace @exyron/backend-postgres
```

### Configuration

```typescript
import { postgres } from '@exyron/backend-postgres'

// Option 1: Connection string
q.use(postgres({
  connectionString: 'postgresql://user:pass@localhost:5432/exyron',
}))

// Option 2: Individual settings
q.use(postgres({
  host: 'localhost',
  port: 5432,
  database: 'exyron',
  user: 'exyron',
  password: 'secret',
  ssl: true,
  max: 20,
}))
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `connectionString` | `string` | - | Full Postgres connection string. Overrides other connection options. |
| `host` | `string` | `'localhost'` | Postgres host |
| `port` | `number` | `5432` | Postgres port |
| `database` | `string` | - | Database name |
| `user` | `string` | - | Database user |
| `password` | `string` | - | Database password |
| `ssl` | `boolean` | `false` | Enable SSL |
| `max` | `number` | `10` | Connection pool size |

### When to Use

- Enterprise applications with ACID requirements
- Audit compliance (SQL-queryable job history)
- Complex reporting queries on job data
- When you already have Postgres and want to avoid adding Redis

### Features

- ACID transactions for atomic operations
- `SELECT ... FOR UPDATE SKIP LOCKED` for safe concurrent dequeue
- Auto-creates schema on first connect
- Jobs of one priority leave in the order in which they were created, and those of the same millisecond in the order in which they were added
- Connection pooling via `pg.Pool`

---

## Jobs of a Dead Process

On every built-in store, a job whose process died goes back to its queue. Each process confirms the jobs it holds every 20 seconds, those that wait in it for a free slot included. Every 30 seconds each worker puts back the jobs of its queue that nobody has confirmed for 60 seconds. So such a job is waiting again within 90 seconds, with the attempt count it had and in its old place, and an outcome that still arrives from the old holder is refused. How long a handler runs plays no part.

What this cannot tell apart:

- A process whose event loop is blocked for more than about 40 seconds, or that cannot reach the store for that long, looks dead, so its jobs may run a second time.
- A job fetched by an [HTTP or gRPC worker](transport.md) is confirmed by the server that fetched it, for as long as the server lives.
- The check runs in workers, per queue. A queue without a running worker has nothing recovered until one starts.

Postgres uses the clock of the database server on both sides, so the clocks of the workers do not matter. On SQLite, where all processes run on one machine, it is the clock of that machine.

---

## Migrating Between Backends

The Exyron CLI's `migrate` preview only prints a plan. It copies no jobs.

```bash
node packages/cli/dist/index.js migrate \
  --from sqlite:./jobs.db \
  --to redis://localhost:6379 \
  --dry-run
```

### Zero-Downtime Migration Pattern

1. Deploy with both backends configured (read from old, write to both)
2. Drain the old backend (process remaining jobs)
3. Switch reads to the new backend
4. Remove the old backend configuration

Since all backends implement the same interface, your handlers and middleware work without changes.
