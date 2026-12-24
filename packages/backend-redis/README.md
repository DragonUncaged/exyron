# @exyron/backend-redis

> Redis backend for Exyron. High-throughput production storage using ioredis.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @exyron/core @exyron/backend-redis
```

## Usage

```typescript
import { Exyron } from '@exyron/core'
import { redis } from '@exyron/backend-redis'

const q = new Exyron()
q.use(redis({ host: 'localhost', port: 6379 }))

q.handle('email.send', async (ctx) => {
  const { to, subject } = ctx.job.payload as any
  await sendEmail(to, subject)
  return { sent: true }
})

await q.start()

// Start a worker pool with concurrency:10
q.startWorker('email.send', { concurrency: 10 })

await q.enqueue('email.send', { to: 'alice@example.com', subject: 'Hello' })
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `host` | `string` | `'localhost'` | Redis host |
| `port` | `number` | `6379` | Redis port |
| `password` | `string` | - | Redis password |
| `db` | `number` | `0` | Redis database number |
| `url` | `string` | - | Full Redis connection URL |
| `keyPrefix` | `string` | `'exyron'` | Redis namespace prefix |

Every key and Pub/Sub channel starts with `<prefix>:`. A Redis ACL user restricted by pattern needs the keys `<prefix>:*` and the channels `<prefix>:*`, and nothing else. See [Key Layout](#key-layout).

## Architecture

The Redis backend uses a hybrid data model designed for throughput:

### Hybrid List + Sorted Set

- Newly ready jobs with priority zero use a Redis list. LPUSH adds them at the left and RPOP takes them from the right.
- Jobs with other priorities and jobs handed back by a worker use a sorted set. Redis scores them by negated priority and breaks ties by their arrival number. Positive priorities leave before priority zero, and negative priorities leave after it. Fractional priorities are honoured. When both structures contain priority-zero jobs, the oldest one leaves first.

### Order

Redis claims jobs of one priority in the order they became ready. With several workers, a later job can start and finish before an earlier job another worker has claimed but has yet to start. Enqueue, immediate retry, and delayed promotion each give a job a new position behind the jobs already waiting at that priority. When a NACK includes a completion token, it applies only to that active claim. Pass the original token as `nack(jobId, { completionToken })` when replaying a worker request. Tokenless NACKs retain the existing behavior used by dead-letter replay and purge. Delayed jobs promoted at the same due time enter the ready queue in the order they were scheduled, including across promotion batches. Hand-backs from pause, shutdown, and recovery keep the job's original position even when they happen in separate calls.

### Blocking Dequeue (BRPOPLPUSH)

The scripts require Redis 6.0.6 or later because activation uses LPOS. [Redis command reference](https://redis.io/docs/latest/commands/lpos/)

The adapter checks both ready sources before waiting. If neither has a job, a dedicated connection waits on BRPOPLPUSH and parks the next list job in the processing list. Activation checks whether a job in the sorted set should go first and keeps the parked job recoverable until it is active or back in the queue. Only jobs entering the ready list wake a blocked connection. If a wait times out, the adapter checks both sources again, so a job waiting in the sorted set can be picked up without a list arrival.

### Hash Field Packing

Each job is stored as a Redis hash with 14 fields when it is enqueued (down from ~30):

- **Hot fields** (individual hash fields): `id`, `queue`, `name`, `payload`, `status`, `priority`, `attempt`, `max_retries`, `completion_token`, `created_at`, `started_at`, `completed_at`, `_arrival`
- **Cold fields** (packed into `_ext` JSON blob): backoff settings, workflow IDs, tenant IDs, trace IDs, schema version, metadata, deadlines, cron expressions, and the run time, result and error a job is enqueued with

This reduces memory per job and the number of fields Lua scripts need to read/write.

What is recorded about a job later gets a field of its own, because a script cannot rewrite the `_ext` blob: `result` (JSON) on ack, `error` (JSON) on a failed, dead or retried job, `run_at` (milliseconds, or empty once a retry no longer waits) on a retry or when the job is scheduled, and `result`, `error` and `meta` from `ctx.updateJob()`. A reader takes such a field when it is set and the value in `_ext` otherwise. The hash keeps `_arrival` while the job is ready or held. A delayed job also stores `_scheduled_member` while it waits for promotion. A job waits in the ready sources or in the scheduled set, never in both: a retry or an enqueue that makes a scheduled job ready takes it out of the scheduled set, and scheduling or delaying a waiting job takes it out of the ready sources.

### Lua Scripts

All critical operations are implemented as atomic Lua scripts:

- **DEQUEUE_SCRIPT** -- Take N job IDs, in priority and arrival order and activate them atomically.
- **ACTIVATE_SCRIPT** -- Activate or put back the parked job before removing its ID from processing.
- **ACK_AND_FETCH_SCRIPT** -- Ack the current job AND dequeue the next in a single call (reduces per-job round-trips from 3 to 2).
- **RETURN_JOBS_SCRIPT** -- Put jobs this worker still holds back in the queue, on shutdown or when the queue is paused.
- **NACK_SCRIPT** -- Handles requeue (immediate or delayed), dead-letter, and fail in one call.
- **ENQUEUE_SCRIPT** -- Store a queue batch and reserve consecutive arrival numbers before recording jobs. Large batches run in chunks in the same pipeline.
- **POLL_SCHEDULED_SCRIPT** -- Move due jobs from the scheduled sorted set to the ready list or the priority sorted set.
- **CONFIRM_HELD_SCRIPT** -- Record that this process still holds its jobs.
- **RECOVER_STALE_SCRIPT** -- Put back the jobs of workers that are gone.

### Key Layout

`<prefix>` is `keyPrefix` and `<queue>` a queue name.

| Key | Type | Holds |
|-----|------|-------|
| `<prefix>:job:<id>` | hash | One job |
| `<prefix>:<queue>:ready` | list | IDs of jobs that entered ready at priority zero. The oldest is at the right end |
| `<prefix>:<queue>:priority` | sorted set | Jobs with nonzero priority and returned jobs. Score is negated priority and each member is a 19-digit arrival number followed by a colon and the job ID |
| `<prefix>:<queue>:seq` | string | Counter that numbers arrivals into both ready sources |
| `<prefix>:<queue>:active` | sorted set | IDs of jobs handed out; the score is when their holder last confirmed them (Redis server time, ms) |
| `<prefix>:<queue>:processing` | list | IDs a blocking fetch has popped and not yet activated |
| `<prefix>:<queue>:dead` | sorted set | IDs of dead-lettered jobs, scored by time |
| `<prefix>:<queue>:events`, `<prefix>:<queue>:events:stream` | channel, stream | Completion and failure events |
| `<prefix>:scheduled` | sorted set | Delayed jobs of all queues, scored by due time with a 19-digit scheduling sequence before each job ID |
| `<prefix>:scheduled-seq` | string | Counter shared by initial scheduling and delayed retries |
| `<prefix>:paused` | set | Names of the paused queues |
| `<prefix>:lock:<name>` | string | The token for the current lease |

Changes from earlier layouts, which this version does not read: `ready` was pushed and popped at the same end; `active` was a plain set and each job hash had a `_started_ms` field; the pause flag was a key per queue outside the prefix (`<encoded prefix>/paused/<encoded queue>`); `seq` did not exist; a lock held `1`; the priority and scheduled sets used bare job IDs and there was no scheduled counter. Empty the queues, or start from an empty key space, before switching.

### Recovering the Jobs of a Dead Worker

Every 20 seconds each connected adapter confirms the jobs it has handed out and that were not yet acked, nacked or returned. Every 30 seconds each worker calls `recoverStaleJobs(queue, 60_000)`, which puts back:

- every active job that nobody has confirmed for 60 seconds, and
- every ID left in the processing list, which is a job a blocking fetch popped and could neither activate nor return to the queue. The processing entry survives an activation error.

So a job whose process died, lost Redis, or never received the answer that handed it the job is queued again within 90 seconds, with the attempt count it had, and an acknowledgement that still arrives from the old holder is refused. At the next check, each parked ID is removed from the processing list as soon as it is queued again. An unreadable parked job stays in the processing list and moves behind the other entries so recovery can continue and try it again after repair. A failed retry keeps its active lease so recovery can find it. A job that is merely slow is confirmed for as long as its handler may run, and recovery never queues it again for that reason.

What this cannot tell apart:

- A process whose event loop is blocked for more than about 40 seconds at a stretch cannot confirm anything and looks dead, so its jobs may run a second time.
- A process that is alive but whose handler never settles keeps confirming the job until the handler's [`timeout`](../../docs/getting-started.md#job-timeouts) fails the attempt. With `timeout: 0` the job stays active until the process ends.
- A job fetched for an HTTP or gRPC worker is confirmed by the server process that fetched it. If the remote worker dies the job stays active while that process lives, and if the server process stops the job is queued again after 60 seconds even when the remote worker is still running it.
- The check runs in workers, per queue. A queue with no running worker (only `processNext()`, or only remote workers) has nothing recovered until a worker for it starts.

### Locks

Both lock calls require a token. `releaseLock(key, token)` deletes a lock only if it was taken with the same token and has not run out since. With a new token for each acquisition, a late release never deletes a newer lock.

### Pausing and Shutdown

The names of the paused queues are in the set `<prefix>:paused`, which the Lua scripts check before handing out a job. If a blocked worker pops a job from a paused queue, the job goes straight back. Shutdown closes the blocking connection even if Redis has yet to finish its readiness handshake.

On `q.stop()`, a worker waiting in BRPOPLPUSH is woken with `CLIENT LIST` and `CLIENT UNBLOCK`. If the Redis user may not run those commands, stopping an idle worker takes up to `blockTimeout`. See [Shutdown and Pausing](../../docs/deployment.md#shutdown-and-pausing).

## Performance

| Metric | Exyron Redis | BullMQ Redis |
|--------|---------------|-------------|
| Processing throughput | **7,989 jobs/sec** | 6,187 jobs/sec |

Benchmark: 5,000 jobs, concurrency:10, no-op handler, measured after ack. Exyron is **1.29x faster** than BullMQ.

## When to Use

- Production multi-worker deployments
- High-throughput job processing (7,989+ jobs/sec)
- Real-time applications needing sub-millisecond latency
- When you already have Redis in your infrastructure

## Exports

- `redis(opts?)` -- Plugin factory function
- `RedisBackendAdapter` -- The adapter class
- `serializeJobToHash(job)` -- Serialize a Job to a Redis hash (hot/cold field packing)
- `deserializeJobFromHash(hash)` -- Deserialize a Redis hash back to a Job

## Documentation

See [Backend Plugins](../../docs/plugins/backends.md) for detailed configuration and migration guides.

## License

MIT
