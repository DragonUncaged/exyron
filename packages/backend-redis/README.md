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
| `skipSchemaSetup` | `boolean` | `false` | Read and check the [format marker](../../spec/FORMAT.md#the-format-marker) and never write it. For a program that only looks at a store. |

Every key and Pub/Sub channel starts with `<prefix>:`. A Redis ACL user restricted by pattern needs the keys `<prefix>:*` and the channels `<prefix>:*`, and nothing else. The [storage format](../../spec/FORMAT.md#redis-keys) lists them.

## Architecture

The Redis backend uses a hybrid data model designed for throughput:

### Hybrid List + Sorted Set

- Newly ready jobs with priority zero use a Redis list. LPUSH adds them at the left and RPOP takes them from the right.
- Jobs with other priorities and jobs handed back by a worker use a sorted set. Redis scores them by negated priority and breaks ties by their arrival number. Positive priorities leave before priority zero, and negative priorities leave after it. Fractional priorities are honoured. When both structures contain priority-zero jobs, the oldest one leaves first.

### Order

Redis claims jobs of one priority in the order they became ready. With several workers, a later job can start and finish before an earlier job another worker has claimed but has yet to start. Enqueue, immediate retry, and delayed promotion each give a job a new position behind the jobs already waiting at that priority. When a NACK includes a completion token, it applies only to that active claim. Pass the original token as `nack(jobId, { completionToken })` when replaying a worker request. Manual retries and dead-letter replays name the states they act on instead. A NACK with neither is refused for a job that was claimed under a token. Delayed jobs promoted at the same due time enter the ready queue in the order they were scheduled, including across promotion batches. Hand-backs from pause, shutdown, and recovery keep the job's original position even when they happen in separate calls.

### Blocking Dequeue (BRPOPLPUSH)

The scripts require Redis 6.0.6 or later because activation uses LPOS. [Redis command reference](https://redis.io/docs/latest/commands/lpos/)

The adapter checks both ready sources before waiting. If neither has a job, a dedicated connection waits on BRPOPLPUSH and parks the next list job in the processing list. Activation checks whether a job in the sorted set should go first and keeps the parked job recoverable until it is active or back in the queue. Only jobs entering the ready list wake a blocked connection. If a wait times out, the adapter checks both sources again, so a job waiting in the sorted set can be picked up without a list arrival.

### Storage Format

Each job is stored as one Redis hash with 14 fields when it is enqueued. The fields that the scripts need are fields of their own, and the rest is packed into one JSON field. This reduces the memory per job and the number of fields the scripts read and write.

Enqueue, claim, acknowledge, retry and recovery run as Lua scripts, so no other client can act in the middle of one. Acknowledging a job and claiming the next one is a single call, which reduces the round trips per job from 3 to 2.

The [storage format](../../spec/FORMAT.md) describes every key, field and script. The scripts themselves are in [`spec/lua`](../../spec/lua). Early versions used [other layouts](../../spec/FORMAT.md#earlier-layouts), which this version does not read: empty the queues, or start from an empty key space, before switching.

### Queue Names and Counts

`listQueues()` returns the names of the queues that have held a job. A queue stays listed after its last job is gone. A queue that only holds a pause is not listed. A key space written before the names were kept lists a queue once a job is scheduled into it, or once its name is added by hand with `SADD <prefix>:queues <name>`.

`countJobs(queue)` returns `pending`, `active` and `dead`, read from the sizes of the queue's own structures in one round trip. `scheduled`, `completed` and `failed` are left out, because Redis cannot count them without reading the jobs. A retry that waits for its delay has status `pending`, but it is not counted until it is promoted. In a key space written by an earlier version, the dead count may still include jobs that were replayed before replay removed them.

### Listings

Redis has no index of jobs by queue and state, so `listJobs(filter)` reads every job record under the prefix and filters them in the process, whatever `filter.limit` is. The limit bounds the jobs returned and the job records held in memory. It does not bound the read.

- A prefix matches as it is written: `*`, `?` and `[` in it stand for themselves.
- `SCAN` may return a key more than once while the key space changes. A listing remembers one key per matching job so that each job counts once and takes one place in the page. This memory grows with the number of matches even with a limit.

`countJobs(queue)` and `listQueues()` read no job records.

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

On `q.stop()`, a worker waiting in BRPOPLPUSH is woken with `CLIENT LIST` and `CLIENT UNBLOCK`. If Redis refuses either command, the current wait can take up to `blockTimeout`, and subsequent blocking waits are capped at one second each. With several queues taking turns on the blocking connection, those waits can add up to a few seconds. See [Shutdown and Pausing](../../docs/deployment.md#shutdown-and-pausing).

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
