# API Reference

Complete API documentation for the `@exyron/core` package.

## Exyron Class

The main entry point. Creates a micro-kernel instance that coordinates plugins, middleware, and the backend.

### Constructor

```typescript
const q = new Exyron()
```

No arguments. Configure by registering plugins with `q.use()`.

### Static Methods

#### `Exyron.from(preset, overrides?)`

Create a Exyron instance from a named preset configuration.

```typescript
static from(
  preset: string | PresetConfig,
  overrides?: Partial<PresetConfig>,
): { queue: Exyron; config: PresetConfig }
```

**Parameters:**

| Name | Type | Description |
|------|------|-------------|
| `preset` | `string \| PresetConfig` | Preset name (`'lite'`, `'saas'`, `'enterprise'`) or a custom config object |
| `overrides` | `Partial<PresetConfig>` | Additional plugins to merge into the preset |

**Returns:** `{ queue: Exyron; config: PresetConfig }` -- The queue instance and the resolved config listing required plugin names. You still need to install and `.use()` the actual plugins.

```typescript
const { queue, config } = Exyron.from('lite')
// config.plugins = ['backend-sqlite', 'scheduler', 'crash-recovery']
```

**Available presets:**

| Preset | Plugins |
|--------|---------|
| `lite` | `backend-sqlite`, `scheduler`, `crash-recovery` |
| `saas` | `backend-redis`, `tenancy`, `workflows`, `saga`, `circuit-breaker`, `backpressure`, `dashboard`, `metrics` |
| `enterprise` | `backend-postgres`, `tenancy`, `workflows`, `saga`, `exactly-once`, `audit-log`, `otel-tracing`, `schema-versioning`, `circuit-breaker`, `backpressure`, `dashboard`, `metrics` |

### Instance Properties

#### `q.isRunning: boolean`

Returns `true` after `q.start()` completes and before `q.stop()` is called.

#### `q.events: EventBusInterface`

The public event bus. Use to subscribe to lifecycle events.

```typescript
q.events.on('job:completed', (event) => { /* ... */ })
q.events.off('job:completed', handler)
```

#### `q.deadLetter`

Dead letter queue management API.

```typescript
q.deadLetter: {
  list(filter?: JobFilter): Promise<PaginatedResult<Job>>
  replay(jobId: string): Promise<void>
  replayAll(filter?: JobFilter, opts?: { dryRun?: boolean; onJob?: (job: Job) => void }): Promise<number>
  purge(opts?: { queue?: string; before?: Date }): Promise<number>
}
```

**Methods:**

| Method | Description |
|--------|-------------|
| `list(filter?)` | List dead-lettered jobs. Supports filtering by queue, name, date range, pagination. |
| `replay(jobId)` | Requeue a specific dead-lettered job. Throws if job not found or not in `dead` status. |
| `replayAll(filter?, opts?)` | Requeue all matching dead-lettered jobs, however many there are, newest first. `filter.limit` bounds the number of job records retained. Redis still reads every job record under the prefix and remembers one key per matching job during the scan, even with a limit. Returns the count of replayed jobs. With `opts.dryRun` no job is changed and the count is what a real call would replay. `opts.onJob` is called with each job. |
| `purge(opts?)` | Take jobs out of the dead letters and retain their records as `failed`. They can still be put back by ID with `retry` or `exyron jobs retry`. Returns the number of jobs the store changed. |

### Instance Methods

#### `q.use(plugin): this`

Register a plugin. Returns `this` for chaining.

```typescript
q.use(sqlite({ path: ':memory:' }))
 .use(scheduler())
 .use(crashRecovery())
```

The plugin's `init()` method is called immediately during `use()`. Throws `DUPLICATE_PLUGIN` if a plugin with the same name is already registered.

#### `q.start(): Promise<void>`

Start the queue: connect the backend and start all plugins in dependency order.

Throws `NO_BACKEND` if no backend plugin has been registered.

```typescript
await q.start()
```

#### `q.stop(opts?): Promise<StopResult>`

Stop the queue: take no new jobs, return fetched jobs that never started, wait for running handlers, stop all plugins in reverse order, then disconnect the backend. See [Shutting down](deployment.md#shutting-down).

```typescript
const { finished, returned } = await q.stop({ timeout: 10_000 })
```

| Option | Default | Description |
|--------|---------|-------------|
| `timeout` | `25000` | How long running handlers get from the start of draining, in ms, before their jobs are returned to the queue. `Infinity` for no limit. |

**Returns:** `Promise<StopResult>`. Resolves even if the storage or a plugin fails. Repeated calls share the first call's result. Each `stop()` or `stopWorkers()` call can shorten an existing drain to an earlier deadline measured from that call.

| Field | Description |
|-------|-------------|
| `finished` | Handlers that settled within the limit, whether they succeeded or failed. |
| `returned` | Jobs put back in their queue: fetched but never started, or timed out. |
| `timedOut` | Handlers still running at the limit. |
| `stranded` | Jobs left marked active because the storage could not be updated. |
| `errors` | Storage and plugin errors met while stopping. |

#### `q.stopOnSignals(opts?): () => void`

Call `q.stop()` on SIGTERM and SIGINT. Without this call Exyron installs no signal listeners. They are removed once stopping has finished, or when the returned function is called.

```typescript
q.stopOnSignals({ timeout: 10_000, onStopped: (result, signal) => process.exit(0) })
```

#### `q.pause(queue)`, `q.resume(queue)`: `Promise<void>`, `q.isPaused(queue): Promise<boolean>`

Pause and resume one queue for every process that shares the storage. See [Pausing a queue](deployment.md#pausing-a-queue). Throws `PAUSE_UNSUPPORTED` if the storage adapter cannot pause. If this process cannot return its unstarted jobs within five seconds, `pause()` rejects with `PAUSE_RETURN_FAILED` while the queue stays paused. Returns are retried if the adapter checks ownership and the failure was an error other than a timeout.

#### `q.retry(jobId, opts?): Promise<Job>`

Put a `failed` or `dead` job back in its queue as `pending`, on its next attempt. Returns the job as it was before. Throws `JOB_NOT_FOUND` if there is no such job and `INVALID_STATE` if it is in any other state. With `opts.dryRun` the checks run and the job is left as it is. The [`exyron jobs retry`](cli.md#jobs-retry) command calls this.

```typescript
const before = await q.retry(jobId)   // before.status is 'failed' or 'dead'
```

#### `q.enqueue(name, payload, opts?): Promise<string>`

Enqueue a job. Runs through the enqueue middleware pipeline, then persists via the backend.

```typescript
const jobId = await q.enqueue('email.send', {
  to: 'user@example.com',
  subject: 'Hello',
}, {
  priority: 5,
  maxRetries: 5,
  timeout: 15_000,
})
```

**Parameters:**

| Name | Type | Description |
|------|------|-------------|
| `name` | `string \| JobDefinition` | Job name, or a definition from [`defineJob`](#definejobname-schema-defaults-jobdefinition). Also used as the default queue name. |
| `payload` | `unknown` | Arbitrary job data. With a definition, typed and validated by its schema. |
| `opts` | `EnqueueOpts` | Optional settings (see below). |

**Returns:** `Promise<string>` -- The job ID (ULID).

#### `q.enqueueBulk(items): Promise<string[]>`

Bulk enqueue jobs in one storage call. Events are emitted for each job. A job that breaks a rule refuses the whole call on every store. If an ID is taken or the store fails during the call, Postgres and SQLite store none of the jobs, and Redis can have stored some of them.

```typescript
const ids = await q.enqueueBulk([
  { name: 'email.send', payload: { to: 'a@b.com' } },
  { name: 'email.send', payload: { to: 'c@d.com' }, opts: { priority: 10 } },
])
```

**Parameters:**

| Name | Type | Description |
|------|------|-------------|
| `items` | `Array<{ name: string \| JobDefinition; payload: unknown; opts?: EnqueueOpts }>` | Jobs to enqueue. Items named by a definition are all validated first; if one fails, none are stored. |

**Returns:** `Promise<string[]>` -- Array of job IDs.

Note: `enqueueBulk` bypasses the enqueue middleware pipeline and goes directly to the backend. Use `enqueue` if you need middleware processing (rate limiting, deduplication, etc.).

#### `q.processNext(queue): Promise<boolean>`

Dequeue and process the next job from a queue.

```typescript
const hadWork = await q.processNext('email.send')
```

**Parameters:**

| Name | Type | Description |
|------|------|-------------|
| `queue` | `string` | Queue name to dequeue from. |

**Returns:** `Promise<boolean>` -- `true` if a job was processed (success or failure), `false` if the queue was empty or paused, or the instance is stopping.

Processing flow:
1. Dequeues one job from the backend.
2. Looks up the registered handler by job name.
3. Runs the `process` middleware pipeline.
4. Runs the handler.
5. On success: acks the job, emits `job:completed`.
6. On failure: classifies the error, retries or dead-letters, emits `job:failed`.

#### `q.startWorker(queue, opts?): void`

Start a continuous worker pool for a queue. Jobs are automatically dequeued and processed using registered handlers. Uses blocking reads (BRPOPLPUSH) for Redis backends, polling for others.

```typescript
q.startWorker('email.send', {
  concurrency: 10,
  pollInterval: 50,
  blockTimeout: 5000,
  batchSize: 20,
})
```

**Parameters:**

| Name | Type | Description |
|------|------|-------------|
| `queue` | `string` | Queue name to consume from. |
| `opts` | `WorkerOpts` | Optional worker settings (see [WorkerOpts](#workeropts)). |

Throws `WORKER_EXISTS` if a worker is already running for the given queue. Workers are automatically stopped when `q.stop()` is called.

#### `q.stopWorkers(opts?): Promise<StopResult>`

Stop all running worker pools, with the same time limit and result as [`q.stop()`](#qstopopts-promisestopresult).

```typescript
await q.stopWorkers()
```

This is called automatically by `q.stop()`. You can also call it directly to stop workers without stopping the queue.

#### `q.handle(name, handler, opts?): void`

Register a job handler.

```typescript
q.handle('email.send', async (ctx) => {
  const { to, subject } = ctx.job.payload as any
  await sendEmail(to, subject)
  return { sent: true }
}, {
  concurrency: 5,
  timeout: 30_000,
})
```

**Parameters:**

| Name | Type | Description |
|------|------|-------------|
| `name` | `string \| JobDefinition` | Job name to handle. With a definition, `ctx.job.payload` is typed. |
| `handler` | `JobHandler` | Async function receiving `JobContext`. Return value becomes `job.result`. |
| `opts` | `HandlerOpts` | Optional handler settings. |

#### `q.pipeline(event, fn, opts?): void`

Register user middleware for a lifecycle event.

```typescript
q.pipeline('process', async (ctx, next) => {
  console.log(`Processing ${ctx.job.name}`)
  await next()
}, { phase: 'observe' })
```

**Parameters:**

| Name | Type | Description |
|------|------|-------------|
| `event` | `LifecycleEvent` | One of: `'enqueue'`, `'dequeue'`, `'process'`, `'complete'`, `'fail'`, `'retry'`, `'schedule'` |
| `fn` | `Middleware` | `(ctx: JobContext, next: () => Promise<void>) => Promise<void>` |
| `opts.phase` | `MiddlewarePhase` | One of: `'guard'`, `'validate'`, `'transform'`, `'observe'`, `'execute'`, `'finalize'`. Default: `'execute'`. |

#### `q.getExposed(namespace): Record<string, unknown> | undefined`

Get an API exposed by a plugin.

```typescript
const workflowsApi = q.getExposed('workflows')
```

---

## Types

### Job

The complete job object stored in the backend.

```typescript
interface Job {
  id: string              // ULID, auto-generated
  queue: string           // Queue name (defaults to job name)
  name: string            // Job name (matches handler registration)
  payload: unknown        // Arbitrary data

  schemaVersion?: number  // For schema-versioning plugin

  priority: number        // Higher = dequeued first. A whole number of 32 bits. Default: 0
  deadline?: Date         // Optional deadline for priority boosting
  runAt?: Date            // Future execution time (creates scheduled job)
  cron?: string           // Cron expression for recurring jobs

  tenantId?: string       // Tenant identifier for multi-tenancy

  idempotencyKey?: string // For exactly-once deduplication
  maxRetries: number      // Max retry attempts. Default: 3
  attempt: number         // Current attempt number (starts at 1)
  backoff: BackoffStrategy | BackoffFunction  // Default: 'exponential'
  backoffBase?: number    // Base delay in ms. Default: 1000
  backoffCap?: number     // Max delay in ms. Default: 300000
  backoffJitter?: boolean // +/- 25% randomization. Default: true
  timeout: number         // How long the handler may run, in ms. Default: 30000. 0: no limit

  workflowId?: string     // Set by workflows plugin
  stepId?: string         // Set by workflows plugin
  parentJobId?: string    // Set by workflows plugin

  traceId?: string        // Set by OTel tracing plugin
  spanId?: string         // Set by OTel tracing plugin

  status: JobStatus       // Current status
  result?: unknown        // Handler return value (on completion)
  error?: JobError        // Why the last failed attempt failed. Set while a retry waits, and kept if it succeeds

  createdAt: Date
  startedAt?: Date
  completedAt?: Date

  meta: Record<string, unknown>  // Arbitrary metadata
}
```

### JobStatus

```typescript
type JobStatus = 'pending' | 'scheduled' | 'active' | 'completed' | 'failed' | 'dead'
```

### EnqueueOpts

Options for `q.enqueue()`.

```typescript
interface EnqueueOpts {
  queue?: string            // Override queue name (default: job name)
  tenantId?: string         // Tenant ID for multi-tenancy
  priority?: number         // Default: 0
  deadline?: Date           // Deadline for priority boosting
  runAt?: Date              // Schedule for future execution
  cron?: string             // Cron expression for recurring jobs
  idempotencyKey?: string   // Deduplication key
  schemaVersion?: number    // Payload version, read by the schema-versioning plugin
  maxRetries?: number       // Default: 3
  timeout?: number          // Default: 30000 (30s). 0: no limit. See Job Timeouts in Getting Started
  backoff?: BackoffStrategy | BackoffFunction  // Default: 'exponential'
  backoffBase?: number      // Default: 1000 (1s)
  backoffCap?: number       // Default: 300000 (5min)
  backoffJitter?: boolean   // Default: true
  meta?: Record<string, unknown>
}
```

### HandlerOpts

```typescript
interface HandlerOpts {
  concurrency?: number  // Max concurrent executions
  timeout?: number      // Handler timeout in ms
  queue?: string        // Override queue name
}
```

### WorkerOpts

Options for `q.startWorker()`.

```typescript
interface WorkerOpts {
  /** Number of parallel handlers (default: 1) */
  concurrency?: number
  /** Blocking dequeue timeout in ms (default: 5000) */
  blockTimeout?: number
  /** Max jobs to grab per cycle (default: 2x concurrency) */
  batchSize?: number
  /** Poll interval for non-blocking backends in ms (default: 50) */
  pollInterval?: number
  /** Interval between checks for a pause made by another process in ms (default: 1000) */
  pauseCheckInterval?: number
}
```

| Option | Default | Description |
|--------|---------|-------------|
| `concurrency` | `1` | Number of handlers that can run in parallel. The worker uses a semaphore to enforce this limit. A handler that runs past its [timeout](getting-started.md#job-timeouts) no longer counts, even if it ignores `ctx.signal` and keeps running. |
| `blockTimeout` | `5000` | For blocking backends (Redis): how long to wait in BRPOPLPUSH before retrying, in ms. |
| `batchSize` | `2 * concurrency` | How many jobs to pre-fetch per Redis call. Higher values reduce round-trips but use more memory. |
| `pollInterval` | `50` | For non-blocking backends (SQLite, Postgres): sleep duration in ms when the queue is empty. |
| `pauseCheckInterval` | `1000` | How long a pause or resume made by another process can go unnoticed, in ms. One small storage call per interval, not per job. |

### BackoffStrategy

```typescript
type BackoffStrategy = 'fixed' | 'exponential' | 'linear'
type BackoffFunction = (attempt: number, error?: Error) => number
```

| Strategy | Formula | Example (base=1000) |
|----------|---------|---------------------|
| `fixed` | `base` | 1s, 1s, 1s, 1s |
| `linear` | `base * attempt` | 1s, 2s, 3s, 4s |
| `exponential` | `base * 2^(attempt-1)` | 1s, 2s, 4s, 8s |

All strategies respect `backoffCap` and apply `+/- 25%` jitter when `backoffJitter` is true.

### JobContext

Passed to handlers and middleware.

```typescript
interface JobContext {
  job: Job
  event: LifecycleEvent
  tenant?: { id: string; tier: string; [key: string]: unknown }
  trace?: { traceId: string; spanId: string }
  workflow?: { workflowId: string; stepId: string; results: Record<string, unknown> }
  results?: Record<string, unknown>
  state: Record<string, unknown>
  log: Logger
  signal: AbortSignal  // Aborts when the handler runs past job.timeout, or when shutdown returns the job to the queue

  requeue(opts?: { delay?: number; priority?: number }): void
  deadLetter(reason: string): void
  breaker(name: string, fn: () => Promise<unknown>): Promise<unknown>
  updateJob(updates: Partial<Job>): Promise<void>
  enqueue(name: string | JobDefinition, payload: unknown, opts?: EnqueueOpts): Promise<string>
}
```

### ExyronPlugin

```typescript
interface ExyronPlugin {
  name: string
  version: string
  provides?: string | string[]
  depends?: string[]
  init(kernel: Kernel): void
  start?(): Promise<void>
  stop?(): Promise<void>
  destroy?(): Promise<void>
}
```

### Kernel

The kernel interface provided to plugins during `init()`.

```typescript
interface Kernel {
  events: EventBusInterface
  pipeline(event: LifecycleEvent, fn: Middleware, opts?: { phase?: MiddlewarePhase }): void
  getBackend(): BackendAdapter
  expose(namespace: string, api: Record<string, unknown>): void
  getExposed(namespace: string): Record<string, unknown> | undefined
}
```

### BackendAdapter

```typescript
interface BackendAdapter {
  name: string
  type: string

  connect(): Promise<void>
  disconnect(): Promise<void>
  healthCheck(): Promise<boolean>

  enqueue(job: Job): Promise<string>
  enqueueBulk(jobs: Job[]): Promise<string[]>
  dequeue(queue: string, count: number): Promise<DequeuedJob[]>
  ack(jobId: string, completionToken?: string, resultJson?: string): Promise<AckResult>
  nack(jobId: string, opts?: NackOpts): Promise<boolean | void>

  getJob(jobId: string): Promise<Job | null>
  listJobs(filter: JobFilter): Promise<PaginatedResult<Job>>

  scheduleAt(job: Job, runAt: Date): Promise<string>
  pollScheduled(now: Date, limit: number): Promise<Job[]>  // Redis and Postgres ignore now

  acquireLock(key: string, ttlMs: number, token: string): Promise<boolean>
  releaseLock(key: string, token: string): Promise<void>

  atomic(ops: AtomicOp[]): Promise<boolean[] | void>

  // --- Optional methods for high-performance backends ---

  /** Whether this backend supports blocking dequeue (e.g., Redis BRPOPLPUSH) */
  supportsBlocking?: boolean

  /** Block until a job is available or timeout expires. Returns empty array on timeout. */
  blockingDequeue?(queue: string, timeoutMs: number, signal?: AbortSignal): Promise<DequeuedJob[]>

  /** Non-blocking batch pop -- grab up to `count` jobs immediately. */
  batchDequeue?(queue: string, count: number): Promise<DequeuedJob[]>

  /** Acknowledge multiple jobs in a single round-trip (pipeline). */
  ackBatch?(items: Array<{ jobId: string; completionToken?: string }>): Promise<AckResult[]>

  /** Ack current job AND dequeue next job in one atomic Lua call. */
  ackAndFetch?(
    jobId: string,
    completionToken: string | undefined,
    queue: string,
  ): Promise<{ ackResult: AckResult; nextJob: DequeuedJob | null }>

  // Optional: hand back active jobs whose completion token still matches
  returnJobs?(jobs: DequeuedJob[], opts?: { countAttempt?: boolean }): Promise<string[]>

  // Optional: pausing. Implement all three or none
  pauseQueue?(queue: string): Promise<boolean>
  resumeQueue?(queue: string): Promise<boolean>
  isQueuePaused?(queue: string): Promise<boolean>

  // Optional: what the storage holds, found without reading the jobs. Implement both or neither
  listQueues?(): Promise<string[]>
  countJobs?(queue: string): Promise<JobCounts>

  // Optional: report that the open store turned out to hold another major version of the storage format
  onFormatMismatch?(listener: (error: Error) => void): void
}
```

After a storage calls the `onFormatMismatch` listener, the kernel claims nothing more from it, hands back jobs that have not started, lets running jobs finish and emits `storage:format-mismatch`. A custom storage that keeps no [format marker](../spec/FORMAT.md#the-format-marker) leaves the method out.

`listQueues` returns the names of the queues that hold jobs, in no particular order; a storage may go on listing a queue after its last job is gone. `countJobs` returns how many jobs of a queue are in each state, as `Partial<Record<JobStatus, number>>`: a state the storage can count is always present, as 0 when the queue has no such job, and a state it cannot count without reading the jobs is left out. SQLite and Postgres count all six states. Redis counts `pending`, `active` and `dead`. The kernel does not need either method; the [command-line tool](cli.md#queues) does.

`listJobs` settles ties in the sort order by job ID, so a listing read a page at a time neither repeats nor skips a job.

The optional methods `blockingDequeue`, `batchDequeue`, `ackBatch` and `ackAndFetch` are used by `startWorker()` when available. The Redis backend implements all of them. SQLite and Postgres backends use standard `dequeue()` with polling.

`ack` completes a job only while it is active under the given `completionToken`. Otherwise it changes nothing and returns `alreadyCompleted: true`, also when the job is waiting for a retry or was handed to another worker. The worker then emits `job:storage-error` with the code `COMPLETION_REFUSED` instead of `job:completed`.

`ack` stores `resultJson`, the handler's return value as JSON, and `getJob` and `listJobs` return it as `result`.

A `nack` that carries the job's `completionToken` returns whether it applied to the active claim under that token. Repeating it, for example after a lost reply, changes nothing once the job is back in its queue or with another worker. A `nack` with `fromStatuses` checks the current status in the same storage operation as the update. It returns `false` for a missing job or a status outside that list. An empty list matches no statuses. When both guards are supplied, both must match. A `nack` with neither is refused, like an `ack` without a token, for a job that was claimed under one. A caller that does not hold the job names the states it acts on with `fromStatuses`. Manual retries, dashboard retries, dead-letter replays and purges pass a status guard and take only `false` to mean that the write did not apply. A storage that does not implement `fromStatuses` ignores it and returns nothing, so a retry there keeps the earlier behaviour: it reports success, and it is not protected against the job changing state between the check and the write.

`acquireLock` takes a lease that nobody else can take until it is released or `ttlMs` has passed. Both `acquireLock` and `releaseLock` require a token. Use a new token for each acquisition. A release ends only the lease taken under that token.

An atomic `update` may include a `completionToken`. SQLite, Redis, and Postgres apply a tokened update with fields only while the job is active and the stored token matches. Without a token the update applies in any state. An update with fields does not apply if the job does not exist. `atomic` returns, for each operation, whether it applied. An update without fields changes nothing and counts as applied without checking the job. `ctx.updateJob` throws `UPDATE_REFUSED` when its update did not apply. Both `atomic` on the built-in stores and `ctx.updateJob` reject updates naming `id`, `queue` or `status`, or setting a `priority` that is not a whole number of 32 bits, with `INVALID_UPDATE`. A new `priority` also moves a waiting job to its new place.

All three backends implement `returnJobs`, the pause methods and `recoverStaleJobs(queue, maxAgeMs)`, which each worker calls every 30 seconds to put back the [jobs of a dead process](plugins/backends.md#jobs-of-a-dead-process). While a queue is paused, an adapter's `dequeue`, `batchDequeue`, `blockingDequeue` and `ackAndFetch` must not hand out jobs from it. Without `returnJobs`, shutdown returns jobs through `nack` and `atomic`, and passes the completion token to both.

### EventBusInterface

```typescript
interface EventBusInterface {
  on(event: string, handler: EventHandler): void
  off(event: string, handler: EventHandler): void
  emit(event: string, data: unknown, source?: string): void
}

type EventHandler<T = unknown> = (event: ExyronEvent<T>) => void | Promise<void>
```

### ExyronEvent

```typescript
interface ExyronEvent<T = unknown> {
  type: string        // Event name (e.g., 'job:completed')
  timestamp: Date
  source: string      // 'kernel', plugin name, etc.
  data: T
  traceId?: string
}
```

### JobFilter

```typescript
interface JobFilter {
  queue?: string
  status?: JobStatus | JobStatus[]
  tenantId?: string
  name?: string
  from?: Date
  to?: Date
  limit?: number       // Default: backend-specific
  offset?: number      // Default: 0
  sortBy?: 'createdAt' | 'priority' | 'runAt'
  sortOrder?: 'asc' | 'desc'
}
```

### PaginatedResult

```typescript
interface PaginatedResult<T> {
  data: T[]
  total: number
  limit: number
  offset: number
  hasMore: boolean
}
```

### NackOpts

```typescript
interface NackOpts {
  requeue?: boolean      // Requeue the job for retry
  delay?: number         // Delay before requeue (ms)
  deadLetter?: boolean   // Move to dead letter queue
  reason?: string        // Why the attempt failed. Stored as the job's error
  completionToken?: string // Apply only while the job is held under this token
}
```

### JobError

```typescript
interface JobError {
  message: string
  code?: string
  stack?: string
  category?: 'transient' | 'validation' | 'rate-limit' | 'fatal' | 'unknown'
  retryable: boolean
}
```

### MiddlewarePhase

```typescript
type MiddlewarePhase = 'guard' | 'validate' | 'transform' | 'observe' | 'execute' | 'finalize'
```

### LifecycleEvent

```typescript
type LifecycleEvent = 'enqueue' | 'dequeue' | 'process' | 'complete' | 'fail' | 'retry' | 'schedule'
```

### Logger

```typescript
interface Logger {
  debug(msg: string, data?: Record<string, unknown>): void
  info(msg: string, data?: Record<string, unknown>): void
  warn(msg: string, data?: Record<string, unknown>): void
  error(msg: string, data?: Record<string, unknown>): void
}
```

---

## Error Classes

All errors extend `ExyronError` which has a `code` property.

| Error | Code | When |
|-------|------|------|
| `ExyronError` | varies | Base error class |
| `PluginError` | `PLUGIN_ERROR` | Plugin-specific error |
| `DependencyError` | `MISSING_DEPENDENCY` | Plugin requires a missing dependency |
| `CircularDependencyError` | `CIRCULAR_DEPENDENCY` | Plugin dependency cycle detected |
| `RateLimitError` | `RATE_LIMIT_EXCEEDED` | Tenant exceeded rate limit |
| `DuplicateJobError` | `DUPLICATE_JOB` | Job with same idempotency key exists |
| `SchemaError` | `SCHEMA_MISMATCH` | Payload does not match expected schema |
| `PayloadValidationError` | `INVALID_PAYLOAD` | Payload rejected at enqueue by its job definition. Has `jobName`, `issues` (`path` and `received` kind) and, from `enqueueBulk`, `itemIndex` |

`q.enqueue()` and `q.enqueueBulk()` throw an `ExyronError` with the code `NOT_STARTED` before `q.start()` is called or once shutdown stops admitting new enqueues, or `NO_BACKEND` if no storage plugin is registered. During shutdown, enqueues are accepted while workers finish their jobs. New enqueues are refused while `stop()` waits for earlier enqueues and after it finishes. While `start()` is on its way they wait until the storage is connected, and fail with its error if it fails. An ID is returned and `job:enqueued` is sent only for a job the storage has taken, unless a plugin takes over enqueue by skipping `next()`, as job fusion and workflows do. In that case, the ID is the one documented by the plugin.

The storage backends throw an `ExyronError` with one of these codes, and store nothing for that job:

| Code | When |
|------|------|
| `JOB_EXISTS` | A job with this ID is stored already, in any state |
| `INVALID_JOB` | The job has an empty ID, no payload, a negative `maxRetries`, status `active`, or a `priority` that is not a whole number from -2147483648 to 2147483647. In `enqueueBulk`, no job of the call is stored |
| `INVALID_QUEUE` | The queue is named `job` or `lock`. Its keys on Redis would be those of a job or a lock |
| `INVALID_UPDATE` | An atomic `update` or `ctx.updateJob` names `id`, `queue` or `status`, or sets a `priority` that `INVALID_JOB` would refuse |
| `FORMAT_MISMATCH` | The store holds [another major version of the storage format](deployment.md#storage-format-mismatch), a format marker that cannot be read, or a jobs table that an earlier version made on Postgres or SQLite. `q.start()` throws it, and so do adding and fetching jobs if the version changes later |

A stored job that can no longer be read goes to the dead letters when it is claimed, with the reason, and the other jobs of that claim are processed.

Record and map keys can appear in issue paths.

```typescript
import { ExyronError, RateLimitError } from '@exyron/core'

try {
  await q.enqueue('email.send', payload)
} catch (err) {
  if (err instanceof RateLimitError) {
    console.log(`Rate limited. Retry after ${err.retryAfter}ms`)
  }
}
```

---

## Exported Utilities

### `defineJob(name, schema, defaults?): JobDefinition`

Bind a job name to a payload schema and optional default `EnqueueOpts`. The schema can be any [Standard Schema v1](https://standardschema.dev) implementation, with synchronous or asynchronous validation. Pass the definition to `q.enqueue`, `q.enqueueBulk`, `q.handle` or `ctx.enqueue` in place of the name. Options given at enqueue replace the defaults one by one. Throws `INVALID_JOB_DEFINITION` for an empty name or an unsupported schema.

`JobInput<typeof def>` and `JobOutput<typeof def>` give the payload types before and after validation. See [Typed Jobs](getting-started.md#typed-jobs) for a walkthrough.

### `errorMessage(thrown): string`, `toError(thrown): Error`

JavaScript can throw anything, and an error can have an empty message: a refused connection to `localhost` is an `AggregateError` without one. `errorMessage` gives a text for whatever was thrown. It is never empty, and the function never throws. For an error without a message it is what the errors inside it say, else its `code`, else its `name`. `toError` returns an `Error` as it is, and wraps anything else in a new one with that text.

```typescript
import { errorMessage } from '@exyron/core'

q.events.on('queue:fetch-error', ({ data }) => {
  const { queue, task, error } = data as { queue?: string; task?: string; error: Error }
  console.error(`Cannot ${task ? `do the task "${task}"` : 'fetch'} for ${queue ?? 'all queues'}: ${errorMessage(error)}`)
})
```

The error stored with a job and the texts in the job events are made with `errorMessage` already.

### `createJob(name, payload, opts?): Job`

Create a Job object with defaults applied. Used internally by `q.enqueue()`.

### `generateId(): string`

Generate a ULID string. Used internally for job IDs.

### `createContext(job, event, internals): JobContext`

Create a JobContext for middleware execution. Used internally.

### `QueueEvents`

Hears from any process which jobs of a queue on Redis completed or were dead-lettered.

```typescript
import { QueueEvents } from '@exyron/core'

const events = new QueueEvents({ url: 'redis://localhost:6379', queue: 'emails' })
await events.start()
events.on('completed', ({ jobId, result }) => console.log(jobId, result))
events.on('failed', ({ jobId, error }) => console.log(jobId, error))
const result = await events.waitUntilFinished(jobId, 30_000)
await events.stop()
```

The store sends the id and the outcome. The listener reads the result from the job's record, and only if a handler is there for the event. If the record is gone by then, for example deleted or evicted, `completed` still arrives, with `result` not set. A job that returned nothing looks the same.

Events arrive in the order in which the jobs ended. After a lost connection the listener delivers what it missed, each event once. Lost are only events from the time without a connection that the stream, which keeps about 500 events of the queue, has dropped before the listener reads it. `waitUntilFinished` also settles if the job had ended before the call. If the job's record is gone, a call made after the job ended times out.

### `EventBus`

The event bus class. Instantiated internally by the kernel.

### `PluginRegistry`

The plugin registry class. Instantiated internally by the kernel.

### `MiddlewarePipeline`

The middleware pipeline class. Instantiated internally by the kernel.

### `presets`

The presets configuration object:

```typescript
import { presets } from '@exyron/core'

console.log(presets.lite.plugins)
// ['backend-sqlite', 'scheduler', 'crash-recovery']
```
