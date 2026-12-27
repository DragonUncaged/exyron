import type { JobDefinition, JobInput } from './define-job.js'

// === Job Types ===

export type JobStatus = 'pending' | 'scheduled' | 'active' | 'completed' | 'failed' | 'dead'

export type BackoffStrategy = 'fixed' | 'exponential' | 'linear'
export type BackoffFunction = (attempt: number, error?: Error) => number

export interface JobError {
  message: string
  code?: string
  stack?: string
  category?: 'transient' | 'validation' | 'rate-limit' | 'fatal' | 'unknown'
  retryable: boolean
}

export interface Job {
  id: string
  queue: string
  name: string
  payload: unknown

  schemaVersion?: number

  priority: number
  deadline?: Date
  runAt?: Date
  cron?: string

  tenantId?: string

  idempotencyKey?: string
  maxRetries: number
  attempt: number
  backoff: BackoffStrategy | BackoffFunction
  backoffBase?: number
  backoffCap?: number
  backoffJitter?: boolean
  /** Milliseconds the handler may run before the attempt fails. Zero means no limit. */
  timeout: number

  workflowId?: string
  stepId?: string
  parentJobId?: string

  traceId?: string
  spanId?: string

  status: JobStatus
  result?: unknown
  error?: JobError

  createdAt: Date
  startedAt?: Date
  completedAt?: Date

  meta: Record<string, unknown>
}

export interface TypedJob<TPayload> extends Job {
  payload: TPayload
}

// === Enqueue Options ===

export interface EnqueueOpts {
  queue?: string
  tenantId?: string
  priority?: number
  deadline?: Date
  runAt?: Date
  cron?: string
  idempotencyKey?: string
  /** Payload schema version, read by the schema-versioning plugin */
  schemaVersion?: number
  maxRetries?: number
  /** Milliseconds the handler may run before the attempt fails (default: 30000). Zero means no limit. */
  timeout?: number
  backoff?: BackoffStrategy | BackoffFunction
  backoffBase?: number
  backoffCap?: number
  backoffJitter?: boolean
  meta?: Record<string, unknown>
}

// === Backend Types ===

export interface DequeuedJob extends Job {
  completionToken: string
}

export interface AckResult {
  /**
   * True when the completion was refused and nothing was changed: the job is not active, or
   * not under this token. The name is older than the rule.
   */
  alreadyCompleted: boolean
}

export interface NackOpts {
  requeue?: boolean
  delay?: number
  deadLetter?: boolean
  /** Why the attempt failed. Read back as the job's `error`, also while it waits for a retry. */
  reason?: string
  /**
   * The token the job was handed out with. The nack then applies only while the job is
   * still held under it, so repeating a nack cannot take the job from its next holder.
   * Without a token, name the states to act on in `fromStatuses`. A nack with neither is
   * refused for a job that was claimed under a token.
   */
  completionToken?: string
  /**
   * Apply only when the current status matches one of these states. A storage that
   * does not know this guard ignores it and returns nothing. Retries, including
   * dashboard retries, dead-letter replays and purges use this guard to check
   * the state at the time of the write.
   */
  fromStatuses?: readonly JobStatus[]
}

export interface JobFilter {
  queue?: string
  status?: JobStatus | JobStatus[]
  tenantId?: string
  name?: string
  from?: Date
  to?: Date
  /** Defaults to 50 for storage listings. Infinity returns all matches. */
  limit?: number
  offset?: number
  sortBy?: 'createdAt' | 'priority' | 'runAt'
  sortOrder?: 'asc' | 'desc'
}

export interface PaginatedResult<T> {
  data: T[]
  total: number
  limit: number
  offset: number
  hasMore: boolean
}

/**
 * How many of a queue's jobs are in each state. A state the storage cannot count
 * without reading the jobs is left out.
 */
export type JobCounts = Partial<Record<JobStatus, number>>

export type AtomicOp =
  | { type: 'enqueue'; job: Job }
  | { type: 'ack'; jobId: string; completionToken?: string }
  | { type: 'nack'; jobId: string; opts?: NackOpts }
  /** `updates` must not hold a status. */
  | { type: 'update'; jobId: string; updates: Partial<Job>; completionToken?: string }

export interface BackendAdapter {
  name: string
  type: string

  /** Throws an error with the code `FORMAT_MISMATCH`, and changes nothing, if the store holds another major version of the storage format. */
  connect(): Promise<void>
  disconnect(): Promise<void>
  healthCheck(): Promise<boolean>

  /** Throws an error with the code `JOB_EXISTS` if the id is taken. The same goes for the other ways to add a job. */
  enqueue(job: Job): Promise<string>
  enqueueBulk(jobs: Job[]): Promise<string[]>
  dequeue(queue: string, count: number): Promise<DequeuedJob[]>
  /** Completes a job only while it is active under this token. An active job without a token takes none. */
  ack(jobId: string, completionToken?: string, resultJson?: string): Promise<AckResult>
  /**
   * A guarded nack returns whether it applied, including false for a missing job. Only
   * `false` means that it did not apply: no result counts as applied.
   */
  nack(jobId: string, opts?: NackOpts): Promise<boolean | void>

  getJob(jobId: string): Promise<Job | null>
  listJobs(filter: JobFilter): Promise<PaginatedResult<Job>>

  scheduleAt(job: Job, runAt: Date): Promise<string>
  /**
   * Promotes the jobs that are due. `now` is the caller's clock, never a time in the future: a store
   * without a clock of its own goes by it, and one that has a clock (Redis, Postgres) ignores it.
   */
  pollScheduled(now: Date, limit: number): Promise<Job[]>

  /**
   * Take a lease on `key` for `ttlMs`. Returns false while anyone holds it, the caller
   * included. Pass a new `token` for each acquisition, and the same one to `releaseLock`.
   */
  acquireLock(key: string, ttlMs: number, token: string): Promise<boolean>
  /**
   * Give up the lease taken with `token`. Does nothing if that lease has run out, even
   * when the key has been taken again since.
   */
  releaseLock(key: string, token: string): Promise<void>

  /**
   * May return, for each operation, whether it applied. An update without fields changes
   * nothing and counts as applied without checking the job. An update with fields does not
   * apply if the job does not exist.
   */
  atomic(ops: AtomicOp[]): Promise<boolean[] | void>

  /** Whether this backend supports blocking dequeue */
  supportsBlocking?: boolean

  /**
   * Block until a job is available or timeout expires.
   * Returns empty array on timeout. Uses BRPOPLPUSH (Redis) or LISTEN/NOTIFY (Postgres).
   * IMPORTANT: This blocks the connection — caller must use a dedicated connection.
   * When `signal` aborts, stop waiting and return early if possible. A job already
   * taken from the queue must still be returned to the caller. Call `onClaim`
   * once a job has been taken if its activation still requires an await.
   */
  blockingDequeue?(queue: string, timeoutMs: number, signal?: AbortSignal, onClaim?: () => void): Promise<DequeuedJob[]>

  /**
   * Non-blocking batch pop — grab up to `count` jobs immediately.
   * Called after blockingDequeue unblocks to grab more jobs in the same cycle.
   */
  batchDequeue?(queue: string, count: number): Promise<DequeuedJob[]>

  /**
   * Acknowledge multiple jobs in a single round-trip (pipeline).
   */
  ackBatch?(items: Array<{ jobId: string; completionToken?: string }>): Promise<AckResult[]>

  /**
   * Ack current job AND dequeue the next job in one atomic Lua call (3→2 calls/job).
   * Returns ack result for current job and optionally the next dequeued job.
   */
  ackAndFetch?(jobId: string, completionToken: string | undefined, queue: string, resultJson?: string): Promise<{ ackResult: AckResult; nextJob: DequeuedJob | null }>

  /**
   * Recover the active jobs of workers that are gone: jobs that no live process has
   * confirmed holding for maxAgeMs. How long a job has been running must not count,
   * or a slow job would run twice. Moves them back to the queue for re-processing.
   * Returns the IDs of recovered jobs.
   */
  recoverStaleJobs?(queue: string, maxAgeMs: number): Promise<string[]>

  /**
   * Put active jobs back in their queue, ahead of newer jobs. They are given in the
   * order they were fetched and should come out again in that order. A job whose
   * completion token no longer matches is held by someone else and must be left alone.
   * `countAttempt` uses up one attempt; without it the job keeps the count it had.
   * Returns the IDs of the jobs that were put back.
   */
  returnJobs?(jobs: DequeuedJob[], opts?: { countAttempt?: boolean }): Promise<string[]>

  /**
   * Pause a queue for every process using this storage, until `resumeQueue`.
   * While paused, `dequeue`, `batchDequeue`, `blockingDequeue` and `ackAndFetch`
   * must not hand out jobs from it. Returns false if it was already paused.
   * Implement all three pause methods or none.
   */
  pauseQueue?(queue: string): Promise<boolean>

  /** Undo `pauseQueue`. Returns false if the queue was not paused. */
  resumeQueue?(queue: string): Promise<boolean>

  isQueuePaused?(queue: string): Promise<boolean>

  /**
   * Names of the queues that hold jobs, in no particular order. A storage may go on
   * listing a queue after its last job is gone. Implement this and `countJobs`, or neither.
   */
  listQueues?(): Promise<string[]>

  /**
   * How many jobs of a queue are in each state, found without reading the jobs.
   * A state this storage can count is always present, as 0 when the queue has no such
   * job. A state it cannot count that way is left out.
   */
  countJobs?(queue: string): Promise<JobCounts>

  /**
   * Have `listener` called if the store turns out, while it is open, to hold another major
   * version of the storage format. From then on the store refuses to add jobs and to hand
   * them out, with the code `FORMAT_MISMATCH`, and still takes the outcome of a claimed job.
   */
  onFormatMismatch?(listener: (error: Error) => void): void
}

// === Replay Types ===

export interface ReplayOpts {
  /** Check and report as usual, but leave every job as it is */
  dryRun?: boolean
}

export interface ReplayAllOpts extends ReplayOpts {
  /** Called with each job as it was before it is put back, or would be in a dry run */
  onJob?: (job: Job) => void
}

// === Event Types ===

export interface ExyronEvent<T = unknown> {
  type: string
  timestamp: Date
  source: string
  data: T
  traceId?: string
}

// === Middleware Types ===

export type MiddlewarePhase = 'guard' | 'validate' | 'transform' | 'observe' | 'execute' | 'finalize'

export type LifecycleEvent = 'enqueue' | 'dequeue' | 'process' | 'complete' | 'fail' | 'retry' | 'schedule'

export interface JobContext {
  job: Job
  event: LifecycleEvent
  tenant?: { id: string; tier: string; [key: string]: unknown }
  trace?: { traceId: string; spanId: string }
  workflow?: { workflowId: string; stepId: string; results: Record<string, unknown> }
  results?: Record<string, unknown>
  state: Record<string, unknown>
  requeue(opts?: { delay?: number; priority?: number }): void
  deadLetter(reason: string): void
  breaker(name: string, fn: () => Promise<unknown>): Promise<unknown>
  updateJob(updates: Partial<Job>): Promise<void>
  enqueue<D extends JobDefinition>(job: D, payload: JobInput<D>, opts?: EnqueueOpts): Promise<string>
  enqueue(name: string, payload: unknown, opts?: EnqueueOpts): Promise<string>
  log: Logger
  /**
   * Aborts when the handler has run for longer than `job.timeout`, or when shutdown reaches
   * its time limit and this job goes back to its queue. Nothing can stop the handler from
   * outside. From then on its outcome is ignored, so it should stop working.
   */
  signal: AbortSignal
}

export type Middleware = (ctx: JobContext, next: () => Promise<void>) => Promise<void>

export interface MiddlewareEntry {
  phase: MiddlewarePhase
  fn: Middleware
  pluginName: string
}

// === Plugin Types ===

export interface Kernel {
  events: EventBusInterface
  pipeline(event: LifecycleEvent, fn: Middleware, opts?: { phase?: MiddlewarePhase }): void
  getBackend(): BackendAdapter
  fetchJobs?(queue: string, count: number): Promise<DequeuedJob[]>
  expose(namespace: string, api: Record<string, unknown>): void
  getExposed(namespace: string): Record<string, unknown> | undefined
}

export interface ExyronPlugin {
  name: string
  version: string
  /** Storage plugins must declare `provides: 'backend'` so `stop()` can drain admitted enqueues before the plugin disconnects storage. */
  provides?: string | string[]
  depends?: string[]
  init(kernel: Kernel): void
  start?(): Promise<void>
  stop?(): Promise<void>
  destroy?(): Promise<void>
}

// === Logger ===

export interface Logger {
  debug(msg: string, data?: Record<string, unknown>): void
  info(msg: string, data?: Record<string, unknown>): void
  warn(msg: string, data?: Record<string, unknown>): void
  error(msg: string, data?: Record<string, unknown>): void
}

// === Event Bus Interface ===

export type EventHandler<T = unknown> = (event: ExyronEvent<T>) => void | Promise<void>

export interface EventBusInterface {
  on(event: string, handler: EventHandler): void
  off(event: string, handler: EventHandler): void
  emit(event: string, data: unknown, source?: string): void
}

// === Handler Types ===

export interface HandlerOpts {
  concurrency?: number
  timeout?: number
  queue?: string
}

export type JobHandler = (ctx: JobContext) => Promise<unknown>

// === Worker Types ===

export interface WorkerOpts {
  /** Number of parallel worker loops (default: 1) */
  concurrency?: number
  /** Milliseconds to wait in blocking dequeue before retrying (default: 5000) */
  blockTimeout?: number
  /** Max jobs to grab per cycle (default: max(concurrency * 2, 10)) */
  batchSize?: number
  /** Milliseconds between polls for non-blocking backends (default: 50) */
  pollInterval?: number
  /** Milliseconds between checks for a pause or resume made by another process (default: 1000) */
  pauseCheckInterval?: number
}

// === Shutdown Types ===

export interface StopOpts {
  /**
   * Milliseconds to wait for running handlers before returning their jobs to the
   * queue (default: 25000). Use `Infinity` for no limit.
   */
  timeout?: number
}

export interface StopResult {
  /** Handlers that settled within the limit, whether they succeeded or failed */
  finished: number
  /** Jobs put back in their queue: fetched but never started, or timed out */
  returned: number
  /** Handlers still running at the limit */
  timedOut: number
  /** Jobs left marked active because the storage could not be updated */
  stranded: number
  /** Storage and plugin errors met while stopping */
  errors: Error[]
}

export interface StopOnSignalsOpts extends StopOpts {
  /** Called once `stop()` has finished and the signal listeners are gone */
  onStopped?: (result: StopResult, signal: 'SIGTERM' | 'SIGINT') => void
}
