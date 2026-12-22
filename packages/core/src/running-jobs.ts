import type { BackendAdapter, DequeuedJob, EventBusInterface, StopOpts, StopResult } from './types.js'
import { ModulqError } from './errors.js'

/** Below the 30 seconds Kubernetes and most platforms allow between SIGTERM and SIGKILL. */
export const DEFAULT_STOP_TIMEOUT = 25_000

/** How long shutdown waits on any one storage call before giving up on it. */
export const STORAGE_GRACE = 5_000

/** Longest delay setTimeout accepts; anything above it is treated as no limit. */
const MAX_TIMER = 2 ** 31 - 1

export function stopLimit(opts?: StopOpts): number {
  const timeout = opts?.timeout ?? DEFAULT_STOP_TIMEOUT
  if (typeof timeout !== 'number' || Number.isNaN(timeout) || timeout < 0) {
    throw new ModulqError('INVALID_STOP_TIMEOUT', `Stop timeout must be zero or more milliseconds, or Infinity for no limit (got ${String(timeout)})`)
  }
  return timeout
}

export function emptyStopResult(): StopResult {
  return { finished: 0, returned: 0, timedOut: 0, stranded: 0, errors: [] }
}

export function mergeStopResults(results: StopResult[]): StopResult {
  const total = emptyStopResult()
  for (const result of results) {
    total.finished += result.finished
    total.returned += result.returned
    total.timedOut += result.timedOut
    total.stranded += result.stranded
    total.errors.push(...result.errors)
  }
  return total
}

export function toError(err: unknown): Error {
  return err instanceof Error ? err : new Error(String(err))
}

/** Reject if `work` has not settled after `ms`. The work itself is not cancelled. */
export async function within<T>(work: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new ModulqError('STORAGE_TIMEOUT', `${what} did not respond within ${ms}ms`)), ms)
  })
  try {
    return await Promise.race([work, expired])
  } finally {
    clearTimeout(timer)
  }
}

/** Sleep for `ms`, or until `signal` aborts. Resolves to the milliseconds left unslept. */
export function sleepUntilAborted(ms: number, signal: AbortSignal): Promise<number> {
  if (signal.aborted) return Promise.resolve(ms)
  const end = Date.now() + ms
  return new Promise(resolve => {
    const wake = () => {
      clearTimeout(timer)
      signal.removeEventListener('abort', wake)
      resolve(signal.aborted ? Math.max(0, end - Date.now()) : 0)
    }
    const timer = setTimeout(wake, ms)
    signal.addEventListener('abort', wake)
  })
}

export interface ReturnOutcome {
  /** IDs the storage put back; a job someone else now holds is in neither list */
  returned: string[]
  failed: DequeuedJob[]
  errors: Error[]
}

/**
 * Hand jobs held by this process back to their queue. Never throws: jobs the
 * storage would not take are in `failed`.
 */
export async function returnJobs(
  backend: BackendAdapter,
  jobs: DequeuedJob[],
  countAttempt = false,
): Promise<ReturnOutcome> {
  if (jobs.length === 0) return { returned: [], failed: [], errors: [] }

  if (backend.returnJobs) {
    try {
      const returned = await within(backend.returnJobs(jobs, { countAttempt }), STORAGE_GRACE, 'Returning jobs to the queue')
      return { returned, failed: [], errors: [] }
    } catch (err) {
      return { returned: [], failed: jobs, errors: [toError(err)] }
    }
  }

  // Adapters without returnJobs only have nack, which always uses up an attempt,
  // so take one off first when the job never started.
  const returned: string[] = []
  const failed: DequeuedJob[] = []
  const errors: Error[] = []
  await Promise.all(jobs.map(async job => {
    try {
      const work = countAttempt
        ? backend.nack(job.id, { requeue: true })
        : backend.atomic([
            { type: 'update', jobId: job.id, updates: { attempt: job.attempt - 1 } },
            { type: 'nack', jobId: job.id, opts: { requeue: true } },
          ])
      await within(work, STORAGE_GRACE, 'Returning a job to the queue')
      returned.push(job.id)
    } catch (err) {
      failed.push(job)
      errors.push(toError(err))
    }
  }))
  return { returned, failed, errors }
}

/** One job whose handler has been started by this process. */
export class JobRun {
  private state: 'running' | 'ended' | 'returned' = 'running'
  private readonly controller = new AbortController()

  constructor(readonly job: DequeuedJob, private readonly onEnd: () => void) {}

  get signal(): AbortSignal {
    return this.controller.signal
  }

  get isRunning(): boolean {
    return this.state === 'running'
  }

  get wasReturned(): boolean {
    return this.state === 'returned'
  }

  /**
   * Record that the handler settled. Returns false if the job was already handed
   * back, in which case another worker may hold it and it must not be touched.
   */
  end(): boolean {
    if (this.state === 'returned') return false
    this.state = 'ended'
    this.onEnd()
    return true
  }

  /** Give up on the handler. From here on its outcome is ignored. */
  abandon(): void {
    this.state = 'returned'
    this.controller.abort(this.returnedError())
  }

  assertHeld(): void {
    if (this.state === 'returned') throw this.returnedError()
  }

  private returnedError(): ModulqError {
    return new ModulqError('JOB_RETURNED', `Job "${this.job.id}" was returned to its queue because shutdown reached its time limit`)
  }
}

/** Tracks started jobs so shutdown can wait for them, then return the late ones. */
export class RunningJobs {
  private readonly runs = new Set<JobRun>()
  private readonly claims = new Set<Promise<unknown>>()
  private readonly watchers = new Set<() => void>()
  private stopController = new AbortController()
  private result = emptyStopResult()

  constructor(
    private readonly getBackend: () => BackendAdapter,
    private readonly eventBus: EventBusInterface,
  ) {}

  /** Aborts as soon as draining begins. */
  get stopSignal(): AbortSignal {
    return this.stopController.signal
  }

  /** Accept jobs again after a completed drain. */
  reset(): void {
    if (this.stopController.signal.aborted) this.stopController = new AbortController()
  }

  start(job: DequeuedJob): JobRun {
    const run = new JobRun(job, () => this.changed())
    this.runs.add(run)
    return run
  }

  /** Fetch one job and start it. A job that arrives once draining has begun is returned instead. */
  async claim(fetch: () => Promise<DequeuedJob[]>): Promise<JobRun | null> {
    if (this.stopSignal.aborted) return null
    const claim = (async () => {
      const [job] = await fetch()
      if (!job) return null
      if (!this.stopSignal.aborted) return this.start(job)
      this.record(await returnJobs(this.getBackend(), [job]))
      return null
    })()
    this.claims.add(claim)
    try {
      return await claim
    } finally {
      this.claims.delete(claim)
    }
  }

  /** Follow a run until its outcome is stored. Rejects with the storage error if it could not be. */
  async track<T>(run: JobRun, work: Promise<T>): Promise<T> {
    try {
      const value = await work
      if (!run.wasReturned) this.result.finished++
      return value
    } catch (err) {
      if (!run.wasReturned) {
        this.result.stranded++
        this.result.errors.push(toError(err))
      }
      throw err
    } finally {
      this.runs.delete(run)
      this.changed()
    }
  }

  /** Wait up to `limit` for handlers to settle, then return the jobs of those that have not. */
  async drain(limit: number): Promise<StopResult> {
    const result = this.result = emptyStopResult()
    this.stopController.abort()

    if (this.claims.size > 0) {
      await within(Promise.allSettled([...this.claims]), STORAGE_GRACE, 'Fetching a job')
        .catch(err => result.errors.push(toError(err)))
    }

    await this.until(() => ![...this.runs].some(run => run.isRunning), limit)

    const late = [...this.runs].filter(run => run.isRunning)
    for (const run of late) {
      run.abandon()
      this.runs.delete(run)
    }
    if (late.length > 0) {
      result.timedOut = late.length
      const outcome = await returnJobs(this.getBackend(), late.map(run => run.job), true)
      this.record(outcome)
      for (const { job } of late) {
        if (!outcome.returned.includes(job.id)) continue
        this.eventBus.emit('job:requeued', { jobId: job.id, queue: job.queue, name: job.name, reason: 'shutdown-timeout' })
      }
    }

    // Handlers that settled in time may still be storing their outcome.
    if (!await this.until(() => this.runs.size === 0, STORAGE_GRACE)) {
      result.stranded += this.runs.size
      result.errors.push(new ModulqError('STORAGE_TIMEOUT', `Storing the outcome of ${this.runs.size} job(s) did not finish within ${STORAGE_GRACE}ms`))
    }

    this.result = emptyStopResult()
    return result
  }

  private record(outcome: ReturnOutcome): void {
    this.result.returned += outcome.returned.length
    this.result.stranded += outcome.failed.length
    this.result.errors.push(...outcome.errors)
  }

  private changed(): void {
    for (const check of this.watchers) check()
  }

  /** Resolves true once `done()` holds, or false after `limit`. */
  private until(done: () => boolean, limit: number): Promise<boolean> {
    if (done()) return Promise.resolve(true)
    return new Promise(resolve => {
      const settle = (value: boolean) => {
        clearTimeout(timer)
        this.watchers.delete(check)
        resolve(value)
      }
      const check = () => { if (done()) settle(true) }
      const timer = limit > MAX_TIMER ? undefined : setTimeout(() => settle(false), limit)
      this.watchers.add(check)
    })
  }
}
