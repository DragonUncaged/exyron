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
export async function within<T>(work: Promise<T>, ms: number, what: string, code = 'STORAGE_TIMEOUT'): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new ModulqError(code, `${what} did not respond within ${ms}ms`)), ms)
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

export class QueueGate {
  private generation = 0
  private observation = 0
  private storedPause = false
  private updating = false
  private stopping = false

  get open(): boolean {
    return !this.storedPause && !this.updating && !this.stopping
  }

  get pausedInStorage(): boolean {
    return this.storedPause
  }

  ticket(signal?: AbortSignal): number | undefined {
    if (this.open && !signal?.aborted) return this.generation
  }

  beginPause(): void {
    this.updating = true
    this.observation++
    this.generation++
  }

  finishPause(paused = this.storedPause): boolean {
    this.updating = false
    this.observation++
    const changed = paused !== this.storedPause
    this.storedPause = paused
    return changed
  }

  setStopping(stopping: boolean): void {
    if (stopping && !this.stopping) {
      this.observation++
      this.generation++
    }
    this.stopping = stopping
  }

  async check(read: () => Promise<boolean>, changed: (paused: boolean) => void): Promise<void> {
    if (this.updating || this.stopping) return
    const observation = ++this.observation
    const paused = await within(read(), STORAGE_GRACE, 'Checking for a pause')
    if (observation !== this.observation || paused === this.storedPause) return
    if (paused) this.generation++
    this.storedPause = paused
    changed(paused)
  }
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

/**
 * Jobs the storage would not take back. One instance per kernel, so they outlive
 * the worker that fetched them. Never run here: the storage may have them already.
 */
export class FailedReturns {
  private readonly jobs = new Map<DequeuedJob, {
    countAttempt: boolean
    retryable: boolean
    drain?: StopResult
  }>()
  private retrying: Promise<ReturnOutcome> | undefined
  private timer: ReturnType<typeof setTimeout> | undefined
  private connected = true

  constructor(
    private readonly getBackend: () => BackendAdapter,
    private readonly eventBus: EventBusInterface,
  ) {}

  has(queue: string): boolean {
    return [...this.jobs.keys()].some(job => job.queue === queue)
  }

  add(outcome: ReturnOutcome, countAttempt: boolean, drain?: StopResult): void {
    const retryable = outcome.failed.length > 0 && this.canRetry(outcome)
    for (const job of outcome.failed) this.jobs.set(job, { countAttempt, retryable, drain })
    this.schedule()
  }

  private canRetry(outcome: ReturnOutcome): boolean {
    return !!this.getBackend().returnJobs && outcome.errors.every(error => {
      const code = 'code' in error ? error.code : undefined
      return !/tim(?:e|ed)[ _-]?out/i.test(`${String(code)} ${error.name} ${error.message}`)
    })
  }

  /** Try all eligible jobs again now, or join a try already under way. */
  retry(): Promise<ReturnOutcome> {
    if (!this.connected) return Promise.resolve({ returned: [], failed: [], errors: [] })
    return this.retrying ??= this.attempt().finally(() => {
      this.retrying = undefined
      this.schedule()
    })
  }

  suspend(): void {
    this.connected = false
    clearTimeout(this.timer)
    this.timer = undefined
  }

  async retryLast(drains: StopResult[]): Promise<StopResult> {
    await this.retrying
    const pending = [...this.jobs]
    const outcome = await this.attempt()
    const result = mergeStopResults(drains)
    result.returned += outcome.returned.length
    result.errors.push(...outcome.errors)
    const counted = new Set(drains)
    for (const [job, { drain }] of pending) {
      if (drain && counted.has(drain) && !this.jobs.has(job)) result.stranded--
    }
    for (const { drain } of this.jobs.values()) {
      if (!drain || !counted.has(drain)) result.stranded++
    }
    this.jobs.clear()
    return result
  }

  resume(): void {
    this.connected = true
    this.schedule()
  }

  report(outcome: ReturnOutcome): void {
    outcome.failed.forEach((job, index) => {
      const error = outcome.errors[index] ?? outcome.errors[0]
      this.eventBus.emit('job:storage-error', { jobId: job.id, queue: job.queue, error })
    })
  }

  private async attempt(): Promise<ReturnOutcome> {
    const pending = [...this.jobs].filter(([, entry]) => entry.retryable)
    const total: ReturnOutcome = { returned: [], failed: [], errors: [] }
    await Promise.all([false, true].map(async countAttempt => {
      const group = pending.filter(([, entry]) => entry.countAttempt === countAttempt).map(([job]) => job)
      if (group.length === 0) return
      const outcome = await returnJobs(this.getBackend(), group, countAttempt)
      const retryable = outcome.failed.length > 0 && this.canRetry(outcome)
      const failed = new Set(outcome.failed)
      for (const job of group) {
        if (!failed.has(job)) this.jobs.delete(job)
        else this.jobs.get(job)!.retryable = retryable
      }
      total.returned.push(...outcome.returned)
      total.failed.push(...outcome.failed)
      total.errors.push(...outcome.errors)
    }))
    return total
  }

  private schedule(): void {
    if (this.timer || this.retrying || !this.connected || ![...this.jobs.values()].some(entry => entry.retryable)) return
    this.timer = setTimeout(() => {
      this.timer = undefined
      void this.retry().then(outcome => this.report(outcome))
    }, 1000)
    this.timer.unref?.()
  }
}

/** A job held by this process. */
export class JobRun {
  private state: 'fetched' | 'started' | 'ended' | 'returned' = 'fetched'
  private readonly controller = new AbortController()

  constructor(readonly job: DequeuedJob, private readonly onEnd: () => void) {}

  get signal(): AbortSignal {
    return this.controller.signal
  }

  get isRunning(): boolean {
    return this.state === 'started'
  }

  get isFetched(): boolean {
    return this.state === 'fetched'
  }

  enter(gate: QueueGate): boolean {
    if (!this.isFetched || !gate.open) return false
    this.state = 'started'
    return true
  }

  get hasEnded(): boolean {
    return this.state === 'ended'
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
    return new ModulqError('JOB_RETURNED', `Job "${this.job.id}" was returned to its queue during pause or shutdown`)
  }
}

interface PendingFetch {
  queue: string
  holdsJobs: boolean
  settled: Promise<boolean>
}

export class RunningJobs {
  private readonly runs = new Set<JobRun>()
  private readonly claims = new Set<PendingFetch>()
  private readonly returns = new Map<Promise<boolean>, string>()
  private readonly watchers = new Set<() => void>()
  private stopController = new AbortController()
  private result: StopResult | undefined

  constructor(
    private readonly getBackend: () => BackendAdapter,
    private readonly eventBus: EventBusInterface,
    private readonly failedReturns: FailedReturns,
  ) {}

  get stopSignal(): AbortSignal {
    return this.stopController.signal
  }

  reset(): void {
    if (this.stopSignal.aborted) this.stopController = new AbortController()
  }

  hold(job: DequeuedJob): JobRun {
    const run = new JobRun(job, () => this.changed())
    this.runs.add(run)
    return run
  }

  async fetch<T>(
    queue: string,
    gate: QueueGate,
    load: (claimed: () => void) => Promise<DequeuedJob[]>,
    accept: (jobs: DequeuedJob[]) => T,
    blocking = false,
  ): Promise<T | undefined> {
    const signal = this.stopSignal
    const ticket = gate.ticket(signal)
    if (ticket === undefined) return
    let accepted: T | undefined
    const claim: PendingFetch = { queue, holdsJobs: !blocking, settled: Promise.resolve(true) }
    this.claims.add(claim)
    claim.settled = Promise.resolve().then(async () => {
      if (gate.ticket(signal) !== ticket) return true
      const jobs = await load(() => { claim.holdsJobs = true })
      if (gate.ticket(signal) !== ticket) return this.returnFetched(queue, jobs, signal)
      accepted = accept(jobs)
      return true
    })
    try {
      await claim.settled
      return accepted
    } finally {
      this.claims.delete(claim)
    }
  }

  async pause(queue: string, buffered: DequeuedJob[] = []): Promise<void> {
    const claims = [...this.claims].filter(claim => claim.queue === queue)
    const signal = this.stopSignal
    const fetched = this.takeRuns(run => run.isFetched && run.job.queue === queue)
    const returns = [...this.returns].filter(([, name]) => name === queue).map(([work]) => work)
    const waiting = Promise.all([
      ...returns,
      ...claims.filter(claim => claim.holdsJobs).map(claim => claim.settled.catch(() => true)),
      this.returnFetched(queue, [...buffered, ...fetched], signal),
      this.failedReturns.retry().then(outcome => { this.failedReturns.report(outcome); return true }),
    ])
    let settled: boolean[]
    try {
      settled = await within(waiting, STORAGE_GRACE, 'Returning fetched jobs')
    } catch {
      settled = [false]
    }
    if (settled.includes(false) || this.failedReturns.has(queue)) {
      throw new ModulqError('PAUSE_RETURN_FAILED', `Queue "${queue}" is paused. Eligible returns will be retried.`)
    }
  }

  async track<T>(run: JobRun, work: Promise<T>): Promise<T> {
    try {
      const value = await work
      if (this.result && this.runs.has(run)) this.result.finished++
      return value
    } catch (err) {
      if (!run.wasReturned) {
        const error = toError(err)
        if (this.result && this.runs.has(run)) {
          this.result.stranded++
          this.result.errors.push(error)
        } else {
          this.reportError(run.job, error)
        }
      }
      throw err
    } finally {
      if (!run.isFetched) this.runs.delete(run)
      this.changed()
    }
  }

  async drain(limit: number, buffered: DequeuedJob[] = [], loop?: Promise<void> | null): Promise<StopResult> {
    const result = this.result = emptyStopResult()
    const signal = this.stopSignal
    this.stopController.abort()
    const handlers = limit > 0 ? this.until(() => ![...this.runs].some(run => run.isRunning), limit) : undefined

    const claims = [...this.claims].filter(claim => claim.holdsJobs)
    const fetching = within(Promise.all([loop, Promise.allSettled(claims.map(claim => claim.settled))]), STORAGE_GRACE, 'Fetching jobs')
      .catch(err => { result.errors.push(toError(err)) })
    const fetched = this.takeRuns(run => run.isFetched)
    for (const queue of new Set([...fetched, ...buffered].map(job => job.queue))) {
      void this.returnFetched(queue, [...fetched, ...buffered].filter(job => job.queue === queue), signal)
    }
    const returning = Promise.all(this.returns.keys())
    if (handlers) await handlers

    const late = this.takeRuns(run => run.isRunning)
    result.timedOut = late.length
    const stopped = late.length === 0 ? undefined : returnJobs(this.getBackend(), late, true).then(outcome => {
      this.record(result, outcome)
      this.failedReturns.add(outcome, true, result)
      for (const job of late) {
        if (!outcome.returned.includes(job.id)) continue
        this.eventBus.emit('job:requeued', { jobId: job.id, queue: job.queue, name: job.name, reason: 'shutdown-timeout' })
      }
    })

    if (!await this.until(() => this.runs.size === 0, STORAGE_GRACE)) {
      result.stranded += this.runs.size
      result.errors.push(new ModulqError('STORAGE_TIMEOUT', `Storing the outcome of ${this.runs.size} job(s) did not finish within ${STORAGE_GRACE}ms`))
      this.runs.clear()
    }
    await Promise.all([fetching, returning, stopped])
    if (signal === this.stopSignal) this.result = undefined
    return result
  }

  private takeRuns(select: (run: JobRun) => boolean): DequeuedJob[] {
    const selected = [...this.runs].filter(select)
    for (const run of selected) {
      this.runs.delete(run)
      run.abandon()
    }
    if (selected.length > 0) this.changed()
    return selected.map(run => run.job)
  }

  private returnFetched(queue: string, jobs: DequeuedJob[], signal: AbortSignal): Promise<boolean> {
    if (jobs.length === 0) return Promise.resolve(true)
    const work = returnJobs(this.getBackend(), jobs).then(outcome => {
      const result = signal === this.stopSignal ? this.result : undefined
      if (result) {
        this.record(result, outcome)
      } else {
        this.failedReturns.report(outcome)
      }
      this.failedReturns.add(outcome, false, result)
      return outcome.failed.length === 0
    }).finally(() => { this.returns.delete(work) })
    this.returns.set(work, queue)
    return work
  }

  private reportError(job: DequeuedJob, error: Error): void {
    this.eventBus.emit('job:storage-error', { jobId: job.id, queue: job.queue, error })
  }

  private record(result: StopResult, outcome: ReturnOutcome): void {
    result.returned += outcome.returned.length
    result.stranded += outcome.failed.length
    result.errors.push(...outcome.errors)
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
