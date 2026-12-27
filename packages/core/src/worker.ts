import type {
  AckResult,
  BackendAdapter,
  DequeuedJob,
  Job,
  JobHandler,
  HandlerOpts,
  EventBusInterface,
  Middleware,
  WorkerOpts,
  EnqueueOpts,
  StopOpts,
  StopResult,
} from './types.js'
import type { MiddlewarePipeline } from './middleware-pipeline.js'
import type { JobDefinition } from './define-job.js'
import { createContext } from './context.js'
import { errorMessage, toError } from './errors.js'
import {
  RunningJobs,
  applyUpdate,
  reportRefusedCompletion,
  sleepUntilAborted,
  stopLimit,
  type FailedReturns,
  type JobRun,
  type QueueGate,
} from './running-jobs.js'

interface RegisteredHandler {
  handler: JobHandler
  opts: HandlerOpts
}

interface WorkerInternals {
  failedReturns: FailedReturns
  checkPause: () => Promise<void>
  enqueue: (job: string | JobDefinition, payload: unknown, opts?: EnqueueOpts) => Promise<string>
  classifyError: (thrown: unknown) => 'transient' | 'validation' | 'rate-limit' | 'fatal' | 'unknown'
  calculateBackoff: (job: Job) => number
}

/**
 * Single-loop semaphore worker architecture.
 *
 * ONE dequeue loop with a semaphore controlling concurrency.
 * - 1 blocking connection (BRPOPLPUSH) + 1 command connection = 2 Redis connections total
 * - Semaphore limits parallelism (concurrency:10 = up to 10 handlers running)
 * - Non-blocking batch grab with local buffer reduces Redis round-trips
 * - BRPOPLPUSH only used when queue is empty (efficient blocking wait)
 * - Non-blocking dispatch: loop doesn't wait for handlers, keeps pulling
 */
export class WorkerPool {
  private running = false
  private stopping = false
  private loopPromise: Promise<void> | null = null
  private activeCount = 0
  private pendingResolves: Array<() => void> = []
  /** Local buffer of pre-fetched jobs ready for dispatch */
  private jobBuffer: DequeuedJob[] = []
  private readonly jobs: RunningJobs
  private stopPromise: Promise<StopResult> | null = null

  private recoveryTimer: ReturnType<typeof setInterval> | undefined
  private recoveryInProgress = false
  private pauseTimer: ReturnType<typeof setTimeout> | undefined
  private readonly sleepers = new Set<() => void>()
  /** The tasks beside fetching that failed last time, as each outage is told once */
  private readonly failing = new Set<'promote' | 'recover'>()

  constructor(
    private queue: string,
    private gate: QueueGate,
    private backend: BackendAdapter,
    private pipeline: MiddlewarePipeline,
    private handlers: Map<string, RegisteredHandler>,
    private eventBus: EventBusInterface,
    private opts: WorkerOpts,
    private internals: WorkerInternals,
  ) {
    this.jobs = new RunningJobs(() => backend, eventBus, internals.failedReturns)
  }

  start(): void {
    this.running = true
    this.stopping = false
    this.stopPromise = null
    this.jobs.reset()
    if (this.backend.recoverStaleJobs) {
      this.recoveryTimer = setInterval(() => void this.recover(), 30_000)
      this.recoveryTimer.unref?.()
    }
    void this.watchPause()
    this.loopPromise = this.dequeueLoop()
  }

  /**
   * Stop taking jobs, return the ones that never started, and give running handlers
   * until the time limit. Repeated calls share the first call's result.
   */
  async stop(opts?: StopOpts): Promise<StopResult> {
    this.stopping = true
    clearInterval(this.recoveryTimer)
    this.jobs.shortenDrain(Date.now() + stopLimit(opts))
    return (this.stopPromise ??= Promise.resolve().then(() => this.shutdown()))
  }

  private async shutdown(): Promise<StopResult> {
    clearTimeout(this.pauseTimer)
    const draining = this.jobs.drain(this.jobBuffer.splice(0), this.loopPromise)
    this.wake()
    const result = await draining
    this.running = false
    this.loopPromise = null
    return result
  }

  returnPausedJobs(): Promise<void> {
    this.wake()
    return this.jobs.pause(this.queue, this.jobBuffer.splice(0))
  }

  /** Ask the storage whether the queue is paused, on a timer rather than per job. */
  private async watchPause(): Promise<void> {
    if (!this.backend.isQueuePaused) return
    await this.internals.checkPause()
    if (this.stopping) return
    this.pauseTimer = setTimeout(() => void this.watchPause(), this.pauseCheckInterval)
  }

  private async recover(): Promise<void> {
    if (this.stopping || this.gate.isStopping || this.recoveryInProgress) return
    this.recoveryInProgress = true
    try {
      const recovered = await this.backend.recoverStaleJobs!(this.queue, 60_000)
      this.failing.delete('recover')
      if (recovered.length > 0) {
        this.eventBus.emit('job:recovered', { queue: this.queue, count: recovered.length, jobIds: recovered })
      }
    } catch (err) {
      this.reportTaskError('recover', err)
    } finally {
      this.recoveryInProgress = false
    }
  }

  private get blockTimeout(): number {
    return this.opts.blockTimeout ?? 5000
  }

  private get pauseCheckInterval(): number {
    return this.opts.pauseCheckInterval ?? 1000
  }

  /** Make the dequeue loop look at its state again, wherever it is waiting. */
  wake(): void {
    for (const resolve of this.pendingResolves.splice(0)) resolve()
    for (const resolve of this.sleepers) resolve()
  }

  /** Sleep that `wake` can cut short. */
  private sleep(ms: number): Promise<void> {
    if (this.stopping) return Promise.resolve()
    return new Promise(resolve => {
      const done = () => {
        clearTimeout(timer)
        this.sleepers.delete(done)
        resolve()
      }
      const timer = setTimeout(done, ms)
      this.sleepers.add(done)
    })
  }

  get isRunning(): boolean {
    return this.running
  }

  private get concurrency(): number {
    return this.opts.concurrency ?? 1
  }

  private get freeSlots(): number {
    return this.concurrency - this.activeCount
  }

  /** How many jobs to grab per Redis call (buffer + concurrency) */
  private get fetchSize(): number {
    // Grab a multiple of concurrency to reduce round-trips
    // batchSize controls this; defaults to 2x concurrency for throughput
    return this.opts.batchSize ?? Math.max(this.concurrency * 2, 10)
  }

  /**
   * Wait until at least 1 concurrency slot is free.
   * Returns immediately if slots are available.
   */
  private async waitForCapacity(): Promise<void> {
    if (this.freeSlots > 0) return
    return new Promise(resolve => {
      this.pendingResolves.push(resolve)
    })
  }

  /**
   * Release a concurrency slot after a handler completes.
   * Wakes up the dequeue loop if it was waiting for capacity.
   */
  private releaseSlot(): void {
    this.activeCount--
    const next = this.pendingResolves.shift()
    if (next) next()
  }

  /**
   * Dispatch jobs from the buffer up to available concurrency slots.
   * Returns number of jobs dispatched.
   */
  private dispatchFromBuffer(): number {
    let dispatched = 0
    while (this.gate.open && this.jobBuffer.length > 0 && this.freeSlots > 0) {
      this.dispatch(this.jobBuffer.shift()!)
      dispatched++
    }
    return dispatched
  }

  private dispatch(job: DequeuedJob): void {
    this.activeCount++
    const run = this.jobs.hold(job)
    const release = () => this.releaseSlot()
    run.signal.addEventListener('abort', release, { once: true })
    this.jobs.track(run, this.processJob(run))
      .catch(() => {}) // Storage refused the outcome; the job stays active for stale recovery
      .finally(() => {
        run.signal.removeEventListener('abort', release)
        if (!run.signal.aborted) release() // otherwise the slot is free already
      })
  }

  /**
   * Single dequeue loop -- the heart of the architecture.
   *
   * Strategy for blocking backends:
   * 1. Dispatch any buffered jobs first (no Redis call needed)
   * 2. If buffer empty, try non-blocking batch grab (fast path)
   * 3. If queue empty, fall back to BRPOPLPUSH (blocking wait)
   * 4. After BRPOPLPUSH unblocks, batch-grab more to fill buffer
   *
   * Strategy for polling backends:
   * - Standard poll with sleep when queue is empty
   */
  private async dequeueLoop(): Promise<void> {
    let queueWasEmpty = false
    let lastScheduledPoll = Date.now()
    let moreScheduled = false

    while (!this.stopping) {
      try {
        // Periodically poll scheduled set for due jobs (every 1 second)
        // This is a safety net — if no scheduler plugin is registered,
        // delayed retries still get promoted to the ready queue.
        if (moreScheduled || Date.now() - lastScheduledPoll > 1000) {
          lastScheduledPoll = Date.now()
          moreScheduled = false
          try {
            const due = await this.backend.pollScheduled(new Date(), 20)
            this.failing.delete('promote')
            if (due.length > 0) {
              this.eventBus.emit('job:scheduled-promoted', { queue: this.queue, count: due.length })
            }
            moreScheduled = due.length === 20
          } catch (err) {
            this.reportTaskError('promote', err)
          }
        }

        if (!this.gate.open) {
          await this.sleep(this.pauseCheckInterval)
          queueWasEmpty = false // after a resume, look for waiting jobs before blocking
          continue
        }

        // First, dispatch any buffered jobs without touching Redis
        if (this.jobBuffer.length > 0) {
          await this.waitForCapacity()
          if (this.stopping || !this.gate.open || this.freeSlots <= 0) continue
          this.dispatchFromBuffer()
          // If buffer still has jobs, loop again to dispatch more
          if (this.jobBuffer.length > 0) continue
        }

        // Buffer empty -- need to fetch from Redis
        // Wait until at least 1 slot is free before fetching
        await this.waitForCapacity()
        if (this.stopping || !this.gate.open || this.freeSlots <= 0) continue

        const buffer = (jobs: DequeuedJob[]) => {
          this.jobBuffer.push(...jobs)
          return jobs.length
        }

        if (this.backend.supportsBlocking && this.backend.blockingDequeue && !moreScheduled) {
          if (!queueWasEmpty && this.backend.batchDequeue) {
            queueWasEmpty = !await this.jobs.fetch(this.queue, this.gate,
              () => this.backend.batchDequeue!(this.queue, this.fetchSize), buffer)
          } else {
            const count = await this.jobs.fetch(this.queue, this.gate,
              claimed => this.backend.blockingDequeue!(this.queue, this.blockTimeout, this.jobs.stopSignal, claimed),
              buffer, true)
            if (!count) {
              queueWasEmpty = false
              if (!this.stopping) await this.internals.checkPause()
              continue
            }
            queueWasEmpty = false
            if (this.backend.batchDequeue && this.gate.open && count < this.fetchSize) {
              await this.jobs.fetch(this.queue, this.gate,
                () => this.backend.batchDequeue!(this.queue, this.fetchSize - count).catch(err => {
                  // The job the blocking fetch brought must not wait for a pause
                  this.reportFetchError(err)
                  return []
                }), buffer)
            }
          }
        } else {
          const count = this.backend.supportsBlocking && this.backend.blockingDequeue ? Math.min(this.fetchSize, this.freeSlots) : Math.max(1, this.freeSlots)
          const fetched = await this.jobs.fetch(this.queue, this.gate, () => this.backend.dequeue(this.queue, count), buffer)
          queueWasEmpty = false
          if (moreScheduled) this.dispatchFromBuffer()
          else if (!fetched) await this.sleep(this.opts.pollInterval ?? 50)
        }
      } catch (err) {
        this.reportFetchError(err)
        await this.sleep(1000)
      }
    }
  }

  private reportFetchError(err: unknown): void {
    if (this.stopping) return // closing the storage cuts off a fetch under way
    this.eventBus.emit('queue:fetch-error', { queue: this.queue, error: toError(err) }, 'worker')
  }

  /** Both tasks are tried again on their own, and must not hold up the fetching. */
  private reportTaskError(task: 'promote' | 'recover', err: unknown): void {
    if (this.stopping || this.failing.has(task)) return
    this.failing.add(task)
    this.eventBus.emit('queue:fetch-error', { queue: this.queue, task, error: toError(err) }, 'worker')
  }

  private async processJob(run: JobRun): Promise<void> {
    const job = run.job as Job
    const completionToken = run.job.completionToken
    const backend = this.backend

    const registered = this.handlers.get(job.name)
    if (!registered) {
      // No handler registered for this job name -- nack with dead letter
      run.end()
      const applied = await backend.nack(job.id, {
        requeue: false,
        deadLetter: true,
        reason: `No handler registered for job "${job.name}"`,
        completionToken,
      })
      if (applied === false) return
      this.eventBus.emit('job:failed', {
        jobId: job.id,
        queue: job.queue,
        name: job.name,
        error: `No handler registered for job "${job.name}"`,
      })
      return
    }

    const ctx = createContext(job, 'process', {
      enqueue: (n, p, o) => this.internals.enqueue(n, p, o),
      signal: run.signal,
      updateJob: async (id, updates) => {
        run.assertHeld()
        await applyUpdate(backend, id, updates, completionToken)
        run.assertHeld()
      },
    })

    this.eventBus.emit('job:started', { jobId: job.id, queue: job.queue, name: job.name })

    // Register the job handler as a finalize middleware so user/plugin middleware runs first
    const handlerMiddleware: Middleware = async (c, next) => {
      const result = await run.handle(() => registered.handler(c))
      c.job.result = result
      await next()
    }

    try {
      // Run the process pipeline
      await this.pipeline.run('process', ctx)

      // Nothing may come between this check and the handler: the job may just have been returned
      if (!run.enter(this.gate)) return
      await handlerMiddleware(ctx, async () => {})
      // Before the job counts as ended, so a result that cannot be serialized fails the job
      const discarded = ctx.state['_deadLetter'] || ctx.state['_requeue']
      const resultJson = discarded || job.result === undefined ? undefined : JSON.stringify(job.result)
      if (!run.end()) return

      // Check if middleware requested dead letter
      if (ctx.state['_deadLetter']) {
        const applied = await backend.nack(job.id, {
          requeue: false,
          deadLetter: true,
          reason: String(ctx.state['_deadLetter']),
          completionToken,
        })
        if (applied === false) return
        this.eventBus.emit('job:dead', {
          jobId: job.id,
          completionToken,
          queue: job.queue,
          name: job.name,
          reason: ctx.state['_deadLetter'],
        })
        return
      }

      // Check if middleware requested requeue
      if (ctx.state['_requeue']) {
        const requeueOpts = ctx.state['_requeue'] as { delay?: number; priority?: number }
        const applied = await backend.nack(job.id, {
          requeue: true,
          delay: requeueOpts.delay,
          completionToken,
        })
        if (applied === false) return
        this.eventBus.emit('job:requeued', { jobId: job.id, completionToken, queue: job.queue, name: job.name })
        return
      }

      // Use ackAndFetch when available to fuse ack + dequeue in one call
      let issued = false
      let ackResult: AckResult | undefined
      if (backend.ackAndFetch) {
        // A pause can invalidate the next claim, but this job must still be acknowledged.
        await this.jobs.fetch(this.queue, this.gate, async () => {
          issued = true
          const fetched = await backend.ackAndFetch!(job.id, completionToken, job.queue, resultJson)
          ackResult = fetched.ackResult
          return fetched.nextJob ? [fetched.nextJob] : []
        }, jobs => this.jobBuffer.push(...jobs))
      }
      if (!issued) ackResult = await backend.ack(job.id, completionToken, resultJson)
      if (ackResult?.alreadyCompleted) {
        reportRefusedCompletion(this.eventBus, job)
        return
      }
      this.eventBus.emit('job:completed', {
        jobId: job.id,
        completionToken,
        queue: job.queue,
        name: job.name,
        result: job.result,
      })
    } catch (err) {
      if (run.hasEnded) throw err
      if (!run.end()) return

      // Failure path
      const message = errorMessage(err)

      // Classify error
      const category = this.internals.classifyError(err)
      const retryable = category !== 'fatal' && category !== 'validation'

      const jobError = { message, stack: toError(err).stack, category, retryable }

      // Check retries
      if (retryable && job.attempt < job.maxRetries) {
        const delay = this.internals.calculateBackoff(job)
        const retry = { requeue: true, reason: message, completionToken }

        if (delay > 0 && delay <= 1000) {
          // Short delay: wait in-process then requeue immediately.
          // This avoids the scheduled→ready round-trip through the scheduler,
          // which adds poll interval latency. For delays > 1s, use the
          // scheduled set so we don't hold memory/block the worker.
          // Shutdown cuts the wait short and leaves the rest of the delay to the storage.
          const remaining = await sleepUntilAborted(delay, this.jobs.stopSignal)
          if ((await backend.nack(job.id, { ...retry, delay: remaining })) === false) return
        } else {
          if ((await backend.nack(job.id, { ...retry, delay })) === false) return
        }

        this.eventBus.emit('job:retry', {
          jobId: job.id,
          queue: job.queue,
          name: job.name,
          attempt: job.attempt,
          delay,
          error: message,
        })
      } else {
        // Exhausted retries or non-retryable -- dead letter
        const applied = await backend.nack(job.id, {
          requeue: false,
          deadLetter: true,
          reason: message,
          completionToken,
        })
        if (applied === false) return

        this.eventBus.emit('job:dead', {
          jobId: job.id,
          completionToken,
          queue: job.queue,
          name: job.name,
          error: jobError,
          attempt: job.attempt,
        })
      }

      this.eventBus.emit('job:failed', {
        jobId: job.id,
        completionToken,
        queue: job.queue,
        name: job.name,
        error: message,
      })
    }
  }
}
