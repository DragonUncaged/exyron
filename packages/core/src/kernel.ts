import type {
  BackendAdapter,
  EnqueueOpts,
  EventBusInterface,
  Job,
  JobFilter,
  JobHandler,
  JobStatus,
  HandlerOpts,
  Kernel,
  LifecycleEvent,
  Middleware,
  MiddlewarePhase,
  PaginatedResult,
  ExyronPlugin,
  ReplayAllOpts,
  ReplayOpts,
  StopOnSignalsOpts,
  StopOpts,
  StopResult,
  WorkerOpts,
} from './types.js'
import { EventBus } from './event-bus.js'
import { PluginRegistry } from './plugin-registry.js'
import { MiddlewarePipeline } from './middleware-pipeline.js'
import { checkQueue, createJob } from './job.js'
import { createContext } from './context.js'
import {
  captureOpts,
  resolveJob,
  type BulkItem,
  type JobDefinition,
  type JobInput,
  type JobOutput,
  type TypedJobHandler,
} from './define-job.js'
import { ExyronError, errorMessage, toError } from './errors.js'
import { WorkerPool } from './worker.js'
import {
  FailedReturns,
  QueueGate,
  RunningJobs,
  STORAGE_GRACE,
  applyUpdate,
  mergeStopResults,
  reportRefusedCompletion,
  sleepUntilAborted,
  stopLimit,
  within,
  type JobRun,
} from './running-jobs.js'
import { presets, type PresetConfig } from './presets.js'

interface RegisteredHandler {
  handler: JobHandler
  opts: HandlerOpts
}

/** What the adds wait for that are made while `start()` is on its way. */
class Opening {
  readonly adds = new Set<Promise<unknown>>()
  open!: () => void
  fail!: (reason: unknown) => void
  readonly opened = new Promise<void>((resolve, reject) => {
    this.open = resolve
    this.fail = reject
  })

  constructor() {
    this.opened.catch(() => {}) // there may be no add to tell
  }
}

function notStarted(): ExyronError {
  return new ExyronError('NOT_STARTED', 'No job was added: the queue is not started. Call start() first')
}

export class Exyron {
  private readonly eventBus: EventBus
  private readonly pluginRegistry: PluginRegistry
  private readonly middlewarePipeline: MiddlewarePipeline
  private readonly kernel: Kernel
  private readonly handlers = new Map<string, RegisteredHandler>()
  private readonly exposed = new Map<string, Record<string, unknown>>()

  private backend: BackendAdapter | null = null
  private runningState = false
  private readonly workers = new Map<string, WorkerPool>()
  private readonly queueChanges = new Map<string, Promise<void>>()
  private readonly gates = new Map<string, QueueGate>()
  /** Jobs started by processNext rather than by a worker */
  private readonly inlineJobs: RunningJobs
  private readonly failedReturns: FailedReturns
  private stopPromise: Promise<StopResult> | null = null
  private shutdownDeadline = Infinity
  private readonly workerDeadlines = new Map<WorkerPool, number>()
  private startup: { controller: AbortController; work: Promise<void>; opening: Opening } | undefined
  private storage: Opening | undefined
  /** Set while a `start()` is on its way that no `stop()` has followed */
  private opening: Opening | undefined
  private readonly signalCleanups = new Set<() => void>()
  /** Set once the open store has turned out to hold another major version of the storage format */
  private formatMismatch: Error | undefined

  get isRunning(): boolean {
    return this.runningState
  }
  private coreMiddlewareRegistered = false

  /** Public event bus for subscriptions */
  readonly events: EventBusInterface

  /** Dead letter management */
  readonly deadLetter: {
    list(filter?: JobFilter): Promise<PaginatedResult<Job>>
    replay(jobId: string): Promise<void>
    /**
     * Put back the dead jobs that match, all of them unless `filter.limit` says how many.
     * Returns how many were put back, or would be in a dry run.
     * `filter.limit` bounds the number of job records retained. Redis also remembers
     * one key per matching job during the scan, even with a limit.
     */
    replayAll(filter?: JobFilter, opts?: ReplayAllOpts): Promise<number>
    purge(opts?: { queue?: string; before?: Date }): Promise<number>
  }

  /**
   * Create a Exyron instance from a named preset configuration.
   * Returns the instance and the preset config (list of required plugin names).
   * The caller is responsible for installing and `.use()`-ing the actual plugins.
   */
  static from(
    preset: string | PresetConfig,
    overrides?: Partial<PresetConfig>,
  ): { queue: Exyron; config: PresetConfig } {
    let config: PresetConfig
    if (typeof preset === 'string') {
      const base = presets[preset]
      if (!base) {
        throw new ExyronError('UNKNOWN_PRESET', `Unknown preset "${preset}". Available: ${Object.keys(presets).join(', ')}`)
      }
      config = { ...base }
    } else {
      config = { ...preset }
    }

    if (overrides?.plugins) {
      config.plugins = [...config.plugins, ...overrides.plugins]
    }

    return { queue: new Exyron(), config }
  }

  constructor() {
    this.eventBus = new EventBus()
    this.middlewarePipeline = new MiddlewarePipeline()
    this.failedReturns = new FailedReturns(() => this.getBackend(), this.eventBus)
    this.inlineJobs = new RunningJobs(() => this.getBackend(), this.eventBus, this.failedReturns)

    this.kernel = {
      events: this.eventBus,
      pipeline: (event: LifecycleEvent, fn: Middleware, opts?: { phase?: MiddlewarePhase }) => {
        this.middlewarePipeline.add(event, fn, {
          phase: opts?.phase ?? 'execute',
          pluginName: '__plugin__',
        })
      },
      getBackend: () => this.getBackend(),
      fetchJobs: async (queue, count) => {
        const backend = this.getBackend()
        if (this.formatMismatch) throw this.formatMismatch
        const gate = this.queueGate(queue)
        if (gate.pausedInStorage) await this.checkPause(queue, backend)
        return await this.fetchDue(gate, backend, () => this.inlineJobs.fetch(queue, gate,
          () => backend.dequeue(queue, count), jobs => jobs.length > 0 ? jobs : undefined)) ?? []
      },
      expose: (namespace: string, api: Record<string, unknown>) => {
        this.exposed.set(namespace, api)
        if (namespace === 'backend') {
          const backend = this.backend = api as unknown as BackendAdapter
          backend.onFormatMismatch?.(error => {
            if (this.backend === backend) this.refuseStore(error)
          })
        }
      },
      getExposed: (namespace: string) => {
        return this.exposed.get(namespace)
      },
    }

    this.pluginRegistry = new PluginRegistry(this.kernel)
    this.events = this.eventBus

    // Dead letter API
    this.deadLetter = {
      list: async (filter?: JobFilter) => {
        const backend = this.getBackend()
        return backend.listJobs({
          ...filter,
          status: 'dead',
        })
      },
      replay: async (jobId: string) => {
        const found = await this.putBack(jobId, ['dead'])
        if ('refused' in found) throw found.refused
      },
      replayAll: async (filter: JobFilter = {}, opts: ReplayAllOpts = {}) => {
        let count = 0
        for (const jobId of await this.deadJobIds(filter)) {
          // A job that was replayed or removed since it was listed is left alone
          const found = await this.putBack(jobId, ['dead'], opts)
          if ('refused' in found) continue
          opts.onJob?.(found.job)
          count++
        }
        return count
      },
      purge: async (opts?: { queue?: string; before?: Date }) => {
        const backend = this.getBackend()
        const filter: JobFilter = { status: 'dead' }
        if (opts?.queue) filter.queue = opts.queue
        if (opts?.before) filter.to = opts.before
        const result = await backend.listJobs(filter)
        let count = 0
        for (const job of result.data) {
          const applied = await backend.nack(job.id, { requeue: false, deadLetter: false, fromStatuses: ['dead'] })
          if (applied !== false) count++
        }
        return count
      },
    }
  }

  /**
   * Put a failed or dead-lettered job back in its queue, to run again. Returns the
   * job as it was before. Throws if there is no such job or it is in another state.
   */
  async retry(jobId: string, opts?: ReplayOpts): Promise<Job> {
    const found = await this.putBack(jobId, ['failed', 'dead'], opts)
    if ('refused' in found) throw found.refused
    return found.job
  }

  /**
   * The one place a job goes back to its queue by hand: `retry`, `deadLetter.replay`
   * and `deadLetter.replayAll` all end here, and so does a dry run of each.
   */
  private async putBack(jobId: string, from: JobStatus[], opts: ReplayOpts = {}): Promise<{ job: Job } | { refused: ExyronError }> {
    const backend = this.getBackend()
    const job = await backend.getJob(jobId)
    if (!job) return { refused: new ExyronError('JOB_NOT_FOUND', `Job "${jobId}" not found`) }
    if (!from.includes(job.status)) {
      const wanted = from.length === 1 ? 'not in dead letter' : 'neither failed nor in dead letter'
      return { refused: new ExyronError('INVALID_STATE', `Job "${jobId}" is ${wanted} (status: ${job.status})`) }
    }
    if (!opts.dryRun) {
      // A storage without the guard returns nothing, and its nack applies whatever the state
      const applied = await backend.nack(jobId, { requeue: true, fromStatuses: from })
      if (applied === false) {
        return { refused: new ExyronError('INVALID_STATE', `Job "${jobId}" disappeared or changed state before it could be requeued`) }
      }
      this.eventBus.emit('job:replayed', { jobId, queue: job.queue, name: job.name })
    }
    return { job }
  }

  private async deadJobIds(filter: JobFilter): Promise<Set<string>> {
    if (filter.queue === '') throw new ExyronError('INVALID_QUEUE', 'Queue name must not be empty')
    if (filter.limit !== undefined && filter.limit <= 0) return new Set()
    const { data } = await this.getBackend().listJobs({ ...filter, status: 'dead', limit: filter.limit ?? Infinity })
    return new Set(data.map(job => job.id))
  }

  /**
   * Register a plugin. Returns `this` for chaining.
   */
  use(plugin: ExyronPlugin): this {
    this.pluginRegistry.register(plugin)
    return this
  }

  /**
   * Register user middleware for a lifecycle event.
   */
  pipeline(event: LifecycleEvent, fn: Middleware, opts?: { phase?: MiddlewarePhase }): void {
    this.middlewarePipeline.add(event, fn, {
      phase: opts?.phase ?? 'execute',
      pluginName: '__user__',
    })
  }

  /**
   * Register a job handler. With a job definition, `ctx.job.payload` is typed.
   */
  handle<D extends JobDefinition>(job: D, handler: TypedJobHandler<JobOutput<D>>, opts?: HandlerOpts): void
  handle(name: string, handler: JobHandler, opts?: HandlerOpts): void
  handle(job: string | JobDefinition, handler: TypedJobHandler<any>, opts: HandlerOpts = {}): void {
    this.handlers.set(typeof job === 'string' ? job : job.name, { handler, opts })
  }

  /**
   * Start the queue: connect the backend and start all plugins.
   */
  async start(): Promise<void> {
    const opening = this.opening ??= new Opening()
    try {
      await this.startOnce(opening)
    } catch (error) {
      opening.fail(error)
      throw error
    } finally {
      opening.fail(notStarted()) // without effect once the storage was open
      if (this.opening === opening) this.opening = undefined
    }
  }

  private async startOnce(opening: Opening): Promise<void> {
    const stopping = this.stopPromise
    if (stopping) {
      await stopping
      if (this.stopPromise === stopping) {
        this.stopPromise = null
        this.shutdownDeadline = Infinity
      }
    }
    if (this.startup) return this.startup.work
    if (this.runningState) return

    const controller = new AbortController()
    const work = Promise.resolve().then(() => this.startUp(controller.signal, opening))
    const startup = this.startup = { controller, work, opening }
    try {
      await work
    } finally {
      if (this.startup === startup) this.startup = undefined
    }
  }

  private async startUp(signal: AbortSignal, opening: Opening): Promise<void> {
    if (!this.backend) {
      throw new ExyronError('NO_BACKEND', 'Cannot start without a backend. Register a backend plugin first.')
    }

    // Register core middleware once
    if (!this.coreMiddlewareRegistered) {
      this.coreMiddlewareRegistered = true

      // Core enqueue middleware: persist the job to backend
      this.middlewarePipeline.add('enqueue', async (c, next) => {
        await this.getBackend().enqueue(c.job)
        await next()
      }, { phase: 'execute', pluginName: '__core__' })
    }

    await this.backend.connect()
    this.formatMismatch = undefined
    if (signal.aborted) return
    // Before the plugins start, so that one of them can add a job without waiting for itself
    this.storage ??= opening
    opening.open()
    if (!this.stopPromise) {
      for (const gate of this.gates.values()) gate.setStopping(false)
      this.inlineJobs.reset()
      this.failedReturns.resume()
    }
    await this.pluginRegistry.startAll(signal)
    if (signal.aborted || this.stopPromise) return
    this.runningState = true
    this.eventBus.emit('kernel:started', {})
  }

  /**
   * Stop the queue. Takes no new jobs, returns fetched jobs that never started,
   * gives running handlers until `timeout` (default 25 seconds), returns the jobs
   * of those still running, then stops the plugins and disconnects.
   *
   * Resolves even if the storage or a plugin fails; see `errors` in the result.
   * Repeated calls share the first call's result.
   */
  async stop(opts?: StopOpts): Promise<StopResult> {
    const deadline = Date.now() + stopLimit(opts)
    // Deferred so the promise is in place before anything can call stop() again
    if (!this.stopPromise) {
      const workers = [...this.workers]
      this.opening = undefined // an add from here on is for the next start
      this.stopPromise = Promise.resolve().then(() => this.shutdown(workers))
      for (const gate of this.gates.values()) gate.setStopping(true)
      this.failedReturns.suspend()
    }
    this.shortenShutdown(deadline)
    for (const [pool, previous] of this.workerDeadlines) {
      if (this.shutdownDeadline < previous) void this.stopWorker(pool, this.shutdownDeadline)
    }
    return this.stopPromise
  }

  private shortenShutdown(deadline: number): void {
    this.shutdownDeadline = Math.min(this.shutdownDeadline, deadline)
    for (const workerDeadline of this.workerDeadlines.values()) {
      this.shutdownDeadline = Math.min(this.shutdownDeadline, workerDeadline)
    }
    this.inlineJobs.shortenDrain(this.shutdownDeadline)
  }

  private async shutdown(pools: [string, WorkerPool][]): Promise<StopResult> {
    const startupErrors: Error[] = []
    const startup = this.startup
    if (startup) {
      try {
        await within(startup.work, STORAGE_GRACE, 'Starting the queue')
      } catch (err) {
        startup.controller.abort()
        if (this.startup === startup) this.startup = undefined
        startup.opening.fail(err)
        startupErrors.push(toError(err))
      }
    }
    this.runningState = false
    this.eventBus.emit('kernel:stopping', {})

    const [workers, inline] = await Promise.all([
      this.drainWorkers(this.shutdownDeadline, pools),
      this.inlineJobs.drain(),
    ])
    const result = await this.failedReturns.retryLast([...workers, inline])
    result.errors.push(...startupErrors)
    try {
      await this.pluginRegistry.stopAll(() => this.closeStorage())
    } catch (err) {
      result.errors.push(...(err instanceof AggregateError ? err.errors.map(toError) : [toError(err)]))
    }
    if (this.backend) {
      try {
        await this.closeStorage()
      } catch (err) {
        result.errors.push(toError(err))
      }
      try {
        await within(this.backend.disconnect(), STORAGE_GRACE, 'Disconnecting the storage')
      } catch (err) {
        result.errors.push(toError(err))
      }
    }

    for (const cleanup of this.signalCleanups) cleanup()
    this.eventBus.emit('kernel:stopped', result)
    return result
  }

  /** Take no more adds, and let those on their way end while the storage is still there. */
  private async closeStorage(): Promise<void> {
    const storage = this.storage
    if (!storage) return
    this.storage = undefined
    await within(Promise.allSettled(storage.adds), STORAGE_GRACE, 'Storing added jobs')
  }

  /**
   * Call `stop()` when the process receives SIGTERM or SIGINT. Opt-in: without this
   * call no signal listener is ever installed. The listeners are removed once
   * stopping has finished, or when the returned function is called.
   *
   * Does not exit the process; a handler that ignored its time limit can keep it
   * alive, so call `process.exit()` in `onStopped` if it must end.
   */
  stopOnSignals(opts: StopOnSignalsOpts = {}): () => void {
    stopLimit(opts) // Reject a bad limit now, not in the middle of a shutdown

    let received = false
    const onSignal = (signal: NodeJS.Signals) => {
      if (received) return
      received = true
      void this.stop(opts).then(result => opts.onStopped?.(result, signal as 'SIGTERM' | 'SIGINT'))
    }
    const cleanup = () => {
      process.off('SIGTERM', onSignal)
      process.off('SIGINT', onSignal)
      this.signalCleanups.delete(cleanup)
    }
    process.on('SIGTERM', onSignal)
    process.on('SIGINT', onSignal)
    this.signalCleanups.add(cleanup)
    return cleanup
  }

  /**
   * Stop new jobs from starting on one queue, in every process that shares the
   * storage, until `resume`. Running jobs finish and enqueueing still works.
   * Jobs this process had fetched but not started are back in the queue once this
   * resolves; other processes follow within their `pauseCheckInterval`.
   */
  async pause(queue: string): Promise<void> {
    await this.setPaused(queue, true)
  }

  /** Let jobs on a paused queue start again, in every process that shares the storage. */
  async resume(queue: string): Promise<void> {
    await this.setPaused(queue, false)
  }

  /** Whether a queue is paused, by this process or any other. */
  async isPaused(queue: string): Promise<boolean> {
    return this.pausableBackend().isQueuePaused(queue)
  }

  private async setPaused(queue: string, paused: boolean): Promise<void> {
    const previous = this.queueChanges.get(queue)
    let apply!: () => void
    const change = new Promise<void>((resolve, reject) => {
      apply = () => { void this.applyPause(queue, paused).then(resolve, reject) }
    })
    this.queueChanges.set(queue, change)
    if (previous) void previous.then(apply, apply)
    else apply()
    try {
      await change
    } finally {
      if (this.queueChanges.get(queue) === change) this.queueChanges.delete(queue)
    }
  }

  private async applyPause(queue: string, paused: boolean): Promise<void> {
    const backend = this.pausableBackend()
    const gate = this.queueGate(queue)
    if (!paused) {
      const changed = await backend.resumeQueue(queue)
      const applied = gate.finishPause(false)
      this.workers.get(queue)?.wake()
      if (changed || applied) this.eventBus.emit('queue:resumed', { queue })
      return
    }

    gate.beginPause()
    const storing = Promise.resolve().then(() => backend.pauseQueue(queue))
    const returned = this.returnPausedJobs(queue)
    let changed: boolean
    try {
      changed = await storing
    } catch (err) {
      gate.finishPause()
      this.workers.get(queue)?.wake()
      throw err
    }
    const applied = gate.finishPause(true)
    if (changed || applied) this.eventBus.emit('queue:paused', { queue })
    for (const outcome of await returned) {
      if (outcome.status === 'rejected') throw outcome.reason
    }
  }

  private queueGate(queue: string): QueueGate {
    let gate = this.gates.get(queue)
    if (!gate) {
      gate = new QueueGate()
      gate.setStopping(this.stopPromise !== null || this.formatMismatch !== undefined)
      this.gates.set(queue, gate)
    }
    return gate
  }

  /**
   * The open store holds another major version of the storage format. Claim nothing more and hand
   * back what has not started. Running jobs finish, and the process goes on.
   */
  private refuseStore(error: Error): void {
    this.formatMismatch = error
    if (!this.stopPromise) {
      for (const [queue, gate] of this.gates) {
        gate.setStopping(true)
        void this.returnPausedJobs(queue)
      }
    }
    this.eventBus.emit('storage:format-mismatch', { error })
  }

  private returnPausedJobs(queue: string) {
    return Promise.allSettled([this.inlineJobs.pause(queue), this.workers.get(queue)?.returnPausedJobs()])
  }

  private async checkPause(queue: string, backend: BackendAdapter): Promise<void> {
    if (!backend.isQueuePaused) return
    await this.queueGate(queue).check(() => backend.isQueuePaused!(queue), paused => {
      if (paused) void this.returnPausedJobs(queue)
      this.workers.get(queue)?.wake()
      this.eventBus.emit(paused ? 'queue:paused' : 'queue:resumed', { queue }, 'worker')
    }, error => {
      this.eventBus.emit('queue:fetch-error', { queue, task: 'pause', error }, 'worker')
    })
  }

  private pausableBackend() {
    const backend = this.getBackend()
    if (!backend.pauseQueue || !backend.resumeQueue || !backend.isQueuePaused) {
      throw new ExyronError(
        'PAUSE_UNSUPPORTED',
        `Storage "${backend.name}" cannot pause queues: its adapter does not implement pauseQueue, resumeQueue and isQueuePaused`,
      )
    }
    return backend as BackendAdapter & Required<Pick<BackendAdapter, 'pauseQueue' | 'resumeQueue' | 'isQueuePaused'>>
  }

  /**
   * Add jobs to the open storage. While `start()` is on its way, wait until it has connected the
   * storage. Without it, refuse: nothing would store the jobs.
   */
  private async addJobs<T, R>(prepare: () => T | Promise<T>, add: (jobs: T) => Promise<R>): Promise<R> {
    const open = this.storage
    const storage = open ?? this.opening
    if (!storage) throw notStarted()
    let prepared: T | Promise<T>
    try {
      prepared = prepare()
    } catch (error) {
      if (open) throw error
      prepared = Promise.reject(error)
    }
    let work: Promise<R>
    if (open && !(prepared instanceof Promise)) {
      work = add(prepared)
    } else {
      const pending = Promise.resolve(prepared)
      void pending.catch(() => {}) // `work` rejects with it, unless the start fails first
      work = storage.opened.then(() => pending).then(add)
    }
    storage.adds.add(work)
    try {
      return await work
    } finally {
      storage.adds.delete(work)
    }
  }

  /**
   * Enqueue a job. Runs through the enqueue middleware pipeline, then persists via backend.
   * Resolves to the job's id once the storage has taken it, and throws `NOT_STARTED` if `start()` was not called.
   * With a job definition, the payload is validated first and the schema's output is what gets stored.
   */
  enqueue<D extends JobDefinition>(job: D, payload: JobInput<D>, opts?: EnqueueOpts): Promise<string>
  enqueue(name: string, payload: unknown, opts?: EnqueueOpts): Promise<string>
  enqueue(target: string | JobDefinition, payload: unknown, opts?: EnqueueOpts): Promise<string> {
    return this.enqueueJob(target, payload, opts)
  }

  private async enqueueJob(target: string | JobDefinition, payload: unknown, opts?: EnqueueOpts): Promise<string> {
    const backend = this.getBackend()
    const prepare = typeof target === 'string'
      ? () => createJob(target, payload, opts)
      : async () => {
        const resolved = await resolveJob(target, payload, opts)
        return createJob(resolved.name, resolved.payload, resolved.opts)
      }
    const job = await this.addJobs(prepare, async job => {
      const ctx = createContext(job, 'enqueue', {
        enqueue: (n, p, o) => this.enqueueJob(n, p, o),
        updateJob: async (id, updates) => {
          // The storage takes no update for a job that is not stored yet: it is stored with this one
          await backend.atomic([{ type: 'update', jobId: id, updates }])
          Object.assign(job, updates)
        },
      })
      await this.middlewarePipeline.run('enqueue', ctx)
      return job
    })

    this.eventBus.emit('job:enqueued', { jobId: job.id, queue: job.queue, name: job.name })
    return job.id
  }

  /**
   * Bulk enqueue jobs atomically via backend.
   * Items named by a job definition are all validated first; if any fails, nothing is stored.
   */
  enqueueBulk<N extends Array<string | JobDefinition>>(
    items: readonly [...{ [K in keyof N]: BulkItem<N[K]> }],
  ): Promise<string[]>
  enqueueBulk(items: Array<{ name: string; payload: unknown; opts?: EnqueueOpts }>): Promise<string[]>
  async enqueueBulk(items: ReadonlyArray<BulkItem<string | JobDefinition>>): Promise<string[]> {
    const backend = this.getBackend()
    return this.addJobs(async () => {
      const resolved = items.some(item => typeof item.name !== 'string') ? await this.resolveBulk(items) : items
      return resolved.map(item => createJob(item.name as string, item.payload, item.opts))
    }, async jobs => {
      const ids = await backend.enqueueBulk(jobs)
      for (const job of jobs) {
        this.eventBus.emit('job:enqueued', { jobId: job.id, queue: job.queue, name: job.name })
      }
      return ids
    })
  }

  /** Validate defined items concurrently and report the first failure by position. */
  private async resolveBulk(items: ReadonlyArray<BulkItem<string | JobDefinition>>) {
    const validations = items.map(async ({ name, payload, opts }, index) => {
      if (typeof name !== 'string') return resolveJob(name, payload, opts, index)

      return { name, payload, opts: captureOpts(opts) }
    })
    for (const validation of validations) void validation.catch(() => {}) // the first failure is thrown below

    const resolved = []
    for (const validation of validations) resolved.push(await validation)
    return resolved
  }

  /**
   * Dequeue and process the next job from a queue.
   * Returns true if a job was processed, false if the queue was empty, paused, or stopping.
   */
  async processNext(queue: string): Promise<boolean> {
    const backend = this.getBackend()
    if (this.formatMismatch) throw this.formatMismatch
    const gate = this.queueGate(queue)
    if (gate.pausedInStorage) await this.checkPause(queue, backend)
    const run = await this.fetchDue(gate, backend, () => this.inlineJobs.fetch(queue, gate,
      () => backend.dequeue(queue, 1), ([job]) => job ? this.inlineJobs.hold(job) : undefined))
    if (!run || run.wasReturned) return false
    return this.inlineJobs.track(run, this.processRun(run, backend, gate))
  }

  /** After an empty fetch, look for due jobs. Fetch again if the look moved a job. */
  private async fetchDue<T>(gate: QueueGate, backend: BackendAdapter, fetch: () => Promise<T | undefined>): Promise<T | undefined> {
    const signal = this.inlineJobs.stopSignal
    const ticket = gate.ticket(signal)
    if (ticket === undefined) return undefined
    const fetched = await fetch()
    if (fetched || gate.ticket(signal) !== ticket) return fetched
    try {
      if ((await backend.pollScheduled(new Date(), 20)).length === 0) return undefined
    } catch {
      return undefined // the next call looks again
    }
    return gate.ticket(signal) === ticket ? fetch() : undefined
  }

  private async processRun(run: JobRun, backend: BackendAdapter, gate: QueueGate): Promise<boolean> {
    const job = run.job as Job
    const completionToken = run.job.completionToken

    const registered = this.handlers.get(job.name)
    if (!registered) {
      // No handler registered for this job name — nack with dead letter
      run.end()
      const applied = await backend.nack(job.id, {
        requeue: false,
        deadLetter: true,
        reason: `No handler registered for job "${job.name}"`,
        completionToken,
      })
      if (applied === false) return true
      this.eventBus.emit('job:failed', {
        jobId: job.id,
        queue: job.queue,
        name: job.name,
        error: `No handler registered for job "${job.name}"`,
      })
      return true
    }

    const ctx = createContext(job, 'process', {
      enqueue: (n, p, o) => this.enqueueJob(n, p, o),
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
      await this.middlewarePipeline.run('process', ctx)

      // Nothing may come between this check and the handler: the job may just have been returned
      if (!run.enter(gate)) return false
      await handlerMiddleware(ctx, async () => {})
      // Before the job counts as ended, so a result that cannot be serialized fails the job
      const discarded = ctx.state['_deadLetter'] || ctx.state['_requeue']
      const resultJson = discarded || job.result === undefined ? undefined : JSON.stringify(job.result)
      if (!run.end()) return true

      // Check if middleware requested dead letter
      if (ctx.state['_deadLetter']) {
        const applied = await backend.nack(job.id, {
          requeue: false,
          deadLetter: true,
          reason: String(ctx.state['_deadLetter']),
          completionToken,
        })
        if (applied === false) return true
        this.eventBus.emit('job:dead', {
          jobId: job.id,
          completionToken,
          queue: job.queue,
          name: job.name,
          reason: ctx.state['_deadLetter'],
        })
        return true
      }

      // Check if middleware requested requeue
      if (ctx.state['_requeue']) {
        const requeueOpts = ctx.state['_requeue'] as { delay?: number; priority?: number }
        const applied = await backend.nack(job.id, {
          requeue: true,
          delay: requeueOpts.delay,
          completionToken,
        })
        if (applied === false) return true
        this.eventBus.emit('job:requeued', { jobId: job.id, completionToken, queue: job.queue, name: job.name })
        return true
      }

      const ackResult = await backend.ack(job.id, completionToken, resultJson)
      if (ackResult?.alreadyCompleted) {
        reportRefusedCompletion(this.eventBus, job)
        return true
      }
      this.eventBus.emit('job:completed', {
        jobId: job.id,
        completionToken,
        queue: job.queue,
        name: job.name,
        result: job.result,
      })
      return true
    } catch (err) {
      if (run.hasEnded) throw err
      if (!run.end()) return false

      // Failure path
      const message = errorMessage(err)

      // Classify error
      const category = this.classifyError(err)
      const retryable = category !== 'fatal' && category !== 'validation'

      const jobError = { message, stack: toError(err).stack, category, retryable }

      // Check retries
      if (retryable && job.attempt < job.maxRetries) {
        const delay = this.calculateBackoff(job)
        const retry = { requeue: true, reason: message, completionToken }

        if (delay > 0 && delay <= 1000) {
          // Short delay: wait in-process then requeue immediately.
          const remaining = await sleepUntilAborted(delay, this.inlineJobs.stopSignal)
          if ((await backend.nack(job.id, { ...retry, delay: remaining })) === false) return true
        } else {
          // Long delay: the storage holds the job until it is due
          if ((await backend.nack(job.id, { ...retry, delay: delay > 0 ? delay : 0 })) === false) return true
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
        // Exhausted retries or non-retryable — dead letter
        const applied = await backend.nack(job.id, {
          requeue: false,
          deadLetter: true,
          reason: message,
          completionToken,
        })
        if (applied === false) return true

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

      return true
    }
  }

  /**
   * Start a worker pool for the given queue. Jobs are automatically dequeued
   * and processed using registered handlers.
   * Uses blocking reads (BRPOPLPUSH) for Redis, polling for other backends.
   */
  startWorker(queue: string, opts: WorkerOpts = {}): void {
    checkQueue(queue)
    if (this.stopPromise) {
      throw new ExyronError('STOPPED', `Cannot start a worker for queue "${queue}" after stop(); call start() first`)
    }
    if (this.workers.has(queue)) {
      throw new ExyronError('WORKER_EXISTS', `Worker already running for queue "${queue}"`)
    }

    const backend = this.getBackend()

    const pool = new WorkerPool(
      queue,
      this.queueGate(queue),
      backend,
      this.middlewarePipeline,
      this.handlers,
      this.eventBus,
      opts,
      {
        failedReturns: this.failedReturns,
        checkPause: () => this.checkPause(queue, backend),
        enqueue: (name, payload, o) => this.enqueueJob(name, payload, o),
        classifyError: (thrown) => this.classifyError(thrown),
        calculateBackoff: (job) => this.calculateBackoff(job),
      },
    )

    this.workers.set(queue, pool)
    pool.start()
  }

  /**
   * Stop all worker pools without disconnecting, with the same time limit and
   * result as `stop()`.
   */
  async stopWorkers(opts?: StopOpts): Promise<StopResult> {
    const deadline = Date.now() + stopLimit(opts)
    if (this.stopPromise) this.shortenShutdown(deadline)
    return mergeStopResults(await this.drainWorkers(this.stopPromise ? this.shutdownDeadline : deadline))
  }

  private drainWorkers(deadline: number, pools = [...this.workers]): Promise<StopResult[]> {
    return Promise.all(pools.map(async ([queue, pool]) => {
      const result = await this.stopWorker(pool, deadline)
      this.workerDeadlines.delete(pool)
      if (this.workers.get(queue) === pool) this.workers.delete(queue)
      return result
    }))
  }

  private stopWorker(pool: WorkerPool, deadline: number): Promise<StopResult> {
    this.workerDeadlines.set(pool, Math.min(this.workerDeadlines.get(pool) ?? Infinity, deadline))
    return pool.stop({ timeout: Math.max(0, deadline - Date.now()) })
  }

  /**
   * Get an exposed API by namespace.
   */
  getExposed(namespace: string): Record<string, unknown> | undefined {
    return this.exposed.get(namespace)
  }

  /**
   * Get the backend adapter. Throws if none registered.
   */
  private getBackend(): BackendAdapter {
    if (!this.backend) {
      throw new ExyronError('NO_BACKEND', 'No backend registered. Register a backend plugin first.')
    }
    return this.backend
  }

  /**
   * Classify an error to determine retry behavior.
   */
  private classifyError(thrown: unknown): 'transient' | 'validation' | 'rate-limit' | 'fatal' | 'unknown' {
    // Check for specific error types
    if (thrown instanceof Error && 'category' in thrown && typeof thrown.category === 'string') {
      return thrown.category as 'transient' | 'validation' | 'rate-limit' | 'fatal' | 'unknown'
    }

    // Only its own words decide, not what `errorMessage` finds for an error without any
    let msg = ''
    try { msg = String(thrown instanceof Error ? thrown.message : thrown).toLowerCase() } catch { /* unreadable */ }
    if (msg.includes('timeout') || msg.includes('econnrefused') || msg.includes('econnreset')) {
      return 'transient'
    }
    if (msg.includes('validation') || msg.includes('invalid')) {
      return 'validation'
    }
    if (msg.includes('rate limit')) {
      return 'rate-limit'
    }

    return 'unknown'
  }

  /**
   * Calculate backoff delay for a failed job.
   */
  calculateBackoff(job: Job): number {
    const base = job.backoffBase ?? 1000
    const cap = job.backoffCap ?? 300_000
    const jitter = job.backoffJitter ?? true
    const attempt = job.attempt

    let delay: number

    if (typeof job.backoff === 'function') {
      delay = job.backoff(attempt)
    } else {
      switch (job.backoff) {
        case 'fixed':
          delay = base
          break
        case 'linear':
          delay = base * attempt
          break
        case 'exponential':
        default:
          delay = Math.min(base * Math.pow(2, attempt - 1), cap)
          break
      }
    }

    // Apply cap
    delay = Math.min(delay, cap)

    // Apply jitter (+-25%)
    if (jitter) {
      const jitterRange = delay * 0.25
      delay = delay - jitterRange + Math.random() * jitterRange * 2
    }

    return Math.round(delay)
  }
}
