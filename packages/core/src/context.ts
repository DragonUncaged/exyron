import type { Job, JobContext, LifecycleEvent, EnqueueOpts, Logger } from './types.js'
import { resolveJob, type JobDefinition } from './define-job.js'
import { checkUpdates } from './job.js'

export function createContext(
  job: Job,
  event: LifecycleEvent,
  internals: {
    enqueue: (name: string, payload: unknown, opts?: EnqueueOpts) => Promise<string>
    updateJob: (jobId: string, updates: Partial<Job>) => Promise<void>
    signal?: AbortSignal
  }
): JobContext {
  const log: Logger = {
    debug: (msg, data) => console.debug(`[${job.id}] ${msg}`, data ?? ''),
    info: (msg, data) => console.info(`[${job.id}] ${msg}`, data ?? ''),
    warn: (msg, data) => console.warn(`[${job.id}] ${msg}`, data ?? ''),
    error: (msg, data) => console.error(`[${job.id}] ${msg}`, data ?? ''),
  }

  const ctx: JobContext = {
    job,
    event,
    state: {},
    log,
    signal: internals.signal ?? new AbortController().signal,
    requeue(opts) {
      ctx.state['_requeue'] = opts ?? {}
    },
    deadLetter(reason) {
      ctx.state['_deadLetter'] = reason
    },
    async breaker(_name, fn) {
      return fn() // Default — circuit breaker plugin overrides this
    },
    async updateJob(updates) {
      const snapshot = { ...updates }
      checkUpdates([{ type: 'update', jobId: job.id, updates: snapshot }])
      await internals.updateJob(job.id, snapshot)
      Object.assign(job, snapshot)
    },
    async enqueue(job: string | JobDefinition, payload: unknown, opts?: EnqueueOpts) {
      if (typeof job === 'string') return internals.enqueue(job, payload, opts)
      const resolved = await resolveJob(job, payload, opts)
      return internals.enqueue(resolved.name, resolved.payload, resolved.opts)
    },
  }
  return ctx
}
