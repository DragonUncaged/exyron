import { ExyronError, StoreRetry, checkJob, toError } from '@exyron/core'
import type { ExyronPlugin, Kernel, Job } from '@exyron/core'
import { BatchCollector } from './batcher.js'
import type { FusionRule } from './batcher.js'

export type { FusionRule } from './batcher.js'
export { BatchCollector } from './batcher.js'

export interface JobFusionOpts {
  rules: FusionRule[]
}

/** Combine the jobs of a batch. Throws if `fuse` does, or gives what cannot be stored. */
function fuseJobs(rule: FusionRule, groupKey: string, jobs: Job[]): Job {
  // Highest priority and earliest deadline of the batch
  const deadlines = jobs.flatMap(j => j.deadline ? [j.deadline.getTime()] : [])
  const fusedJob: Job = {
    id: `fused-${Date.now()}-${Math.random().toString(36).slice(2)}`,
    queue: jobs[0]!.queue,
    name: rule.match,
    payload: rule.fuse([...jobs]),
    priority: Math.max(...jobs.map(j => j.priority)),
    deadline: deadlines.length > 0 ? new Date(Math.min(...deadlines)) : undefined,
    tenantId: jobs[0]!.tenantId,
    maxRetries: Math.max(...jobs.map(j => j.maxRetries)),
    attempt: 0,
    backoff: 'exponential',
    // Zero means no limit
    timeout: jobs.some(j => j.timeout === 0) ? 0 : Math.max(...jobs.map(j => j.timeout)),
    status: 'pending',
    createdAt: new Date(),
    meta: {
      'fusion.originalJobIds': jobs.map(j => j.id),
      'fusion.groupKey': groupKey,
      'fusion.count': jobs.length,
    },
  }
  checkJob(fusedJob, JSON.stringify(fusedJob.payload))
  return fusedJob
}

export function jobFusion(opts: JobFusionOpts): ExyronPlugin {
  let collector: BatchCollector | null = null
  const retry = new StoreRetry()
  /** The ids of the jobs in each batch that is not stored yet */
  const unstored = new Set<string[]>()

  const plugin: ExyronPlugin = {
    name: 'job-fusion',
    version: '0.1.0',
    provides: 'job-fusion',
    depends: ['backend'], // so that this plugin stops before the storage closes

    init(k: Kernel): void {
      const fused = (job: Job, originalJobIds: string[], groupKey: string) => {
        k.events.emit('job:fused', { fusedJobId: job.id, originalJobIds, groupKey, count: originalJobIds.length })
      }

      // The callers have their ids already, so from here on only events and `stop()` can tell of a failure
      collector = new BatchCollector((rule, groupKey, jobs) => {
        const originalJobIds = jobs.map(j => j.id)
        let fusedJob: Job | undefined
        const onFailure = (error: Error, willRetry: boolean) => {
          // While stopping, a batch that is given up stays in the set for the result of `stop()`
          if (!willRetry && !retry.isStopping) unstored.delete(originalJobIds)
          k.events.emit('job:storage-error', { jobId: fusedJob?.id, queue: jobs[0]!.queue, error, originalJobIds, willRetry }, 'job-fusion')
        }
        unstored.add(originalJobIds)
        try {
          fusedJob = fuseJobs(rule, groupKey, jobs)
        } catch (error) {
          onFailure(toError(error), false)
          return
        }
        const job = fusedJob
        void retry.run(() => k.getBackend().enqueue(job), onFailure).then(stored => {
          if (!stored) return
          unstored.delete(originalJobIds)
          fused(job, originalJobIds, groupKey)
        })
      })

      // Transform phase on enqueue: intercept matching jobs
      k.pipeline(
        'enqueue',
        async (ctx, next) => {
          const job = ctx.job
          const matchingRule = opts.rules.find(r => r.match === job.name)

          if (!matchingRule) {
            // No rule matches — pass through
            await next()
            return
          }

          // Refused now, while the caller can be told: a store would refuse the whole batch with it
          checkJob(job, '')

          if (retry.isStopping) {
            // No later flush would store it, so it is a batch of its own and the caller waits for the store
            const groupKey = matchingRule.groupBy(job)
            const fusedJob = fuseJobs(matchingRule, groupKey, [job])
            await k.getBackend().enqueue(fusedJob)
            fused(fusedJob, [job.id], groupKey)
            return
          }

          // Collect the job into the batcher — short-circuit (don't call next)
          collector!.collect(matchingRule, job)
          // Do NOT call next() — this short-circuits the enqueue pipeline
          // The job is buffered and will be fused later
        },
        { phase: 'transform' },
      )
    },

    async start(): Promise<void> {
      retry.start()
    },

    async stop(): Promise<void> {
      await retry.stop(() => collector?.flushAll())
      const jobIds = [...unstored].flat()
      unstored.clear()
      if (jobIds.length > 0) {
        throw new ExyronError('JOBS_NOT_STORED', `${jobIds.length} job(s) that waited for fusion were not stored: ${jobIds.join(', ')}`, { jobIds })
      }
    },
  }

  // Expose collector for testing
  const extended = plugin as ExyronPlugin & {
    getCollector(): BatchCollector | null
  }

  extended.getCollector = () => collector

  return extended
}
