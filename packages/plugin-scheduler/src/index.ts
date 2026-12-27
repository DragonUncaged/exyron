import { StoreRetry, toError } from '@exyron/core'
import type { ExyronPlugin, Kernel, Job } from '@exyron/core'
import { DelayedJobPoller } from './delayed.js'
import { nextOccurrence } from './cron.js'

export { computeNextRunAt } from './cron.js'
export type { DelayedJobPollerOpts } from './delayed.js'

export interface SchedulerOpts {
  /** ms between polling for due scheduled jobs (default: 1000) */
  pollInterval?: number
}

/**
 * Creates the scheduler plugin which handles:
 *  - Delayed jobs: jobs with a future `runAt` are stored as scheduled and
 *    moved to pending when their time arrives.
 *  - Cron jobs: after a job with a `cron` expression completes, the next
 *    occurrence is automatically scheduled.
 */
export function scheduler(opts: SchedulerOpts = {}): ExyronPlugin {
  const pollInterval = opts.pollInterval ?? 1000

  let poller: DelayedJobPoller | null = null
  const retry = new StoreRetry()
  // Stored during init, executed during start when backend is ready
  let initPoller: (() => void) | null = null

  const plugin: ExyronPlugin = {
    name: 'scheduler',
    version: '0.1.0',
    provides: 'scheduler',
    depends: ['backend'],

    init(kernel: Kernel): void {
      // ------------------------------------------------------------------ //
      // Enqueue middleware — transform phase                                //
      // If a job has a future runAt, redirect to backend.scheduleAt()      //
      // instead of the normal enqueue path.                                 //
      // ------------------------------------------------------------------ //
      kernel.pipeline(
        'enqueue',
        async (ctx, next) => {
          const job = ctx.job
          if (job.runAt) {
            // Intercept ALL runAt jobs — route through scheduleAt().
            // The poller will immediately pick up past-due ones.
            const backend = kernel.getBackend()
            await backend.scheduleAt(job, job.runAt)
            // Do NOT call next() — this replaces the core enqueue execute step
            return
          }
          await next()
        },
        { phase: 'transform' },
      )

      // ------------------------------------------------------------------ //
      // job:completed event — schedule next cron occurrence                 //
      // Only the process whose completion was accepted gets the event, so   //
      // each next run is stored once.                                       //
      // ------------------------------------------------------------------ //
      kernel.events.on('job:completed', (event) => {
        const { jobId, queue } = event.data as { jobId: string; queue: string }
        // Fetch the full job to read its cron expression, then schedule next run
        let next: Job | undefined // the same for each try, so that it is stored once
        void retry.run(async signal => {
          if (!next) {
            const completed = await kernel.getBackend().getJob(jobId)
            if (signal.aborted) return
            next = nextOccurrence(completed)
          }
          if (next) await kernel.getBackend().scheduleAt(next, next.runAt!)
        }, (error, willRetry) => {
          kernel.events.emit('job:storage-error', { jobId, queue, error, willRetry }, 'scheduler')
        })
      })

      // Capture a factory for the poller, which needs the backend.
      // The backend is guaranteed to be connected by the time start() is called.
      initPoller = () => {
        poller = new DelayedJobPoller(kernel.getBackend(), {
          pollInterval,
          onError: error => kernel.events.emit('queue:fetch-error', { task: 'promote', error: toError(error) }, 'scheduler'),
        })
      }
    },

    async start(): Promise<void> {
      retry.start()
      initPoller?.()
      poller?.start()
    },

    async stop(): Promise<void> {
      poller?.stop()
      await retry.stop()
    },
  }

  return plugin
}
