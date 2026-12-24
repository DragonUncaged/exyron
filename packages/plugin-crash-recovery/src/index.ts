import type { DequeuedJob, ExyronPlugin, Kernel } from '@exyron/core'
import { WriteAheadLog, type WalEntry } from './wal.js'
import { recoverFromWal } from './recovery.js'

export type { WalEntry } from './wal.js'
export { WriteAheadLog } from './wal.js'
export { recoverFromWal } from './recovery.js'

export interface CrashRecoveryOpts {
  /** Path to the WAL file. Default: './exyron.wal' */
  walPath?: string
  /** Periodic flush interval in ms (reserved for future buffered mode). Default: 100 */
  flushInterval?: number
  /** Automatically recover orphaned jobs on start. Default: true */
  autoRecover?: boolean
  /**
   * What to do with a job that was 'active' when the process crashed.
   * - 'requeue' — put it back in the queue (default)
   * - 'fail'    — nack without requeue
   * - function  — returns 'requeue' | 'fail' | 'dead-letter'
   *
   * The callback only chooses an action. It runs for each unfinished claim in
   * the log whose job storage still marks active. If a newer claim holds the job,
   * storage skips the action and the job is excluded from the recovery count.
   */
  onRecoverActiveJob?:
    | 'requeue'
    | 'fail'
    | ((job: { jobId: string; attempt: number }) => Promise<'requeue' | 'fail' | 'dead-letter'>)
  /** @deprecated Has no effect. Use `q.stop({ timeout })` to limit how long running jobs get. */
  shutdownTimeout?: number
}

/**
 * Create a crash-recovery plugin that writes a WAL before/after each job and
 * automatically re-queues orphaned jobs on the next startup.
 */
export function crashRecovery(opts: CrashRecoveryOpts = {}): ExyronPlugin {
  const {
    walPath = './exyron.wal',
    autoRecover = true,
    onRecoverActiveJob = 'requeue',
  } = opts

  let wal: WriteAheadLog | null = null
  let kernel: Kernel | null = null

  return {
    name: 'crash-recovery',
    version: '0.1.0',
    depends: ['backend'],

    init(k: Kernel): void {
      kernel = k
      wal = new WriteAheadLog(walPath)

      const running = new Map<string, string>()

      // Before the job's middleware and handler run
      k.pipeline(
        'process',
        async (ctx, next) => {
          const { id: jobId, completionToken } = ctx.job as DequeuedJob
          if (completionToken && !ctx.signal.aborted) {
            wal!.writeEntry({ jobId, completionToken, status: 'active', timestamp: Date.now() })
            running.set(jobId, completionToken)
          }
          await next()
        },
        { phase: 'guard' },
      )

      // The pipeline is over before the handler starts, so only these events tell how it
      // ended. A claim returned before its handler starts can stay active in the log.
      // Storage refuses recovery under that token once the claim is over.
      const outcomes: Record<string, WalEntry['status']> = {
        'job:completed': 'completed',
        'job:failed': 'failed',
        'job:dead': 'failed',
        'job:requeued': 'requeued',
      }
      for (const [event, status] of Object.entries(outcomes)) {
        k.events.on(event, ({ data }) => {
          const { jobId, completionToken } = data as { jobId: string; completionToken?: string }
          // A job out of retries is reported as both dead and failed
          if (completionToken && running.get(jobId) === completionToken) {
            running.delete(jobId)
            wal!.writeEntry({ jobId, completionToken, status, timestamp: Date.now() })
          }
        })
      }
    },

    async start(): Promise<void> {
      if (!autoRecover || !wal || !kernel) return

      await recoverFromWal(wal, kernel.getBackend(), { onRecoverActiveJob })
    },

    async stop(): Promise<void> {
      if (wal) {
        wal.close()
      }
    },
  }
}
