import type { BackendAdapter, Job } from '@exyron/core'

export interface DelayedJobPollerOpts {
  /** ms between polling for due scheduled jobs (default: 1000) */
  pollInterval: number
  /** max jobs to move per tick (default: 100) */
  batchSize?: number
  /** Called once for each spell of failing polls */
  onError?: (error: unknown) => void
}

/**
 * Polls the backend on each interval and moves due scheduled jobs to pending.
 */
export class DelayedJobPoller {
  private readonly backend: BackendAdapter
  private readonly pollInterval: number
  private readonly batchSize: number
  private readonly onError?: (error: unknown) => void
  private failing = false
  private timer: ReturnType<typeof setInterval> | null = null

  constructor(backend: BackendAdapter, opts: DelayedJobPollerOpts) {
    this.backend = backend
    this.pollInterval = opts.pollInterval
    this.batchSize = opts.batchSize ?? 100
    this.onError = opts.onError
  }

  start(): void {
    if (this.timer !== null) return
    this.timer = setInterval(() => {
      this.pollOnce().then(() => { this.failing = false }, error => {
        // The next turn tries again. Closing the storage can cut off a poll under way
        if (!this.failing && this.timer !== null) this.onError?.(error)
        this.failing = true
      })
    }, this.pollInterval)
    // Unref so it doesn't keep the process alive in tests
    if (typeof this.timer === 'object' && this.timer !== null && 'unref' in this.timer) {
      (this.timer as { unref(): void }).unref()
    }
  }

  stop(): void {
    if (this.timer !== null) {
      clearInterval(this.timer)
      this.timer = null
    }
  }

  /** Runs one poll cycle: moves all due scheduled jobs to pending. */
  async pollOnce(): Promise<Job[]> {
    return this.backend.pollScheduled(new Date(), this.batchSize)
  }
}
