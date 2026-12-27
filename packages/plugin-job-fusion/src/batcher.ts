import type { Job } from '@exyron/core'

export interface FusionRule {
  match: string
  groupBy: (job: Job) => string
  window: number
  maxBatch: number
  fuse: (jobs: Job[]) => unknown
}

interface Bucket {
  jobs: Job[]
  flush: () => void
  timer: ReturnType<typeof setTimeout>
}

export type FlushCallback = (rule: FusionRule, groupKey: string, jobs: Job[]) => void

export class BatchCollector {
  private readonly buckets = new Map<string, Bucket>()
  private readonly onFlush: FlushCallback

  constructor(onFlush: FlushCallback) {
    this.onFlush = onFlush
  }

  /**
   * Add a job to the appropriate bucket for the given rule.
   * Returns true if the job was collected (batched), false if it should pass through.
   */
  collect(rule: FusionRule, job: Job): boolean {
    const groupKey = rule.groupBy(job)
    const bucketKey = `${rule.match}:${groupKey}`

    let bucket = this.buckets.get(bucketKey)

    if (!bucket) {
      // Start a new bucket with timer
      const flush = () => this.flush(rule, groupKey, bucketKey)
      bucket = { jobs: [], flush, timer: setTimeout(flush, rule.window) }
      this.buckets.set(bucketKey, bucket)
    }

    bucket.jobs.push(job)

    if (bucket.jobs.length >= rule.maxBatch) {
      // Hit max batch — flush immediately
      bucket.flush()
    }

    return true
  }

  private flush(rule: FusionRule, groupKey: string, bucketKey: string): void {
    const bucket = this.buckets.get(bucketKey)
    if (!bucket) return
    clearTimeout(bucket.timer)
    this.buckets.delete(bucketKey)
    this.onFlush(rule, groupKey, bucket.jobs)
  }

  /** Flush every bucket now, whatever is left of its window. */
  flushAll(): void {
    for (const bucket of [...this.buckets.values()]) bucket.flush()
  }

  /** Returns the number of active buckets (for testing). */
  getBucketCount(): number {
    return this.buckets.size
  }
}
