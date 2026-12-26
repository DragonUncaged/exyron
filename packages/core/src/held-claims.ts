import type { DequeuedJob, NackOpts } from './types.js'

/**
 * The jobs a storage package has handed out and still answers for. While it confirms them,
 * `recoverStaleJobs` leaves them alone, however long they run or wait for a free slot.
 */
export class HeldClaims {
  private readonly tokens = new Map<string, string>()
  private confirming = false

  add(jobs: DequeuedJob[]): void {
    for (const job of jobs) this.tokens.set(job.id, job.completionToken)
  }

  /** Stop confirming a job, if this is the token it is held under. */
  letGo(jobId: string, token: string | undefined): void {
    if (this.tokens.get(jobId) === token) this.tokens.delete(jobId)
  }

  /** The same for a nack. One that names states can be refused while the job is still held; the next turn finds out. */
  letGoOnNack(jobId: string, opts?: NackOpts): void {
    if (opts?.fromStatuses === undefined) this.letGo(jobId, opts?.completionToken)
  }

  clear(): void {
    this.tokens.clear()
    this.confirming = false
  }

  /** Confirm every job with one call of `store`, which returns the ids that are still held under their tokens. */
  async confirm(store: (ids: string[], tokens: string[]) => string[] | Promise<string[]>): Promise<void> {
    if (this.confirming || this.tokens.size === 0) return
    this.confirming = true
    try {
      const asked = new Map(this.tokens)
      const held = new Set(await store([...asked.keys()], [...asked.values()]))
      for (const [id, token] of asked) if (!held.has(id)) this.letGo(id, token)
    } catch {
      // The store did not answer; the next turn tries again
    } finally {
      this.confirming = false
    }
  }
}
