import { ExyronError, toError } from './errors.js'
import { STORAGE_GRACE } from './running-jobs.js'

/** How long the tries go on while a plugin stops: a little less than its `stop` hook gets. */
const STOP_LIMIT = STORAGE_GRACE - 500

/** Whether a store refuses for good, so that another try cannot help. Two of the codes are classes of Postgres. */
function isRefusal(error: Error): boolean {
  return /^(FORMAT_MISMATCH|INVALID_JOB|INVALID_QUEUE|2[23]\w{3})$/.test(String((error as { code?: unknown }).code))
}

/**
 * For a plugin that has to store a job when no caller is left to tell about a failure. Tries again
 * with growing pauses until the job is stored, the store refuses it for good, or the plugin stops.
 */
export class StoreRetry {
  private phase = { deadline: Infinity }
  private readonly running = new Map<Promise<boolean>, () => void>()
  private readonly pauses = new Set<() => void>()

  get isStopping(): boolean {
    return this.phase.deadline !== Infinity
  }

  start(): void {
    this.phase = { deadline: Infinity }
  }

  /**
   * Try all that waits at once, and go on until it is stored or the time of a `stop` hook is nearly
   * up. `last` can start the runs that would otherwise come later.
   */
  async stop(last?: () => void): Promise<void> {
    const deadline = this.phase.deadline = Date.now() + STOP_LIMIT
    const giveUp = () => {
      for (const expire of this.running.values()) expire()
      for (const end of this.pauses) end()
    }
    const timer = setTimeout(giveUp, STOP_LIMIT)
    try {
      last?.()
      for (const end of this.pauses) end()
      while (this.running.size > 0) {
        if (Date.now() >= deadline) giveUp()
        await Promise.allSettled(this.running.keys())
      }
    } finally {
      clearTimeout(timer)
    }
  }

  /**
   * Returns whether the job is stored. `store` has to use the same job id each time: a taken id
   * means that an earlier try stored it and only the answer was lost.
   */
  run(store: (signal: AbortSignal) => Promise<unknown>, onFailure: (error: Error, willRetry: boolean) => void): Promise<boolean> {
    const controller = new AbortController()
    let expire!: () => void
    const expired = new Promise<undefined>(resolve => {
      expire = () => {
        resolve(undefined)
        controller.abort()
      }
    })
    const attempt = this.attempt(store, onFailure, this.phase, controller.signal)
    const work = Promise.race([attempt, expired]).then(stored => {
      if (stored !== undefined) return stored
      onFailure(new ExyronError('STORAGE_TIMEOUT', 'Storage did not answer in time. It is unknown whether the job was stored'), false)
      return false
    }).finally(() => this.running.delete(work))
    this.running.set(work, expire)
    return work
  }

  private async attempt(
    store: (signal: AbortSignal) => Promise<unknown>,
    onFailure: (error: Error, willRetry: boolean) => void,
    phase: { deadline: number },
    signal: AbortSignal,
  ): Promise<boolean> {
    for (let next = 100; !signal.aborted; next = Math.min(next * 2, 10_000)) {
      try {
        await store(signal)
        return !signal.aborted
      } catch (thrown) {
        if (signal.aborted) return false
        const error = toError(thrown)
        if ((error as { code?: unknown }).code === 'JOB_EXISTS') return true
        const pause = phase.deadline === Infinity ? next : 250
        const willRetry = !isRefusal(error) && Date.now() + pause < phase.deadline
        onFailure(error, willRetry)
        if (!willRetry) return false
        await this.pause(pause)
      }
    }
    return false
  }

  private pause(ms: number): Promise<void> {
    return new Promise(resolve => {
      const end = () => {
        clearTimeout(timer)
        this.pauses.delete(end)
        resolve()
      }
      const timer = setTimeout(end, ms)
      timer.unref?.()
      this.pauses.add(end)
    })
  }
}
