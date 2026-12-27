import { ExyronError } from '@exyron/core'
import type { Job } from '@exyron/core'
// cron-parser v4 uses CommonJS default export
import cronParser from 'cron-parser'

/** The next occurrence of a completed job, or nothing if the job does not recur. */
export function nextOccurrence(job: Job | null): Job | undefined {
  if (!job?.cron) return undefined
  // The clock that promoted this run may be ahead of ours, and its time must not come twice
  const nextRunAt = computeNextRunAt(job.cron, new Date(Math.max(Date.now(), job.runAt?.getTime() ?? 0)))
  if (!nextRunAt) throw new ExyronError('INVALID_JOB', `Job "${job.id}" does not run again: its cron expression "${job.cron}" gives no time`)

  // Create a fresh scheduled job preserving the cron expression
  return {
    ...job,
    // New identity
    id: generateId(),
    status: 'scheduled',
    runAt: nextRunAt,
    // Reset execution state
    attempt: 1,
    result: undefined,
    error: undefined,
    startedAt: undefined,
    completedAt: undefined,
    createdAt: new Date(),
  }
}

/**
 * Computes the next Date a cron expression will fire, after now.
 * Returns null if the expression is invalid.
 */
export function computeNextRunAt(cronExpression: string, after: Date = new Date()): Date | null {
  try {
    const interval = cronParser.parseExpression(cronExpression, { currentDate: after })
    return interval.next().toDate()
  } catch {
    return null
  }
}

/** Simple ID generator (mirrors core's approach with a fallback). */
function generateId(): string {
  const ts = Date.now().toString(36)
  const rand = Math.random().toString(36).slice(2, 10)
  return `${ts}-${rand}`
}
