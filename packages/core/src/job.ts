import { ulid } from 'ulidx'
import type { AtomicOp, Job, EnqueueOpts } from './types.js'
import { ExyronError } from './errors.js'

export function generateId(): string {
  return ulid()
}

export function createJob(name: string, payload: unknown, opts: EnqueueOpts = {}): Job {
  const hasRunAt = opts.runAt != null && opts.runAt > new Date()
  return {
    id: generateId(),
    queue: opts.queue ?? name,
    name,
    payload,
    schemaVersion: opts.schemaVersion,
    priority: opts.priority ?? 0,
    deadline: opts.deadline,
    runAt: opts.runAt,
    cron: opts.cron,
    tenantId: opts.tenantId,
    idempotencyKey: opts.idempotencyKey,
    maxRetries: opts.maxRetries ?? 3,
    attempt: 1,
    backoff: opts.backoff ?? 'exponential',
    backoffBase: opts.backoffBase,
    backoffCap: opts.backoffCap,
    backoffJitter: opts.backoffJitter,
    timeout: opts.timeout ?? 30_000,
    status: hasRunAt ? 'scheduled' : 'pending',
    createdAt: new Date(),
    meta: opts.meta ? { ...opts.meta } : {},
  }
}

/** Every storage refuses these names, because their Redis keys are also those of jobs and locks. */
export function checkQueue(queue: string): void {
  if (queue === 'job' || queue === 'lock') {
    throw new ExyronError('INVALID_QUEUE', `A queue cannot be named "${queue}": its keys in Redis would be those of a ${queue}`)
  }
}

/** What every storage refuses before it stores anything. `payload` is the text that would be stored. */
export function checkJob(job: Job, payload: string | undefined): void {
  checkQueue(job.queue)
  if (!job.id) throw new ExyronError('INVALID_JOB', 'A job needs an id that is not empty')
  if (payload === undefined) throw new ExyronError('INVALID_JOB', `Job "${job.id}" has no payload. Use null for none`)
  if (job.maxRetries < 0) throw new ExyronError('INVALID_JOB', `Job "${job.id}" has a negative maxRetries (${job.maxRetries})`)
  if (job.status === 'active') throw new ExyronError('INVALID_JOB', `Job "${job.id}" cannot be added with status active`)
  if (!isPriority(job.priority)) throw new ExyronError('INVALID_JOB', `The priority of job "${job.id}" ${PRIORITY_RULE} (got ${priorityText(job.priority)})`)
}

const PRIORITY_RULE = 'must be a whole number from -2147483648 to 2147483647'

function priorityText(value: unknown): string {
  try {
    return String(value)
  } catch {
    return '<unprintable value>'
  }
}

/** Whole and within 32 bits, as Postgres stores it. */
const isPriority = (priority: number): boolean => Number.isInteger(priority) && priority >= -2147483648 && priority <= 2147483647

/** The same for a group of operations, before the first of them runs. A payload is checked when it becomes text. */
export function checkUpdates(ops: AtomicOp[]): void {
  for (const op of ops) {
    if (op.type === 'enqueue') checkJob(op.job, '')
    if (op.type !== 'update') continue
    if ('status' in op.updates) {
      throw new ExyronError('INVALID_UPDATE', `An update cannot change the status of job "${op.jobId}". Use ack or nack`)
    }
    for (const field of ['id', 'queue']) {
      if (field in op.updates) {
        throw new ExyronError('INVALID_UPDATE', `An update cannot change the ${field} of job "${op.jobId}"`)
      }
    }
    const { priority } = op.updates
    if (priority !== undefined && !isPriority(priority)) {
      throw new ExyronError('INVALID_UPDATE', `The priority of job "${op.jobId}" ${PRIORITY_RULE} (got ${priorityText(priority)})`)
    }
  }
}

/** The error of every storage for a job whose id is taken. */
export function jobExists(id: string): ExyronError {
  return new ExyronError('JOB_EXISTS', `Job "${id}" already exists`)
}

/** Whether a stored record is this very job, added before, and not another one under the same id. */
export function isSameJob(stored: Pick<Job, 'id' | 'queue' | 'name' | 'createdAt'> | null, job: Job): boolean {
  return stored !== null && stored.id === job.id && stored.queue === job.queue && stored.name === job.name
    && stored.createdAt.getTime() === job.createdAt.getTime()
}

/** Read a stored JSON field. With `lenient`, one that is no JSON reads as not set instead of throwing. */
export function readJson(text: string, field: string, lenient = false): any {
  try {
    return JSON.parse(text)
  } catch {
    if (lenient) return undefined
    throw new Error(`The stored ${field} is not valid JSON`)
  }
}
