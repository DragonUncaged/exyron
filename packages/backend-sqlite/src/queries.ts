import type { JobFilter } from '@exyron/core'

export const INSERT_JOB = `
INSERT INTO exyron_jobs (
  id, queue, name, payload, status, priority,
  tenant_id, idempotency_key, schema_version,
  max_retries, attempt, backoff, backoff_base, backoff_cap, backoff_jitter,
  timeout, workflow_id, step_id, parent_job_id,
  trace_id, span_id, run_at, cron, deadline,
  result, error, meta, completion_token,
  created_at, started_at, completed_at
) VALUES (
  @id, @queue, @name, @payload, @status, @priority,
  @tenant_id, @idempotency_key, @schema_version,
  @max_retries, @attempt, @backoff, @backoff_base, @backoff_cap, @backoff_jitter,
  @timeout, @workflow_id, @step_id, @parent_job_id,
  @trace_id, @span_id, @run_at, @cron, @deadline,
  @result, @error, @meta, @completion_token,
  @created_at, @started_at, @completed_at
)
`

export const SELECT_JOB_BY_ID = `SELECT * FROM exyron_jobs WHERE id = ?`

export const SELECT_FOR_DEQUEUE = `
SELECT id FROM exyron_jobs
WHERE queue = ? AND status = 'pending' AND (run_at IS NULL OR run_at <= ?)
ORDER BY priority DESC, created_at ASC, seq ASC
LIMIT ?
`

export const UPDATE_DEQUEUE = `
UPDATE exyron_jobs
SET status = 'active', started_at = @now, confirmed_at = @now, completion_token = @token
WHERE id = @id
`

// Only while the job is active under this token, or under none if the token is NULL
export const ACK = `
UPDATE exyron_jobs SET status = 'completed', completed_at = ?, result = COALESCE(?, result)
WHERE id = ? AND status = 'active' AND completion_token IS ?
`

// A caller without a token that names the states it acts on needs no claim
const NACKED = `id = @id
  AND ((@token IS NULL AND @from_statuses IS NOT NULL) OR (status = 'active' AND completion_token IS @token))
  AND (@from_statuses IS NULL OR status IN (SELECT value FROM json_each(@from_statuses)))`

export const NACK_DEAD = `
UPDATE exyron_jobs SET status = 'dead', error = @error
WHERE ${NACKED}
`

export const NACK_FAILED = `
UPDATE exyron_jobs SET status = 'failed', error = @error
WHERE ${NACKED}
`

export const NACK_REQUEUE = `
UPDATE exyron_jobs SET status = 'pending', run_at = @run_at, attempt = attempt + 1, error = COALESCE(@error, error)
WHERE ${NACKED}
`

export const POLL_SCHEDULED = `
SELECT id FROM exyron_jobs
WHERE status = 'scheduled' AND run_at <= ?
ORDER BY run_at ASC
LIMIT ?
`

export const UPDATE_SCHEDULED_TO_PENDING = `
UPDATE exyron_jobs SET status = 'pending'
WHERE id = ?
`

export const ACQUIRE_LOCK = `INSERT OR IGNORE INTO exyron_locks (key, expires_at, token) VALUES (?, ?, ?)`

export const DELETE_EXPIRED_LOCK = `DELETE FROM exyron_locks WHERE key = ? AND expires_at <= ?`

export const RELEASE_LOCK = `DELETE FROM exyron_locks WHERE key = ? AND token = ?`

const PUT_BACK = `status = 'pending', started_at = NULL, confirmed_at = NULL, completion_token = NULL`

// Only while this worker still holds the job, i.e. the completion token matches
export const RETURN_JOB = `
UPDATE exyron_jobs SET ${PUT_BACK}, attempt = attempt + ?
WHERE id = ? AND status = 'active' AND completion_token = ?
`

// All jobs of a process at once. @held is a list of ids and tokens in pairs.
// The plus keeps SQLite from going through every active job instead of looking up these.
export const CONFIRM = `
UPDATE exyron_jobs SET confirmed_at = @now
WHERE (id, completion_token) IN (SELECT value ->> 0, value ->> 1 FROM json_each(@held)) AND +status = 'active'
RETURNING id
`

export const RECOVER = `
UPDATE exyron_jobs SET ${PUT_BACK}
WHERE queue = ? AND status = 'active' AND confirmed_at <= ?
RETURNING id
`

export const PAUSE_QUEUE = `INSERT OR IGNORE INTO exyron_paused_queues (queue, paused_at) VALUES (?, ?)`

export const RESUME_QUEUE = `DELETE FROM exyron_paused_queues WHERE queue = ?`

export const SELECT_PAUSED = `SELECT 1 FROM exyron_paused_queues WHERE queue = ?`

// One index seek for each queue, instead of a pass over every row
export const LIST_QUEUES = `
WITH RECURSIVE known (queue) AS (
  SELECT MIN(queue) FROM exyron_jobs
  UNION ALL
  SELECT (SELECT MIN(queue) FROM exyron_jobs WHERE queue > known.queue) FROM known WHERE known.queue IS NOT NULL
)
SELECT queue FROM known WHERE queue IS NOT NULL
`

// Answered from idx_exyron_jobs_dequeue alone, which starts with (queue, status)
export const COUNT_BY_STATUS = `SELECT status, COUNT(*) AS total FROM exyron_jobs WHERE queue = ? GROUP BY status`

export interface ListJobsQuery {
  sql: string
  params: unknown[]
}

export function buildListJobsQuery(filter: JobFilter): ListJobsQuery {
  const conditions: string[] = []
  const params: unknown[] = []

  if (filter.queue) {
    conditions.push('queue = ?')
    params.push(filter.queue)
  }

  if (filter.status) {
    if (Array.isArray(filter.status)) {
      const placeholders = filter.status.map(() => '?').join(', ')
      conditions.push(`status IN (${placeholders})`)
      params.push(...filter.status)
    } else {
      conditions.push('status = ?')
      params.push(filter.status)
    }
  }

  if (filter.tenantId) {
    conditions.push('tenant_id = ?')
    params.push(filter.tenantId)
  }

  if (filter.name) {
    conditions.push('name = ?')
    params.push(filter.name)
  }

  if (filter.from) {
    conditions.push('created_at >= ?')
    params.push(filter.from.toISOString())
  }

  if (filter.to) {
    conditions.push('created_at <= ?')
    params.push(filter.to.toISOString())
  }

  const whereClause = conditions.length > 0
    ? `WHERE ${conditions.join(' AND ')}`
    : ''

  const sortColumn = filter.sortBy === 'priority' ? 'priority'
    : filter.sortBy === 'runAt' ? 'run_at'
    : 'created_at'
  const sortOrder = filter.sortOrder === 'asc' ? 'ASC' : 'DESC'

  const limit = filter.limit ?? 50
  const offset = filter.offset ?? 0

  const sql = `
    WITH page AS (
      SELECT * FROM exyron_jobs ${whereClause}
      ORDER BY ${sortColumn} ${sortOrder}, id ${sortOrder} LIMIT ? OFFSET ?
    ),
    totals AS (SELECT COUNT(*) AS total FROM exyron_jobs ${whereClause})
    SELECT page.*, totals.total FROM totals LEFT JOIN page ON TRUE
    ORDER BY page.${sortColumn} ${sortOrder}, page.id ${sortOrder}
  `
  return { sql, params: [...params, limit === Infinity ? -1 : limit, offset, ...params] }
}
