import { Pool, type PoolClient } from 'pg'
import { randomUUID } from 'node:crypto'
import { FORMAT, SCHEMA_SQL } from './schema.js'
import type {
  BackendAdapter,
  Job,
  DequeuedJob,
  AckResult,
  NackOpts,
  JobCounts,
  JobFilter,
  PaginatedResult,
  AtomicOp,
  JobError,
  BackoffStrategy,
} from '@exyron/core'
import { FORMAT_CHECK_INTERVAL, ExyronError, FormatGuard, HeldClaims, checkJob, checkQueue, checkUpdates, jobExists, readJson } from '@exyron/core'

export interface PostgresAdapterOpts {
  connectionString?: string
  host?: string
  port?: number
  database?: string
  user?: string
  password?: string
  ssl?: boolean
  max?: number // pool size
  skipSchemaSetup?: boolean
}

const DISCONNECT_TIMEOUT = 3000

// Row shape returned by pg for our jobs table. It gives a BIGINT as text.
interface JobRow {
  id: string
  queue: string
  name: string
  payload: unknown
  status: string
  priority: number
  tenant_id: string | null
  idempotency_key: string | null
  schema_version: number | null
  max_retries: number
  attempt: number
  backoff: string
  backoff_base: string | number | null
  backoff_cap: string | number | null
  backoff_jitter: boolean | null
  timeout: string | number
  workflow_id: string | null
  step_id: string | null
  parent_job_id: string | null
  trace_id: string | null
  span_id: string | null
  run_at: Date | null
  cron: string | null
  deadline: Date | null
  result: string | null
  error: unknown
  meta: unknown
  completion_token: string | null
  created_at: Date
  started_at: Date | null
  completed_at: Date | null
}

/** Throws on a result that is no JSON, unless `lenient`: then it reads as not set. */
export function deserializeJobRow(row: JobRow, lenient = false): Job {
  const backoffRaw = row.backoff
  const backoff: BackoffStrategy = (backoffRaw === 'fixed' || backoffRaw === 'exponential' || backoffRaw === 'linear')
    ? backoffRaw
    : 'exponential'

  return {
    id: row.id,
    queue: row.queue,
    name: row.name,
    payload: row.payload,
    status: row.status as Job['status'],
    priority: row.priority,
    tenantId: row.tenant_id ?? undefined,
    idempotencyKey: row.idempotency_key ?? undefined,
    schemaVersion: row.schema_version ?? undefined,
    maxRetries: row.max_retries,
    attempt: row.attempt,
    backoff,
    backoffBase: row.backoff_base === null ? undefined : Number(row.backoff_base),
    backoffCap: row.backoff_cap === null ? undefined : Number(row.backoff_cap),
    backoffJitter: row.backoff_jitter ?? undefined,
    timeout: Number(row.timeout),
    workflowId: row.workflow_id ?? undefined,
    stepId: row.step_id ?? undefined,
    parentJobId: row.parent_job_id ?? undefined,
    traceId: row.trace_id ?? undefined,
    spanId: row.span_id ?? undefined,
    runAt: row.run_at ?? undefined,
    cron: row.cron ?? undefined,
    deadline: row.deadline ?? undefined,
    result: row.result === null ? undefined : readJson(row.result, 'result', lenient),
    error: row.error != null ? row.error as JobError : undefined,
    meta: (row.meta ?? {}) as Record<string, unknown>,
    createdAt: row.created_at,
    startedAt: row.started_at ?? undefined,
    completedAt: row.completed_at ?? undefined,
  }
}

export function serializeJobParams(job: Job): unknown[] {
  const payload = JSON.stringify(job.payload)
  checkJob(job, payload)
  return [
    job.id,                                                            // $1
    job.queue,                                                         // $2
    job.name,                                                          // $3
    payload,                                                           // $4
    job.status,                                                        // $5
    job.priority,                                                      // $6
    job.tenantId ?? null,                                              // $7
    job.idempotencyKey ?? null,                                        // $8
    job.schemaVersion ?? null,                                         // $9
    job.maxRetries,                                                    // $10
    job.attempt,                                                       // $11
    typeof job.backoff === 'function' ? 'custom' : job.backoff,       // $12
    job.backoffBase ?? null,                                           // $13
    job.backoffCap ?? null,                                            // $14
    job.backoffJitter ?? null,                                         // $15
    job.timeout,                                                       // $16
    job.workflowId ?? null,                                            // $17
    job.stepId ?? null,                                                // $18
    job.parentJobId ?? null,                                           // $19
    job.traceId ?? null,                                               // $20
    job.spanId ?? null,                                                // $21
    job.runAt ?? null,                                                 // $22
    job.cron ?? null,                                                  // $23
    job.deadline ?? null,                                              // $24
    job.result != null ? JSON.stringify(job.result) : null,           // $25
    job.error != null ? JSON.stringify(job.error) : null,             // $26
    JSON.stringify(job.meta ?? {}),                                    // $27
    job.createdAt,                                                     // $28
    job.startedAt ?? null,                                             // $29
    job.completedAt ?? null,                                           // $30
  ]
}

const INSERT_JOB_SQL = `
INSERT INTO exyron_jobs (
  id, queue, name, payload, status, priority,
  tenant_id, idempotency_key, schema_version,
  max_retries, attempt, backoff, backoff_base, backoff_cap, backoff_jitter,
  timeout, workflow_id, step_id, parent_job_id,
  trace_id, span_id, run_at, cron, deadline,
  result, error, meta,
  created_at, started_at, completed_at
) VALUES (
  $1, $2, $3, $4::json, $5, $6,
  $7, $8, $9,
  $10, $11, $12, $13, $14, $15,
  $16, $17, $18, $19,
  $20, $21, $22, $23, $24,
  $25, $26::json, $27::json,
  $28, $29, $30
)
`

async function insertJob(client: Pool | PoolClient, job: Job): Promise<void> {
  const params = serializeJobParams(job)
  try {
    await client.query(INSERT_JOB_SQL, params)
  } catch (error) {
    throw isUniqueConstraintError(error) ? jobExists(job.id) : error
  }
}

/** The format marker, undefined if there is none. One that has not exactly one row comes back as it is. */
async function readMarker(client: Pool | PoolClient): Promise<unknown> {
  const { rows: [table] } = await client.query<{ present: boolean }>(`SELECT to_regclass('exyron_meta') IS NOT NULL AS present`)
  if (!table!.present) return undefined
  const { rows } = await client.query('SELECT * FROM exyron_meta LIMIT 2')
  return rows.length > 1 ? rows : rows[0]
}

/**
 * Throw if the jobs table that the search path leads to is one of an earlier version, which lacks
 * columns. It may be in another schema than the one where new tables would be made: until those
 * exist, programs with this search path use it.
 */
async function refuseEarlierLayout(client: Pool | PoolClient): Promise<void> {
  const { rows: [earlier] } = await client.query<{ schema: string }>(`
    SELECT relnamespace::regnamespace::text AS schema FROM pg_class
    WHERE oid = to_regclass('exyron_jobs')
      AND NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = pg_class.oid AND attname = 'confirmed_at')
  `)
  if (!earlier) return
  throw new ExyronError('FORMAT_MISMATCH', `The table "exyron_jobs" in the schema "${earlier.schema}" was made by an earlier version of Exyron, and this version cannot use it. `
    + 'Let the earlier version finish its jobs and drop the table, or use another database, or a search path without that schema')
}

// One index seek for each queue, instead of a pass over every row
const LIST_QUEUES_SQL = `
WITH RECURSIVE known (queue) AS (
  SELECT MIN(queue) FROM exyron_jobs
  UNION ALL
  SELECT (SELECT MIN(queue) FROM exyron_jobs WHERE queue > known.queue) FROM known WHERE known.queue IS NOT NULL
)
SELECT queue FROM known WHERE queue IS NOT NULL
`

// Answered from idx_exyron_jobs_dequeue, which starts with (queue, status)
const COUNT_BY_STATUS_SQL = `SELECT status, COUNT(*) AS total FROM exyron_jobs WHERE queue = $1 GROUP BY status`

// Only while the job is active under this token, or under none if the token is NULL
const ACK_SQL = `
UPDATE exyron_jobs
SET status = 'completed', completed_at = $1, result = COALESCE($2, result)
WHERE id = $3 AND status = 'active' AND completion_token IS NOT DISTINCT FROM $4
`

const PUT_BACK = `status = 'pending', started_at = NULL, confirmed_at = NULL, completion_token = NULL`

// The jobs that this process holds, i.e. whose completion token matches
const HELD = `unnest($1::text[], $2::text[]) AS held (id, token)
WHERE job.id = held.id AND job.completion_token = held.token AND job.status = 'active'`

const RETURN_SQL = `UPDATE exyron_jobs AS job SET ${PUT_BACK}, attempt = attempt + $3 FROM ${HELD} RETURNING job.id`

// Never waits for a row that another transaction has locked: that could delay the other jobs or end
// in a deadlock. Such a job is returned as held too, so its turn comes with the next confirmation.
const CONFIRM_SQL = `
WITH free AS (
  SELECT job.id FROM exyron_jobs AS job, ${HELD}
  FOR UPDATE OF job SKIP LOCKED
), confirmed AS (
  UPDATE exyron_jobs SET confirmed_at = clock_timestamp() WHERE id IN (SELECT id FROM free)
)
SELECT job.id FROM exyron_jobs AS job, ${HELD}
`

// A row that is locked is being confirmed, ended or recovered at this moment
const RECOVER_SQL = `
UPDATE exyron_jobs SET ${PUT_BACK}
WHERE id IN (
  SELECT id FROM exyron_jobs
  WHERE queue = $1 AND status = 'active' AND confirmed_at <= NOW() - $2 * INTERVAL '1 millisecond'
  FOR UPDATE SKIP LOCKED
)
RETURNING id
`

// A caller without a token that names the states it acts on needs no claim
const NACKED = `id = $1
  AND (($2::text IS NULL AND $4::text[] IS NOT NULL) OR (status = 'active' AND completion_token IS NOT DISTINCT FROM $2))
  AND ($4::text[] IS NULL OR status = ANY($4::text[]))`

function nackQuery(jobId: string, opts: NackOpts = {}): [sql: string, params: unknown[]] {
  const requeue = !opts.deadLetter && opts.requeue !== false
  const error = opts.reason === undefined ? null : JSON.stringify({ message: opts.reason, retryable: requeue })
  const params = [jobId, opts.completionToken ?? null, error, opts.fromStatuses ?? null]
  if (!requeue) {
    const status = opts.deadLetter ? 'dead' : 'failed'
    return [`UPDATE exyron_jobs SET status = '${status}', error = $3::json WHERE ${NACKED}`, params]
  }
  return [
    `UPDATE exyron_jobs
     SET status = 'pending', run_at = $5, attempt = attempt + 1, error = COALESCE($3::json, error)
     WHERE ${NACKED}`,
    [...params, opts.delay ? new Date(Date.now() + opts.delay) : null],
  ]
}

export class PostgresBackendAdapter implements BackendAdapter {
  readonly name = 'postgres'
  readonly type = 'postgres'

  private pool: Pool | null = null
  private readonly format = new FormatGuard(FORMAT)
  /** Set until the store has been checked. No other call may reach it before. */
  private connecting: Promise<void> | undefined
  private roundTimer: ReturnType<typeof setInterval> | undefined
  private readonly held = new HeldClaims()
  private readonly opts: PostgresAdapterOpts

  constructor(opts: PostgresAdapterOpts = {}) {
    this.opts = opts
  }

  async connect(): Promise<void> {
    if (this.connecting) return this.connecting
    if (this.pool) return this.format.assertUsable()

    const connecting = this.connecting = this.open()
    try {
      await connecting
    } finally {
      if (this.connecting === connecting) this.connecting = undefined
    }
  }

  private async open(): Promise<void> {
    const pool = this.pool = new Pool({
      connectionString: this.opts.connectionString,
      host: this.opts.host,
      port: this.opts.port,
      database: this.opts.database,
      user: this.opts.user,
      password: this.opts.password,
      ssl: this.opts.ssl ? { rejectUnauthorized: false } : undefined,
      max: this.opts.max ?? 10,
    })
    // Without a listener, losing an idle connection would crash the process.
    // The pool drops that connection itself, and the next query reports the problem.
    this.pool.on('error', () => {})

    try {
      if (this.opts.skipSchemaSetup) {
        await this.checkFormat(pool)
        await refuseEarlierLayout(pool)
        const { rows } = await pool.query<{ ready: boolean }>(`
          SELECT to_regclass('exyron_jobs') IS NOT NULL
             AND to_regclass('exyron_locks') IS NOT NULL
             AND to_regclass('exyron_paused_queues') IS NOT NULL AS ready
        `)
        if (!rows[0]?.ready) {
          throw new Error('The store holds no Exyron tables. The library creates them on its first connection.')
        }
      } else {
        await this.setUp(pool)
      }
    } catch (error) {
      // Unconnected again, so that the next connect() looks at the store once more
      if (this.pool === pool) this.pool = null
      await pool.end().catch(() => {})
      throw error
    }
    if (this.pool !== pool) return // disconnected in the meantime

    this.format.accept()
    this.roundTimer = setInterval(() => {
      void this.held.confirm(async (...claims) => (await pool.query<{ id: string }>(CONFIRM_SQL, claims)).rows.map(row => row.id))
      void this.format.recheck(() => this.checkFormat(pool))
    }, FORMAT_CHECK_INTERVAL)
    this.roundTimer.unref?.()
  }

  /** Throw if the format marker names another major version, and write it if there is none. */
  private async checkFormat(pool: Pool): Promise<void> {
    const marker = await readMarker(pool)
    this.format.check(marker)
    if (marker === undefined && !this.opts.skipSchemaSetup) await this.setUp(pool)
  }

  /** Create the tables and the format marker that are missing, unless the marker names another major version. */
  private async setUp(pool: Pool): Promise<void> {
    const client = await pool.connect()
    try {
      // Every statement must see what the holder of the lock before this one wrote
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED')
      // The lock of the schema, taken before the marker is read
      await client.query(`SELECT pg_advisory_xact_lock(hashtext('exyron_schema'))`)
      const marker = await readMarker(client)
      this.format.check(marker)
      await refuseEarlierLayout(client)
      await client.query(SCHEMA_SQL)
      if (marker === undefined) {
        const { major, minor } = this.format.version
        await client.query('INSERT INTO exyron_meta (id, major, minor) VALUES (1, $1, $2)', [major, minor])
      }
      await client.query('COMMIT')
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {})
      throw error
    } finally {
      client.release()
    }
  }

  onFormatMismatch(listener: (error: Error) => void): void {
    this.format.onMismatch(listener)
  }

  async disconnect(): Promise<void> {
    const pool = this.pool
    if (!pool) return
    this.pool = null
    this.connecting = undefined
    clearInterval(this.roundTimer)
    this.held.clear()

    // end() waits for every query under way, which may never come back
    let timer: NodeJS.Timeout | undefined
    const expired = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Postgres did not disconnect within ${DISCONNECT_TIMEOUT}ms`)), DISCONNECT_TIMEOUT)
    })
    try {
      await Promise.race([pool.end(), expired])
    } finally {
      clearTimeout(timer)
    }
  }

  async healthCheck(): Promise<boolean> {
    if (!this.pool) return false
    try {
      const result = await this.pool.query('SELECT 1 as ok')
      return result.rows[0]?.ok === 1
    } catch {
      return false
    }
  }

  async enqueue(job: Job): Promise<string> {
    this.format.assertUsable()
    await insertJob(this.getPool(), job)
    return job.id
  }

  async enqueueBulk(jobs: Job[]): Promise<string[]> {
    this.format.assertUsable()
    for (const job of jobs) checkJob(job, '')
    const pool = this.getPool()
    const client = await pool.connect()
    try {
      this.format.assertUsable()
      await client.query('BEGIN')
      for (const job of jobs) {
        this.format.assertUsable()
        await insertJob(client, job)
      }
      this.format.assertUsable()
      await client.query('COMMIT')
      return jobs.map(j => j.id)
    } catch (err) {
      await client.query('ROLLBACK')
      throw err
    } finally {
      client.release()
    }
  }

  async dequeue(queue: string, count: number): Promise<DequeuedJob[]> {
    checkQueue(queue)
    this.format.assertUsable()
    const pool = this.getPool()
    const client = await pool.connect()
    try {
      this.format.assertUsable()
      await client.query('BEGIN')

      const selectResult = await client.query<JobRow>(
        `SELECT * FROM exyron_jobs
         WHERE queue = $1
           AND status = 'pending'
           AND (run_at IS NULL OR run_at <= NOW())
           AND NOT EXISTS (SELECT 1 FROM exyron_paused_queues WHERE queue = $1)
         ORDER BY priority DESC, created_at ASC, seq ASC
         LIMIT $2
         FOR UPDATE SKIP LOCKED`,
        [queue, count],
      )

      const results: DequeuedJob[] = []
      const now = new Date()

      for (const row of selectResult.rows) {
        this.format.assertUsable()
        const token = randomUUID()
        await client.query(
          `UPDATE exyron_jobs
           SET status = 'active', started_at = $1, confirmed_at = clock_timestamp(), completion_token = $2
           WHERE id = $3`,
          [now, token, row.id],
        )
        let job: Job
        try {
          job = deserializeJobRow(row)
        } catch (error) {
          this.format.assertUsable()
          await client.query(...nackQuery(row.id, { deadLetter: true, reason: (error as Error).message, completionToken: token }))
          continue
        }
        results.push({
          ...job,
          status: 'active',
          startedAt: now,
          completionToken: token,
        })
      }

      this.format.assertUsable()
      await client.query('COMMIT')
      this.held.add(results)
      return results
    } catch (err) {
      await client.query('ROLLBACK')
      throw err
    } finally {
      client.release()
    }
  }

  async ack(jobId: string, completionToken?: string, resultJson?: string): Promise<AckResult> {
    const pool = this.getPool()
    this.held.letGo(jobId, completionToken)
    const result = await pool.query(ACK_SQL, [new Date(), resultJson ?? null, jobId, completionToken || null])
    return { alreadyCompleted: result.rowCount === 0 }
  }

  async nack(jobId: string, opts?: NackOpts): Promise<boolean> {
    this.format.assertNack(opts)
    const pool = this.getPool()
    this.held.letGoOnNack(jobId, opts)
    const result = await pool.query(...nackQuery(jobId, opts))
    return result.rowCount !== 0
  }

  async returnJobs(jobs: DequeuedJob[], opts?: { countAttempt?: boolean }): Promise<string[]> {
    const pool = this.getPool()
    for (const job of jobs) this.held.letGo(job.id, job.completionToken)
    const result = await pool.query<{ id: string }>(
      RETURN_SQL,
      [jobs.map(job => job.id), jobs.map(job => job.completionToken), opts?.countAttempt ? 1 : 0],
    )
    return result.rows.map(row => row.id)
  }

  /**
   * Put back the jobs of processes that are gone: active jobs that no adapter has confirmed for
   * `maxAgeMs`. Adapters confirm their jobs every 20 seconds, so a smaller `maxAgeMs` also takes
   * jobs from processes that are alive.
   */
  async recoverStaleJobs(queue: string, maxAgeMs: number): Promise<string[]> {
    checkQueue(queue)
    const pool = this.getPool()
    if (this.format.refused) return []
    const client = await pool.connect()
    try {
      if (this.format.refused) return []
      const result = await client.query<{ id: string }>(RECOVER_SQL, [queue, maxAgeMs])
      return result.rows.map(row => row.id)
    } finally {
      client.release()
    }
  }

  async pauseQueue(queue: string): Promise<boolean> {
    checkQueue(queue)
    this.format.assertUsable()
    const result = await this.getPool().query(
      `INSERT INTO exyron_paused_queues (queue) VALUES ($1) ON CONFLICT DO NOTHING`,
      [queue],
    )
    return result.rowCount === 1
  }

  async resumeQueue(queue: string): Promise<boolean> {
    this.format.assertUsable()
    const result = await this.getPool().query(`DELETE FROM exyron_paused_queues WHERE queue = $1`, [queue])
    return result.rowCount === 1
  }

  async isQueuePaused(queue: string): Promise<boolean> {
    const result = await this.getPool().query(`SELECT 1 FROM exyron_paused_queues WHERE queue = $1`, [queue])
    return result.rowCount === 1
  }

  async listQueues(): Promise<string[]> {
    const result = await this.getPool().query<{ queue: string }>(LIST_QUEUES_SQL)
    return result.rows.map(row => row.queue)
  }

  async countJobs(queue: string): Promise<JobCounts> {
    const counts: JobCounts = { pending: 0, scheduled: 0, active: 0, completed: 0, failed: 0, dead: 0 }
    const result = await this.getPool().query<{ status: string; total: string }>(COUNT_BY_STATUS_SQL, [queue])
    for (const row of result.rows) {
      if (row.status in counts) counts[row.status as keyof JobCounts] = Number(row.total)
    }
    return counts
  }

  async getJob(jobId: string): Promise<Job | null> {
    const pool = this.getPool()
    const result = await pool.query<JobRow>(
      'SELECT * FROM exyron_jobs WHERE id = $1',
      [jobId],
    )
    if (result.rows.length === 0) return null
    return deserializeJobRow(result.rows[0]!, true)
  }

  async listJobs(filter: JobFilter): Promise<PaginatedResult<Job>> {
    const pool = this.getPool()
    const conditions: string[] = []
    const params: unknown[] = []
    let paramIndex = 1

    if (filter.queue) {
      conditions.push(`queue = $${paramIndex++}`)
      params.push(filter.queue)
    }

    if (filter.status) {
      if (Array.isArray(filter.status)) {
        const placeholders = filter.status.map(() => `$${paramIndex++}`).join(', ')
        conditions.push(`status IN (${placeholders})`)
        params.push(...filter.status)
      } else {
        conditions.push(`status = $${paramIndex++}`)
        params.push(filter.status)
      }
    }

    if (filter.tenantId) {
      conditions.push(`tenant_id = $${paramIndex++}`)
      params.push(filter.tenantId)
    }

    if (filter.name) {
      conditions.push(`name = $${paramIndex++}`)
      params.push(filter.name)
    }

    if (filter.from) {
      conditions.push(`created_at >= $${paramIndex++}`)
      params.push(filter.from)
    }

    if (filter.to) {
      conditions.push(`created_at <= $${paramIndex++}`)
      params.push(filter.to)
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

    const result = await pool.query<JobRow & { total: string }>(
      `WITH page AS (
         SELECT * FROM exyron_jobs ${whereClause}
         ORDER BY ${sortColumn} ${sortOrder}, id ${sortOrder}
         LIMIT $${paramIndex} OFFSET $${paramIndex + 1}
       ),
       totals AS (SELECT COUNT(*) AS total FROM exyron_jobs ${whereClause})
       SELECT page.*, totals.total FROM totals LEFT JOIN page ON TRUE
       ORDER BY page.${sortColumn} ${sortOrder}, page.id ${sortOrder}`,
      [...params, limit === Infinity ? null : limit, offset],
    )
    const total = Number(result.rows[0]?.total ?? 0)

    return {
      data: result.rows.filter(row => row.id !== null).map(row => deserializeJobRow(row, true)),
      total,
      limit,
      offset,
      hasMore: offset + limit < total,
    }
  }

  async scheduleAt(job: Job, runAt: Date): Promise<string> {
    this.format.assertUsable()
    checkJob(job, '')
    const scheduled = {
      ...job,
      status: 'scheduled' as const,
      runAt,
    }
    await insertJob(this.getPool(), scheduled)
    return job.id
  }

  async pollScheduled(now: Date, limit: number): Promise<Job[]> {
    const pool = this.getPool()
    if (this.format.refused) return []
    const client = await pool.connect()
    try {
      if (this.format.refused) return []
      await client.query('BEGIN')

      const selectResult = await client.query<JobRow>(
        `SELECT * FROM exyron_jobs
         WHERE status = 'scheduled' AND run_at <= $1
         ORDER BY run_at ASC
         LIMIT $2
         FOR UPDATE SKIP LOCKED`,
        [now, limit],
      )

      const results: Job[] = []
      for (const row of selectResult.rows) {
        if (this.format.refused) break
        await client.query(
          `UPDATE exyron_jobs SET status = 'pending' WHERE id = $1`,
          [row.id],
        )
        const job = deserializeJobRow(row, true)
        results.push({ ...job, status: 'pending' })
      }

      if (this.format.refused) {
        await client.query('ROLLBACK')
        return []
      }
      await client.query('COMMIT')
      return results
    } catch (err) {
      await client.query('ROLLBACK')
      throw err
    } finally {
      client.release()
    }
  }

  async acquireLock(key: string, ttlMs: number, token: string): Promise<boolean> {
    if (typeof token !== 'string' || !token) throw new Error('Lock token must be a nonempty string')
    const pool = this.getPool()
    if (this.format.refused) return false
    const now = new Date()
    const expiresAt = new Date(Date.now() + ttlMs)

    // Delete expired lock first
    await pool.query(
      `DELETE FROM exyron_locks WHERE key = $1 AND expires_at <= $2`,
      [key, now],
    )

    // Try to insert a new lock
    try {
      await pool.query(
        `INSERT INTO exyron_locks (key, expires_at, token) VALUES ($1, $2, $3)`,
        [key, expiresAt, token],
      )
      return true
    } catch (err: unknown) {
      // Unique constraint violation = lock already held
      if (isUniqueConstraintError(err)) {
        return false
      }
      throw err
    }
  }

  async releaseLock(key: string, token: string): Promise<void> {
    if (typeof token !== 'string' || !token) throw new Error('Lock token must be a nonempty string')
    const pool = this.getPool()
    if (this.format.refused) return
    await pool.query(`DELETE FROM exyron_locks WHERE key = $1 AND token = $2`, [key, token])
  }

  async atomic(ops: AtomicOp[]): Promise<boolean[]> {
    checkUpdates(ops)
    this.format.assertOps(ops)
    const pool = this.getPool()
    const client = await pool.connect()
    try {
      this.format.assertOps(ops)
      await client.query('BEGIN')
      const applied = await this._runOps(client, ops)
      this.format.assertOps(ops)
      await client.query('COMMIT')
      return applied
    } catch (err) {
      await client.query('ROLLBACK')
      throw err
    } finally {
      client.release()
    }
  }

  private async _runOps(client: PoolClient, ops: AtomicOp[]): Promise<boolean[]> {
    const applied: boolean[] = []
    for (const op of ops) {
      this.format.assertOps([op])
      switch (op.type) {
        case 'enqueue': {
          await insertJob(client, op.job)
          applied.push(true)
          break
        }
        case 'ack': {
          this.held.letGo(op.jobId, op.completionToken)
          const result = await client.query(ACK_SQL, [new Date(), null, op.jobId, op.completionToken || null])
          applied.push(result.rowCount !== 0)
          break
        }
        case 'nack': {
          this.held.letGoOnNack(op.jobId, op.opts)
          const result = await client.query(...nackQuery(op.jobId, op.opts))
          applied.push(result.rowCount !== 0)
          break
        }
        case 'update': {
          const sets: string[] = []
          const values: unknown[] = []
          let idx = 1
          const upd = op.updates

          if (upd.priority !== undefined) { sets.push(`priority = $${idx++}`); values.push(upd.priority) }
          if (upd.attempt !== undefined) { sets.push(`attempt = $${idx++}`); values.push(upd.attempt) }
          if (upd.result !== undefined) { sets.push(`result = $${idx++}`); values.push(JSON.stringify(upd.result)) }
          if (upd.error !== undefined) { sets.push(`error = $${idx++}::json`); values.push(JSON.stringify(upd.error)) }
          if (upd.meta !== undefined) { sets.push(`meta = $${idx++}::json`); values.push(JSON.stringify(upd.meta)) }

          if (sets.length > 0) {
            values.push(op.jobId)
            const guard = op.completionToken === undefined ? '' : ` AND status = 'active' AND completion_token = $${idx + 1}`
            if (op.completionToken !== undefined) values.push(op.completionToken)
            const result = await client.query(
              `UPDATE exyron_jobs SET ${sets.join(', ')} WHERE id = $${idx}${guard}`,
              values,
            )
            applied.push(result.rowCount !== 0)
          } else {
            applied.push(true)
          }
          break
        }
      }
    }
    return applied
  }

  private getPool(): Pool {
    if (!this.pool || this.connecting) {
      throw new Error('Postgres backend not connected. Call connect() first.')
    }
    return this.pool
  }
}

function isUniqueConstraintError(err: unknown): boolean {
  if (err && typeof err === 'object' && 'code' in err) {
    return (err as { code: string }).code === '23505'
  }
  return false
}
