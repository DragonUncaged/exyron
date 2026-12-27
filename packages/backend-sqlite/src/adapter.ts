import Database from 'better-sqlite3'
import { randomUUID } from 'node:crypto'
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
import { FORMAT_CHECK_INTERVAL, ExyronError, FormatGuard, HeldClaims, checkJob, checkQueue, checkUpdates, errorMessage, jobExists, readJson } from '@exyron/core'
import { FORMAT, SCHEMA_SQL } from './schema.js'
import {
  INSERT_JOB,
  SELECT_JOB_BY_ID,
  SELECT_FOR_DEQUEUE,
  UPDATE_DEQUEUE,
  ACK,
  NACK_DEAD,
  NACK_FAILED,
  NACK_REQUEUE,
  POLL_SCHEDULED,
  UPDATE_SCHEDULED_TO_PENDING,
  ACQUIRE_LOCK,
  DELETE_EXPIRED_LOCK,
  RELEASE_LOCK,
  RETURN_JOB,
  CONFIRM,
  RECOVER,
  PAUSE_QUEUE,
  RESUME_QUEUE,
  SELECT_PAUSED,
  LIST_QUEUES,
  COUNT_BY_STATUS,
  buildListJobsQuery,
} from './queries.js'

export interface SQLiteAdapterOpts {
  path: string
  skipSchemaSetup?: boolean
}

interface JobRow {
  id: string
  queue: string
  name: string
  payload: string
  status: string
  priority: number
  tenant_id: string | null
  idempotency_key: string | null
  schema_version: number | null
  max_retries: number
  attempt: number
  backoff: string
  backoff_base: number | null
  backoff_cap: number | null
  backoff_jitter: number | null
  timeout: number
  workflow_id: string | null
  step_id: string | null
  parent_job_id: string | null
  trace_id: string | null
  span_id: string | null
  run_at: string | null
  cron: string | null
  deadline: string | null
  result: string | null
  error: string | null
  meta: string
  completion_token: string | null
  created_at: string
  started_at: string | null
  completed_at: string | null
}

function serializeJob(job: Job): Record<string, unknown> {
  const payload = JSON.stringify(job.payload)
  checkJob(job, payload)
  return {
    id: job.id,
    queue: job.queue,
    name: job.name,
    payload,
    status: job.status,
    priority: job.priority,
    tenant_id: job.tenantId ?? null,
    idempotency_key: job.idempotencyKey ?? null,
    schema_version: job.schemaVersion ?? null,
    max_retries: job.maxRetries,
    attempt: job.attempt,
    backoff: typeof job.backoff === 'function' ? 'custom' : job.backoff,
    backoff_base: job.backoffBase ?? null,
    backoff_cap: job.backoffCap ?? null,
    backoff_jitter: job.backoffJitter == null ? null : (job.backoffJitter ? 1 : 0),
    timeout: job.timeout,
    workflow_id: job.workflowId ?? null,
    step_id: job.stepId ?? null,
    parent_job_id: job.parentJobId ?? null,
    trace_id: job.traceId ?? null,
    span_id: job.spanId ?? null,
    run_at: job.runAt ? job.runAt.toISOString() : null,
    cron: job.cron ?? null,
    deadline: job.deadline ? job.deadline.toISOString() : null,
    result: job.result != null ? JSON.stringify(job.result) : null,
    error: job.error != null ? JSON.stringify(job.error) : null,
    meta: JSON.stringify(job.meta ?? {}),
    completion_token: null,
    created_at: job.createdAt.toISOString(),
    started_at: job.startedAt ? job.startedAt.toISOString() : null,
    completed_at: job.completedAt ? job.completedAt.toISOString() : null,
  }
}

function insertJob(statement: Database.Statement, job: Job): void {
  const params = serializeJob(job)
  try {
    statement.run(params)
  } catch (error) {
    throw (error as { code?: string }).code === 'SQLITE_CONSTRAINT_UNIQUE' ? jobExists(job.id) : error
  }
}

/** Throws on a field that is no JSON, unless `lenient`: then the field reads as not set. */
function deserializeJob(row: JobRow, lenient = false): Job {
  const backoff: BackoffStrategy = (row.backoff === 'fixed' || row.backoff === 'exponential' || row.backoff === 'linear')
    ? row.backoff
    : 'exponential'

  return {
    id: row.id,
    queue: row.queue,
    name: row.name,
    payload: readJson(row.payload, 'payload', lenient),
    status: row.status as Job['status'],
    priority: row.priority,
    tenantId: row.tenant_id ?? undefined,
    idempotencyKey: row.idempotency_key ?? undefined,
    schemaVersion: row.schema_version ?? undefined,
    maxRetries: row.max_retries,
    attempt: row.attempt,
    backoff,
    backoffBase: row.backoff_base ?? undefined,
    backoffCap: row.backoff_cap ?? undefined,
    backoffJitter: row.backoff_jitter == null ? undefined : (row.backoff_jitter === 1),
    timeout: row.timeout,
    workflowId: row.workflow_id ?? undefined,
    stepId: row.step_id ?? undefined,
    parentJobId: row.parent_job_id ?? undefined,
    traceId: row.trace_id ?? undefined,
    spanId: row.span_id ?? undefined,
    runAt: row.run_at ? new Date(row.run_at) : undefined,
    cron: row.cron ?? undefined,
    deadline: row.deadline ? new Date(row.deadline) : undefined,
    result: row.result ? readJson(row.result, 'result', lenient) : undefined,
    error: row.error ? readJson(row.error, 'error', lenient) as JobError : undefined,
    meta: readJson(row.meta, 'meta', lenient) as Record<string, unknown> ?? {},
    createdAt: new Date(row.created_at),
    startedAt: row.started_at ? new Date(row.started_at) : undefined,
    completedAt: row.completed_at ? new Date(row.completed_at) : undefined,
  }
}

/**
 * SQLite refuses this switch at once, without its usual wait for a lock, while another process
 * opens the same new file. So try again for as long as that wait lasts.
 */
function useWal(db: Database.Database): void {
  const deadline = Date.now() + 5000
  for (;;) {
    try {
      db.pragma('journal_mode = WAL')
      return
    } catch (error) {
      if ((error as { code?: string }).code !== 'SQLITE_BUSY' || Date.now() > deadline) throw error
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5)
    }
  }
}

/** The format marker, undefined if there is none. One that has not exactly one row comes back as it is. */
function readMarker(db: Database.Database): unknown {
  if (!db.prepare("SELECT 1 FROM sqlite_schema WHERE name = 'exyron_meta'").get()) return undefined
  const rows = db.prepare('SELECT * FROM exyron_meta LIMIT 2').all()
  return rows.length > 1 ? rows : rows[0]
}

/**
 * Throw if the file holds jobs of an earlier version, which called its table `jobs`. An application
 * may have a table of that name too, so the columns decide.
 */
function refuseEarlierLayout(db: Database.Database): void {
  const { total } = db.prepare(
    `SELECT COUNT(*) AS total FROM pragma_table_info('jobs', 'main')
     WHERE name IN ('completion_token', 'parent_job_id', 'backoff_jitter')
       AND EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = 'jobs' COLLATE NOCASE)`,
  ).get() as { total: number }
  if (total < 3) return
  throw new ExyronError('FORMAT_MISMATCH', 'The table "jobs" was made by an earlier version of Exyron, and this version cannot use it. '
    + 'Let the earlier version finish its jobs and drop the table, or use another file')
}

function deserializeDequeuedJob(row: JobRow): DequeuedJob {
  const job = deserializeJob(row)
  return {
    ...job,
    completionToken: row.completion_token ?? '',
  }
}

export class SQLiteBackendAdapter implements BackendAdapter {
  readonly name = 'sqlite'
  readonly type = 'sqlite'

  private db: Database.Database | null = null
  /** Compiled once per connection, because every job runs them */
  private select!: Database.Statement
  private ackJob!: Database.Statement
  private readonly opts: SQLiteAdapterOpts
  private readonly format = new FormatGuard(FORMAT)
  private roundTimer: ReturnType<typeof setInterval> | undefined
  private readonly held = new HeldClaims()

  constructor(opts: SQLiteAdapterOpts) {
    this.opts = opts
  }

  async connect(): Promise<void> {
    if (this.db) return this.format.assertUsable() // already connected — idempotent
    const db = new Database(this.opts.path, { fileMustExist: this.opts.skipSchemaSetup ?? false })
    try {
      if (this.opts.skipSchemaSetup) {
        refuseEarlierLayout(db)
        this.format.check(readMarker(db))
        const { total } = db.prepare(
          "SELECT COUNT(*) AS total FROM sqlite_schema WHERE type = 'table' AND name IN ('exyron_jobs', 'exyron_locks', 'exyron_paused_queues')",
        ).get() as { total: number }
        if (total !== 3) {
          throw new Error('The store holds no Exyron tables. The library creates them on its first connection.')
        }
      } else {
        this.setupSchema(db)
        useWal(db)
      }
      db.pragma('foreign_keys = ON')
      this.select = db.prepare(SELECT_FOR_DEQUEUE)
      this.ackJob = db.prepare(ACK)
      this.db = db
    } catch (error) {
      db.close()
      throw error
    }

    this.format.accept()
    this.roundTimer = setInterval(() => {
      void this.held.confirm((ids, tokens) => {
        const held = JSON.stringify(ids.map((id, i) => [id, tokens[i]]))
        return (db.prepare(CONFIRM).all({ now: new Date().toISOString(), held }) as Array<{ id: string }>).map(row => row.id)
      })
      void this.format.recheck(async () => this.checkFormat(db))
    }, FORMAT_CHECK_INTERVAL)
    this.roundTimer.unref?.()
  }

  /**
   * Throw if the format marker names another major version. If there is none, write it, and with
   * it the tables, in one transaction that begins as a write: no other process gets in between.
   */
  private checkFormat(db: Database.Database): void {
    const marker = readMarker(db)
    this.format.check(marker)
    if (marker !== undefined || this.opts.skipSchemaSetup) return
    this.setupSchema(db)
  }

  private setupSchema(db: Database.Database): void {
    db.transaction(() => {
      refuseEarlierLayout(db)
      const marker = readMarker(db)
      this.format.check(marker)
      db.exec(SCHEMA_SQL)
      if (marker === undefined) {
        db.prepare('INSERT INTO exyron_meta (id, major, minor) VALUES (1, @major, @minor)').run(this.format.version)
      }
    }).immediate()
  }

  onFormatMismatch(listener: (error: Error) => void): void {
    this.format.onMismatch(listener)
  }

  async disconnect(): Promise<void> {
    if (this.db) {
      clearInterval(this.roundTimer)
      this.held.clear()
      this.db.close()
      this.db = null
    }
  }

  async healthCheck(): Promise<boolean> {
    if (!this.db) return false
    try {
      const row = this.db.prepare('SELECT 1 as ok').get() as { ok: number } | undefined
      return row?.ok === 1
    } catch {
      return false
    }
  }

  async enqueue(job: Job): Promise<string> {
    this.format.assertUsable()
    insertJob(this.getDb().prepare(INSERT_JOB), job)
    return job.id
  }

  async enqueueBulk(jobs: Job[]): Promise<string[]> {
    const db = this.getDb()
    this.format.assertUsable()
    for (const job of jobs) checkJob(job, '')
    const stmt = db.prepare(INSERT_JOB)
    const insertAll = db.transaction((jobsToInsert: Job[]) => {
      const ids: string[] = []
      for (const job of jobsToInsert) {
        insertJob(stmt, job)
        ids.push(job.id)
      }
      return ids
    })
    return insertAll.immediate(jobs)
  }

  async dequeue(queue: string, count: number): Promise<DequeuedJob[]> {
    checkQueue(queue)
    const db = this.getDb()
    this.format.assertUsable()

    const dequeueTransaction = db.transaction((q: string, c: number) => {
      if (db.prepare(SELECT_PAUSED).get(q)) return []
      const now = new Date().toISOString()

      // Select candidate job ids
      const rows = this.select.all(q, now, c) as Array<{ id: string }>
      if (rows.length === 0) return []

      const results: DequeuedJob[] = []
      const updateStmt = db.prepare(UPDATE_DEQUEUE)
      const selectStmt = db.prepare(SELECT_JOB_BY_ID)

      for (const row of rows) {
        const token = randomUUID()
        updateStmt.run({ now, token, id: row.id })
        const updated = selectStmt.get(row.id) as JobRow
        try {
          results.push(deserializeDequeuedJob(updated))
        } catch (error) {
          this.applyNack(row.id, { deadLetter: true, reason: errorMessage(error), completionToken: token })
        }
      }

      return results
    })

    // Begun as a read, it would fail if another process wrote before its first write
    const claimed = dequeueTransaction.immediate(queue, count)
    this.held.add(claimed)
    return claimed
  }

  async ack(jobId: string, completionToken?: string, resultJson?: string): Promise<AckResult> {
    this.getDb()
    return { alreadyCompleted: !this.applyAck(jobId, completionToken, resultJson) }
  }

  private applyAck(jobId: string, completionToken?: string, resultJson?: string): boolean {
    this.held.letGo(jobId, completionToken)
    return this.ackJob.run(new Date().toISOString(), resultJson ?? null, jobId, completionToken || null).changes > 0
  }

  async nack(jobId: string, opts?: NackOpts): Promise<boolean> {
    this.format.assertNack(opts)
    return this.applyNack(jobId, opts)
  }

  private applyNack(jobId: string, opts: NackOpts = {}): boolean {
    const db = this.getDb()
    this.held.letGoOnNack(jobId, opts)
    const requeue = !opts.deadLetter && opts.requeue !== false
    const result = db.prepare(requeue ? NACK_REQUEUE : opts.deadLetter ? NACK_DEAD : NACK_FAILED).run({
      id: jobId,
      token: opts.completionToken ?? null,
      from_statuses: opts.fromStatuses === undefined ? null : JSON.stringify(opts.fromStatuses),
      error: opts.reason === undefined ? null : JSON.stringify({ message: opts.reason, retryable: requeue }),
      run_at: requeue && opts.delay ? new Date(Date.now() + opts.delay).toISOString() : null,
    })
    return result.changes > 0
  }

  async returnJobs(jobs: DequeuedJob[], opts?: { countAttempt?: boolean }): Promise<string[]> {
    const db = this.getDb()
    const stmt = db.prepare(RETURN_JOB)
    const used = opts?.countAttempt ? 1 : 0
    for (const job of jobs) this.held.letGo(job.id, job.completionToken)
    return db.transaction(() =>
      jobs.filter(job => stmt.run(used, job.id, job.completionToken).changes > 0).map(job => job.id),
    ).immediate()
  }

  /**
   * Put back the jobs of processes that are gone: active jobs that no adapter has confirmed for
   * `maxAgeMs`. Adapters confirm their jobs every 20 seconds, so a smaller `maxAgeMs` also takes
   * jobs from processes that are alive.
   */
  async recoverStaleJobs(queue: string, maxAgeMs: number): Promise<string[]> {
    checkQueue(queue)
    const db = this.getDb()
    if (this.format.refused) return []
    const rows = db.prepare(RECOVER).all(queue, new Date(Date.now() - maxAgeMs).toISOString()) as Array<{ id: string }>
    return rows.map(row => row.id)
  }

  async pauseQueue(queue: string): Promise<boolean> {
    checkQueue(queue)
    this.format.assertUsable()
    return this.getDb().prepare(PAUSE_QUEUE).run(queue, new Date().toISOString()).changes > 0
  }

  async resumeQueue(queue: string): Promise<boolean> {
    this.format.assertUsable()
    return this.getDb().prepare(RESUME_QUEUE).run(queue).changes > 0
  }

  async isQueuePaused(queue: string): Promise<boolean> {
    return this.getDb().prepare(SELECT_PAUSED).get(queue) !== undefined
  }

  async listQueues(): Promise<string[]> {
    const rows = this.getDb().prepare(LIST_QUEUES).all() as Array<{ queue: string }>
    return rows.map(row => row.queue)
  }

  async countJobs(queue: string): Promise<JobCounts> {
    const counts: JobCounts = { pending: 0, scheduled: 0, active: 0, completed: 0, failed: 0, dead: 0 }
    const rows = this.getDb().prepare(COUNT_BY_STATUS).all(queue) as Array<{ status: string; total: number }>
    for (const row of rows) {
      if (row.status in counts) counts[row.status as keyof JobCounts] = row.total
    }
    return counts
  }

  async getJob(jobId: string): Promise<Job | null> {
    const db = this.getDb()
    const row = db.prepare(SELECT_JOB_BY_ID).get(jobId) as JobRow | undefined
    if (!row) return null
    return deserializeJob(row, true)
  }

  async listJobs(filter: JobFilter): Promise<PaginatedResult<Job>> {
    const db = this.getDb()
    const query = buildListJobsQuery(filter)

    const rows = db.prepare(query.sql).all(...query.params) as Array<JobRow & { total: number }>

    const limit = filter.limit ?? 50
    const offset = filter.offset ?? 0
    const total = rows[0]?.total ?? 0

    return {
      data: rows.filter(row => row.id !== null).map(row => deserializeJob(row, true)),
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
    insertJob(this.getDb().prepare(INSERT_JOB), scheduled)
    return job.id
  }

  async pollScheduled(now: Date, limit: number): Promise<Job[]> {
    const db = this.getDb()
    if (this.format.refused) return []
    const nowStr = now.toISOString()

    const pollTransaction = db.transaction((n: string, l: number) => {
      const rows = db.prepare(POLL_SCHEDULED).all(n, l) as Array<{ id: string }>
      if (rows.length === 0) return []

      const updateStmt = db.prepare(UPDATE_SCHEDULED_TO_PENDING)
      const selectStmt = db.prepare(SELECT_JOB_BY_ID)
      const results: Job[] = []

      for (const row of rows) {
        updateStmt.run(row.id)
        const updated = selectStmt.get(row.id) as JobRow
        results.push(deserializeJob(updated, true))
      }

      return results
    })

    return pollTransaction.immediate(nowStr, limit)
  }

  async acquireLock(key: string, ttlMs: number, token: string): Promise<boolean> {
    if (typeof token !== 'string' || !token) throw new Error('Lock token must be a nonempty string')
    const db = this.getDb()
    if (this.format.refused) return false
    const now = new Date().toISOString()
    const expiresAt = new Date(Date.now() + ttlMs).toISOString()

    // Delete expired lock first
    db.prepare(DELETE_EXPIRED_LOCK).run(key, now)

    // Try to insert new lock
    const result = db.prepare(ACQUIRE_LOCK).run(key, expiresAt, token)
    return result.changes > 0
  }

  async releaseLock(key: string, token: string): Promise<void> {
    if (typeof token !== 'string' || !token) throw new Error('Lock token must be a nonempty string')
    const db = this.getDb()
    if (this.format.refused) return
    db.prepare(RELEASE_LOCK).run(key, token)
  }

  async atomic(ops: AtomicOp[]): Promise<boolean[]> {
    checkUpdates(ops)
    this.format.assertOps(ops)
    const db = this.getDb()

    const runAtomic = db.transaction((operations: AtomicOp[]) => {
      const applied: boolean[] = []
      for (const op of operations) {
        switch (op.type) {
          case 'enqueue': {
            insertJob(db.prepare(INSERT_JOB), op.job)
            applied.push(true)
            break
          }
          case 'ack':
            applied.push(this.applyAck(op.jobId, op.completionToken))
            break
          case 'nack':
            applied.push(this.applyNack(op.jobId, op.opts))
            break
          case 'update': {
            const sets: string[] = []
            const values: unknown[] = []
            const updates = op.updates

            if (updates.priority !== undefined) { sets.push('priority = ?'); values.push(updates.priority) }
            if (updates.attempt !== undefined) { sets.push('attempt = ?'); values.push(updates.attempt) }
            if (updates.result !== undefined) { sets.push('result = ?'); values.push(JSON.stringify(updates.result)) }
            if (updates.error !== undefined) { sets.push('error = ?'); values.push(JSON.stringify(updates.error)) }
            if (updates.meta !== undefined) { sets.push('meta = ?'); values.push(JSON.stringify(updates.meta)) }

            if (sets.length > 0) {
              values.push(op.jobId)
              const guard = op.completionToken === undefined ? '' : " AND status = 'active' AND completion_token = ?"
              if (op.completionToken !== undefined) values.push(op.completionToken)
              applied.push(db.prepare(`UPDATE exyron_jobs SET ${sets.join(', ')} WHERE id = ?${guard}`).run(...values).changes > 0)
            } else {
              applied.push(true)
            }
            break
          }
        }
      }
      return applied
    })

    return runAtomic.immediate(ops)
  }

  private getDb(): Database.Database {
    if (!this.db) {
      throw new Error('SQLite backend not connected. Call connect() first.')
    }
    return this.db
  }
}
