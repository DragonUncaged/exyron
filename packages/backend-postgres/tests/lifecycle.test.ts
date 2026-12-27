import { randomUUID } from 'node:crypto'
import { Pool } from 'pg'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { FormatGuard, createJob } from '../../core/src/index.js'
import { describeLifecycle, until } from '../../core/tests/support/lifecycle-suite.js'
import { describeAccepted } from '../../core/tests/support/accepted-suite.js'
import { describeRecovery } from '../../core/tests/support/recovery-suite.js'
import { describeStorage } from '../../core/tests/support/storage-suite.js'
import { PostgresBackendAdapter, postgres } from '../src/index.js'

// Real Postgres tests run only against a server named explicitly in POSTGRES_URL.
const POSTGRES_URL = process.env['POSTGRES_URL']

/** A schema of its own, so tables can be dropped without disturbing other test files. */
async function tempSchema() {
  const schema = `lifecycle_${randomUUID().replaceAll('-', '')}`
  const admin = new Pool({ connectionString: POSTGRES_URL, max: 1 })
  await admin.query(`CREATE SCHEMA ${schema}`)
  const url = new URL(POSTGRES_URL!)
  url.searchParams.set('options', `-c search_path=${schema}`)
  url.searchParams.set('application_name', schema)
  return {
    schema,
    admin,
    connectionString: url.toString(),
    remove: async () => {
      await admin.query(`DROP SCHEMA ${schema} CASCADE`)
      await admin.end()
    },
  }
}

async function openStorage() {
  const db = await tempSchema()
  // The only column with JSON that Postgres does not check
  const spoil = async (id: string) => {
    await db.admin.query(`UPDATE ${db.schema}.exyron_jobs SET result = '{broken' WHERE id = $1`, [id])
  }
  const options = { connectionString: db.connectionString, max: 4 }
  return {
    plugin: () => postgres(options), spoil, close: db.remove,
  }
}

describeLifecycle('Postgres', openStorage, { skip: !POSTGRES_URL })
describeAccepted('Postgres', openStorage, { skip: !POSTGRES_URL, polling: true })
describeStorage('Postgres', openStorage, {
  skip: !POSTGRES_URL,
  counts: ['pending', 'scheduled', 'active', 'completed', 'failed', 'dead'],
  countsWaitingRetries: true,
  hasClock: true,
})
describeRecovery('Postgres', openStorage, {
  skip: !POSTGRES_URL,
  failNextOutcome: adapter => {
    vi.spyOn((adapter as any).pool, 'query').mockImplementationOnce(async () => { throw new Error('connection lost') })
  },
})

it.skipIf(!POSTGRES_URL)('Postgres skips queued recovery after observing a format mismatch', async () => {
  const db = await tempSchema()
  const adapter = new PostgresBackendAdapter({ connectionString: db.connectionString, max: 1 })
  try {
    await adapter.connect()
    const job = createJob('work', {})
    await adapter.enqueue(job)
    await adapter.dequeue('work', 1)
    const { pool, format } = adapter as unknown as { pool: Pool; format: FormatGuard }
    const client = await pool.connect()
    const recovery = adapter.recoverStaleJobs('work', 0)
    try {
      expect(pool.waitingCount).toBe(1)
      const major = format.version.major + 1
      const { rows: [marker] } = await db.admin.query(
        `UPDATE ${db.schema}.exyron_meta SET major = $1 RETURNING major, minor`, [major],
      )
      await format.recheck(async () => format.check(marker))
      expect(format.refused).toBe(true)
    } finally {
      client.release()
    }
    expect(await recovery).toEqual([])
    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'active' })
  } finally {
    await adapter.disconnect()
    await db.remove()
  }
})

it.skipIf(!POSTGRES_URL)('Postgres claims and promotes many jobs with one statement', async () => {
  const db = await tempSchema()
  const adapter = new PostgresBackendAdapter({ connectionString: db.connectionString, max: 1 })
  try {
    await adapter.connect()
    const created = Date.now()
    const jobs = Array.from({ length: 60 }, (_, i) => ({
      ...createJob('work', { i }, { priority: i % 3 }), status: 'scheduled' as const, runAt: new Date(created - i), createdAt: new Date(created + (i % 5)),
    }))
    await adapter.enqueueBulk(jobs)
    const client = await (adapter as unknown as { pool: Pool }).pool.connect()
    const query = vi.spyOn(client, 'query')
    client.release()

    expect((await adapter.pollScheduled(new Date(), 60)).map(job => job.id)).toEqual(jobs.map(job => job.id).reverse())
    expect(query).toHaveBeenCalledTimes(3) // with BEGIN and COMMIT
    query.mockClear()
    const claimed = await adapter.dequeue('work', 60)
    expect(query).toHaveBeenCalledTimes(3)

    const order = jobs.map((job, i) => ({ ...job, i })).sort((x, y) => y.priority - x.priority || x.createdAt.getTime() - y.createdAt.getTime() || x.i - y.i)
    expect(claimed.map(job => job.id)).toEqual(order.map(job => job.id))
    expect(new Set(claimed.map(job => job.completionToken)).size).toBe(60)
    for (const job of claimed) expect(await adapter.ack(job.id, job.completionToken)).toEqual({ alreadyCompleted: false })
  } finally {
    await adapter.disconnect()
    await db.remove()
  }
})

it.skipIf(!POSTGRES_URL)('Postgres stamps a claim after its wait for a table lock', async () => {
  const db = await tempSchema()
  const adapter = new PostgresBackendAdapter({ connectionString: db.connectionString, max: 1 })
  const locker = await db.admin.connect()
  try {
    await adapter.connect()
    const job = createJob('work', {})
    await adapter.enqueue(job)
    await locker.query(`BEGIN; LOCK TABLE ${db.schema}.exyron_jobs IN ACCESS EXCLUSIVE MODE`)
    const claim = adapter.dequeue('work', 1)
    let readyAt: Date
    try {
      await until(async () => (await locker.query(
        'SELECT 1 FROM pg_stat_activity WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid))',
      )).rows.length > 0, 'the claim is blocked on the jobs table')
      const { rows: [row] } = await locker.query('SELECT clock_timestamp() AS time')
      readyAt = row.time
    } finally {
      await locker.query('ROLLBACK')
      await claim
    }
    expect(await claim).toHaveLength(1)
    const { rows: [row] } = await locker.query(
      `SELECT confirmed_at FROM ${db.schema}.exyron_jobs WHERE id = $1`, [job.id],
    )
    expect(row.confirmed_at.getTime()).toBeGreaterThanOrEqual(readyAt.getTime())
  } finally {
    locker.release()
    await adapter.disconnect()
    await db.remove()
  }
})

describe.skipIf(!POSTGRES_URL)('Postgres: confirming jobs that another transaction has locked', () => {
  afterEach(() => { vi.useRealTimers() })

  it('confirms the others at once, never causes a deadlock, and comes back for the locked ones', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
    const db = await tempSchema()
    const adapter = new PostgresBackendAdapter({ connectionString: db.connectionString, max: 2 })
    const client = await db.admin.connect()
    const vouch = async () => { vi.advanceTimersByTime(20_000); await new Promise(resolve => setTimeout(resolve, 200)) }
    const unconfirmed = async () => (await client.query(
      `SELECT id FROM ${db.schema}.exyron_jobs WHERE confirmed_at = 'epoch' ORDER BY id COLLATE "C"`,
    )).rows.map(row => row.id)
    const lock = (id: string) => client.query(`SELECT 1 FROM ${db.schema}.exyron_jobs WHERE id = $1 FOR UPDATE`, [id])
    try {
      await adapter.connect()
      await adapter.enqueueBulk(['a', 'b', 'c'].map(id => ({ ...createJob('work', {}), id })))
      expect(await adapter.dequeue('work', 3)).toHaveLength(3)
      await client.query(`UPDATE ${db.schema}.exyron_jobs SET confirmed_at = 'epoch'`)

      // The order in which a group of outcomes can lock them, against the order of the ids
      await client.query('BEGIN')
      await lock('c')
      await vouch()
      expect(await unconfirmed()).toEqual(['c'])
      await lock('a')
      await client.query('ROLLBACK')

      await vouch()
      expect(await unconfirmed()).toEqual([])
    } finally {
      client.release()
      await adapter.disconnect()
      await db.remove()
    }
  })
})

describe.skipIf(!POSTGRES_URL)('Postgres: database from an earlier version', () => {
  it('gains pausing without losing its jobs, even when many processes start at once', async () => {
    const db = await tempSchema()
    const adapters = Array.from({ length: 8 }, () => new PostgresBackendAdapter({ connectionString: db.connectionString, max: 1 }))
    const adapter = adapters[0]!
    try {
      await adapter.connect()
      await adapter.enqueue({
        id: 'old', queue: 'work', name: 'work', payload: {}, status: 'pending', priority: 0, maxRetries: 3,
        attempt: 1, backoff: 'fixed', timeout: 1000, createdAt: new Date(), meta: {},
      })
      await adapter.disconnect()
      await db.admin.query(`DROP TABLE ${db.schema}.exyron_paused_queues`)

      await Promise.all(adapters.map(a => a.connect()))
      expect(await adapter.pauseQueue('work')).toBe(true)
      expect(await adapters[1]!.dequeue('work', 1)).toEqual([])
      expect(await adapter.resumeQueue('work')).toBe(true)
      expect((await adapters[1]!.dequeue('work', 1)).map(j => j.id)).toEqual(['old'])
    } finally {
      await Promise.all(adapters.map(a => a.disconnect()))
      await db.remove()
    }
  })

  it('is refused if its jobs table lacks columns, and stays as it is', async () => {
    const db = await tempSchema()
    const adapter = (skipSchemaSetup: boolean) => new PostgresBackendAdapter({ connectionString: db.connectionString, max: 1, skipSchemaSetup })
    const dump = async () => [
      (await db.admin.query('SELECT relname, relfilenode, relnatts FROM pg_class WHERE relnamespace = $1::regnamespace ORDER BY relname', [db.schema])).rows,
      (await db.admin.query(`SELECT xmin, * FROM ${db.schema}.exyron_jobs`)).rows,
    ]
    try {
      await db.admin.query(`
        CREATE TABLE ${db.schema}.exyron_jobs (id TEXT PRIMARY KEY, queue TEXT NOT NULL, payload JSONB NOT NULL, status TEXT NOT NULL);
        INSERT INTO ${db.schema}.exyron_jobs VALUES ('old', 'work', '{}', 'active')
      `)
      const before = await dump()
      for (const skipSchemaSetup of [false, true]) {
        await expect(adapter(skipSchemaSetup).connect()).rejects.toMatchObject({
          code: 'FORMAT_MISMATCH', message: expect.stringMatching(new RegExp(`in the schema "${db.schema}" was made by an earlier version.+drop the table, or use another database`)),
        })
      }
      expect(await dump()).toEqual(before)
    } finally {
      await db.remove()
    }
  })

  it('is refused if the old table is in a later schema of the search path, until that schema is left out', async () => {
    const [old, next] = [await tempSchema(), await tempSchema()]
    const connect = async (path: string) => {
      const url = new URL(POSTGRES_URL!)
      url.searchParams.set('options', `-c search_path=${path}`)
      const adapter = new PostgresBackendAdapter({ connectionString: url.toString(), max: 1 })
      await adapter.connect()
      await adapter.disconnect()
    }
    try {
      await old.admin.query(`CREATE TABLE ${old.schema}.exyron_jobs (id TEXT PRIMARY KEY)`)
      await expect(connect(`${next.schema},${old.schema}`)).rejects.toMatchObject({
        code: 'FORMAT_MISMATCH', message: expect.stringContaining(`in the schema "${old.schema}"`),
      })
      await connect(next.schema)
      // The search path now leads to the new table first
      await connect(`${next.schema},${old.schema}`)
    } finally {
      await old.remove()
      await next.remove()
    }
  })

  it('survives losing its connections', async () => {
    const db = await tempSchema()
    const adapter = new PostgresBackendAdapter({ connectionString: db.connectionString, max: 2 })
    try {
      await adapter.connect()
      const { rowCount } = await db.admin.query(
        'SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1',
        [db.schema],
      )
      expect(rowCount).toBeGreaterThan(0)
      // The pool reports the lost idle connection as an event, which must not crash the process
      await until(() => (adapter as any).pool.totalCount === 0, 'the pool dropped its connection')
      expect(await adapter.healthCheck()).toBe(true)
    } finally {
      await adapter.disconnect()
      await db.remove()
    }
  })
})

describe.skipIf(!POSTGRES_URL)('Postgres: a database without the tables, opened with skipSchemaSetup', () => {
  it('looks for the tables on every connect, and connects once they are there', async () => {
    const db = await tempSchema()
    const adapter = new PostgresBackendAdapter({ connectionString: db.connectionString, max: 1, skipSchemaSetup: true })
    const library = new PostgresBackendAdapter({ connectionString: db.connectionString, max: 1 })
    try {
      await expect(adapter.connect()).rejects.toThrow('The store holds no Exyron tables.')
      await expect(adapter.connect()).rejects.toThrow('The store holds no Exyron tables.')
      expect(await adapter.healthCheck()).toBe(false)
      await expect(adapter.listQueues()).rejects.toThrow(/not connected/i)
      // The pools of the two refused attempts are closed
      await until(async () => {
        const { rows } = await db.admin.query('SELECT 1 FROM pg_stat_activity WHERE application_name = $1', [db.schema])
        return rows.length === 0
      }, 'the refused connections are closed')

      await library.connect()
      await adapter.connect()
      expect(await adapter.healthCheck()).toBe(true)
      expect(await adapter.listQueues()).toEqual([])
    } finally {
      await Promise.all([adapter.disconnect(), library.disconnect()])
      await db.remove()
    }
  })
})
