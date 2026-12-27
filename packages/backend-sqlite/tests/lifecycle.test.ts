import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import Database from 'better-sqlite3'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Exyron, createJob } from '../../core/src/index.js'
import { backendOf, describeLifecycle } from '../../core/tests/support/lifecycle-suite.js'
import { describeAccepted } from '../../core/tests/support/accepted-suite.js'
import { describeRecovery } from '../../core/tests/support/recovery-suite.js'
import { describeStorage } from '../../core/tests/support/storage-suite.js'
import { SQLiteBackendAdapter, sqlite } from '../src/index.js'

function tempDb() {
  const dir = mkdtempSync(join(tmpdir(), 'exyron-lifecycle-'))
  return { path: join(dir, 'jobs.db'), remove: () => rmSync(dir, { recursive: true, force: true }) }
}

async function openStorage() {
  const db = tempDb()
  const spoil = async (id: string) => {
    const raw = new Database(db.path)
    raw.prepare("UPDATE exyron_jobs SET payload = '{broken' WHERE id = ?").run(id)
    raw.close()
  }
  const options = { path: db.path }
  return {
    plugin: () => sqlite(options), spoil, close: async () => db.remove(),
  }
}

describeLifecycle('SQLite', openStorage)
describeAccepted('SQLite', openStorage, { polling: true })
describeStorage('SQLite', openStorage, {
  counts: ['pending', 'scheduled', 'active', 'completed', 'failed', 'dead'],
  countsWaitingRetries: true,
})
describeRecovery('SQLite', openStorage, {
  failNextOutcome: adapter => {
    vi.spyOn((adapter as any).ackJob, 'run').mockImplementationOnce(() => { throw new Error('connection lost') })
  },
})

describe('SQLite: database from an earlier version', () => {
  it('gains pausing without losing its jobs', async () => {
    const db = tempDb()
    const adapter = new SQLiteBackendAdapter({ path: db.path })
    try {
      await adapter.connect()
      await adapter.enqueue({
        id: 'old', queue: 'work', name: 'work', payload: {}, status: 'pending', priority: 0, maxRetries: 3,
        attempt: 1, backoff: 'fixed', timeout: 1000, createdAt: new Date(), meta: {},
      })
      await adapter.disconnect()
      const raw = new Database(db.path)
      raw.exec('DROP TABLE exyron_paused_queues')
      raw.close()

      await adapter.connect()
      expect(await adapter.pauseQueue('work')).toBe(true)
      expect(await adapter.dequeue('work', 1)).toEqual([])
      expect(await adapter.resumeQueue('work')).toBe(true)
      expect((await adapter.dequeue('work', 1)).map(j => j.id)).toEqual(['old'])
    } finally {
      await adapter.disconnect()
      db.remove()
    }
  })
})

/** The columns of the table `jobs` in the earlier layout that tell it from a table of an application */
const EARLIER = `CREATE TABLE jobs (
  id TEXT PRIMARY KEY, queue TEXT NOT NULL, status TEXT NOT NULL, backoff_jitter INTEGER, parent_job_id TEXT, completion_token TEXT
)`

describe('SQLite: a file that has a table called jobs', () => {
  let db: ReturnType<typeof tempDb>
  let raw: Database.Database

  beforeEach(() => {
    db = tempDb()
    raw = new Database(db.path)
  })

  afterEach(() => {
    raw.close()
    db.remove()
  })

  it.each([false, true])('refuses a legacy table and leaves it as it is (with a row: %s)', async populated => {
    raw.exec(EARLIER)
    if (populated) raw.exec("INSERT INTO jobs (id, queue, status) VALUES ('old', 'work', 'completed')")
    const before = raw.serialize()
    for (const skipSchemaSetup of [false, true]) {
      await expect(new SQLiteBackendAdapter({ path: db.path, skipSchemaSetup }).connect()).rejects.toMatchObject({
        code: 'FORMAT_MISMATCH', message: expect.stringMatching(/earlier version of Exyron.+drop the table, or use another file/),
      })
    }
    expect(raw.serialize().equals(before)).toBe(true)

    raw.exec('DROP TABLE jobs')
    const adapter = new SQLiteBackendAdapter({ path: db.path })
    await adapter.connect()
    await adapter.disconnect()
  })

  it('accepts an application view with the legacy column names', async () => {
    raw.exec("CREATE VIEW jobs AS SELECT 'token' AS completion_token, 'parent' AS parent_job_id, 0 AS backoff_jitter")
    const adapter = new SQLiteBackendAdapter({ path: db.path })
    try {
      await adapter.connect()
      await adapter.enqueue(createJob('work', {}))
      expect(await adapter.dequeue('work', 1)).toHaveLength(1)
      expect(raw.prepare('SELECT * FROM jobs').get()).toEqual({
        completion_token: 'token', parent_job_id: 'parent', backoff_jitter: 0,
      })
    } finally {
      await adapter.disconnect()
    }
  })

  it("is used beside the application's own tables, which are left alone", async () => {
    const schema = `
      CREATE TABLE jobs (id INTEGER PRIMARY KEY, title TEXT, status TEXT);
      CREATE TABLE locks (door TEXT);
      CREATE TABLE paused_queues (name TEXT);
      CREATE INDEX idx_jobs_status ON jobs (status);`
    raw.exec(`${schema} INSERT INTO jobs VALUES (1, 'Plumber', 'open'); INSERT INTO locks VALUES ('front'); INSERT INTO paused_queues VALUES ('till 3')`)
    const own = () => [
      raw.prepare("SELECT name, sql FROM sqlite_schema WHERE name NOT LIKE '%exyron%' AND sql IS NOT NULL ORDER BY name").all(),
      ...['jobs', 'locks', 'paused_queues'].map(table => raw.prepare(`SELECT * FROM ${table}`).all()),
    ]
    const before = own()

    const q = new Exyron()
    q.use(sqlite({ path: db.path }))
    await q.start()
    try {
      q.handle('work', async () => 'done')
      const id = await q.enqueue('work', {})
      expect(await q.processNext('work')).toBe(true)
      expect(await backendOf(q).getJob(id)).toMatchObject({ status: 'completed', result: 'done' })
      await q.pause('work')
      expect(await backendOf(q).acquireLock('leader', 1000, 'token')).toBe(true)
    } finally {
      await q.stop({ timeout: 0 })
    }
    expect(own()).toEqual(before)
  })
})

describe('SQLite: two processes on one file', () => {
  let db: ReturnType<typeof tempDb>
  let adapter: SQLiteBackendAdapter
  let raw: Database.Database

  beforeEach(async () => {
    db = tempDb()
    adapter = new SQLiteBackendAdapter({ path: db.path })
    await adapter.connect()
    raw = new Database(db.path, { timeout: 0 })
  })

  afterEach(async () => {
    raw.close()
    await adapter.disconnect()
    db.remove()
  })

  it.each([
    ['a claim', () => adapter.enqueue(createJob('work', {})), () => adapter.dequeue('work', 1)],
    ['a promotion', () => adapter.scheduleAt(createJob('work', {}), new Date(0)), () => adapter.pollScheduled(new Date(), 1)],
  ])('%s does not fail when another process wants to write in the middle of it', async (_what, prepare, run) => {
    await prepare()
    const connection = (adapter as unknown as { db: Database.Database }).db
    const compile = connection.prepare.bind(connection)
    let turnedAway = 0
    vi.spyOn(connection, 'prepare').mockImplementation(sql => {
      try {
        raw.prepare("INSERT OR REPLACE INTO exyron_locks VALUES ('other', '', '')").run()
      } catch (error) {
        expect(error).toMatchObject({ code: 'SQLITE_BUSY' })
        turnedAway++
      }
      return compile(sql)
    })
    expect(await run()).toHaveLength(1)
    expect(turnedAway).toBeGreaterThan(0)
  })
})

it('does not report replaying a job deleted after the retry reads it', async () => {
  const db = tempDb()
  const q = new Exyron()
  q.use(sqlite({ path: db.path }))
  await q.start()
  const raw = new Database(db.path)
  try {
    const backend = backendOf(q)
    const id = await q.enqueue('work', {})
    await backend.nack(id, { deadLetter: true, fromStatuses: ['pending'] })
    const replayed = vi.fn()
    q.events.on('job:replayed', replayed)
    const nack = backend.nack.bind(backend)
    vi.spyOn(backend, 'nack').mockImplementationOnce((jobId, opts) => {
      raw.prepare('DELETE FROM exyron_jobs WHERE id = ?').run(jobId)
      return nack(jobId, opts)
    })

    await expect(q.retry(id)).rejects.toThrow(/disappeared/)
    expect(await backend.getJob(id)).toBeNull()
    expect(replayed).not.toHaveBeenCalled()
  } finally {
    raw.close()
    await q.stop({ timeout: 0 })
    db.remove()
  }
})
