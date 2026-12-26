import { randomUUID } from 'node:crypto'
import { Pool } from 'pg'
import { describe, expect, it } from 'vitest'
import { describeLifecycle, until } from '../../core/tests/support/lifecycle-suite.js'
import { describeAccepted } from '../../core/tests/support/accepted-suite.js'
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
  return { plugin: () => postgres({ connectionString: db.connectionString, max: 4 }), spoil, close: db.remove }
}

describeLifecycle('Postgres', openStorage, { skip: !POSTGRES_URL })
describeAccepted('Postgres', openStorage, { skip: !POSTGRES_URL, polling: true })
describeStorage('Postgres', openStorage, {
  skip: !POSTGRES_URL,
  counts: ['pending', 'scheduled', 'active', 'completed', 'failed', 'dead'],
  countsWaitingRetries: true,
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
