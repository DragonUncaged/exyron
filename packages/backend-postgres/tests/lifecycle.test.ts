import { randomUUID } from 'node:crypto'
import { Pool } from 'pg'
import { describe, expect, it } from 'vitest'
import { describeLifecycle, until } from '../../core/tests/support/lifecycle-suite.js'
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
  return { plugin: () => postgres({ connectionString: db.connectionString, max: 4 }), close: db.remove }
}

describeLifecycle('Postgres', openStorage, { skip: !POSTGRES_URL })
describeStorage('Postgres', openStorage, { skip: !POSTGRES_URL })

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
