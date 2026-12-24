import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import Database from 'better-sqlite3'
import { describe, expect, it } from 'vitest'
import { describeLifecycle } from '../../core/tests/support/lifecycle-suite.js'
import { describeStorage } from '../../core/tests/support/storage-suite.js'
import { SQLiteBackendAdapter, sqlite } from '../src/index.js'

function tempDb() {
  const dir = mkdtempSync(join(tmpdir(), 'exyron-lifecycle-'))
  return { path: join(dir, 'jobs.db'), remove: () => rmSync(dir, { recursive: true, force: true }) }
}

async function openStorage() {
  const db = tempDb()
  return { plugin: () => sqlite({ path: db.path }), close: async () => db.remove() }
}

describeLifecycle('SQLite', openStorage)
describeStorage('SQLite', openStorage)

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
      raw.exec('DROP TABLE paused_queues')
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
