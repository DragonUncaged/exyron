import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import Database from 'better-sqlite3'
import { describe, expect, it, vi } from 'vitest'
import { Exyron } from '../../core/src/index.js'
import { backendOf, describeLifecycle } from '../../core/tests/support/lifecycle-suite.js'
import { describeAccepted } from '../../core/tests/support/accepted-suite.js'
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
    raw.prepare("UPDATE jobs SET payload = '{broken' WHERE id = ?").run(id)
    raw.close()
  }
  return { plugin: () => sqlite({ path: db.path }), spoil, close: async () => db.remove() }
}

describeLifecycle('SQLite', openStorage)
describeAccepted('SQLite', openStorage, { polling: true })
describeStorage('SQLite', openStorage, {
  counts: ['pending', 'scheduled', 'active', 'completed', 'failed', 'dead'],
  countsWaitingRetries: true,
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
      raw.prepare('DELETE FROM jobs WHERE id = ?').run(jobId)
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
