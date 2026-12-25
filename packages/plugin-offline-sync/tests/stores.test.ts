import { randomUUID } from 'node:crypto'
import { rmSync } from 'node:fs'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Exyron, createJob } from '@exyron/core'
import type { BackendAdapter, ExyronPlugin, Job } from '@exyron/core'
import { postgres } from '../../backend-postgres/src/index.js'
import { redis } from '../../backend-redis/src/index.js'
import { sqlite } from '../../backend-sqlite/src/index.js'
import { offlineSync } from '../src/index.js'
import type { SyncEngine } from '../src/index.js'
import Database from 'better-sqlite3'

// Real servers are used only when they are named explicitly.
const { REDIS_URL, POSTGRES_URL } = process.env
const driver = (store: string, name: string) => createRequire(new URL(`../../backend-${store}/package.json`, import.meta.url))(name)

/** Each store with an empty area of its own, and how to clear that away. */
const STORES: Array<[string, boolean, () => Promise<{ plugin: ExyronPlugin; remove(): Promise<void> }>]> = [
  ['Redis', !REDIS_URL, async () => {
    const keyPrefix = `offline-${randomUUID()}`
    const remove = async () => {
      const client = new (driver('redis', 'ioredis'))(REDIS_URL)
      const keys = await client.keys(`${keyPrefix}:*`)
      if (keys.length > 0) await client.del(keys)
      await client.quit()
    }
    return { plugin: redis({ url: REDIS_URL!, keyPrefix }), remove }
  }],
  ['Postgres', !POSTGRES_URL, async () => {
    const schema = `offline_${randomUUID().replaceAll('-', '')}`
    const admin = new (driver('postgres', 'pg').Pool)({ connectionString: POSTGRES_URL, max: 1 })
    await admin.query(`CREATE SCHEMA ${schema}`)
    const url = new URL(POSTGRES_URL!)
    url.searchParams.set('options', `-c search_path=${schema}`)
    const remove = async () => {
      await admin.query(`DROP SCHEMA ${schema} CASCADE`)
      await admin.end()
    }
    return { plugin: postgres({ connectionString: url.toString(), max: 2 }), remove }
  }],
  ['SQLite', false, async () => ({ plugin: sqlite({ path: ':memory:' }), remove: async () => {} })],
]

for (const [name, skip, open] of STORES) {
  describe.skipIf(skip)(`Offline sync with ${name}`, () => {
    let q: Exyron
    let backend: BackendAdapter
    let sync: SyncEngine
    let localPath: string
    let removeStore: () => Promise<void>
    const queue = 'work'
    let errors: Array<{ jobId: string; error: string }>

    beforeEach(async () => {
      const store = await open()
      removeStore = store.remove
      localPath = join(tmpdir(), `offline-${randomUUID()}.db`)
      errors = []
      q = new Exyron().use(store.plugin).use(offlineSync({ localPath, sync: { autoSync: false } }))
      q.events.on('offline:sync-error', event => { errors.push(event.data as never) })
      await q.start()
      backend = q.getExposed('backend') as unknown as BackendAdapter
      sync = (q.getExposed('offline-sync') as unknown as { engine: SyncEngine }).engine
    })

    afterEach(async () => {
      vi.restoreAllMocks()
      await q.stop({ timeout: 0 })
      await removeStore()
      for (const end of ['', '-wal', '-shm']) rmSync(localPath + end, { force: true })
    })

    const buffer = (job: Job) => sync.enqueueLocal(job)

    it('sends a job once whose first reply was lost, and the job behind it', async () => {
      const [first, second] = [createJob('work', { n: 1 }, { queue }), createJob('work', { n: 2 }, { queue })]
      await backend.enqueue(first)
      const [held] = await backend.dequeue(queue, 1)
      await backend.ack(held!.id, held!.completionToken)
      await buffer(first)
      await buffer(second)

      expect(await sync.push()).toBe(2)
      expect(sync.unsyncedCount()).toBe(0)
      expect(errors).toEqual([])
      expect(await backend.getJob(first.id)).toMatchObject({ status: 'completed' })
      expect((await backend.dequeue(queue, 5)).map(job => job.id)).toEqual([second.id])
    })

    it('keeps a job whose id another job has taken, reports it and sends the next', async () => {
      const mine = createJob('work', { n: 1 }, { queue })
      const theirs = { ...createJob('other', { n: 9 }, { queue }), id: mine.id }
      const good = createJob('work', { n: 2 }, { queue })
      await backend.enqueue(theirs)
      await buffer(mine)
      await buffer(good)

      expect(await sync.push()).toBe(1)
      expect(sync.unsyncedCount()).toBe(1)
      expect(errors).toEqual([{ jobId: mine.id, error: `[JOB_EXISTS] Job "${mine.id}" already exists` }])
      expect(await backend.getJob(mine.id)).toMatchObject({ name: 'other', payload: { n: 9 } })
      expect(await backend.getJob(good.id)).toMatchObject({ status: 'pending' })
    })

    it.each([
      ['a queue named job', { queue: 'job' }],
      ['a negative maxRetries', { maxRetries: -1 }],
      ['an empty id', { id: '' }],
    ])('a refused job in the buffer (%s) does not hold up the next', async (_what, fields) => {
      const good = createJob('work', {}, { queue })
      const buffered = createJob('work', {}, { queue })
      await buffer(buffered)
      const legacy = { ...buffered, ...fields }
      const db = new Database(localPath)
      try {
        db.prepare('UPDATE local_jobs SET id = ?, queue = ?, max_retries = ? WHERE id = ?')
          .run(legacy.id, legacy.queue, legacy.maxRetries, buffered.id)
      } finally {
        db.close()
      }
      await buffer(good)

      expect(await sync.push()).toBe(1)
      expect(sync.unsyncedCount()).toBe(1)
      expect(errors).toHaveLength(1)
      expect(await backend.getJob(good.id)).toMatchObject({ status: 'pending' })
    })

    it('stops at any other error and leaves every row for the next push', async () => {
      const jobs = [createJob('work', {}, { queue }), createJob('work', {}, { queue })]
      for (const job of jobs) await buffer(job)
      vi.spyOn(backend, 'enqueue').mockRejectedValueOnce(new Error('offline'))
      expect(await sync.push()).toBe(0)
      expect(errors).toHaveLength(1)
      expect(sync.unsyncedCount()).toBe(2)
      expect(await sync.push()).toBe(2)
    })

    it('passes a refusal to the caller and buffers nothing', async () => {
      await expect(q.enqueue('work', undefined, { queue })).rejects.toMatchObject({ code: 'INVALID_JOB' })
      await expect(q.enqueue('work', {}, { queue: 'lock' })).rejects.toMatchObject({ code: 'INVALID_QUEUE' })
      await expect(q.enqueue('work', {}, { queue, maxRetries: -1 })).rejects.toMatchObject({ code: 'INVALID_JOB' })
      expect(sync.unsyncedCount()).toBe(0)
    })

    it('refuses invalid jobs before buffering while the remote is unavailable', async () => {
      vi.spyOn(backend, 'enqueue').mockRejectedValue(new Error('offline'))
      await expect(q.enqueue('work', undefined, { queue })).rejects.toMatchObject({ code: 'INVALID_JOB' })
      await expect(q.enqueue('work', {}, { queue: 'lock' })).rejects.toMatchObject({ code: 'INVALID_QUEUE' })
      await expect(q.enqueue('work', {}, { queue, maxRetries: -1 })).rejects.toMatchObject({ code: 'INVALID_JOB' })
      await expect(q.enqueue('work', {}, { queue })).resolves.toEqual(expect.any(String))
      expect(sync.listLocal()).toEqual([expect.objectContaining({ queue, synced: false })])
    })
  })
}
