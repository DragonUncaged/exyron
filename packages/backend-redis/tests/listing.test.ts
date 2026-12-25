import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { Exyron } from '@exyron/core'
import type { Job } from '@exyron/core'
import { RedisBackendAdapter } from '../src/adapter.js'
import { redis } from '../src/index.js'
import { REDIS_URL, ids, makeJob, testArea } from './support.js'

describe.skipIf(!REDIS_URL)('Redis: a listing keeps to the jobs of its key space', () => {
  let area: ReturnType<typeof testArea>
  let opened: RedisBackendAdapter[]
  let queues: Exyron[]

  beforeEach(() => {
    area = testArea()
    opened = []
    queues = []
  })

  afterEach(async () => {
    await Promise.allSettled([...opened.map(adapter => adapter.disconnect()), ...queues.map(q => q.stop({ timeout: 0 }))])
    await area.close()
  })

  /** An adapter on a key space whose prefix starts with the test's own, so the test's cleanup finds its keys. */
  async function keySpace(suffix: string): Promise<RedisBackendAdapter> {
    const adapter = new RedisBackendAdapter({ url: REDIS_URL, keyPrefix: `${area.prefix}${suffix}` })
    opened.push(adapter)
    await adapter.connect()
    return adapter
  }

  /** A started queue on the test's key space, and the adapter it works through. */
  async function started(): Promise<{ q: Exyron; backend: RedisBackendAdapter }> {
    const q = new Exyron()
    q.use(redis({ url: REDIS_URL!, keyPrefix: area.prefix }))
    queues.push(q)
    await q.start()
    return { q, backend: q.getExposed('backend') as unknown as RedisBackendAdapter }
  }

  async function deadLetter(backend: RedisBackendAdapter, queue: string, count: number): Promise<void> {
    for (const held of await backend.dequeue(queue, count)) {
      await backend.nack(held.id, { deadLetter: true, completionToken: held.completionToken })
    }
  }

  const listed = async (backend: RedisBackendAdapter, filter: Parameters<RedisBackendAdapter['listJobs']>[0] = {}) => {
    const page = await backend.listJobs(filter)
    return { ids: ids(page.data).sort(), total: page.total }
  }

  it.each(['single', 'bulk'])('registers a queue after its first %s enqueue failed to register it', async mode => {
    const backend = await area.adapter()
    const key = `${area.prefix}:queues`
    const job = makeJob()
    const enqueue = () => mode === 'single' ? backend.enqueue(job) : backend.enqueueBulk([job, makeJob()])
    await area.raw.set(key, 'wrong type')
    await expect(enqueue()).rejects.toThrow(/WRONGTYPE/)
    await area.raw.del(key)

    await enqueue()
    expect(await backend.listQueues()).toEqual([job.queue])
    expect(await backend.getJob(job.id)).toMatchObject({ status: 'pending' })
  })

  it.each([
    ['x[1]', 'x1'],
    ['x*', 'xy'],
    ['x?', 'xy'],
    ['x\\y', 'xy'],
  ])('takes the prefix %s as it is written, apart from %s', async (written, lookalike) => {
    const own = await keySpace(`-${written}`)
    const other = await keySpace(`-${lookalike}`)
    const mine = [makeJob(), makeJob()]
    const theirs = [makeJob(), makeJob(), makeJob()]
    await own.enqueueBulk(mine)
    await other.enqueueBulk(theirs)
    await deadLetter(own, 'work', 1)
    await deadLetter(other, 'work', 2)

    expect(await listed(own)).toEqual({ ids: ids(mine).sort(), total: 2 })
    expect(await listed(other)).toEqual({ ids: ids(theirs).sort(), total: 3 })
    expect((await listed(own, { status: 'dead' })).total).toBe(1)
    expect((await listed(other, { status: 'dead' })).total).toBe(2)
  })

  it('lists and replays the jobs of a queue whose name starts with job: and of the queue beside it', async () => {
    const { q, backend } = await started()
    // job:eu:ready, job:eu:priority, job:eu:seq, job:eu:active and job:eu:dead are keys of this queue, and no job records
    const jobs = [makeJob({ queue: 'job:eu' }), makeJob({ queue: 'job:eu', priority: 5 }), makeJob({ queue: 'work' }), makeJob({ queue: 'work' })]
    await backend.enqueueBulk(jobs)
    await deadLetter(backend, 'job:eu', 1)
    await deadLetter(backend, 'work', 1)
    for (const key of ['ready', 'priority', 'seq', 'active', 'dead']) {
      expect(await area.raw.exists(`${area.prefix}:job:eu:${key}`), key).toBe(key === 'priority' || key === 'active' ? 0 : 1)
    }

    expect(await listed(backend)).toEqual({ ids: ids(jobs).sort(), total: 4 })
    expect(await listed(backend, { queue: 'job:eu' })).toEqual({ ids: ids(jobs.slice(0, 2)).sort(), total: 2 })
    expect(await listed(backend, { queue: 'work' })).toEqual({ ids: ids(jobs.slice(2)).sort(), total: 2 })

    expect(await q.deadLetter.replayAll({ queue: 'job:eu' })).toBe(1)
    expect(await q.deadLetter.replayAll({ queue: 'work' })).toBe(1)
    expect(await backend.countJobs('job:eu')).toEqual({ pending: 2, active: 0, dead: 0 })
    expect(await backend.countJobs('work')).toEqual({ pending: 2, active: 0, dead: 0 })
    expect((await listed(backend, { status: 'pending' })).total).toBe(4)
  })

  it('leaves out the jobs of a key space nested under its job keys', async () => {
    const outer = await keySpace('')
    // Its records are <prefix>:job:job:<id>, which the pattern of the outer key space matches
    const nested = await keySpace(':job')
    const mine = [makeJob(), makeJob()]
    const theirs = [makeJob(), makeJob({ priority: 3 }), makeJob()]
    await outer.enqueueBulk(mine)
    await nested.enqueueBulk(theirs)

    expect(await listed(outer)).toEqual({ ids: ids(mine).sort(), total: 2 })
    expect(await listed(nested)).toEqual({ ids: ids(theirs).sort(), total: 3 })
  })

  it('counts and returns a job once when the scan returns its key twice', async () => {
    const { q, backend } = await started()
    const jobs: Job[] = [1, 2, 3].map(second => makeJob({ createdAt: new Date(Date.UTC(2026, 0, 1, 0, 0, second)) }))
    await backend.enqueueBulk(jobs)
    await deadLetter(backend, 'work', 3)

    // Redis may return a key more than once while the key space changes. Here it always does.
    const { client } = backend as unknown as { client: { scan(...args: unknown[]): Promise<[string, string[]]> } }
    const scan = client.scan.bind(client)
    client.scan = async (...args) => {
      const [cursor, keys] = await scan(...args)
      return [cursor, [...keys, ...keys]]
    }

    const all = await backend.listJobs({ status: 'dead' })
    expect(all.total).toBe(3)
    expect(ids(all.data).sort()).toEqual(ids(jobs).sort())

    const newest = await backend.listJobs({ status: 'dead', limit: 2 })
    expect(newest).toMatchObject({ total: 3, hasMore: true })
    expect(ids(newest.data)).toEqual([jobs[2]!.id, jobs[1]!.id])

    expect(await q.deadLetter.replayAll({ limit: 2 })).toBe(2)
    expect(await backend.countJobs('work')).toEqual({ pending: 2, active: 0, dead: 1 })
    expect(await backend.getJob(jobs[0]!.id)).toMatchObject({ status: 'dead' })
  })
})
