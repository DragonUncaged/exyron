import { randomUUID } from 'node:crypto'
import { Redis } from 'ioredis'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Exyron } from '../../core/src/index.js'
import { backendOf, describeLifecycle, gate, until } from '../../core/tests/support/lifecycle-suite.js'
import { describeAccepted } from '../../core/tests/support/accepted-suite.js'
import { describeRecovery } from '../../core/tests/support/recovery-suite.js'
import { describeStorage } from '../../core/tests/support/storage-suite.js'
import { redis } from '../src/index.js'

// Real Redis tests run only against a server named explicitly in REDIS_URL.
const REDIS_URL = process.env['REDIS_URL']

function tempPrefix() {
  const keyPrefix = `lifecycle-${randomUUID()}`
  return {
    keyPrefix,
    remove: async () => {
      const client = new Redis(REDIS_URL!)
      const keys = await client.keys(`${keyPrefix}*`)
      if (keys.length > 0) await client.del(...keys)
      await client.quit()
    },
  }
}

async function openStorage() {
  const area = tempPrefix()
  const spoil = async (id: string) => {
    const client = new Redis(REDIS_URL!)
    await client.hset(`${area.keyPrefix}:job:${id}`, 'payload', '{broken')
    await client.quit()
  }
  const options = { url: REDIS_URL!, keyPrefix: area.keyPrefix }
  return {
    plugin: () => redis(options), spoil, close: area.remove,
  }
}

describeLifecycle('Redis', openStorage, { skip: !REDIS_URL })
describeAccepted('Redis', openStorage, { skip: !REDIS_URL })
// Completed and failed jobs are in no structure of their queue, and delayed jobs of all
// queues share one set, where a retry that waits for its delay is too
describeStorage('Redis', openStorage, {
  skip: !REDIS_URL,
  counts: ['pending', 'active', 'dead'],
  countsWaitingRetries: false,
  hasClock: true,
})
describeRecovery('Redis', openStorage, {
  skip: !REDIS_URL,
  failNextOutcome: adapter => {
    vi.spyOn((adapter as any).client, 'ackJob').mockImplementationOnce(async () => { throw new Error('connection lost') })
  },
})

describe.skipIf(!REDIS_URL)('Redis: fetching ahead', () => {
  let area: ReturnType<typeof tempPrefix>
  let q: Exyron
  let client: Redis

  beforeEach(async () => {
    area = tempPrefix()
    client = new Redis(REDIS_URL!)
    q = new Exyron()
    q.use(redis({ url: REDIS_URL!, keyPrefix: area.keyPrefix }))
    await q.start()
  })

  afterEach(async () => {
    await q.stop({ timeout: 0 })
    await client.quit()
    await area.remove()
  })

  it('honors batchSize after a full promotion batch', async () => {
    const backend = backendOf(q)
    const dequeue = vi.spyOn(backend, 'dequeue')
    const batchDequeue = backend.batchDequeue!.bind(backend)
    vi.spyOn(backend, 'batchDequeue').mockImplementationOnce(async (queue, count) => {
      await new Promise(resolve => setTimeout(resolve, 1200))
      return batchDequeue(queue, count)
    })
    const promoted: number[] = []
    q.events.on('job:scheduled-promoted', event => { promoted.push((event.data as { count: number }).count) })
    const ran: string[] = []
    q.handle('work', async ctx => { ran.push(ctx.job.id) })
    const runAt = new Date(Date.now() + 500)
    const ids = await q.enqueueBulk(Array.from({ length: 25 }, () => ({ name: 'work', payload: {}, opts: { runAt } })))
    q.startWorker('work', { batchSize: 1, concurrency: 10 })

    await until(() => ran.length === ids.length, 'every promoted job ran')
    expect(ran.sort()).toEqual(ids.sort())
    expect(promoted).toContain(20)
    expect(dequeue.mock.calls.map(([, count]) => count)).toEqual(Array(dequeue.mock.calls.length).fill(1))
  }, 7000)

  it('keeps a queue pause apart from locks and from queues with similar names', async () => {
    const backend = backendOf(q)
    expect(await backend.acquireLock('paused', 60_000, 'lease')).toBe(true)
    expect(await q.isPaused('lock')).toBe(false)
    await expect(q.pause('lock')).rejects.toMatchObject({ code: 'INVALID_QUEUE' })
    expect(await backend.acquireLock('paused', 60_000, 'lease')).toBe(false)

    await q.enqueue('work', {}, { queue: 'paused' })
    await q.pause('ready')
    expect(await q.isPaused('paused')).toBe(false)
    expect(await backend.dequeue('paused', 1)).toHaveLength(1)
  })

  it('keeps pause flags separate from the ready list of another prefix', async () => {
    const other = new Exyron()
    other.use(redis({ url: REDIS_URL!, keyPrefix: `${area.keyPrefix}/paused` }))
    await other.start()
    try {
      const id = await other.enqueue('work', {}, { queue: 'email' })
      expect(await q.isPaused('email:ready')).toBe(false)
      await q.pause('email:ready')
      expect(await q.isPaused('email:ready')).toBe(true)
      await q.resume('email:ready')
      expect((await backendOf(other).dequeue('email', 1)).map(job => job.id)).toEqual([id])
    } finally {
      await other.stop()
    }
  })

  it('returns a job that ackAndFetch delivers after stopping began', async () => {
    const backend = backendOf(q)
    const ackAndFetch = backend.ackAndFetch!.bind(backend)
    const fetched = gate()
    const deliver = gate()
    backend.ackAndFetch = async (...args) => {
      const result = await ackAndFetch(...args)
      expect(result.nextJob).not.toBeNull()
      fetched.open()
      await deliver.opened
      return result
    }
    q.handle('work', async () => {})
    const queued = await q.enqueueBulk(Array.from({ length: 3 }, (_, i) => ({ name: 'work', payload: i })))
    q.startWorker('work', { batchSize: 1 })
    await fetched.opened

    const stopping = q.stopWorkers()
    deliver.open()
    expect(await stopping).toMatchObject({ finished: 1, returned: 1, stranded: 0 })
    expect(await client.zcard(`${area.keyPrefix}:work:active`)).toBe(0)
    expect((await backend.dequeue('work', 3)).map(job => job.id)).toEqual(queued.slice(1))
  })

  it('does not hand out the next job with an ack while paused', async () => {
    await q.enqueueBulk([{ name: 'work', payload: 1 }, { name: 'work', payload: 2 }])
    const backend = backendOf(q)
    const [job] = await backend.dequeue('work', 1)
    await backend.pauseQueue!('work')
    expect(await backend.ackAndFetch!(job!.id, job!.completionToken, 'work'))
      .toEqual({ ackResult: { alreadyCompleted: false }, nextJob: null })
    expect(await client.llen(`${area.keyPrefix}:work:ready`)).toBe(1)
  })

  it('puts returned jobs back in the order they came out', async () => {
    await q.enqueueBulk(Array.from({ length: 8 }, (_, i) => ({ name: 'work', payload: i, opts: { priority: i < 4 ? i : 0 } })))
    const backend = backendOf(q)
    const first = await backend.dequeue('work', 8)
    expect(first).toHaveLength(8)
    expect(await backend.returnJobs!(first)).toHaveLength(8)
    expect((await backend.dequeue('work', 8)).map(j => j.id)).toEqual(first.map(j => j.id))
  })

  it('runs jobs in the order they arrived after a pause handed them back', async () => {
    const held = gate()
    const release = gate()
    const ran: number[] = []
    let first = true
    q.pipeline('process', async (_ctx, next) => {
      if (first) {
        first = false
        held.open()
        await release.opened
      }
      await next()
    })
    q.handle('work', async ctx => { ran.push(ctx.job.payload as number) })
    await q.enqueueBulk(Array.from({ length: 6 }, (_, i) => ({ name: 'work', payload: i })))
    q.startWorker('work')
    await held.opened

    // One job is in middleware and the rest are fetched ahead; all of them go back
    await q.pause('work')
    release.open()
    expect(ran).toEqual([])
    await q.resume('work')

    await until(() => ran.length === 6, 'every job ran')
    expect(ran).toEqual([0, 1, 2, 3, 4, 5])
  })

  it('stops with several idle workers without leaving a connection open', async () => {
    // Both workers reach the blocking wait together and must share one connection
    q.startWorker('one', { blockTimeout: 60_000 })
    q.startWorker('two', { blockTimeout: 60_000 })
    const name = (backendOf(q) as any).blockingName as string
    const connections = async () => String(await client.client('LIST')).split('\n').filter(line => line.includes(`name=${name} `))
    await until(async () => (await connections()).some(line => line.includes('cmd=brpoplpush')), 'a worker is blocked')
    expect(await connections()).toHaveLength(1)
    await q.stop()
    await until(async () => (await connections()).length === 0, 'the connection is closed')
  })

  it('leaves nothing in the processing list when a pause catches a blocked worker', async () => {
    q.handle('work', async () => { throw new Error('must not run') })
    q.startWorker('work', { blockTimeout: 60_000, pauseCheckInterval: 60_000 })
    await until(async () => String(await client.client('LIST')).includes(`name=${(backendOf(q) as any).blockingName}`), 'the worker connected')
    // Paused by "another process"; the worker's own timer will not notice for a minute
    const other = new Exyron()
    other.use(redis({ url: REDIS_URL!, keyPrefix: area.keyPrefix }))
    await other.start()
    await other.pause('work')
    await other.stop()
    const noticed = gate()
    q.events.on('queue:paused', () => noticed.open())
    const id = await q.enqueue('work', {})
    await noticed.opened
    expect(await client.lrange(`${area.keyPrefix}:work:processing`, 0, -1)).toEqual([])
    const backend = backendOf(q)
    expect(await backend.getJob(id)).toMatchObject({ status: 'pending' })
    await q.stopWorkers()
    await q.resume('work')
    expect((await backend.dequeue('work', 2)).map(job => job.id)).toEqual([id])
  })
})
