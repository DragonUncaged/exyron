import { randomUUID } from 'node:crypto'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { gate } from '../../core/tests/support/lifecycle-suite.js'
import type { RedisBackendAdapter } from '../src/adapter.js'
import { SCRIPTS } from '../src/scripts.js'
import { REDIS_URL, disagreements, ids, makeJob, sleep, testArea } from './support.js'

describe.skipIf(!REDIS_URL)('Redis: what a blocking wait cannot see', () => {
  let area: ReturnType<typeof testArea>
  let adapter: RedisBackendAdapter
  let other: RedisBackendAdapter

  beforeEach(async () => {
    area = testArea()
    adapter = await area.adapter()
    other = await area.adapter()
  })

  afterEach(async () => { await area.close() })

  const names = ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h']

  /** Add a job once every queue waits, and measure how long its queue takes to hand it out. */
  async function wake(add: (queue: string) => Promise<string>, queue: string): Promise<number> {
    const abort = new AbortController()
    const waits = names.map(name => adapter.blockingDequeue(name, 10_000, abort.signal))
    await area.waitForBlocking(adapter)
    const id = await add(queue)
    const added = Date.now()
    expect(ids(await waits[names.indexOf(queue)]!)).toEqual([id])
    const took = Date.now() - added
    abort.abort()
    const rest = await Promise.all(waits)
    expect(rest.flat()).toHaveLength(1)
    expect(await disagreements(area.raw, area.prefix)).toEqual([])
    return took
  }

  it.each(['a', 'h'])('wakes the wait of queue %s, first or last in line, for a job with a priority', async queue => {
    expect(await wake(name => other.enqueue(makeJob({ queue: name, priority: 5 })), queue)).toBeLessThan(2000)
  })

  it('wakes the last wait in line for a job without a priority', async () => {
    expect(await wake(name => other.enqueue(makeJob({ queue: name })), 'h')).toBeLessThan(2000)
  })

  it.each([0, 5])('wakes the last wait in line once a delayed job is due, with priority %i', async priority => {
    const took = await wake(name => other.scheduleAt(makeJob({ queue: name, priority }), new Date(Date.now() + 700)), 'h')
    expect(took).toBeGreaterThanOrEqual(690)
    expect(took).toBeLessThan(2700)
  })

  it('looks about once a second for all queues together, and not at all when none waits', async () => {
    const { client } = adapter as unknown as { client: { lookForJobs: (...args: string[]) => Promise<unknown> } }
    const look = client.lookForJobs.bind(client)
    let looks = 0
    client.lookForJobs = (...args) => { looks++; return look(...args) }
    const abort = new AbortController()
    const waits = names.map(name => adapter.blockingDequeue(name, 10_000, abort.signal))
    await sleep(3000)
    expect(looks).toBeGreaterThanOrEqual(2)
    expect(looks).toBeLessThanOrEqual(4)
    abort.abort()
    await Promise.all(waits)
    looks = 0
    await sleep(1500)
    expect(looks).toBe(0)
  })

  it('keeps one look in flight when a pause check has a slow answer', async () => {
    const { client } = adapter as unknown as { client: { lookForJobs: (...args: string[]) => Promise<unknown> } }
    const look = client.lookForJobs.bind(client)
    const first = gate()
    const pauseLook = gate()
    const release = gate()
    let inFlight = 0
    let peak = 0
    client.lookForJobs = async (...args) => {
      inFlight++
      peak = Math.max(peak, inFlight)
      try {
        const result = await look(...args)
        if (args[6] === 'work') {
          pauseLook.open()
          await release.opened
        } else {
          first.open()
        }
        return result
      } finally {
        inFlight--
      }
    }
    const abort = new AbortController()
    const wait = adapter.blockingDequeue('work', 5000, abort.signal)
    let paused: Promise<boolean> | undefined
    try {
      await first.opened
      await sleep(600)
      paused = adapter.isQueuePaused('work')
      await pauseLook.opened
      await sleep(1100)
      expect(peak).toBe(1)
    } finally {
      release.open()
      abort.abort()
      await Promise.all([wait, paused])
    }
  })

  it.each([0, 5])('wakes priority %i within 1.5 seconds behind 1,000 due jobs for another queue', async priority => {
    const waiting = adapter.blockingDequeue('work', 5000)
    await area.waitForBlocking(adapter)
    const runAt = new Date(Date.now() + 300)
    const backlog = Array.from({ length: 1000 }, () => makeJob({ queue: 'other', runAt }))
    const job = makeJob({ priority, runAt })
    await other.enqueueBulk([...backlog, job])
    const claimed = await waiting
    const late = Date.now() - runAt.getTime()
    expect(ids(claimed)).toEqual([job.id])
    expect(late).toBeGreaterThanOrEqual(0)
    expect(late).toBeLessThan(1500)
  }, 10_000)

  it('checks the first and last of 5,000 queues in one look', async () => {
    const queues = Array.from({ length: 5000 }, (_, i) => `queue-${i}`)
    await other.enqueue(makeJob({ queue: queues[0]! }))
    await other.enqueue(makeJob({ queue: queues[4999]!, priority: 5 }))

    const prefix = `${area.prefix}:`
    const found = await area.raw.eval(SCRIPTS.lookForJobs, 4,
      `${prefix}scheduled`, `${prefix}job:`, prefix, `${prefix}paused`,
      String(Date.now()), '100', '', ...queues)
    expect(found).toEqual([0, 0, queues[0], queues[4999]])
  })

  it('reports zero removals and still sees ready work when promotion errors', async () => {
    const broken = makeJob({ queue: 'broken' })
    await other.scheduleAt(broken, new Date())
    await other.enqueue(makeJob({ queue: 'work' }))
    const prefix = `${area.prefix}:`
    await area.raw.set(`${prefix}job:${broken.id}`, 'not a job hash')

    const found = await area.raw.eval(SCRIPTS.lookForJobs, 4,
      `${prefix}scheduled`, `${prefix}job:`, prefix, `${prefix}paused`,
      String(Date.now()), '100', '', 'work')
    expect(found).toEqual([0, 0, 'work'])
  })

  it.each(['list', 'unblock'])('limits later waits after Redis refuses CLIENT %s', async command => {
    const user = `limited-${randomUUID()}`
    const password = randomUUID()
    await area.raw.call('ACL', 'SETUSER', user, 'on', `>${password}`, `~${area.prefix}:*`, '+@all', `-client|${command}`)
    try {
      const url = new URL(REDIS_URL!)
      url.username = user
      url.password = password
      const limited = await area.adapter(url.toString())
      const abort = new AbortController()
      const first = limited.blockingDequeue('work', 1000, abort.signal)
      await area.waitForBlocking(limited)
      abort.abort()
      expect(await first).toEqual([])

      const waiting = limited.blockingDequeue('work', 5000)
      await area.waitForBlocking(limited)
      const job = makeJob({ priority: 5 })
      const addedAt = Date.now()
      await other.enqueue(job)
      expect(ids(await waiting)).toEqual([job.id])
      expect(Date.now() - addedAt).toBeLessThan(1500)
    } finally {
      await area.raw.call('ACL', 'DELUSER', user)
    }
  }, 10_000)

  it('registers a queue on the first accepted delayed add after a duplicate is refused', async () => {
    const existing = makeJob()
    await other.enqueue(existing)
    const runAt = new Date(Date.now() + 60_000)
    await expect(adapter.enqueueBulk([{ ...existing, queue: 'late', runAt }])).rejects.toMatchObject({ code: 'JOB_EXISTS' })
    expect(await adapter.listQueues()).toEqual(['work'])

    const fresh = makeJob({ queue: 'late', runAt })
    expect(await adapter.enqueue(fresh)).toBe(fresh.id)
    expect((await adapter.listQueues()).sort()).toEqual(['late', 'work'])
  })

  it('stores a bulk add of ready and delayed jobs, and refuses an id that is taken by either', async () => {
    const later = new Date(Date.now() + 60_000)
    const jobs = [makeJob(), makeJob({ runAt: later }), makeJob({ priority: 5 }), makeJob({ runAt: later, status: 'scheduled', queue: 'late' })]
    expect(await adapter.enqueueBulk(jobs)).toEqual(ids(jobs))
    expect(await disagreements(area.raw, area.prefix)).toEqual([])
    expect((await adapter.listQueues()).sort()).toEqual(['late', 'work'])
    for (const job of jobs) {
      await expect(adapter.enqueueBulk([job])).rejects.toMatchObject({ code: 'JOB_EXISTS' })
      await expect(adapter.enqueueBulk([{ ...job, runAt: later }])).rejects.toMatchObject({ code: 'JOB_EXISTS' })
    }
    expect(ids(await adapter.dequeue('work', 5))).toEqual([jobs[2]!.id, jobs[0]!.id])
  })
})
