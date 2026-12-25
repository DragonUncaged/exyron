import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { RedisBackendAdapter } from '../src/adapter.js'
import { REDIS_URL, arrivals, ids, makeJob, sleep, testArea } from './support.js'

function intercept(
  adapter: RedisBackendAdapter,
  command: 'ackJob' | 'activateJob',
  act: (run: () => Promise<unknown>) => Promise<unknown>,
): () => void {
  const client = (adapter as unknown as { client: Record<typeof command, (...args: unknown[]) => Promise<unknown>> }).client
  const original = client[command]
  client[command] = (...args) => act(() => original.apply(client, args))
  return () => { client[command] = original }
}

describe.skipIf(!REDIS_URL)('Redis: recovering the jobs of a worker that is gone', () => {
  let area: ReturnType<typeof testArea>
  let adapter: RedisBackendAdapter

  beforeEach(async () => {
    // The adapter vouches for the jobs it holds on an interval timer; the tests fire it by hand
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
    area = testArea()
    adapter = await area.adapter()
  })

  afterEach(async () => {
    vi.useRealTimers()
    await area.close()
  })

  /** Let every connected adapter vouch for its jobs, as it does by itself over time. */
  async function vouch(): Promise<void> {
    vi.advanceTimersByTime(60_000)
    await sleep(100)
  }

  it('leaves a job alone while its worker is alive, however long it runs', async () => {
    const job = makeJob()
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue('work', 1)
    const other = await area.adapter()

    await sleep(600)
    await vouch()

    expect(await other.recoverStaleJobs('work', 500)).toEqual([])
    expect(await other.dequeue('work', 1)).toEqual([])
    expect(await adapter.ack(held!.id, held!.completionToken)).toEqual({ alreadyCompleted: false })
  })

  it('puts the jobs of a worker that is gone back at the front, and its late answers are refused', async () => {
    const jobs = arrivals(3)
    await adapter.enqueueBulk(jobs)
    const held = await adapter.dequeue('work', 2)
    const other = await area.adapter()

    await adapter.disconnect()
    await sleep(600)
    await vouch()

    expect((await other.recoverStaleJobs('work', 500)).sort()).toEqual(ids(held).sort())
    expect(await other.getJob(held[0]!.id)).toMatchObject({ status: 'pending', attempt: 1 })
    const late = await area.adapter()
    expect(await late.ack(held[0]!.id, held[0]!.completionToken)).toEqual({ alreadyCompleted: true })
    const again = ids(await other.dequeue('work', 3))
    expect(again.slice(0, 2).sort()).toEqual(ids(held).sort())
    expect(again[2]).toBe(jobs[2]!.id)
  })

  it('stops vouching for a job whose outcome it could not store', async () => {
    const job = makeJob()
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue('work', 1)
    const restore = intercept(adapter, 'ackJob', async () => { throw new Error('connection lost') })
    await expect(adapter.ack(held!.id, held!.completionToken)).rejects.toThrow('connection lost')
    restore()

    await sleep(600)
    await vouch()

    expect(await adapter.recoverStaleJobs('work', 500)).toEqual([job.id])
  })

  it('does not vouch for a job that someone else holds by now', async () => {
    const job = makeJob()
    await adapter.enqueue(job)
    await adapter.dequeue('work', 1)
    const other = await area.adapter()
    expect(await other.recoverStaleJobs('work', 0)).toEqual([job.id])
    expect(ids(await other.dequeue('work', 1))).toEqual([job.id])

    await other.disconnect()
    await sleep(600)
    await vouch()

    expect(await adapter.recoverStaleJobs('work', 500)).toEqual([job.id])
  })

  it('recovers a job left in the processing list by a worker that died after the blocking pop', async () => {
    const jobs = arrivals(2)
    await adapter.enqueueBulk(jobs)
    // What Redis holds when a worker dies between its BRPOPLPUSH and the activation
    expect(await area.raw.rpoplpush(`${area.prefix}:work:ready`, `${area.prefix}:work:processing`)).toBe(jobs[0]!.id)

    expect(await adapter.recoverStaleJobs('work', 60_000)).toEqual([jobs[0]!.id])

    expect(await area.raw.llen(`${area.prefix}:work:processing`)).toBe(0)
    expect(ids(await adapter.dequeue('work', 2))).toEqual(ids(jobs))
  })

  it.each([
    [0, 'work:seq'],
    [1000, 'scheduled-seq'],
  ] as const)('recovers an active job after a retry with delay %i fails', async (delay, key) => {
    const job = makeJob()
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue('work', 1)
    await area.raw.set(`${area.prefix}:${key}`, 'invalid counter')

    await expect(adapter.nack(job.id, { delay, completionToken: held!.completionToken })).rejects.toThrow()
    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'active', attempt: 1 })
    expect(await adapter.recoverStaleJobs('work', 0)).toEqual([job.id])
    expect(ids(await adapter.dequeue('work', 1))).toEqual([job.id])
  })

  it('recovers healthy jobs behind an unreadable parked job and retries it after repair', async () => {
    const [expired, valid, broken] = arrivals(3)
    await adapter.enqueueBulk([expired!, valid!, broken!])
    expect(ids(await adapter.dequeue('work', 1))).toEqual([expired!.id])
    await area.raw.zadd(`${area.prefix}:work:active`, 0, expired!.id)
    const ready = `${area.prefix}:work:ready`
    const processing = `${area.prefix}:work:processing`
    await area.raw.rpoplpush(ready, processing)
    await area.raw.rpoplpush(ready, processing)
    const hashKey = `${area.prefix}:job:${broken!.id}`
    const hash = await area.raw.hgetall(hashKey)
    await area.raw.set(hashKey, 'wrong type')

    expect(await adapter.recoverStaleJobs('work', 60_000)).toEqual([valid!.id, expired!.id])
    expect(await area.raw.lrange(processing, 0, -1)).toEqual([broken!.id])
    expect(await area.raw.get(hashKey)).toBe('wrong type')
    const held = await adapter.dequeue('work', 2)
    expect(ids(held)).toEqual([expired!.id, valid!.id])

    await area.raw.del(hashKey)
    await area.raw.hset(hashKey, hash)
    expect(await adapter.recoverStaleJobs('work', 60_000)).toEqual([broken!.id])
    expect(ids(await adapter.dequeue('work', 3))).toEqual([broken!.id])
    for (const job of held) {
      expect(await adapter.ack(job.id, job.completionToken)).toEqual({ alreadyCompleted: false })
    }
  })

  it('keeps a waiting job queued if Redis rejects the claim', async () => {
    const job = makeJob()
    await adapter.enqueue(job)
    const active = `${area.prefix}:work:active`
    await area.raw.set(active, 'wrong type')

    await expect(adapter.dequeue('work', 1)).rejects.toThrow('WRONGTYPE')
    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'pending' })
    await area.raw.del(active)
    expect(ids(await adapter.dequeue('work', 1))).toEqual([job.id])
  })

  it('keeps the active job when its completion cannot be recorded', async () => {
    const job = makeJob()
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue('work', 1)
    const stream = `${area.prefix}:work:events:stream`
    await area.raw.set(stream, 'wrong type')

    await expect(adapter.ack(job.id, held!.completionToken)).rejects.toThrow('WRONGTYPE')
    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'active' })
    expect(await adapter.recoverStaleJobs('work', 0)).toEqual([job.id])
  })

  it('keeps the active job when a counted hand-back cannot record the attempt', async () => {
    const job = makeJob()
    await adapter.enqueue(job)
    const held = await adapter.dequeue('work', 1)
    await area.raw.hset(`${area.prefix}:job:${job.id}`, 'attempt', 'invalid')

    await expect(adapter.returnJobs(held, { countAttempt: true })).rejects.toThrow()
    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'active' })
    expect(await adapter.dequeue('work', 1)).toEqual([])
    expect(await adapter.recoverStaleJobs('work', 0)).toEqual([job.id])
  })

  it('recovers a job whose activation failed after the blocking pop', async () => {
    const job = makeJob()
    const restore = intercept(adapter, 'activateJob', async () => { throw new Error('connection lost') })
    const claim = adapter.blockingDequeue('work', 2000)
    const rejected = expect(claim).rejects.toThrow('connection lost')
    await area.waitForBlocking(adapter)
    await adapter.enqueue(job)
    await rejected
    restore()
    expect(await adapter.dequeue('work', 1)).toEqual([])

    expect(await adapter.recoverStaleJobs('work', 60_000)).toEqual([job.id])

    expect(ids(await adapter.dequeue('work', 1))).toEqual([job.id])
  })

  it('recovers a job after Redis rejects a command inside activation', async () => {
    const job = makeJob()
    const activeKey = `${area.prefix}:work:active`
    const restore = intercept(adapter, 'activateJob', async run => {
      await area.raw.set(activeKey, 'wrong Redis type')
      return run()
    })
    const claim = adapter.blockingDequeue('work', 2000)
    const rejected = expect(claim).rejects.toThrow('WRONGTYPE')
    await area.waitForBlocking(adapter)
    await adapter.enqueue(job)
    await rejected
    restore()
    await area.raw.del(activeKey)

    expect(await adapter.recoverStaleJobs('work', 60_000)).toEqual([job.id])
    expect(ids(await adapter.dequeue('work', 2))).toEqual([job.id])
  })

  it('hands a job out once when recovery and its activation cross', async () => {
    const job = makeJob()
    const other = await area.adapter()
    const restore = intercept(adapter, 'activateJob', async run => {
      expect(await other.recoverStaleJobs('work', 60_000)).toEqual([job.id])
      return run()
    })

    const claim = adapter.blockingDequeue('work', 2000)
    await area.waitForBlocking(adapter)
    await adapter.enqueue(job)
    expect(await claim).toEqual([])
    restore()

    expect(await area.raw.llen(`${area.prefix}:work:processing`)).toBe(0)
    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'pending' })
    expect(ids(await other.dequeue('work', 2))).toEqual([job.id])
  })
})
