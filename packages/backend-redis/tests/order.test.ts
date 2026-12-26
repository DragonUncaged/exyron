import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Redis } from 'ioredis'
import type { DequeuedJob } from '@exyron/core'
import type { RedisBackendAdapter } from '../src/adapter.js'
import { REDIS_URL, arrivals, ids, makeJob, monitorCommands, testArea } from './support.js'

describe.skipIf(!REDIS_URL)('Redis: jobs of one priority leave in the order they arrived', () => {
  let area: ReturnType<typeof testArea>
  let adapter: RedisBackendAdapter

  beforeEach(async () => {
    area = testArea()
    adapter = await area.adapter()
  })

  afterEach(async () => {
    await area.close()
  })

  describe.each([0, 5])('priority %i', priority => {
    it('after enqueueing them one by one', async () => {
      const jobs = arrivals(5, { priority })
      for (const job of jobs) await adapter.enqueue(job)

      expect(ids(await adapter.dequeue('work', 5))).toEqual(ids(jobs))
    })

    it('after enqueueing them in bulk', async () => {
      const jobs = arrivals(6, { priority })
      await adapter.enqueueBulk(jobs)

      expect(ids(await adapter.dequeue('work', 6))).toEqual(ids(jobs))
    })

    it('after enqueueing due timed and untimed jobs in the same batch', async () => {
      const jobs = arrivals(4, { priority })
      const [seconds] = await area.raw.time()
      const due = new Date(Number(seconds) * 1000 - 1000)
      jobs[0]!.runAt = due
      jobs[2]!.runAt = due

      await adapter.enqueueBulk(jobs)

      expect(ids(await adapter.dequeue('work', jobs.length))).toEqual(ids(jobs))
    })

    it('when fetched one at a time', async () => {
      const jobs = arrivals(4, { priority })
      await adapter.enqueueBulk(jobs)

      const fetched: DequeuedJob[] = []
      for (let i = 0; i < 4; i++) fetched.push(...await adapter.batchDequeue('work', 1))
      expect(ids(fetched)).toEqual(ids(jobs))
    })

    it('when each acknowledgement fetches the next one', async () => {
      const jobs = arrivals(4, { priority })
      await adapter.enqueueBulk(jobs)

      const fetched = await adapter.dequeue('work', 1)
      for (let i = 0; i < 3; i++) {
        const held = fetched.at(-1)!
        const { nextJob } = await adapter.ackAndFetch(held.id, held.completionToken, 'work')
        fetched.push(nextJob!)
      }
      expect(ids(fetched)).toEqual(ids(jobs))
    })

    it('with requeued jobs behind the ones already waiting, in the order they were requeued', async () => {
      const jobs = arrivals(4, { priority })
      await adapter.enqueueBulk(jobs)
      const [first, second] = await adapter.dequeue('work', 2)
      const waiting = ids(jobs).filter(id => id !== first!.id && id !== second!.id)

      await adapter.nack(second!.id, { requeue: true, completionToken: second!.completionToken })
      await adapter.nack(first!.id, { requeue: true, completionToken: first!.completionToken })

      expect(ids(await adapter.dequeue('work', 4))).toEqual([...waiting, second!.id, first!.id])
    })

    it('queues a job once when an immediate retry is replayed', async () => {
      const [retry, waiting] = arrivals(2, { priority })
      await adapter.enqueueBulk([retry!, waiting!])
      const [held] = await adapter.dequeue('work', 1)
      expect(held!.id).toBe(retry!.id)

      const retryOpts = { requeue: true, completionToken: held!.completionToken }
      await adapter.nack(retry!.id, retryOpts)
      const replay = await area.adapter()
      await replay.nack(retry!.id, retryOpts)
      expect(await replay.getJob(retry!.id)).toMatchObject({ status: 'pending', attempt: 2 })

      expect(ids(await replay.dequeue('work', 4))).toEqual([waiting!.id, retry!.id])
    })

    it('ignores a replay of the old NACK after another worker claims the retry', async () => {
      const [job] = arrivals(1, { priority })
      await adapter.enqueue(job!)
      const [first] = await adapter.dequeue('work', 1)
      const opts = { requeue: true, completionToken: first!.completionToken }
      await adapter.nack(job!.id, opts)

      const other = await area.adapter()
      const [second] = await other.dequeue('work', 1)
      expect(second!.id).toBe(job!.id)
      expect(second!.completionToken).not.toBe(first!.completionToken)
      await adapter.nack(job!.id, opts)

      expect(await other.getJob(job!.id)).toMatchObject({ status: 'active', attempt: 2 })
      expect(await area.raw.zscore(`${area.prefix}:work:active`, job!.id)).not.toBeNull()
      expect(await adapter.dequeue('work', 1)).toEqual([])
      expect(await other.ack(job!.id, second!.completionToken)).toEqual({ alreadyCompleted: false })
    })

    it('with delayed jobs behind the ones already waiting, in the order they fell due', async () => {
      const [waiting, ...delayed] = arrivals(5, { priority })
      await adapter.enqueue(waiting!)
      const longAgo = Date.now() - 60_000
      for (const [i, job] of delayed.entries()) await adapter.scheduleAt(job, new Date(longAgo + i * 1000))

      expect(ids(await adapter.pollScheduled(new Date(), 10))).toEqual(ids(delayed))
      expect(ids(await adapter.dequeue('work', 5))).toEqual(ids([waiting!, ...delayed]))
    })

    it('preserves arrival order across separate hand-backs during a pause', async () => {
      const jobs = arrivals(4, { priority })
      await adapter.enqueueBulk(jobs)
      const [current, buffered] = await adapter.dequeue('work', 2)
      const { nextJob } = await adapter.ackAndFetch(current!.id, current!.completionToken, 'work')

      await adapter.pauseQueue('work')
      expect(await adapter.returnJobs([buffered!])).toEqual([buffered!.id])
      expect(await adapter.returnJobs([nextJob!])).toEqual([nextJob!.id])
      expect(await adapter.dequeue('work', 3)).toEqual([])
      await adapter.resumeQueue('work')

      expect(ids(await adapter.dequeue('work', 3))).toEqual(ids(jobs.slice(1)))
    })

    it('breaks scheduled ties by insertion order across promotion batches', async () => {
      const jobs = arrivals(5, { priority })
      const due = new Date(Date.now() - 1000)
      await adapter.enqueueBulk(jobs.slice(2))
      const held = await adapter.dequeue('work', 3)

      await adapter.scheduleAt(jobs[0]!, due)
      await adapter.scheduleAt(jobs[1]!, due)
      for (const job of held) await adapter.nack(job.id, { delay: 1000, completionToken: job.completionToken })
      const scheduled = `${area.prefix}:scheduled`
      for (const member of await area.raw.zrange(scheduled, 0, -1)) await area.raw.zadd(scheduled, due.getTime(), member)

      expect(ids(await adapter.pollScheduled(new Date(), 3))).toEqual(ids(jobs.slice(0, 3)))
      expect(ids(await adapter.pollScheduled(new Date(), 3))).toEqual(ids(jobs.slice(3)))
      expect(ids(await adapter.dequeue('work', 5))).toEqual(ids(jobs))
    })

    it('with jobs that were handed back ahead of newer ones', async () => {
      const jobs = arrivals(5, { priority })
      const late = jobs.pop()!
      await adapter.enqueueBulk(jobs)
      const held = await adapter.dequeue('work', 3)
      await adapter.enqueue(late)

      expect(await adapter.returnJobs(held)).toHaveLength(3)

      expect(ids(await adapter.dequeue('work', 5))).toEqual(ids([...jobs, late]))
    })
  })

  it('keeps the position of a returned job that changed to priority zero', async () => {
    const [older, changed, newer] = arrivals(3)
    changed!.priority = 5
    await adapter.enqueueBulk([older!, changed!, newer!])
    const [held] = await adapter.dequeue('work', 1)
    expect(held!.id).toBe(changed!.id)
    await adapter.atomic([{
      type: 'update',
      jobId: held!.id,
      completionToken: held!.completionToken,
      updates: { priority: 0 },
    }])

    await adapter.pauseQueue('work')
    expect(await adapter.returnJobs([held!])).toEqual([held!.id])
    await adapter.resumeQueue('work')

    expect(ids(await adapter.dequeue('work', 3))).toEqual([older!.id, changed!.id, newer!.id])
  })

  it('rejects a single enqueue when Redis fails to allocate an arrival', async () => {
    const job = makeJob()
    await area.raw.set(`${area.prefix}:work:seq`, 'invalid counter')

    await expect(adapter.enqueue(job)).rejects.toThrow(`Failed to enqueue job "${job.id}"`)
    expect(await adapter.getJob(job.id)).toBeNull()
    expect((await adapter.listJobs({ queue: 'work' })).data).toEqual([])
  })

  it('identifies the failing job in a partially successful bulk enqueue', async () => {
    const good = makeJob()
    const bad = makeJob({ queue: 'broken' })
    await area.raw.set(`${area.prefix}:broken:seq`, 'invalid counter')

    await expect(adapter.enqueueBulk([good, bad])).rejects.toThrow(`Failed to enqueue job "${bad.id}"`)
    expect(ids(await adapter.dequeue('work', 2))).toEqual([good.id])
    expect(await adapter.dequeue('broken', 2)).toEqual([])
    expect(await adapter.getJob(bad.id)).toBeNull()
  })

  it('does not create a scheduled record when Redis rejects the arrival counter', async () => {
    const job = makeJob()
    await area.raw.set(`${area.prefix}:scheduled-seq`, 'invalid counter')

    await expect(adapter.scheduleAt(job, new Date())).rejects.toThrow()
    expect(await adapter.getJob(job.id)).toBeNull()
    expect(await adapter.pollScheduled(new Date(), 1)).toEqual([])
  })

  it('claims returned jobs by arrival even when the batch is passed in reverse', async () => {
    const jobs = arrivals(5)
    await adapter.enqueueBulk(jobs)
    const held = await adapter.dequeue('work', 4)
    expect(await adapter.returnJobs(held.reverse())).toHaveLength(4)
    expect(ids(await adapter.dequeue('work', 5))).toEqual(ids(jobs))
  })

  it('uses one Redis script per queue for a batch and preserves queue order', async () => {
    const first = arrivals(20)
    const second = arrivals(20, { queue: 'other', priority: 5 })
    const jobs = first.flatMap((job, i) => [job, second[i]!])
    const client = (adapter as unknown as { client: Redis }).client
    const command = vi.spyOn(client, 'sendCommand')
    try {
      expect(await adapter.enqueueBulk(jobs)).toEqual(ids(jobs))
      const scripts = command.mock.calls.filter(([call]) => call.name === 'eval' || call.name === 'evalsha')
      expect(scripts).toHaveLength(2)
      expect(scripts[1]?.[0].name).toBe('evalsha')
    } finally {
      command.mockRestore()
    }
    expect(ids(await adapter.dequeue('work', 20))).toEqual(ids(first))
    expect(ids(await adapter.dequeue('other', 20))).toEqual(ids(second))
  })

  it('keeps exact arrival order across chunks past the safe integer range', async () => {
    await area.raw.set(`${area.prefix}:work:seq`, '9007199999999990')
    const jobs = arrivals(530, { priority: 5 })
    await adapter.enqueueBulk(jobs)
    expect(ids(await adapter.dequeue('work', 530))).toEqual(ids(jobs))
  })

  it('probes the empty priority set once and reads each default-priority hash once per batch', async () => {
    const jobs = arrivals(5)
    await adapter.enqueueBulk(jobs)
    const monitor = await monitorCommands(area.raw)
    try {
      const reads: string[][] = []
      const marker = `${area.prefix}:monitor-end`
      const drained = new Promise<void>(resolve => {
        monitor.on('monitor', (_time, args: string[]) => {
          if (args[1] === marker) resolve()
          if (args[1]?.startsWith(`${area.prefix}:`)) reads.push(args)
        })
      })
      expect(ids(await adapter.dequeue('work', 5))).toEqual(ids(jobs))
      await area.raw.get(marker)
      await drained

      const priorityKey = `${area.prefix}:work:priority`
      expect(reads.filter(([command, key]) => key === priorityKey && command.toLowerCase() === 'zrange')).toHaveLength(1)
      for (const job of jobs) {
        const hashKey = `${area.prefix}:job:${job.id}`
        const hashReads = reads.filter(([command, key]) => key === hashKey && /^h(?:m?get|getall)$/i.test(command!))
        expect(hashReads).toHaveLength(1)
      }
    } finally {
      monitor.disconnect()
    }
  })

  it('from the blocking fetch', async () => {
    const jobs = arrivals(3)
    await adapter.enqueueBulk(jobs)

    const fetched: DequeuedJob[] = []
    for (let i = 0; i < 3; i++) fetched.push(...await adapter.blockingDequeue('work', 1000))
    expect(ids(fetched)).toEqual(ids(jobs))
  })

  it('whatever their creation times say', async () => {
    const [first, second] = arrivals(2, { priority: 5 })
    second!.createdAt = new Date(first!.createdAt.getTime() - 60_000)
    await adapter.enqueue(first!)
    await adapter.enqueue(second!)

    expect(ids(await adapter.dequeue('work', 2))).toEqual(ids([first!, second!]))
  })

  it('stores priority as a score and arrival as the tie-breaker in Redis', async () => {
    const jobs = arrivals(2, { priority: 5 })
    await adapter.enqueueBulk(jobs)

    const scores = await area.raw.zrange(`${area.prefix}:work:priority`, 0, -1, 'WITHSCORES')
    expect(scores).toEqual([
      `0000000000000000001:${jobs[0]!.id}`, '-5',
      `0000000000000000002:${jobs[1]!.id}`, '-5',
    ])
  })

  it.each([1000, 2 ** 31 - 1, -(2 ** 31)])('keeps FIFO at priority %s', async priority => {
    const jobs = arrivals(6, { priority })
    await adapter.enqueueBulk(jobs)
    expect(ids(await adapter.dequeue('work', 6))).toEqual(ids(jobs))
  })

  it('orders nearby priorities separately from arrival', async () => {
    const [first, second] = arrivals(2, { priority: 2 ** 31 - 2 })
    second!.priority += 1
    await adapter.enqueueBulk([first!, second!])

    const fetched = await adapter.dequeue('work', 2)
    expect(ids(fetched)).toEqual(ids([second!, first!]))
    expect(fetched.map(job => job.priority)).toEqual([second!.priority, first!.priority])
  })

  it('claims priority jobs already waiting before blocking', async () => {
    const jobs = arrivals(2, { priority: 5 })
    await adapter.enqueueBulk(jobs)

    const fetched: DequeuedJob[] = []
    for (let i = 0; i < jobs.length; i++) fetched.push(...await adapter.blockingDequeue('work', 1000))
    expect(ids(fetched)).toEqual(ids(jobs))
  })

  it('claims priority jobs that arrived during an otherwise empty blocking wait', async () => {
    const claim = adapter.blockingDequeue('work', 1000)
    await area.waitForBlocking(adapter)
    const [job] = arrivals(1, { priority: 5 })
    await adapter.enqueue(job!)

    expect(ids(await claim)).toEqual([job!.id])
  })

  it('claims an earlier returned job when a new arrival wakes a blocked fetch', async () => {
    const jobs = arrivals(2)
    await adapter.enqueue(jobs[0]!)
    const held = await adapter.dequeue('work', 1)
    const blocking = await area.adapter()
    const claim = blocking.blockingDequeue('work', 2000)
    await area.waitForBlocking(blocking)

    await adapter.returnJobs(held)
    await adapter.enqueue(jobs[1]!)

    expect(ids(await claim)).toEqual([jobs[0]!.id])
    expect(ids(await adapter.dequeue('work', 2))).toEqual([jobs[1]!.id])
  })

  it('still puts a higher priority first', async () => {
    const [low, high, normal] = arrivals(3)
    low!.priority = 1
    high!.priority = 9
    const [negative] = arrivals(1, { priority: -3 })
    await adapter.enqueueBulk([negative!, normal!, low!, high!])

    expect(ids(await adapter.dequeue('work', 4))).toEqual(ids([high!, low!, normal!, negative!]))
  })
})
