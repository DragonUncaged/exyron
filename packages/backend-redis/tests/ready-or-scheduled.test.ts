import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { RedisBackendAdapter } from '../src/adapter.js'
import { REDIS_URL, ids, makeJob, testArea } from './support.js'

describe.skipIf(!REDIS_URL)('Redis: a job waits to run now or to run later, never both', () => {
  let area: ReturnType<typeof testArea>
  let adapter: RedisBackendAdapter

  beforeEach(async () => {
    area = testArea()
    adapter = await area.adapter()
  })

  afterEach(async () => {
    await area.close()
  })

  /** Let the time of every delayed job come, and promote what is due. */
  const promoteAll = async () => {
    const scheduled = `${area.prefix}:scheduled`
    for (const member of await area.raw.zrange(scheduled, 0, -1)) await area.raw.zadd(scheduled, 1, member)
    return adapter.pollScheduled(new Date(), 10)
  }

  /** Promote everything, then fetch until the queue is empty. */
  const handedOut = async (): Promise<string[]> => {
    await promoteAll()
    return [...ids(await adapter.dequeue('work', 5)), ...ids(await adapter.dequeue('work', 5))]
  }

  describe.each([0, 5])('priority %i', priority => {
    it('hands out once a delayed retry that was retried again at once', async () => {
      const job = makeJob({ priority })
      await adapter.enqueue(job)
      const [held] = await adapter.dequeue('work', 1)
      await adapter.nack(job.id, { delay: 60_000, completionToken: held!.completionToken })

      expect(await adapter.nack(job.id, { fromStatuses: ['pending'] })).toBe(true)

      expect(await promoteAll()).toEqual([])
      expect(ids(await adapter.dequeue('work', 5))).toEqual([job.id])
      expect(await adapter.dequeue('work', 5)).toEqual([])
    })

    it('holds a waiting job back when it is retried with a delay', async () => {
      const job = makeJob({ priority })
      await adapter.enqueue(job)

      expect(await adapter.nack(job.id, { delay: 60_000, fromStatuses: ['pending'] })).toBe(true)

      expect(await adapter.dequeue('work', 5)).toEqual([])
      expect(await handedOut()).toEqual([job.id])
    })

    it('hands out once a waiting job that was to be scheduled as well', async () => {
      const job = makeJob({ priority })
      await adapter.enqueue(job)

      await expect(adapter.scheduleAt(job, new Date(Date.now() + 60_000))).rejects.toMatchObject({ code: 'JOB_EXISTS' })

      expect(await handedOut()).toEqual([job.id])
    })

    it.each(['enqueue', 'enqueueBulk'] as const)('hands out once a scheduled job that %s adds again and a retry makes ready', async how => {
      const job = makeJob({ priority })
      await adapter.scheduleAt(job, new Date(Date.now() + 60_000))

      const again = how === 'enqueue' ? adapter.enqueue(job) : adapter.enqueueBulk([job])
      await expect(again).rejects.toMatchObject({ code: 'JOB_EXISTS' })
      expect(await adapter.dequeue('work', 5)).toEqual([])
      expect(await adapter.nack(job.id, { fromStatuses: ['scheduled'] })).toBe(true)

      expect(await promoteAll()).toEqual([])
      expect(ids(await adapter.dequeue('work', 5))).toEqual([job.id])
      expect(await adapter.dequeue('work', 5)).toEqual([])
    })
  })
})
