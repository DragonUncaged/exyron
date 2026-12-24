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

  const afterItsDueTime = (): Date => new Date(Date.now() + 3_600_000)

  /** Promote what is due, then fetch until the queue is empty. */
  const handedOut = async (): Promise<string[]> => {
    await adapter.pollScheduled(afterItsDueTime(), 10)
    return [...ids(await adapter.dequeue('work', 5)), ...ids(await adapter.dequeue('work', 5))]
  }

  describe.each([0, 5])('priority %i', priority => {
    it('hands out once a delayed retry that was retried again at once', async () => {
      const job = makeJob({ priority })
      await adapter.enqueue(job)
      await adapter.dequeue('work', 1)
      await adapter.nack(job.id, { delay: 60_000 })

      await adapter.nack(job.id)

      expect(await adapter.pollScheduled(afterItsDueTime(), 10)).toEqual([])
      expect(ids(await adapter.dequeue('work', 5))).toEqual([job.id])
      expect(await adapter.dequeue('work', 5)).toEqual([])
    })

    it('holds a waiting job back when it is retried with a delay', async () => {
      const job = makeJob({ priority })
      await adapter.enqueue(job)

      await adapter.nack(job.id, { delay: 60_000 })

      expect(await adapter.dequeue('work', 5)).toEqual([])
      expect(await handedOut()).toEqual([job.id])
    })

    it('holds a waiting job back when it is scheduled for later', async () => {
      const job = makeJob({ priority })
      await adapter.enqueue(job)

      await adapter.scheduleAt(job, new Date(Date.now() + 60_000))

      expect(await adapter.dequeue('work', 5)).toEqual([])
      expect(await handedOut()).toEqual([job.id])
    })

    it.each(['enqueue', 'enqueueBulk'] as const)('hands out once a scheduled job that %s made ready', async how => {
      const job = makeJob({ priority })
      await adapter.scheduleAt(job, new Date(Date.now() + 60_000))

      if (how === 'enqueue') await adapter.enqueue(job)
      else await adapter.enqueueBulk([job])

      expect(await adapter.pollScheduled(afterItsDueTime(), 10)).toEqual([])
      expect(ids(await adapter.dequeue('work', 5))).toEqual([job.id])
      expect(await adapter.dequeue('work', 5)).toEqual([])
    })
  })
})
