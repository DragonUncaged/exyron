import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { Job, JobStatus, NackOpts } from '@exyron/core'
import type { RedisBackendAdapter } from '../src/adapter.js'
import { REDIS_URL, disagreements, makeJob, testArea } from './support.js'

describe.skipIf(!REDIS_URL)('Redis: the indexes agree with the records', () => {
  let area: ReturnType<typeof testArea>
  let backend: RedisBackendAdapter

  beforeEach(async () => {
    area = testArea()
    backend = await area.adapter()
  })

  afterEach(async () => { await area.close() })

  /** Everything stored in the key space, as text. */
  async function snapshot(): Promise<string> {
    const keys = (await area.raw.keys(`${area.prefix}:*`)).sort()
    return JSON.stringify(await Promise.all(keys.map(async key => [key, (await area.raw.dumpBuffer(key))?.toString('hex')])))
  }

  const token = async () => (await backend.dequeue('work', 1))[0]!.completionToken
  const states: Array<[string, JobStatus, (job: Job) => Promise<unknown>]> = [
    ['waiting', 'pending', async () => {}],
    ['parked by a blocking fetch', 'pending', () => area.raw.rpoplpush(`${area.prefix}:work:ready`, `${area.prefix}:work:processing`)],
    ['handed back', 'pending', async () => backend.returnJobs(await backend.dequeue('work', 1))],
    ['waiting for a retry', 'pending', async job => backend.nack(job.id, { delay: 60_000, completionToken: await token() })],
    ['active', 'active', () => backend.dequeue('work', 1)],
    ['dead', 'dead', async job => backend.nack(job.id, { deadLetter: true, completionToken: await token() })],
    ['failed', 'failed', async job => backend.nack(job.id, { requeue: false, completionToken: await token() })],
    ['completed', 'completed', async job => backend.ack(job.id, await token())],
  ]
  const nacks: Array<[string, JobStatus, NackOpts]> = [
    ['put back', 'pending', {}],
    ['put back later', 'pending', { delay: 60_000 }],
    ['dead-lettered', 'dead', { deadLetter: true }],
    ['failed', 'failed', { requeue: false }],
  ]

  for (const priority of [0, 5]) {
    for (const [state, status, reach] of [...states, ['scheduled', 'scheduled', undefined] as const]) {
      if (state.startsWith('parked') && priority !== 0) continue
      const start = async (): Promise<Job> => {
        const job = makeJob({ priority })
        if (reach) {
          await backend.enqueue(job)
          await reach(job)
        } else {
          await backend.scheduleAt(job, new Date(Date.now() + 60_000))
        }
        expect(await backend.getJob(job.id)).toMatchObject({ status })
        expect(await disagreements(area.raw, area.prefix)).toEqual([])
        return job
      }

      it.each(nacks)(`after a job of priority ${priority} that is ${state} is %s`, async (_what, outcome, opts) => {
        const job = await start()
        expect(await backend.nack(job.id, { ...opts, fromStatuses: [status] })).toBe(true)
        expect(await backend.getJob(job.id)).toMatchObject({ status: outcome })
        expect(await disagreements(area.raw, area.prefix)).toEqual([])
      })

      it.each([0, 2, -3])(`after a job of priority ${priority} that is ${state} gets priority %i`, async next => {
        const job = await start()
        const update = { type: 'update', jobId: job.id, updates: { priority: next } } as const
        expect(await backend.atomic([update])).toEqual([true])
        expect(await backend.getJob(job.id)).toMatchObject({ status, priority: next })
        expect(await disagreements(area.raw, area.prefix)).toEqual([])
      })

      it(`and nothing changes when a call is refused for a job of priority ${priority} that is ${state}`, async () => {
        const job = await start()
        await backend.enqueue(makeJob({ queue: 'next' }))
        const before = await snapshot()
        for (const completionToken of ['wrong', '', undefined]) {
          expect(await backend.ack(job.id, completionToken, '1')).toEqual({ alreadyCompleted: true })
          expect(await backend.ackBatch([{ jobId: job.id, completionToken }])).toEqual([{ alreadyCompleted: true }])
          expect((await backend.ackAndFetch(job.id, completionToken, 'next', '1')).ackResult).toEqual({ alreadyCompleted: true })
          for (const [, , opts] of nacks) expect(await backend.nack(job.id, { ...opts, reason: 'no', completionToken })).toBe(false)
        }
        await expect(backend.enqueue(job)).rejects.toMatchObject({ code: 'JOB_EXISTS' })
        await expect(backend.scheduleAt(job, new Date())).rejects.toMatchObject({ code: 'JOB_EXISTS' })
        expect(await snapshot()).toBe(before)
      })
    }
  }

  it('keeps the lease of a claimed job when a call without its token is refused', async () => {
    await backend.enqueue(makeJob())
    const [held] = await backend.dequeue('work', 1)
    await backend.ack(held!.id)
    await backend.nack(held!.id)
    await area.raw.zadd(`${area.prefix}:work:active`, 0, held!.id)
    await (backend as unknown as { confirmHeld(): Promise<void> }).confirmHeld()
    expect(await backend.recoverStaleJobs('work', 60_000)).toEqual([])
    expect(await backend.ack(held!.id, held!.completionToken)).toEqual({ alreadyCompleted: false })
  })

  it('stores the other jobs of a bulk add when one id is taken', async () => {
    const taken = makeJob()
    await backend.enqueue(taken)
    const others = [makeJob(), makeJob({ priority: 3 }), makeJob({ queue: 'other' })]
    await expect(backend.enqueueBulk([others[0]!, taken, others[1]!, others[2]!])).rejects.toMatchObject({ code: 'JOB_EXISTS' })
    for (const job of others) expect(await backend.getJob(job.id)).toMatchObject({ status: 'pending' })
    expect(await disagreements(area.raw, area.prefix)).toEqual([])
  })

  it('lists a queue with the first job that a bulk add stores in it, and not before', async () => {
    const taken = [makeJob(), makeJob()]
    await backend.enqueueBulk(taken)
    const elsewhere = taken.map(job => makeJob({ id: job.id, queue: 'new' }))
    for (let i = 0; i < 2; i++) {
      await expect(backend.enqueueBulk(elsewhere)).rejects.toMatchObject({ code: 'JOB_EXISTS' })
      expect(await backend.listQueues()).toEqual(['work'])
    }

    const stored = [makeJob({ queue: 'new' }), makeJob({ queue: 'new', priority: 2 })]
    await expect(backend.enqueueBulk([...elsewhere, ...stored])).rejects.toMatchObject({ code: 'JOB_EXISTS' })
    expect((await backend.listQueues()).sort()).toEqual(['new', 'work'])
    expect(await backend.countJobs('new')).toMatchObject({ pending: 2 })
    expect(await disagreements(area.raw, area.prefix)).toEqual([])
  })
})
