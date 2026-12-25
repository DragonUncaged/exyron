import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { Exyron } from '@exyron/core'
import { redis } from '../src/index.js'
import { SCRIPTS } from '../src/scripts.js'
import { REDIS_URL, arrivals, makeJob, monitorCommands, testArea } from './support.js'

describe.skipIf(!REDIS_URL)('Redis: dead-letter replay', () => {
  let area: ReturnType<typeof testArea>

  beforeEach(() => { area = testArea() })
  afterEach(async () => { await area.close() })

  it.each(['', 'wrong-token'])('refuses a supplied invalid completion token (%j) in the script', async token => {
    const backend = await area.adapter()
    const job = makeJob()
    await backend.enqueue(job)
    const [held] = await backend.dequeue(job.queue, 1)
    expect(held?.status).toBe('active')
    const before = await backend.getJob(job.id)

    await expect(area.raw.eval(
      SCRIPTS.nackJob, 2, `${area.prefix}:job:${job.id}`, `${area.prefix}:`,
      job.id, 'requeue', '', '0', String(Date.now()), '', token,
    )).resolves.toBe(0)
    expect(await backend.getJob(job.id)).toEqual(before)
    await expect(backend.nack(job.id, { completionToken: token })).resolves.toBe(false)
    expect(await backend.getJob(job.id)).toEqual(before)
  })

  it('applies the status guard without a completion token', async () => {
    const backend = await area.adapter()
    const job = makeJob()
    await backend.enqueue(job)
    const [held] = await backend.dequeue(job.queue, 1)

    await expect(backend.nack(job.id, { fromStatuses: ['dead'] })).resolves.toBe(false)
    expect(await backend.getJob(job.id)).toMatchObject({ status: 'active' })
    await backend.nack(job.id, { deadLetter: true, completionToken: held!.completionToken })
    await expect(backend.nack(job.id, { fromStatuses: ['dead'] })).resolves.toBe(true)
    expect(await backend.getJob(job.id)).toMatchObject({ status: 'pending' })
  })

  it.each([['work:ready', 0], ['scheduled', 60_000]] as const)(
    'keeps the job in the dead set when %s has the wrong type',
    async (destination, delay) => {
      const backend = await area.adapter()
      const job = makeJob()
      await backend.enqueue(job)
      const [held] = await backend.dequeue(job.queue, 1)
      await backend.nack(job.id, { deadLetter: true, completionToken: held!.completionToken })
      const deadKey = `${area.prefix}:work:dead`
      const score = await area.raw.zscore(deadKey, job.id)
      const seq = await area.raw.get(`${area.prefix}:work:seq`)
      const before = await backend.getJob(job.id)
      await area.raw.set(`${area.prefix}:${destination}`, 'wrong type')

      await expect(backend.nack(job.id, { fromStatuses: ['dead'], delay })).rejects.toThrow(/WRONGTYPE/)
      expect(score).not.toBeNull()
      expect(await area.raw.zscore(deadKey, job.id)).toBe(score)
      expect(await area.raw.get(`${area.prefix}:work:seq`)).toBe(seq)
      expect(await backend.getJob(job.id)).toEqual(before)
    },
  )

  it('replays 5000 dead jobs using one scan of the job keys', async () => {
    const q = new Exyron()
    q.use(redis({ url: REDIS_URL!, keyPrefix: area.prefix }))
    const backend = await area.adapter()
    await backend.enqueueBulk(arrivals(5000))
    const held = await backend.dequeue('work', 5000)
    await Promise.all(held.map(job => backend.nack(job.id, { deadLetter: true, completionToken: job.completionToken })))
    await q.start()
    try {
      const monitor = await monitorCommands(area.raw)
      try {
        let scans = 0
        monitor.on('monitor', (_time, args: string[]) => {
          if (args[0]?.toLowerCase() === 'scan' && args[1] === '0' && args.includes(`${area.prefix}:job:*`)) scans++
        })
        expect(await q.deadLetter.replayAll({ queue: 'work' })).toBe(5000)
        expect(scans).toBe(1)
      } finally {
        monitor.disconnect()
      }
    } finally {
      await q.stop({ timeout: 0 })
    }
  }, 60_000)
})
