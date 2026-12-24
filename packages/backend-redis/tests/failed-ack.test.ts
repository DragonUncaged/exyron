import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { RedisBackendAdapter } from '../src/adapter.js'
import { REDIS_URL, makeJob, testArea } from './support.js'

describe.skipIf(!REDIS_URL)('Redis: an acknowledgement that fails changes nothing', () => {
  let area: ReturnType<typeof testArea>
  let adapter: RedisBackendAdapter

  beforeEach(async () => {
    area = testArea()
    adapter = await area.adapter()
  })

  afterEach(async () => {
    await area.close()
  })

  const acknowledge = (how: 'ack' | 'ackAndFetch', id: string, token: string): Promise<unknown> =>
    how === 'ack' ? adapter.ack(id, token) : adapter.ackAndFetch(id, token, 'work')

  it.each(['ack', 'ackAndFetch'] as const)('%s keeps the earlier completion events when the job cannot leave the active set', async how => {
    const job = makeJob()
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue('work', 1)
    const stream = `${area.prefix}:work:events:stream`
    const earlier = area.raw.pipeline()
    for (let i = 0; i < 700; i++) earlier.xadd(stream, '*', 'event', 'completed', 'jobId', `earlier-${i}`, 'result', '')
    await earlier.exec()
    const [oldest] = await area.raw.xrange(stream, '-', '+', 'COUNT', 1)
    const active = `${area.prefix}:work:active`
    await area.raw.del(active)
    await area.raw.set(active, 'wrong type')

    await expect(acknowledge(how, held!.id, held!.completionToken)).rejects.toThrow('WRONGTYPE')

    expect(await area.raw.xlen(stream)).toBe(700)
    expect((await area.raw.xrange(stream, '-', '+', 'COUNT', 1))[0]).toEqual(oldest)
    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'active' })
  })

  it.each(['ack', 'ackAndFetch'] as const)('%s keeps the job held when its completion event cannot be recorded', async how => {
    const job = makeJob()
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue('work', 1)
    const stream = `${area.prefix}:work:events:stream`
    await area.raw.set(stream, 'wrong type')

    await expect(acknowledge(how, held!.id, held!.completionToken)).rejects.toThrow('WRONGTYPE')

    expect(await area.raw.zscore(`${area.prefix}:work:active`, job.id)).not.toBeNull()
    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'active' })
    await area.raw.del(stream)
    expect(await adapter.ack(held!.id, held!.completionToken)).toEqual({ alreadyCompleted: false })
    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'completed' })
  })
})
