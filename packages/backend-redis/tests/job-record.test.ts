import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { Exyron } from '../../core/src/index.js'
import { redis } from '../src/index.js'
import type { RedisBackendAdapter } from '../src/adapter.js'
import { REDIS_URL, makeJob, monitorCommands, sleep, testArea } from './support.js'

describe.skipIf(!REDIS_URL)('Redis: what is recorded about a job can be read back', () => {
  let area: ReturnType<typeof testArea>
  let adapter: RedisBackendAdapter

  beforeEach(async () => {
    area = testArea()
    adapter = await area.adapter()
  })

  afterEach(async () => {
    await area.close()
  })

  const result = { sent: true, to: ['a@example.com'], attempts: 2, nested: { empty: {}, none: [] } }

  it('the result passed to ack', async () => {
    const job = makeJob()
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue('work', 1)

    await adapter.ack(held!.id, held!.completionToken, JSON.stringify(result))

    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'completed', result })
    expect((await adapter.listJobs({ queue: 'work' })).data[0]!.result).toEqual(result)
  })

  it('the result passed to ackAndFetch', async () => {
    const job = makeJob()
    await adapter.enqueueBulk([job, makeJob()])
    const [held] = await adapter.dequeue('work', 1)

    const { nextJob } = await adapter.ackAndFetch(held!.id, held!.completionToken, 'work', JSON.stringify(result))

    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'completed', result })
    expect(nextJob!.result).toBeUndefined()
  })

  it.each(['job', 'lock'])('refuses ackAndFetch into %s and keeps confirming the claim', async queue => {
    const job = makeJob()
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue(job.queue, 1)
    const active = `${area.prefix}:${job.queue}:active`
    await area.raw.zadd(active, 1, job.id)

    await expect(adapter.ackAndFetch(job.id, held!.completionToken, queue)).rejects.toMatchObject({
      code: 'INVALID_QUEUE', message: expect.stringContaining(`keys in Redis would be those of a ${queue}`),
    })
    await (adapter as unknown as { confirmHeld(): Promise<void> }).confirmHeld()
    expect(Number(await area.raw.zscore(active, job.id))).toBeGreaterThan(1)
    expect(await adapter.getJob(job.id)).toMatchObject({ status: 'active' })
  })

  it.each(['payload', 'id'])('dead-letters a Redis claim with a broken %s under its index id', async field => {
    const job = makeJob()
    const next = makeJob()
    await adapter.enqueueBulk([job, next])
    const key = `${area.prefix}:job:${job.id}`
    if (field === 'payload') {
      await area.raw.hdel(key, 'payload')
      expect(await adapter.getJob(job.id)).toMatchObject({ payload: null })
    } else {
      await area.raw.hset(key, 'id', 'unexpected')
      expect(await adapter.getJob(job.id)).toMatchObject({ id: 'unexpected' })
    }

    expect(await adapter.dequeue(job.queue, 2)).toEqual([expect.objectContaining({ id: next.id })])
    expect(await area.raw.zscore(`${area.prefix}:${job.queue}:active`, job.id)).toBeNull()
    expect(await area.raw.zrange(`${area.prefix}:${job.queue}:dead`, 0, -1)).toEqual([job.id])
    expect(await adapter.getJob(job.id)).toMatchObject({
      status: 'dead', error: { message: expect.stringContaining(field) },
    })
  })

  it('acknowledges and fetches a default-priority job without redundant active or ready operations', async () => {
    const current = makeJob()
    const waiting = makeJob()
    await adapter.enqueueBulk([current, waiting])
    const [held] = await adapter.dequeue('work', 1)
    const monitor = await monitorCommands(area.raw)
    try {
      const calls: string[][] = []
      const marker = `${area.prefix}:monitor-end`
      const drained = new Promise<void>(resolve => {
        monitor.on('monitor', (_time, args: string[]) => {
          if (args[1] === marker) resolve()
          if (args[1]?.startsWith(`${area.prefix}:`)) calls.push(args)
        })
      })
      const { nextJob } = await adapter.ackAndFetch(held!.id, held!.completionToken, 'work', JSON.stringify(result))
      expect(nextJob).toMatchObject({ id: waiting.id, status: 'active' })
      expect(await adapter.getJob(current.id)).toMatchObject({ status: 'completed', result })
      await area.raw.get(marker)
      await drained

      const commands = (key: string) => calls.filter(args => args[1] === key).map(args => args[0]!.toUpperCase())
      expect(commands(`${area.prefix}:work:active`).sort()).toEqual(['ZADD', 'ZREM'])
      expect(commands(`${area.prefix}:work:ready`)).toEqual(['RPOP'])
      expect(commands(`${area.prefix}:work:priority`)).toEqual(['ZRANGE'])
      expect(commands(`${area.prefix}:job:${current.id}`).filter(command => command === 'HSET')).toHaveLength(1)
    } finally {
      monitor.disconnect()
    }
  })

  it('puts a fetched candidate back if recording the acknowledgement fails', async () => {
    const current = makeJob()
    const waiting = makeJob()
    await adapter.enqueueBulk([current, waiting])
    const [held] = await adapter.dequeue('work', 1)
    const stream = `${area.prefix}:work:events:stream`
    await area.raw.set(stream, 'wrong type')

    await expect(adapter.ackAndFetch(held!.id, held!.completionToken, 'work')).rejects.toThrow('WRONGTYPE')
    expect(await adapter.getJob(current.id)).toMatchObject({ status: 'active' })
    await area.raw.del(stream)
    expect((await adapter.ackAndFetch(held!.id, held!.completionToken, 'work')).nextJob?.id).toBe(waiting.id)
  })

  it('checks the fetch queue pause when acknowledging across queues', async () => {
    const current = makeJob({ queue: 'source' })
    const waiting = makeJob({ queue: 'destination' })
    await adapter.enqueueBulk([current, waiting])
    const [held] = await adapter.dequeue('source', 1)
    await adapter.pauseQueue('destination')

    const outcome = await adapter.ackAndFetch(current.id, held!.completionToken, 'destination')
    expect(outcome).toEqual({ ackResult: { alreadyCompleted: false }, nextJob: null })
    expect(await adapter.getJob(current.id)).toMatchObject({ status: 'completed' })
    expect(await area.raw.zcard(`${area.prefix}:source:active`)).toBe(0)

    await adapter.resumeQueue('destination')
    expect((await adapter.dequeue('destination', 1)).map(job => job.id)).toEqual([waiting.id])
  })

  it('the time a delayed retry was moved to', async () => {
    const job = makeJob()
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue('work', 1)
    await adapter.nack(job.id, { delay: 60_000, completionToken: held!.completionToken })
    const before = Date.now()

    await adapter.nack(job.id, { delay: 3_600_000, fromStatuses: ['pending'] })

    const moved = (await adapter.getJob(job.id))!.runAt!
    expect(moved.getTime()).toBeGreaterThanOrEqual(before + 3_600_000)
    expect((await adapter.listJobs({ queue: 'work' })).data[0]!.runAt).toEqual(moved)
    expect(await adapter.pollScheduled(new Date(), 10)).toEqual([])
    expect((await area.raw.zrange(`${area.prefix}:scheduled`, 0, -1, 'WITHSCORES'))[1]).toBe(String(moved.getTime()))
  })

  it.each(['ack', 'ackAndFetch'] as const)('the result of a completion once, in the job and in no event (%s)', async how => {
    await adapter.enqueue(makeJob())
    const [held] = await adapter.dequeue('work', 1)
    const listener = area.raw.duplicate()
    const messages: string[] = []
    listener.on('message', (_channel, message) => messages.push(message))
    await listener.subscribe(`${area.prefix}:work:events`)
    try {
      const outcome = [held!.id, held!.completionToken] as const
      if (how === 'ack') await adapter.ack(...outcome, JSON.stringify(result))
      else await adapter.ackAndFetch(...outcome, 'work', JSON.stringify(result))
      await listener.ping()
    } finally {
      listener.disconnect()
    }

    expect(await area.raw.hget(`${area.prefix}:job:${held!.id}`, 'result')).toBe(JSON.stringify(result))
    const [[streamId, fields]] = await area.raw.xrange(`${area.prefix}:work:events:stream`, '-', '+') as [[string, string[]]]
    expect(fields).toEqual(['event', 'completed', 'jobId', held!.id])
    expect(messages.map(message => JSON.parse(message))).toEqual([{ event: 'completed', jobId: held!.id, ts: expect.any(String), streamId }])
  })

  it.each([
    ['dead', { deadLetter: true, reason: 'gave up' }],
    ['failed', { requeue: false, reason: 'gave up' }],
  ] as const)('the reason a job is %s', async (status, opts) => {
    const job = makeJob()
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue('work', 1)

    await adapter.nack(job.id, { ...opts, completionToken: held!.completionToken })

    expect(await adapter.getJob(job.id)).toMatchObject({ status, error: { message: 'gave up' } })
    expect((await adapter.listJobs({ queue: 'work', status })).data[0]!.error!.message).toBe('gave up')
  })

  it('replays and purges dead jobs through the kernel without a claim token', async () => {
    const replay = makeJob()
    const purge = makeJob()
    await adapter.enqueueBulk([replay, purge])
    for (const held of await adapter.dequeue('work', 2)) {
      await adapter.nack(held.id, { deadLetter: true, completionToken: held.completionToken })
    }

    const queue = new Exyron()
    queue.use(redis({ url: REDIS_URL!, keyPrefix: area.prefix }))
    await queue.start()
    try {
      await queue.deadLetter.replay(replay.id)
      expect(await adapter.getJob(replay.id)).toMatchObject({ status: 'pending', attempt: 2 })
      expect(await queue.deadLetter.purge({ queue: 'work' })).toBe(1)
      expect(await adapter.getJob(purge.id)).toMatchObject({ status: 'failed' })
      expect((await adapter.dequeue('work', 2)).map(job => job.id)).toEqual([replay.id])
    } finally {
      await queue.stop()
    }
  })

  it('the time a retry waits until, and no time once it retries at once', async () => {
    const job = makeJob()
    await adapter.enqueue(job)
    const [first] = await adapter.dequeue('work', 1)

    const before = Date.now()
    await adapter.nack(job.id, { requeue: true, delay: 150, reason: 'try again later', completionToken: first!.completionToken })
    const after = Date.now()

    const waiting = await adapter.getJob(job.id)
    expect(waiting).toMatchObject({ status: 'pending', attempt: 2, error: { message: 'try again later' } })
    expect(waiting!.runAt!.getTime()).toBeGreaterThanOrEqual(before + 150)
    expect(waiting!.runAt!.getTime()).toBeLessThanOrEqual(after + 150)

    await sleep(160)
    expect(await adapter.pollScheduled(new Date(), 10)).toHaveLength(1)
    const [second] = await adapter.dequeue('work', 1)
    await adapter.nack(job.id, { requeue: true, reason: 'try again now', completionToken: second!.completionToken })
    const immediate = await adapter.getJob(job.id)
    expect(immediate).toMatchObject({ error: { message: 'try again now' } })
    expect(immediate!.runAt).toBeUndefined()
  })

  it('the result, error and meta written by an update', async () => {
    const job = makeJob({ meta: { source: 'test' } })
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue('work', 1)
    const error = { message: 'half done', retryable: true }

    await adapter.atomic([{
      type: 'update',
      jobId: job.id,
      updates: { result, error, meta: { source: 'test', progress: 50, tags: [] } },
      completionToken: held!.completionToken,
    }])

    expect(await adapter.getJob(job.id)).toMatchObject({
      status: 'active',
      result,
      error,
      meta: { source: 'test', progress: 50, tags: [] },
    })
  })
})
