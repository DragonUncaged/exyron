import net from 'node:net'
import type { Redis } from 'ioredis'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { RedisBackendAdapter } from '../src/adapter.js'
import { REDIS_URL, disagreements, makeJob, testArea } from './support.js'

/** A way to the server that can lose a reply: the command runs, and then the connection drops. */
async function losingProxy() {
  const target = new URL(REDIS_URL!)
  let lose = false
  let cuts = 0
  const sockets = new Set<net.Socket>()
  const proxy = net.createServer(client => {
    const server = net.connect(Number(target.port || 6379), target.hostname)
    const close = () => { client.destroy(); server.destroy() }
    client.on('data', data => server.write(data))
    server.on('data', data => {
      if (!lose) return client.write(data)
      lose = false
      cuts++
      close()
    })
    for (const socket of [client, server]) {
      sockets.add(socket)
      socket.on('error', () => {})
      socket.on('close', () => { sockets.delete(socket); close() })
    }
  })
  await new Promise<void>(resolve => proxy.listen(0, '127.0.0.1', resolve))
  const url = new URL(target)
  url.hostname = '127.0.0.1'
  url.port = String((proxy.address() as net.AddressInfo).port)
  return {
    url: url.toString(),
    loseNextReply: () => { lose = true },
    get cuts() { return cuts },
    close: async () => {
      for (const socket of sockets) socket.destroy()
      await new Promise(resolve => proxy.close(resolve))
    },
  }
}

describe.skipIf(!REDIS_URL)('Redis: a call that is sent again after its reply was lost', () => {
  let area: ReturnType<typeof testArea>
  let proxy: Awaited<ReturnType<typeof losingProxy>>
  let direct: RedisBackendAdapter
  let backend: RedisBackendAdapter

  beforeEach(async () => {
    area = testArea()
    proxy = await losingProxy()
    direct = await area.adapter()
    backend = new RedisBackendAdapter({ url: proxy.url, keyPrefix: area.prefix })
    await backend.connect()
    const { client } = backend as unknown as { client: Redis }
    client.on('error', () => {})
    // Load every script, so that the lost reply is that of the call itself
    await direct.enqueueBulk([makeJob({ queue: 'warm' }), makeJob({ queue: 'warm' })])
    await backend.enqueue(makeJob({ queue: 'warm' }))
    await backend.scheduleAt(makeJob({ queue: 'warm' }), new Date(Date.now() + 60_000))
    const [one, two, three] = await backend.dequeue('warm', 3)
    await backend.ackAndFetch(one!.id, one!.completionToken, 'empty')
    await backend.ack(two!.id, two!.completionToken)
    await backend.nack(three!.id, { completionToken: three!.completionToken })
  })

  afterEach(async () => {
    await backend.disconnect()
    await proxy.close()
    await area.close()
  })

  /** Run a call whose reply is lost, and check that the client did send it twice. */
  async function cut<T>(call: () => Promise<T>): Promise<T> {
    const before = proxy.cuts
    proxy.loseNextReply()
    try {
      return await call()
    } finally {
      expect(proxy.cuts).toBe(before + 1)
    }
  }

  it.each(['different name', 'same identity'])('refuses a duplicate in a resent bulk add (%s)', async kind => {
    const job = makeJob()
    const other = makeJob({ ...job, name: kind === 'different name' ? 'other' : job.name })
    const unique = makeJob()
    await expect(cut(() => backend.enqueueBulk([job, other, unique]))).rejects.toMatchObject({
      code: 'JOB_EXISTS', message: `[JOB_EXISTS] Job "${job.id}" already exists`,
    })
    expect(await direct.getJob(job.id)).toMatchObject({ name: job.name })
    expect(await direct.getJob(unique.id)).toMatchObject({ id: unique.id })

    const first = makeJob()
    const second = makeJob()
    await expect(cut(() => backend.enqueueBulk([first, second]))).resolves.toEqual([first.id, second.id])
    expect(await disagreements(area.raw, area.prefix)).toEqual([])
  })

  const later = () => new Date(Date.now() + 60_000)
  const adds = [
    ['enqueue', job => backend.enqueue(job)],
    ['enqueueBulk', job => backend.enqueueBulk([makeJob(), job, makeJob({ queue: 'other', priority: 2 })])],
    ['scheduleAt', job => backend.scheduleAt(job, later())],
    ['enqueue with a time', job => backend.enqueue({ ...job, runAt: later() })],
    ['enqueueBulk with a time', job => backend.enqueueBulk([makeJob(), { ...job, runAt: later() }, makeJob({ queue: 'other', priority: 2 })])],
  ] as Array<[string, (job: ReturnType<typeof makeJob>) => Promise<unknown>]>

  it.each(adds)('%s is accepted when the record is this very job', async (_way, add) => {
    const job = makeJob()
    await cut(() => add(job))
    expect(await direct.getJob(job.id)).toMatchObject({ id: job.id, queue: 'work' })
    expect(await disagreements(area.raw, area.prefix)).toEqual([])
  })

  it.each(adds)('%s stays refused when the id is that of another job, although the connection dropped', async (_way, add) => {
    const job = makeJob()
    for (const other of [{ name: 'other' }, { queue: 'elsewhere' }, { createdAt: new Date(job.createdAt.getTime() - 1) }]) {
      const taken = makeJob({ ...job, ...other, id: `${job.id}-${Object.keys(other)[0]}` })
      await direct.enqueue(taken)
      const before = await direct.getJob(taken.id)
      await expect(cut(() => add({ ...job, id: taken.id }))).rejects.toMatchObject({ code: 'JOB_EXISTS' })
      expect(await direct.getJob(taken.id)).toEqual(before)
    }
  })

  it.each(adds)('%s stays refused without a cut, even for the same job, and reads no record', async (_way, add) => {
    const job = makeJob()
    await direct.enqueue(job)
    const { client } = backend as unknown as { client: Redis }
    client.hmget = () => { throw new Error('read a record') }
    await expect(add(job)).rejects.toMatchObject({ code: 'JOB_EXISTS' })
  })

  async function claim(count = 1) {
    for (let i = 0; i < count; i++) await direct.enqueue(makeJob())
    return (await backend.dequeue('work', 1))[0]!
  }
  const completions = [
    ['ack', async (id, token) => backend.ack(id, token)],
    ['ackAndFetch', async (id, token) => (await backend.ackAndFetch(id, token, 'work')).ackResult],
    ['ackBatch', async (id, token) => (await backend.ackBatch([{ jobId: id, completionToken: token }]))[0]!],
  ] as Array<[string, (id: string, token: string) => Promise<{ alreadyCompleted: boolean }>]>

  it.each(completions)('%s is accepted when the job is completed under its token, and announced once', async (_way, complete) => {
    const held = await claim()
    expect(await cut(() => complete(held.id, held.completionToken))).toEqual({ alreadyCompleted: false })
    expect(await direct.getJob(held.id)).toMatchObject({ status: 'completed' })
    expect(await area.raw.xlen(`${area.prefix}:work:events:stream`)).toBe(1)
  })

  it.each(completions)('%s stays refused without a cut, and with a cut if the claim was lost', async (_way, complete) => {
    const held = await claim()
    expect(await complete(held.id, held.completionToken)).toEqual({ alreadyCompleted: false })
    expect(await complete(held.id, held.completionToken)).toEqual({ alreadyCompleted: true })
    const lost = await claim()
    await direct.nack(lost.id, { deadLetter: true, fromStatuses: ['active'] })
    expect(await cut(() => complete(lost.id, lost.completionToken))).toEqual({ alreadyCompleted: true })
    expect(await cut(() => complete(held.id, 'wrong'))).toEqual({ alreadyCompleted: true })
  })

  it('leaves the next job of a lost ackAndFetch reply to recovery, which hands it back', async () => {
    const held = await claim(2)
    const outcome = await cut(() => backend.ackAndFetch(held.id, held.completionToken, 'work'))
    expect(outcome).toEqual({ ackResult: { alreadyCompleted: false }, nextJob: null })
    expect(await direct.dequeue('work', 1)).toEqual([])
    const [recovered] = await direct.recoverStaleJobs('work', 0)
    expect(recovered).toBeDefined()
    expect((await direct.dequeue('work', 1))[0]!.id).toBe(recovered)
    expect(await disagreements(area.raw, area.prefix)).toEqual([])
  })

  const failures = [
    ['a retry', { requeue: true, reason: 'no' }, 'pending'],
    ['a retry without a reason', {}, 'pending'],
    ['a delayed retry', { delay: 60_000, reason: 'no' }, 'pending'],
    ['a dead letter', { deadLetter: true, reason: 'no' }, 'dead'],
    ['a failure', { requeue: false }, 'failed'],
  ] as const

  it.each(failures)('nack with %s is accepted when the record shows it, and applied once', async (_what, opts, status) => {
    const held = await claim()
    expect(await cut(() => backend.nack(held.id, { ...opts, completionToken: held.completionToken }))).toBe(true)
    expect(await direct.getJob(held.id)).toMatchObject({ status, attempt: status === 'pending' ? 2 : 1 })
    expect(await disagreements(area.raw, area.prefix)).toEqual([])
  })

  it.each(failures)('nack with %s stays refused without a cut, and with a cut if the record shows something else', async (_what, opts) => {
    const held = await claim()
    const nack = () => backend.nack(held.id, { ...opts, completionToken: held.completionToken })
    expect(await nack()).toBe(true)
    expect(await nack()).toBe(false)
    const lost = await claim()
    await direct.ack(lost.id, lost.completionToken)
    expect(await cut(() => backend.nack(lost.id, { ...opts, completionToken: lost.completionToken }))).toBe(false)
  })

  it.each([
    ['replayed', 'pending', {}],
    ['put back for later', 'pending', { delay: 60_000 }],
    ['purged', 'failed', { requeue: false }],
    ['buried again', 'dead', { deadLetter: true }],
  ] as const)('a late call under the token of a job that was then %s by its status stays refused', async (_what, status, opts) => {
    const now = Date.now()
    const clock = vi.spyOn(Date, 'now').mockReturnValue(now) // so that a repeated delay gives the same due time
    try {
      const held = await claim()
      const { completionToken } = held
      expect(await backend.nack(held.id, { deadLetter: true, completionToken })).toBe(true)
      expect(await direct.nack(held.id, { ...opts, fromStatuses: ['dead'] })).toBe(true)
      expect(await area.raw.hget(`${area.prefix}:job:${held.id}`, 'completion_token')).toBe('')

      const before = await direct.getJob(held.id)
      expect(before).toMatchObject({ status })
      expect(await cut(() => backend.nack(held.id, { ...opts, completionToken }))).toBe(false)
      expect(await cut(() => backend.ack(held.id, completionToken))).toEqual({ alreadyCompleted: true })
      expect(await direct.getJob(held.id)).toEqual(before)
    } finally {
      clock.mockRestore()
    }
  })

  it('nack is accepted although another worker has the retry by now', async () => {
    const { client } = backend as unknown as { client: Redis & { nackJob: (...args: string[]) => Promise<number> } }
    const held = await claim()
    const nackJob = client.nackJob.bind(client)
    // The first arrival is applied and another worker claims the retry. Only then the call arrives again
    client.nackJob = async (...args) => {
      expect(await nackJob(...args)).toBe(1)
      expect((await direct.dequeue('work', 1))[0]!.id).toBe(held.id)
      await cut(() => client.ping())
      return nackJob(...args)
    }
    expect(await backend.nack(held.id, { completionToken: held.completionToken })).toBe(true)
    expect(await direct.getJob(held.id)).toMatchObject({ status: 'active', attempt: 2 })
  })

  it('a retry that names a state counts one attempt, although the job is in that state again', async () => {
    const held = await claim()
    expect(await cut(() => backend.nack(held.id, { fromStatuses: ['active', 'pending'] }))).toBe(true)
    expect(await direct.getJob(held.id)).toMatchObject({ status: 'pending', attempt: 2 })
    expect(await disagreements(area.raw, area.prefix)).toEqual([])
  })

  it('a second call with the same delay and reason in the same millisecond is not taken for the first', async () => {
    const clock = vi.spyOn(Date, 'now').mockReturnValue(Date.now())
    try {
      const held = await claim()
      const nack = () => backend.nack(held.id, { delay: 60_000, reason: 'no', completionToken: held.completionToken })
      expect(await nack()).toBe(true)
      expect(await cut(nack)).toBe(false)
      expect(await direct.getJob(held.id)).toMatchObject({ status: 'pending', attempt: 2 })
    } finally {
      clock.mockRestore()
    }
  })

  it('a retry under the token keeps it', async () => {
    const held = await claim()
    await backend.nack(held.id, { completionToken: held.completionToken })
    expect(await area.raw.hget(`${area.prefix}:job:${held.id}`, 'completion_token')).toBe(held.completionToken)
  })
})
