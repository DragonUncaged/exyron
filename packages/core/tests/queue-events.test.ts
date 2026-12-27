import { randomUUID } from 'node:crypto'
import net from 'node:net'
import { Redis } from 'ioredis'
import { describe, it, expect, afterAll, afterEach, vi } from 'vitest'
import { Exyron } from '../src/kernel.js'
import { QueueEvents } from '../src/queue-events.js'
import { redis } from '../../backend-redis/src/index.js'
import type { QueueEventData } from '../src/queue-events.js'
import type { BackendAdapter } from '../src/types.js'
import { until } from './support/lifecycle-suite.js'

// These tests run only against a server named explicitly in REDIS_URL.
const REDIS_URL = process.env['REDIS_URL']
const REDIS = REDIS_URL ?? ''

function sleep(ms: number): Promise<void> {
  return new Promise(r => setTimeout(r, ms))
}

/**
 * Start a fixture. If that fails, close its Redis connections at once: the graceful
 * stop in the teardown would wait on commands that ioredis queues while it reconnects.
 */
async function start(fixture: Exyron | QueueEvents): Promise<void> {
  try {
    await fixture.start()
  } catch (err) {
    const owner = (fixture instanceof QueueEvents ? fixture : fixture.getExposed('backend')) as
      Record<string, { disconnect?: () => void } | null> | undefined
    for (const connection of ['client', 'subClient', 'cmdClient']) owner?.[connection]?.disconnect?.()
    throw err
  }
}

/** A way to the server whose connections can be cut, and then stay away until it is opened again. */
async function cuttable() {
  const target = new URL(REDIS)
  const { hostname, port } = target
  const sockets = new Set<net.Socket>()
  let open = true
  const proxy = net.createServer(client => {
    if (!open) return client.destroy()
    const server = net.connect(Number(port || 6379), hostname)
    client.pipe(server).pipe(client)
    for (const socket of [client, server]) {
      sockets.add(socket)
      socket.on('error', () => {})
      socket.on('close', () => { sockets.delete(socket); client.destroy(); server.destroy() })
    }
  })
  await new Promise<void>(resolve => proxy.listen(0, '127.0.0.1', resolve))
  target.hostname = '127.0.0.1'
  target.port = String((proxy.address() as net.AddressInfo).port)
  const cut = () => { open = false; for (const socket of sockets) socket.destroy() }
  return { url: target.toString(), cut, restore: () => { open = true }, close: async () => { cut(); proxy.close() } }
}

// ─── Tests ──────────────────────────────────────────────────────────────────

describe.skipIf(!REDIS_URL)('QueueEvents (cross-process)', () => {
  const prefix = `exyron-queue-events-test-${randomUUID()}`
  const redisOptions = { url: REDIS, keyPrefix: prefix }
  const eventOptions = { url: REDIS, prefix }
  // Gives up on a command after one reconnect, so the final clean-up cannot hang on a dead server
  const client = new Redis(REDIS, { lazyConnect: true, maxRetriesPerRequest: 1 })
  const cleanups: Array<() => Promise<void>> = []

  afterEach(async () => {
    for (const fn of cleanups.reverse()) {
      await fn().catch(() => {})
    }
    cleanups.length = 0
  })

  afterAll(async () => {
    try {
      let cursor = '0'
      do {
        const [nextCursor, keys] = await client.scan(cursor, 'MATCH', `${prefix}:*`)
        if (keys.length > 0) await client.del(...keys)
        cursor = nextCursor
      } while (cursor !== '0')
    } finally {
      client.disconnect()
    }
  })

  it('receives completed event from a different Exyron instance', async () => {
    // Instance A: enqueuer
    const enqueuer = new Exyron()
    enqueuer.use(redis(redisOptions))
    cleanups.push(() => enqueuer.stop())
    await start(enqueuer)

    // Instance B: worker
    const worker = new Exyron()
    worker.use(redis(redisOptions))
    worker.handle('cross-complete', async () => ({ result: 42 }))
    cleanups.push(() => worker.stop())
    await start(worker)

    // QueueEvents: subscriber (could be on Server C)
    const events = new QueueEvents({ ...eventOptions, queue: 'cross-complete' })
    cleanups.push(() => events.stop())
    await start(events)

    let received: QueueEventData | null = null
    events.on('completed', (data) => { received = data })

    // Enqueue from instance A
    await enqueuer.enqueue('cross-complete', { x: 1 })

    // Process on instance B
    await worker.processNext('cross-complete')

    // Wait for event delivery via Pub/Sub
    await sleep(200)

    expect(received).not.toBeNull()
    expect(received!.event).toBe('completed')
    expect(received!.jobId).toBeTruthy()
  })

  it('receives failed event when job goes to dead letter', async () => {
    const q = new Exyron()
    q.use(redis(redisOptions))
    q.handle('cross-fail', async () => { throw new Error('boom') })
    cleanups.push(() => q.stop())
    await start(q)

    const events = new QueueEvents({ ...eventOptions, queue: 'cross-fail' })
    cleanups.push(() => events.stop())
    await start(events)

    let received: QueueEventData | null = null
    events.on('failed', (data) => { received = data })

    await q.enqueue('cross-fail', {}, { maxRetries: 1 })
    await q.processNext('cross-fail')

    await sleep(200)

    expect(received).not.toBeNull()
    expect(received!.event).toBe('failed')
    expect(received!.jobId).toBeTruthy()
    expect(received!.error).toBeTruthy()
  })

  it('wildcard listener receives all event types', async () => {
    const q = new Exyron()
    q.use(redis(redisOptions))
    q.handle('cross-wildcard', async () => ({ ok: true }))
    cleanups.push(() => q.stop())
    await start(q)

    const events = new QueueEvents({ ...eventOptions, queue: 'cross-wildcard' })
    cleanups.push(() => events.stop())
    await start(events)

    const received: QueueEventData[] = []
    events.on('*', (data) => { received.push(data) })

    await q.enqueue('cross-wildcard', {})
    await q.processNext('cross-wildcard')

    await sleep(200)

    expect(received.length).toBeGreaterThanOrEqual(1)
    expect(received.some(d => d.event === 'completed')).toBe(true)
  })

  it('waitUntilFinished resolves with job result', async () => {
    const q = new Exyron()
    q.use(redis(redisOptions))
    q.handle('wait-test', async () => ({ answer: 42 }))
    cleanups.push(() => q.stop())
    await start(q)

    const events = new QueueEvents({ ...eventOptions, queue: 'wait-test' })
    cleanups.push(() => events.stop())
    await start(events)

    const jobId = await q.enqueue('wait-test', {})

    // Start waiting BEFORE processing
    const resultPromise = events.waitUntilFinished(jobId, 5000)

    // Process (after a short delay to ensure listener is set up)
    await sleep(50)
    await q.processNext('wait-test')

    const result = await resultPromise
    expect(result).toBeTruthy()
  })

  it('waitUntilFinished rejects on failure', async () => {
    const q = new Exyron()
    q.use(redis(redisOptions))
    q.handle('wait-fail', async () => { throw new Error('boom') })
    cleanups.push(() => q.stop())
    await start(q)

    const events = new QueueEvents({ ...eventOptions, queue: 'wait-fail' })
    cleanups.push(() => events.stop())
    await start(events)

    const jobId = await q.enqueue('wait-fail', {}, { maxRetries: 1 })

    await Promise.all([
      expect(events.waitUntilFinished(jobId, 5000)).rejects.toThrow('boom'),
      q.processNext('wait-fail'),
    ])
  })

  it('waitUntilFinished rejects with a text also if the store was given no reason', async () => {
    const q = new Exyron()
    q.use(redis(redisOptions))
    cleanups.push(() => q.stop())
    await start(q)

    const events = new QueueEvents({ ...eventOptions, queue: 'wait-no-reason' })
    cleanups.push(() => events.stop())
    await start(events)

    // As crash recovery does it with `dead-letter`
    const store = q.getExposed('backend') as BackendAdapter
    await q.enqueue('wait-no-reason', {})
    const [job] = await store.dequeue('wait-no-reason', 1)
    await Promise.all([
      expect(events.waitUntilFinished(job!.id, 5000)).rejects.toThrow(/^Job failed$/),
      sleep(50).then(() => store.nack(job!.id, { deadLetter: true, completionToken: job!.completionToken })),
    ])
  })

  it('waitUntilFinished times out', async () => {
    const events = new QueueEvents({ ...eventOptions, queue: 'timeout-test' })
    cleanups.push(() => events.stop())
    await start(events)

    await expect(events.waitUntilFinished('nonexistent', 500)).rejects.toThrow('did not finish')
  })

  describe('reads results from the job', () => {
    /** A queue whose handler returns or throws what the payload says, and a listener. */
    async function open(queue: string, url = REDIS) {
      const q = new Exyron()
      q.use(redis(redisOptions))
      q.handle(queue, async ctx => {
        const { result, error } = ctx.job.payload as { result?: unknown; error?: string }
        if (error) throw new Error(error)
        return result
      })
      cleanups.push(() => q.stop())
      await start(q)
      const events = new QueueEvents({ ...eventOptions, url, queue })
      cleanups.push(() => events.stop())
      await start(events)
      const { cmdClient, delivery } = events as unknown as { cmdClient: Redis; delivery: { line: Promise<unknown> } }
      await delivery.line
      const run = async (payload: unknown) => {
        const id = await q.enqueue(queue, payload, { maxRetries: 1 })
        await q.processNext(queue)
        return id
      }
      return { q, events, run, reads: vi.spyOn(cmdClient, 'hget') }
    }

    it('in the order of the events, however long a result takes', async () => {
      const { events, run, reads } = await open('ordered')
      const seen: unknown[] = []
      events.on('*', data => seen.push(data.event === 'completed' ? data.result : 'failed'))
      const read = reads.getMockImplementation() ?? Redis.prototype.hget
      reads.mockImplementationOnce(async function (this: Redis, ...args: Parameters<Redis['hget']>) {
        await sleep(200)
        return Reflect.apply(read, this, args)
      } as never)
      for (const payload of [{ result: { n: 1 } }, { result: null }, { error: 'no' }, {}, { result: 'x'.repeat(100_000) }]) await run(payload)
      await until(() => seen.length === 5, 'every event arrived')
      expect(seen).toEqual([{ n: 1 }, null, 'failed', undefined, 'x'.repeat(100_000)])
    })

    it('only if somebody listens for it', async () => {
      const { events, run, reads } = await open('unheard')
      const failed: string[] = []
      events.on('failed', data => failed.push(data.jobId))
      const waiting = events.waitUntilFinished('another job', 60_000).catch(() => {})
      await run({ result: 1 })
      const id = await run({ error: 'no' })
      await until(() => failed.length === 1, 'the failure arrived')
      expect(failed).toEqual([id])
      expect(reads).not.toHaveBeenCalled()
      void waiting
    })

    it('and gives the event without one if the record is gone', async () => {
      const { events, run } = await open('gone')
      const { subClient } = events as unknown as { subClient: Redis }
      const seen: QueueEventData[] = []
      events.on('completed', data => seen.push(data))
      subClient.prependListener('message', (_channel: string, message: string) => {
        void client.del(`${prefix}:job:${JSON.parse(message).jobId}`)
      })
      const { cmdClient } = events as unknown as { cmdClient: Redis }
      vi.spyOn(cmdClient, 'hget').mockImplementation(async (key, field) => { await sleep(50); return client.hget(key, field) })
      const id = await run({ result: 1 })
      await until(() => seen.length === 1, 'the event arrived')
      expect(seen[0]).toMatchObject({ event: 'completed', jobId: id })
      expect(seen[0]!.result).toBeUndefined()
    })

    it('waitUntilFinished settles for a job that had finished before', async () => {
      const { events, run } = await open('early')
      const [done, silent, dead] = [await run({ result: { answer: 42 } }), await run({}), await run({ error: 'boom' })]
      await sleep(50)
      expect(await events.waitUntilFinished(done, 1000)).toEqual({ answer: 42 })
      expect(await events.waitUntilFinished(silent, 1000)).toBeUndefined()
      await expect(events.waitUntilFinished(dead, 1000)).rejects.toThrow('boom')
    })

    it('delivers completions from the initial subscription gap once and in order', async () => {
      const queue = 'initial-subscription-gap'
      const q = new Exyron()
      q.use(redis(redisOptions))
      q.handle(queue, async ctx => ctx.job.payload)
      cleanups.push(() => q.stop())
      await start(q)

      const run = async (result: number) => {
        await q.enqueue(queue, result)
        await q.processNext(queue)
      }
      await run(0)

      const events = new QueueEvents({ ...eventOptions, queue })
      cleanups.push(() => events.stop())
      const seen: unknown[] = []
      events.on('completed', data => seen.push(data.result))

      const subscribe = Redis.prototype.subscribe
      const initial = vi.spyOn(Redis.prototype, 'subscribe').mockImplementationOnce((async function (this: Redis, ...args: string[]) {
        await run(1)
        const subscribed: number = await Reflect.apply(subscribe, this, args)
        const live = new Promise<void>(resolve => this.once('message', () => resolve()))
        await run(2)
        await live
        return subscribed
      }) as never)
      try {
        await start(events)
      } finally {
        initial.mockRestore()
      }

      await run(3)
      await until(() => seen.includes(3), 'the final event arrived')
      await events.stop()
      expect(seen).toEqual([1, 2, 3])
    })

    it('and delivers what it missed while the connection was lost, once and in order', async () => {
      const way = await cuttable()
      cleanups.push(way.close)
      const { events, run } = await open('lost', way.url)
      const seen: unknown[] = []
      events.on('*', data => {
        expect(data.timestamp).toBeGreaterThan(Date.now() / 1000 - 60)
        expect(data.timestamp).toBeLessThan(Date.now() / 1000 + 60)
        seen.push(data.event === 'completed' ? data.result : data.error)
      })
      let n = 0
      const expected: unknown[] = []
      for (let round = 0; round < 3; round++) {
        // The first round has seen no event yet when the connection is lost
        if (round > 0) { expected.push(++n); await run({ result: n }); await until(() => seen.length === expected.length, 'the event arrived') }
        way.cut()
        expected.push(++n)
        await run({ result: n })
        await run({ error: 'boom' })
        expected.push(JSON.stringify({ message: 'boom', retryable: false }))
        way.restore()
        // Some of these fall into the reconnect, where the message and the catch-up can both bring them
        for (let i = 0; i < 40; i++) { expected.push(++n); await run({ result: n }) }
        await until(() => seen.length >= expected.length, 'the missed events arrived')
      }
      await sleep(200)
      expect(seen).toEqual(expected)
    }, 20_000)

    it('takes an event that the message and the catch-up both bring once', async () => {
      const way = await cuttable()
      cleanups.push(way.close)
      const { events, run } = await open('both', way.url)
      const seen: unknown[] = []
      events.on('completed', data => seen.push(data.result))
      await run({ result: 1 })
      await until(() => seen.length === 1, 'the event arrived')
      // Subscribed again, and the stream is read only after the next events
      const { cmdClient } = events as unknown as { cmdClient: Redis }
      const xread = vi.spyOn(cmdClient, 'xread').mockImplementation((async (...args: unknown[]) => {
        await run({ result: 2 })
        await run({ result: 3 })
        return client.call('XREAD', ...args as string[])
      }) as never)
      way.cut()
      way.restore()
      await until(() => seen.length === 3, 'the events arrived')
      await run({ result: 4 })
      await until(() => seen.length >= 4, 'the last event arrived')
      await sleep(100)
      expect(xread).toHaveBeenCalled()
      expect(seen).toEqual([1, 2, 3, 4])
    })

    it('delivers each event once when a second reconnect queues behind a stalled catch-up', async () => {
      const way = await cuttable()
      cleanups.push(way.close)
      const { events, run } = await open('overlapping-reconnects', way.url)
      const { subClient, cmdClient } = events as unknown as { subClient: Redis; cmdClient: Redis }
      const seen: unknown[] = []
      events.on('completed', data => seen.push(data.result))

      let release = () => {}
      const held = new Promise<void>(resolve => { release = resolve })
      const xread = vi.spyOn(cmdClient, 'xread').mockImplementationOnce((async (...args: string[]) => {
        await held
        return client.call('XREAD', ...args)
      }) as never)
      try {
        way.cut()
        await run({ result: 1 })
        way.restore()
        await until(() => xread.mock.calls.length === 1, 'the first catch-up is waiting')

        let reconnected = false
        subClient.once('ready', () => { reconnected = true })
        way.cut()
        way.restore()
        await until(() => reconnected, 'the subscriber reconnected again')
        await subClient.subscribe(`${prefix}:overlapping-reconnects:events`)
        let receivedLive = false
        subClient.once('message', () => { receivedLive = true })
        await run({ result: 2 })
        await until(() => receivedLive, 'the live message queued behind both catch-ups')
      } finally {
        release()
      }

      await until(() => xread.mock.calls.length >= 2, 'the second catch-up started')
      await run({ result: 3 })
      await until(() => seen.includes(3), 'the final event arrived')
      await events.stop()
      expect(seen).toEqual([1, 2, 3])
    }, 20_000)

    it('delivers buffered messages even when the stream trims their entries during catch-up', async () => {
      const way = await cuttable()
      cleanups.push(way.close)
      const queue = 'trimmed-catch-up'
      const { events, run } = await open(queue, way.url)
      const { subClient, cmdClient } = events as unknown as { subClient: Redis; cmdClient: Redis }
      const seen: unknown[] = []
      events.on('completed', data => seen.push(data.result))

      let receivedLive = 0
      subClient.on('message', () => { receivedLive++ })
      let release = () => {}
      const held = new Promise<void>(resolve => { release = resolve })
      const xread = vi.spyOn(cmdClient, 'xread').mockImplementationOnce((async (...args: string[]) => {
        await held
        return client.call('XREAD', ...args)
      }) as never)
      const results = [1, 2, 3, 4]
      try {
        way.cut()
        way.restore()
        await until(() => xread.mock.calls.length === 1, 'catch-up is waiting')
        for (const result of results) await run({ result })
        await until(() => receivedLive === results.length, 'all live messages are buffered')
        expect(await client.xtrim(`${prefix}:${queue}:events:stream`, 'MAXLEN', 2)).toBe(2)
      } finally {
        release()
      }

      await until(() => seen.includes(4), 'the final event arrived')
      await events.stop()
      expect(seen).toEqual(results)
    })

    it.each([false, true])('recovers a second outage while holding a completed XREAD reply (trim stream: %s)', async trim => {
      const way = await cuttable()
      cleanups.push(way.close)
      const queue = `held-snapshot-${trim}`
      const { events, run } = await open(queue, way.url)
      const { subClient, cmdClient } = events as unknown as { subClient: Redis; cmdClient: Redis }
      const seen: unknown[] = []
      events.on('completed', data => seen.push(data.result))

      let receivedLive = 0
      subClient.on('message', () => { receivedLive++ })
      let release = () => {}
      const held = new Promise<void>(resolve => { release = resolve })
      let hasSnapshot = false
      vi.spyOn(cmdClient, 'xread').mockImplementationOnce((async (...args: string[]) => {
        const snapshot = await client.call('XREAD', ...args)
        hasSnapshot = true
        await held
        return snapshot
      }) as never)

      try {
        way.cut()
        if (trim) await run({ result: 1 })
        way.restore()
        await until(() => hasSnapshot, 'Redis answered the first catch-up')
        await run({ result: 2 })
        await until(() => receivedLive === 1, 'the first live message is buffered')

        let reconnected = false
        subClient.once('ready', () => { reconnected = true })
        way.cut()
        await run({ result: 3 })
        way.restore()
        await until(() => reconnected, 'the subscriber reconnected again')
        await subClient.subscribe(`${prefix}:${queue}:events`)
        for (const result of [4, 5, 6]) await run({ result })
        await until(() => receivedLive === 4, 'the later live messages are buffered')
        if (trim) expect(await client.xtrim(`${prefix}:${queue}:events:stream`, 'MAXLEN', 4)).toBe(2)
      } finally {
        release()
      }

      await until(() => seen.includes(6), 'the final event arrived')
      await events.stop()
      expect(seen).toEqual(trim ? [1, 2, 3, 4, 5, 6] : [2, 3, 4, 5, 6])
    }, 20_000)

    it('delivers messages that arrive after the answer to the read, although the stream has dropped them', async () => {
      const way = await cuttable()
      cleanups.push(way.close)
      const queue = 'late-messages'
      const { events, run } = await open(queue, way.url)
      const { subClient, cmdClient } = events as unknown as { subClient: Redis; cmdClient: Redis }
      const seen: unknown[] = []
      events.on('completed', data => seen.push(data.result))
      vi.spyOn(cmdClient, 'xread').mockImplementationOnce((async (...args: string[]) => {
        // Nothing more is read from the subscriber's socket until the answer to XREAD has been handled
        const { stream } = subClient as unknown as { stream: net.Socket }
        stream.pause()
        setTimeout(() => stream.resume(), 500)
        for (const result of [1, 2, 3, 4]) await run({ result })
        expect(await client.xtrim(`${prefix}:${queue}:events:stream`, 'MAXLEN', 2)).toBe(2)
        return client.call('XREAD', ...args)
      }) as never)

      way.cut()
      way.restore()
      await until(() => seen.includes(4), 'the last event arrived')
      await sleep(600)
      expect(seen).toEqual([1, 2, 3, 4])
    })

    it('and stops while the server is away', async () => {
      const way = await cuttable()
      const { events } = await open('away', way.url)
      way.cut()
      await sleep(100)
      const before = Date.now()
      await events.stop()
      expect(Date.now() - before).toBeLessThan(1000)
      await way.close()
    })

    it('delivers events after restarting with a stalled catch-up', async () => {
      const way = await cuttable()
      cleanups.push(way.close)
      const { events, run } = await open('restart-stalled', way.url)
      const { cmdClient } = events as unknown as { cmdClient: Redis }
      const seen: unknown[] = []
      events.on('completed', data => seen.push(data.result))

      let release = () => {}
      const held = new Promise<void>(resolve => { release = resolve })
      let hasSnapshot = false
      vi.spyOn(cmdClient, 'xread').mockImplementationOnce((async (...args: string[]) => {
        const snapshot = await client.call('XREAD', ...args)
        hasSnapshot = true
        await held
        return snapshot
      }) as never)

      try {
        way.cut()
        await run({ result: 1 })
        way.restore()
        await until(() => hasSnapshot, 'the catch-up has an unread reply')
        way.cut()
        await until(() => cmdClient.status !== 'ready', 'the command connection is down')
        await events.stop()

        way.restore()
        await start(events)
        await run({ result: 2 })
        await until(() => seen.includes(2), 'the restarted listener delivered an event')
      } finally {
        release()
      }

      await run({ result: 3 })
      await until(() => seen.includes(3), 'the final event arrived')
      await events.stop()
      expect(seen).toEqual([2, 3])
    })

    it('and leaves no rejection behind if the server goes away again right after a reconnect', async () => {
      const way = await cuttable()
      cleanups.push(way.close)
      const { events } = await open('away-again', way.url)
      const { subClient } = events as unknown as { subClient: Redis }
      const rejected: unknown[] = []
      const onRejection = (reason: unknown) => { rejected.push(reason) }
      process.on('unhandledRejection', onRejection)
      cleanups.push(async () => { process.off('unhandledRejection', onRejection) })
      const stopped = new Promise<void>(resolve => subClient.once('ready', () => {
        way.cut()
        resolve(events.stop())
      }))
      way.cut()
      way.restore()
      await stopped
      await sleep(100)
      expect(rejected).toEqual([])
    })

    it.each(['subscribe', 'xread', 'ping'])('and stops if the server goes away while the catch-up waits for %s', async command => {
      const way = await cuttable()
      cleanups.push(way.close)
      const { events } = await open(`away-${command}`, way.url)
      const clients = events as unknown as { subClient: any; cmdClient: any }
      const waiting = command === 'xread' ? clients.cmdClient : clients.subClient
      const send = waiting[command].bind(waiting)
      let sent = false
      vi.spyOn(waiting, command).mockImplementationOnce((...args) => {
        const answer = send(...args)
        way.cut()
        sent = true
        return answer
      })
      way.cut()
      way.restore()
      await until(() => sent, 'the catch-up waits')
      await sleep(100)
      const before = Date.now()
      await events.stop()
      expect(Date.now() - before).toBeLessThan(1000)
    })
  })

  it('off() removes a handler', async () => {
    const q = new Exyron()
    q.use(redis(redisOptions))
    q.handle('off-test', async () => ({ ok: true }))
    cleanups.push(() => q.stop())
    await start(q)

    const events = new QueueEvents({ ...eventOptions, queue: 'off-test' })
    cleanups.push(() => events.stop())
    await start(events)

    let count = 0
    const handler = () => { count++ }
    events.on('completed', handler)
    events.off('completed', handler)

    await q.enqueue('off-test', {})
    await q.processNext('off-test')

    await sleep(200)

    expect(count).toBe(0)
  })

  it('stream backup stores events for reconnect catch-up', async () => {
    const q = new Exyron()
    q.use(redis(redisOptions))
    q.handle('stream-test', async () => ({ streamed: true }))
    cleanups.push(() => q.stop())
    await start(q)

    // Process a job to generate a stream entry
    const jobId = await q.enqueue('stream-test', {})
    await q.processNext('stream-test')

    const entries = await client.xrange(`${prefix}:stream-test:events:stream`, '-', '+')
    const events = entries.map(([, fields]) => {
      const event: Record<string, string> = {}
      for (let i = 0; i < fields.length; i += 2) {
        event[fields[i]!] = fields[i + 1]!
      }
      return event
    })
    expect(events).toContainEqual(expect.objectContaining({ event: 'completed', jobId }))
  })
})
