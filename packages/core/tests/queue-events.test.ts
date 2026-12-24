import { randomUUID } from 'node:crypto'
import { Redis } from 'ioredis'
import { describe, it, expect, afterAll, afterEach } from 'vitest'
import { Exyron } from '../src/kernel.js'
import { QueueEvents } from '../src/queue-events.js'
import { redis } from '../../backend-redis/src/index.js'
import type { QueueEventData } from '../src/queue-events.js'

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

  it('waitUntilFinished times out', async () => {
    const events = new QueueEvents({ ...eventOptions, queue: 'timeout-test' })
    cleanups.push(() => events.stop())
    await start(events)

    await expect(events.waitUntilFinished('nonexistent', 500)).rejects.toThrow('did not finish')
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
