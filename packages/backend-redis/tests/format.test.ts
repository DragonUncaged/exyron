import { randomUUID } from 'node:crypto'
import { Redis } from 'ioredis'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Exyron, FORMAT_CHECK_INTERVAL } from '../../core/src/index.js'
import { breakableProxy, describeFormat } from '../../core/tests/support/format-suite.js'
import { backendOf, gate, until } from '../../core/tests/support/lifecycle-suite.js'
import { RedisBackendAdapter, redis } from '../src/index.js'
import { FORMAT } from '../src/scripts.js'
import { REDIS_URL, makeJob, sleep, testArea } from './support.js'

describeFormat('Redis', FORMAT, async () => {
  const keyPrefix = `exyron-format-${randomUUID()}`
  const key = `${keyPrefix}:format`
  const raw = new Redis(REDIS_URL!)
  const proxy = await breakableProxy(new URL(REDIS_URL!), 6379)
  const opts = { url: proxy.url.toString(), keyPrefix }
  const replace = async (write: () => Promise<unknown>) => { await raw.del(key); await write() }
  const quiet = (adapter: RedisBackendAdapter) => (adapter as unknown as { client: Redis }).client.on('error', () => {})
  return {
    plugin: () => redis(opts),
    adapter: more => new RedisBackendAdapter({ ...opts, ...more }),
    process: { module: new URL('../dist/index.js', import.meta.url).href, adapterClass: 'RedisBackendAdapter', opts },
    marker: async () => {
      const text = await raw.get(key)
      return text === null ? undefined : JSON.parse(text)
    },
    setMarker: async version => { await raw.set(key, JSON.stringify(version)) },
    removeMarker: async () => { await raw.del(key) },
    spoil: {
      'no JSON': () => replace(() => raw.set(key, 'two')),
      'an empty text': () => replace(() => raw.set(key, '')),
      'null': () => replace(() => raw.set(key, 'null')),
      'no major version': () => replace(() => raw.set(key, '{"version":"1.0"}')),
      'a version in text': () => replace(() => raw.set(key, '{"major":"1","minor":"0"}')),
      'no minor version': () => replace(() => raw.set(key, '{"major":1}')),
      'a key of another type': () => replace(() => raw.hset(key, 'major', 1)),
    },
    dump: async () => {
      const keys = (await raw.keys(`*${keyPrefix}*`)).sort()
      return Promise.all(keys.map(async name => [name, (await raw.dumpBuffer(name)).toString('hex')]))
    },
    cut: async adapter => {
      quiet(adapter as unknown as RedisBackendAdapter)
      return proxy.cut()
    },
    close: async () => {
      const keys = await raw.keys(`*${keyPrefix}*`)
      if (keys.length > 0) await raw.del(...keys)
      raw.disconnect()
      await proxy.close()
    },
  }
}, { skip: !REDIS_URL })

describe.skipIf(!REDIS_URL)('Redis: the format marker and the connection', () => {
  let area: ReturnType<typeof testArea>

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
    area = testArea()
  })

  afterEach(async () => {
    vi.useRealTimers()
    await area.close()
  })

  it('stores the marker as the format describes it', async () => {
    await area.adapter()
    expect(await area.raw.get(`${area.prefix}:format`)).toBe('{"major":1,"minor":0}')
    expect(await area.raw.keys(`*${area.prefix}*`)).toEqual([`${area.prefix}:format`])
  })

  it('ends a blocking wait when the marker changes, so that no later job is taken', async () => {
    const q = new Exyron()
    q.use(redis({ url: REDIS_URL, keyPrefix: area.prefix }))
    await q.start()
    try {
      const backend = backendOf(q) as unknown as RedisBackendAdapter
      const fetchErrors: unknown[] = []
      q.events.on('queue:fetch-error', event => { fetchErrors.push(event.data) })
      q.handle('work', async () => {})
      q.startWorker('work', { blockTimeout: 60_000 })
      await area.waitForBlocking(backend)

      await area.raw.set(`${area.prefix}:format`, '{"major":2,"minor":0}')
      vi.advanceTimersByTime(FORMAT_CHECK_INTERVAL)
      const { blockingName } = backend as unknown as { blockingName: string }
      await until(async () => !String(await area.raw.client('LIST')).split('\n')
        .some(line => line.includes(`name=${blockingName} `) && line.includes('flags=b')), 'the wait has ended')
      await area.raw.lpush(`${area.prefix}:work:ready`, 'later')
      await sleep(200)
      expect(await area.raw.lrange(`${area.prefix}:work:ready`, 0, -1)).toEqual(['later'])
      expect(await area.raw.exists(`${area.prefix}:work:processing`)).toBe(0)
      expect(fetchErrors).toEqual([])
    } finally {
      await q.stop({ timeout: 0 })
    }
  })

  it('does not claim after refusal while the blocking connection is opening', async () => {
    const adapter = await area.adapter()
    const refused = gate()
    adapter.onFormatMismatch(() => refused.open())
    await area.raw.ping()
    const opening = gate()
    const ready = gate()
    const connect = Redis.prototype.connect
    const delay = vi.spyOn(Redis.prototype, 'connect').mockImplementationOnce(async function (this: Redis) {
      opening.open()
      await connect.call(this)
      await ready.opened
    })
    const claim = adapter.blockingDequeue('work', 1000)
    try {
      await opening.opened
      await area.raw.set(`${area.prefix}:format`, '{"major":2,"minor":0}')
      vi.advanceTimersByTime(FORMAT_CHECK_INTERVAL)
      await refused.opened
      const key = `${area.prefix}:work:ready`
      await area.raw.lpush(key, 'later')
      ready.open()
      expect(await claim).toEqual([])
      expect(await area.raw.lrange(key, 0, -1)).toEqual(['later'])
    } finally {
      ready.open()
      await claim.catch(() => {})
      delay.mockRestore()
    }
  })

  it('leaves no client behind when the first connection fails, so that none comes back unchecked', async () => {
    const proxy = await breakableProxy(new URL(REDIS_URL!), 6379)
    const restore = await proxy.cut()
    const adapter = new RedisBackendAdapter({ url: proxy.url.toString(), keyPrefix: area.prefix })
    try {
      await area.raw.set(`${area.prefix}:format`, '{"major":2,"minor":0}')
      await expect(adapter.connect()).rejects.toThrow()
      await restore()
      await sleep(200)
      await expect(adapter.enqueue(makeJob())).rejects.toThrow(/not connected/)
      await expect(adapter.connect()).rejects.toMatchObject({ code: 'FORMAT_MISMATCH' })
    } finally {
      await adapter.disconnect()
      await proxy.close()
    }
  })
})
