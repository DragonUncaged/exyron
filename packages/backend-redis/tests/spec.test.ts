import { readFileSync, readdirSync } from 'node:fs'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { build } from '../../../spec/build.mjs'
import { fromVector, play, settleRedis, toVector } from '../../../spec/vectors.mjs'
import { RedisBackendAdapter, deserializeJobFromHash, serializeJobToHash } from '../src/adapter.js'
import { REDIS_URL, makeJob, testArea } from './support.js'

const root = new URL('../../../', import.meta.url)
const luaDirectory = new URL('spec/lua/', root)
const vectors: any[] = JSON.parse(readFileSync(new URL('spec/vectors/jobs.json', root), 'utf8'))
/** What the scripts add to the fields the adapter writes. */
const SCRIPT_FIELDS = ['_arrival', '_scheduled_member', 'run_at']

describe('Redis: the storage format in spec/', () => {
  it('builds exactly the public Lua files and reproduces their bytes', () => {
    const derived = Object.entries(build() as Record<string, string>)
      .filter(([path]) => path.startsWith('spec/lua/'))
      .map(([path, text]) => ({ file: path.slice('spec/lua/'.length), text }))
    const files = readdirSync(luaDirectory).sort()
    expect(derived.map(({ file }) => file).sort()).toEqual(files)
    for (const { file, text } of derived) {
      expect(readFileSync(new URL(file, luaDirectory)), file).toEqual(Buffer.from(text))
    }
  })

  it('registers exactly the scripts in spec/lua', async () => {
    const registered: Record<string, Buffer> = {}
    const { default: Redis } = await import('ioredis')
    const defineCommand = vi.spyOn(Redis.prototype, 'defineCommand')
      .mockImplementation((name, { lua }) => { registered[name] = Buffer.from(lua!) })
    const connect = vi.spyOn(Redis.prototype, 'connect')
      .mockImplementation(async function (this: InstanceType<typeof Redis>) {
        queueMicrotask(() => this.emit('ready'))
      })
    const get = vi.spyOn(Redis.prototype, 'get').mockResolvedValue('{"major":1,"minor":0}')
    const quit = vi.spyOn(Redis.prototype, 'quit').mockResolvedValue('OK')
    const adapter = new RedisBackendAdapter({})
    try {
      await adapter.connect()
    } finally {
      try {
        await adapter.disconnect()
      } finally {
        defineCommand.mockRestore()
        connect.mockRestore()
        get.mockRestore()
        quit.mockRestore()
      }
    }

    const files = Object.fromEntries(readdirSync(luaDirectory)
      .map(file => [file.replace(/\.lua$/, ''), readFileSync(new URL(file, luaDirectory))]))
    expect(registered).toEqual(files)
  })

  it.each(vectors)('reads: $name', ({ stored, read }) => {
    expect(toVector(deserializeJobFromHash(stored.redis))).toEqual(read)
  })

  it.each(vectors.filter(({ steps }) => steps.length === 1))('writes: $name', ({ job, stored }) => {
    const hash = Object.fromEntries(Object.entries(stored.redis).filter(([field]) => !SCRIPT_FIELDS.includes(field)))
    expect(serializeJobToHash(fromVector(job))).toEqual(hash)
  })
})

describe.skipIf(!REDIS_URL)('Redis: the storage format in spec/, on a server', () => {
  let area: ReturnType<typeof testArea>

  beforeEach(() => { area = testArea() })
  afterEach(async () => { await area.close() })

  it('refuses a direct nack without a token or source statuses', async () => {
    const adapter = await area.adapter()
    const job = makeJob()
    await adapter.enqueue(job)
    const [held] = await adapter.dequeue(job.queue, 1)
    const lua = readFileSync(new URL('nackJob.lua', luaDirectory), 'utf8')
    const key = `${area.prefix}:job:${job.id}`
    const before = await area.raw.hgetall(key)
    for (const statuses of [[], ['']]) {
      expect(await area.raw.eval(lua, 2, key, `${area.prefix}:`, job.id, 'dead', '', '0', String(Date.now()), ...statuses)).toBe(0)
    }
    expect(await area.raw.hgetall(key)).toEqual(before)
    expect(await area.raw.zscore(`${area.prefix}:${job.queue}:active`, job.id)).not.toBeNull()
    expect(await adapter.ack(job.id, held!.completionToken)).toEqual({ alreadyCompleted: false })
  })

  it.each(vectors)('stores: $name', async vector => {
    const windows = await play(await area.adapter(), vector)
    const stored = await area.raw.hgetall(`${area.prefix}:job:${vector.job.id}`)
    expect(await settleRedis(area.raw, area.prefix, stored, vector, windows)).toEqual(vector.stored.redis)
  })
})
