import { randomUUID } from 'node:crypto'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { RedisBackendAdapter } from '../src/adapter.js'
import { REDIS_URL, makeJob, sleep, testArea } from './support.js'

describe.skipIf(!REDIS_URL)('Redis: locks belong to whoever took them', () => {
  let area: ReturnType<typeof testArea>
  let holder: RedisBackendAdapter
  let other: RedisBackendAdapter

  beforeEach(async () => {
    area = testArea()
    holder = await area.adapter()
    other = await area.adapter()
  })

  afterEach(async () => {
    await area.close()
  })

  it('does not release a lock that someone else holds', async () => {
    expect(await holder.acquireLock('leader', 60_000)).toBe(true)

    await other.releaseLock('leader')
    expect(await other.acquireLock('leader', 60_000)).toBe(false)

    await holder.releaseLock('leader')
    expect(await other.acquireLock('leader', 60_000)).toBe(true)
  })

  it('does not release a lock that ran out and was taken by someone else', async () => {
    expect(await holder.acquireLock('leader', 50)).toBe(true)
    await sleep(80)
    expect(await other.acquireLock('leader', 60_000)).toBe(true)

    await holder.releaseLock('leader')

    expect(await holder.acquireLock('leader', 60_000)).toBe(false)
  })
})

describe.skipIf(!REDIS_URL)('Redis: every key is inside the prefix', () => {
  let area: ReturnType<typeof testArea>

  beforeEach(() => {
    area = testArea()
  })

  afterEach(async () => {
    await area.close()
  })

  async function useEverything(adapter: RedisBackendAdapter): Promise<void> {
    await adapter.enqueueBulk([makeJob(), makeJob({ priority: 3 }), makeJob({ queue: 'other queue/50%' })])
    await adapter.scheduleAt(makeJob(), new Date(Date.now() + 60_000))
    expect(await adapter.acquireLock('leader', 60_000)).toBe(true)

    expect(await adapter.pauseQueue('other queue/50%')).toBe(true)
    expect(await adapter.pauseQueue('other queue/50%')).toBe(false)
    expect(await adapter.isQueuePaused('other queue/50%')).toBe(true)
    expect(await adapter.isQueuePaused('work')).toBe(false)
    expect(await adapter.dequeue('other queue/50%', 1)).toEqual([])
    expect(await adapter.blockingDequeue('other queue/50%', 1000)).toEqual([])
    expect(await adapter.resumeQueue('other queue/50%')).toBe(true)
    expect(await adapter.resumeQueue('other queue/50%')).toBe(false)
    expect(await adapter.dequeue('other queue/50%', 1)).toHaveLength(1)

    const [first] = await adapter.dequeue('work', 1)
    const { nextJob } = await adapter.ackAndFetch(first!.id, first!.completionToken, 'work', '{"ok":true}')
    await adapter.nack(nextJob!.id, { deadLetter: true, reason: 'gave up' })
    expect(await adapter.recoverStaleJobs('work', 60_000)).toEqual([])
    await adapter.releaseLock('leader')
  }

  it('whatever the adapter is used for', async () => {
    const adapter = await area.adapter()
    await useEverything(adapter)
    await adapter.pauseQueue('work')

    const outside = (await area.raw.keys(`*${area.prefix}*`)).filter(key => !key.startsWith(`${area.prefix}:`))
    expect(outside).toEqual([])
    expect(await area.raw.smembers(`${area.prefix}:paused`)).toEqual(['work'])
  })

  it('so a Redis user limited to the prefix can do everything', async () => {
    const user = `limited-${randomUUID()}`
    const password = randomUUID()
    await area.raw.call('ACL', 'SETUSER', user, 'on', `>${password}`, `~${area.prefix}:*`, `&${area.prefix}:*`, '+@all')
    const url = new URL(REDIS_URL!)
    url.username = user
    url.password = password
    const limited = new RedisBackendAdapter({ url: url.toString(), keyPrefix: area.prefix })
    try {
      await limited.connect()
      await useEverything(limited)
    } finally {
      await limited.disconnect().catch(() => {})
      await area.raw.call('ACL', 'DELUSER', user)
    }
  })
})
