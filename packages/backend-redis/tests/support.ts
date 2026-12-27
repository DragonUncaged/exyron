import { randomUUID } from 'node:crypto'
import { Redis } from 'ioredis'
import type { DequeuedJob, Job } from '@exyron/core'
import { RedisBackendAdapter } from '../src/adapter.js'
import { until } from '../../core/tests/support/lifecycle-suite.js'

// Real Redis tests run only against a server named explicitly in REDIS_URL.
export const REDIS_URL = process.env['REDIS_URL']

export function makeJob(overrides: Partial<Job> = {}): Job {
  return {
    id: `job_${randomUUID()}`,
    queue: 'work',
    name: 'test-job',
    payload: { foo: 'bar' },
    status: 'pending',
    priority: 0,
    maxRetries: 3,
    attempt: 1,
    backoff: 'exponential',
    timeout: 30000,
    createdAt: new Date(),
    meta: {},
    ...overrides,
  }
}

/**
 * Jobs that only their order of arrival can tell apart: one creation time, and ids
 * that sort the opposite way.
 */
export function arrivals(count: number, overrides: Partial<Job> = {}): Job[] {
  const createdAt = new Date()
  const run = randomUUID().slice(0, 8)
  return Array.from({ length: count }, (_, i) => makeJob({
    id: `job-${String(count - i).padStart(4, '0')}-${run}`,
    createdAt,
    ...overrides,
  }))
}

export const ids = (jobs: Array<Job | DequeuedJob>): string[] => jobs.map(job => job.id)

export const sleep = (ms: number): Promise<void> => new Promise(resolve => setTimeout(resolve, ms))

/**
 * A connection that reports every command the server runs.
 *
 * The client's own `monitor()` switches to monitor mode one step after it has read the server's
 * reply. A command that another connection runs in between is then taken for a reply and throws,
 * which happens when test files run side by side. Here the mode is set as the command is sent.
 */
export async function monitorCommands(raw: Redis): Promise<Redis> {
  const monitor = raw.duplicate()
  await monitor.ping()
  const attached = monitor.call('MONITOR')
  ;(monitor as unknown as { status: string }).status = 'monitoring'
  await attached
  return monitor
}

/** Every way in which the indexes and the records of a key space disagree. Empty when they agree. */
export async function disagreements(raw: Redis, prefix: string): Promise<string[]> {
  const jobPrefix = `${prefix}:job:`
  const records = new Map<string, Record<string, string>>()
  for (const key of await raw.keys(`${jobPrefix}*`)) {
    if (await raw.type(key) === 'hash') records.set(key.slice(jobPrefix.length), await raw.hgetall(key))
  }
  const places = new Map<string, string[]>()
  const found = (id: string, place: string) => places.set(id, [...places.get(id) ?? [], place])
  const afterArrival = (member: string) => member.slice(member.indexOf(':') + 1)
  for (const member of await raw.zrange(`${prefix}:scheduled`, 0, -1)) {
    const record = records.get(afterArrival(member))
    found(afterArrival(member), record?._scheduled_member === member ? 'delayed' : 'delayed under another number')
  }
  for (const queue of await raw.smembers(`${prefix}:queues`)) {
    for (const id of await raw.lrange(`${prefix}:${queue}:ready`, 0, -1)) found(id, `${queue} waiting`)
    for (const id of await raw.lrange(`${prefix}:${queue}:processing`, 0, -1)) found(id, `${queue} waiting`)
    const ordered = await raw.zrange(`${prefix}:${queue}:priority`, 0, -1, 'WITHSCORES')
    for (let i = 0; i < ordered.length; i += 2) {
      const id = afterArrival(ordered[i]!)
      const record = records.get(id)
      const agrees = ordered[i] === `${record?._arrival}:${id}` && Number(ordered[i + 1]) === -Number(record?.priority)
      found(id, agrees ? `${queue} waiting` : `${queue} waiting at a wrong place`)
    }
    for (const id of await raw.zrange(`${prefix}:${queue}:active`, 0, -1)) found(id, `${queue} active`)
    for (const id of await raw.zrange(`${prefix}:${queue}:dead`, 0, -1)) found(id, `${queue} dead`)
  }
  const problems: string[] = []
  for (const id of new Set([...records.keys(), ...places.keys()])) {
    const record = records.get(id)
    const expected = !record ? 'no record'
      : record._scheduled_member !== undefined ? (['pending', 'scheduled'].includes(record.status!) ? 'delayed' : `a member although ${record.status}`)
        : record.status === 'pending' ? `${record.queue} waiting`
          : record.status === 'active' || record.status === 'dead' ? `${record.queue} ${record.status}` : ''
    const actual = (places.get(id) ?? []).join(' and ')
    if (actual !== expected) problems.push(`${id}: in "${actual}", expected "${expected}"`)
  }
  return problems
}

/** A key prefix of its own, a plain client to look at it with, and adapters that get closed. */
export function testArea() {
  const prefix = `exyron-test-${randomUUID()}`
  const raw = new Redis(REDIS_URL!)
  const adapters: RedisBackendAdapter[] = []
  return {
    prefix,
    raw,
    async adapter(url = REDIS_URL): Promise<RedisBackendAdapter> {
      const adapter = new RedisBackendAdapter({ url, keyPrefix: prefix })
      adapters.push(adapter)
      await adapter.connect()
      return adapter
    },
    async waitForBlocking(adapter: RedisBackendAdapter): Promise<void> {
      const { blockingName } = adapter as unknown as { blockingName: string }
      await until(async () => {
        const clients = String(await raw.client('LIST')).split('\n')
        return clients.some(line => line.includes(`name=${blockingName} `) && / flags=\S*b\S* /.test(line) && line.includes('cmd=brpoplpush'))
      }, 'the worker is blocked in Redis')
    },
    async close(): Promise<void> {
      try {
        const keys = await raw.keys(`*${prefix}*`)
        if (keys.length > 0) await raw.del(...keys)
      } finally {
        await Promise.allSettled(adapters.map(adapter => adapter.disconnect()))
        raw.disconnect()
      }
    },
  }
}
