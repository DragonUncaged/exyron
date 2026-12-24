import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { Job } from '@exyron/core'
import type { RedisBackendAdapter } from '../src/adapter.js'
import { until } from '../../core/tests/support/lifecycle-suite.js'
import { REDIS_URL, ids, makeJob, monitorCommands, testArea } from './support.js'

type Store = (backend: RedisBackendAdapter, job: Job) => Promise<unknown>

/** The three ways a record is written under an ID, which may be the ID of a record that is there. */
const WAYS: Array<[string, Store]> = [
  ['enqueue', (backend, job) => backend.enqueue(job)],
  ['enqueueBulk', (backend, job) => backend.enqueueBulk([makeJob({ queue: job.queue }), job, makeJob({ queue: job.queue })])],
  ['scheduleAt', (backend, job) => backend.scheduleAt(job, new Date(Date.now() + 60_000))],
]

describe.skipIf(!REDIS_URL)('Redis: the dead set when a dead record is replaced', () => {
  let area: ReturnType<typeof testArea>
  let backend: RedisBackendAdapter

  beforeEach(async () => {
    area = testArea()
    backend = await area.adapter()
  })

  afterEach(async () => { await area.close() })

  async function deadJob(queue = 'work'): Promise<Job> {
    const job = makeJob({ queue })
    await backend.enqueue(job)
    const [held] = await backend.dequeue(queue, 1)
    await backend.nack(job.id, { deadLetter: true, completionToken: held!.completionToken })
    return job
  }

  const deadSet = (queue: string) => area.raw.zrange(`${area.prefix}:${queue}:dead`, 0, -1)
  const deadListed = async (queue: string) => ids((await backend.listJobs({ queue, status: 'dead' })).data)

  it.each(WAYS)('%s under the ID of a dead job takes that ID out of the dead set', async (_way, store) => {
    const dead = await deadJob()
    expect((await backend.countJobs('work')).dead).toBe(1)

    await store(backend, makeJob({ id: dead.id }))

    expect((await backend.getJob(dead.id))!.status).not.toBe('dead')
    expect((await backend.countJobs('work')).dead).toBe(0)
    expect(await deadListed('work')).toEqual([])
    expect(await deadSet('work')).toEqual([])
  })

  it.each(WAYS)('%s into another queue takes the ID out of the dead set of the queue the dead job was in', async (_way, store) => {
    const dead = await deadJob('old')
    const kept = await deadJob('old')

    await store(backend, makeJob({ id: dead.id, queue: 'new' }))

    expect((await backend.countJobs('old')).dead).toBe(1)
    expect(await deadListed('old')).toEqual([kept.id])
    expect(await deadSet('old')).toEqual([kept.id])
    expect((await backend.countJobs('new')).dead).toBe(0)
    expect(await deadSet('new')).toEqual([])
  })

  it.each(WAYS)('%s refuses to replace a dead job whose dead set has the wrong type, and leaves the record alone', async (way, store) => {
    const dead = await deadJob()
    const before = await backend.getJob(dead.id)
    const deadKey = `${area.prefix}:work:dead`
    await area.raw.del(deadKey)
    await area.raw.set(deadKey, 'wrong type')

    await expect(store(backend, makeJob({ id: dead.id }))).rejects.toThrow(
      way === 'enqueueBulk' ? `Failed to enqueue job "${dead.id}": WRONGTYPE ${deadKey} must be a zset` : `WRONGTYPE ${deadKey} must be a zset`,
    )
    expect(await backend.getJob(dead.id)).toEqual(before)
    expect(await area.raw.zcard(`${area.prefix}:scheduled`)).toBe(0)
  })

  it.each(WAYS)('%s touches no dead set for a new job, nor for a record that is not dead', async (_way, store) => {
    const waiting = makeJob()
    await backend.enqueue(waiting)
    const monitor = await monitorCommands(area.raw)
    try {
      // The monitor reports the commands of every connection: those of this test name its prefix
      const seen: string[][] = []
      const end = `end of ${area.prefix}`
      monitor.on('monitor', (_time: string, args: string[]) => {
        if (args.some(arg => arg.includes(area.prefix))) seen.push(args)
      })

      await store(backend, makeJob())
      await store(backend, makeJob({ id: waiting.id }))
      await area.raw.echo(end)
      await until(() => seen.some(args => args[1] === end), 'the monitor has caught up')

      expect(seen.length).toBeGreaterThan(2)
      expect(seen.filter(args => args.some(arg => arg.endsWith(':dead')))).toEqual([])
    } finally {
      monitor.disconnect()
    }
  })
})
