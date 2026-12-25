import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { Job } from '@exyron/core'
import type { RedisBackendAdapter } from '../src/adapter.js'
import { until } from '../../core/tests/support/lifecycle-suite.js'
import { REDIS_URL, ids, makeJob, monitorCommands, testArea } from './support.js'

type Store = (backend: RedisBackendAdapter, job: Job) => Promise<unknown>

/** The three ways to add a job, here under an ID that may be taken. */
const WAYS: Array<[string, Store]> = [
  ['enqueue', (backend, job) => backend.enqueue(job)],
  ['enqueueBulk', (backend, job) => backend.enqueueBulk([makeJob({ queue: job.queue }), job, makeJob({ queue: job.queue })])],
  ['scheduleAt', (backend, job) => backend.scheduleAt(job, new Date(Date.now() + 60_000))],
]

describe.skipIf(!REDIS_URL)('Redis: the dead set and the record of a dead job agree', () => {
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

  it.each(WAYS)('%s under the ID of a dead job is refused, and the job stays dead', async (_way, store) => {
    const dead = await deadJob()
    const before = await backend.getJob(dead.id)

    await expect(store(backend, makeJob({ id: dead.id }))).rejects.toMatchObject({ code: 'JOB_EXISTS' })

    expect(await backend.getJob(dead.id)).toEqual(before)
    expect((await backend.countJobs('work')).dead).toBe(1)
    expect(await deadListed('work')).toEqual([dead.id])
    expect(await deadSet('work')).toEqual([dead.id])
  })

  it.each(WAYS)('%s into another queue is refused under the ID of a dead job, and neither dead set changes', async (_way, store) => {
    const dead = await deadJob('old')

    await expect(store(backend, makeJob({ id: dead.id, queue: 'new' }))).rejects.toMatchObject({ code: 'JOB_EXISTS' })

    expect((await backend.countJobs('old')).dead).toBe(1)
    expect(await deadListed('old')).toEqual([dead.id])
    expect(await deadSet('old')).toEqual([dead.id])
    expect(await deadSet('new')).toEqual([])
  })

  it.each([['replay', {}], ['delayed replay', { delay: 60_000 }], ['purge', { requeue: false }]])('a %s refuses a dead job whose dead set has the wrong type, and leaves the record alone', async (_what, opts) => {
    const dead = await deadJob()
    const before = await backend.getJob(dead.id)
    const deadKey = `${area.prefix}:work:dead`
    await area.raw.del(deadKey)
    await area.raw.set(deadKey, 'wrong type')

    await expect(backend.nack(dead.id, { ...opts, fromStatuses: ['dead'] })).rejects.toThrow(`WRONGTYPE ${deadKey} must be a zset`)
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
      await expect(store(backend, makeJob({ id: waiting.id }))).rejects.toMatchObject({ code: 'JOB_EXISTS' })
      await area.raw.echo(end)
      await until(() => seen.some(args => args[1] === end), 'the monitor has caught up')

      expect(seen.length).toBeGreaterThan(2)
      expect(seen.filter(args => args.some(arg => arg.endsWith(':dead')))).toEqual([])
    } finally {
      monitor.disconnect()
    }
  })
})
