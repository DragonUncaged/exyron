import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Exyron, ExyronError } from '@exyron/core'
import type { BackendAdapter, ExyronPlugin, Job } from '@exyron/core'
import { sqlite } from '../../backend-sqlite/src/index.js'
import { jobFusion } from '../src/index.js'
import type { FusionRule } from '../src/index.js'

interface Failure { jobId: string; queue: string; error: Error; originalJobIds: string[]; willRetry: boolean }

describe('jobs that wait for fusion', () => {
  let dir: string
  let q: Exyron
  let failures: Failure[]
  let fused: string[]

  const rule = (over: Partial<FusionRule> = {}): FusionRule =>
    ({ match: 'notify', groupBy: job => String((job.payload as { group?: string }).group), window: 60_000, maxBatch: 2, fuse: jobs => jobs.map(job => job.payload), ...over })
  const store = () => sqlite({ path: join(dir, 'queue.db') })
  const backend = () => q.getExposed('backend') as unknown as BackendAdapter

  async function start(...plugins: ExyronPlugin[]): Promise<void> {
    q = new Exyron()
    for (const plugin of plugins) q.use(plugin)
    q.events.on('job:storage-error', event => { failures.push(event.data as Failure) })
    q.events.on('job:fused', event => { fused.push((event.data as { fusedJobId: string }).fusedJobId) })
    await q.start()
  }

  /** The batches in the store, as the ids of the jobs in each, read by an instance of its own. */
  async function batches(): Promise<string[][]> {
    const reader = new Exyron().use(store())
    await reader.start()
    try {
      const { data } = await (reader.getExposed('backend') as unknown as BackendAdapter).listJobs({ limit: 1000 })
      return data.map(job => job.meta['fusion.originalJobIds'] as string[])
    } finally {
      await reader.stop()
    }
  }

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'fusion-'))
    failures = []
    fused = []
  })

  afterEach(async () => {
    await q.stop()
    rmSync(dir, { recursive: true, force: true })
  })

  it('are stored once the store answers again, under the id of the first try', async () => {
    await start(store(), jobFusion({ rules: [rule()] }))
    const enqueue = vi.spyOn(backend(), 'enqueue')
    const down = new Error('connect ECONNREFUSED')
    for (let i = 0; i < 3; i++) enqueue.mockRejectedValueOnce(down)
    const ids = [await q.enqueue('notify', {}), await q.enqueue('notify', {})]

    await vi.waitFor(() => expect(fused).toHaveLength(1), 3000)
    const tried = new Set(enqueue.mock.calls.map(([job]) => job.id))
    expect([...tried]).toEqual(fused)
    expect(failures).toEqual(Array(3).fill({ jobId: fused[0], queue: 'notify', error: down, originalJobIds: ids, willRetry: true }))
    expect(await batches()).toEqual([ids])
  })

  it('are stored once if only the answer of the store was lost', async () => {
    await start(store(), jobFusion({ rules: [rule()] }))
    const enqueue = backend().enqueue.bind(backend())
    let lost = 0
    backend().enqueue = async job => {
      const id = await enqueue(job)
      if (lost++ === 0) throw new Error('read ECONNRESET')
      return id
    }
    const ids = [await q.enqueue('notify', {}), await q.enqueue('notify', {})]
    await vi.waitFor(() => expect(fused).toHaveLength(1), 3000)
    expect(await batches()).toEqual([ids])
  })

  it('are given up, and named, when the store refuses them for good', async () => {
    await start(store(), jobFusion({ rules: [rule()] }))
    const refusal = new ExyronError('FORMAT_MISMATCH', 'The store holds format 9.0')
    const enqueue = vi.spyOn(backend(), 'enqueue').mockRejectedValue(refusal)
    const ids = [await q.enqueue('notify', {}), await q.enqueue('notify', {})]
    await new Promise(r => setTimeout(r, 400))
    expect(enqueue).toHaveBeenCalledOnce()
    expect(failures).toMatchObject([{ error: refusal, originalJobIds: ids, willRetry: false }])
    expect((await q.stop()).errors).toEqual([])
  })

  it.each([1, 2])('preserves a batch of %i when fuse removes a job from its input', async maxBatch => {
    const failure = new Error('cannot fuse this batch')
    const deadline = new Date(Date.now() + 60_000)
    await start(store(), jobFusion({ rules: [rule({
      maxBatch,
      fuse: jobs => {
        const payload = jobs.shift()!.payload as { group: string }
        if (payload.group === 'failure') throw failure
        return payload
      },
    })] }))

    const storedIds = []
    const failedIds = []
    for (let i = 0; i < maxBatch; i++) {
      storedIds.push(await q.enqueue('notify', { group: 'success' }, {
        priority: 20 - i,
        deadline: new Date(deadline.getTime() + i * 1000),
        timeout: 5000 - i,
        maxRetries: 4 - i,
      }))
      failedIds.push(await q.enqueue('notify', { group: 'failure' }))
    }

    await vi.waitFor(() => expect(fused).toHaveLength(1))
    expect(await backend().getJob(fused[0]!)).toMatchObject({
      queue: 'notify',
      priority: 20,
      deadline,
      timeout: 5000,
      maxRetries: 4,
      meta: { 'fusion.originalJobIds': storedIds, 'fusion.count': maxBatch },
    })
    expect(failures).toEqual([{
      jobId: undefined, queue: 'notify', error: failure, originalJobIds: failedIds, willRetry: false,
    }])
    expect(await batches()).toEqual([storedIds])
  })

  it.each([
    ['throws', () => { throw new Error('no such field') }, 'no such field'],
    ['returns nothing', () => undefined, 'INVALID_JOB'],
    ['returns what is no JSON', () => 1n, 'BigInt'],
  ])('are named when `fuse` %s, whether the batch is full or its window ends', async (_what, fuse, message) => {
    await start(store(), jobFusion({ rules: [rule({ fuse }), rule({ match: 'soon', window: 10, maxBatch: 10, fuse })] }))
    const ids = [await q.enqueue('notify', {}), await q.enqueue('notify', {})]
    const soon = await q.enqueue('soon', {})
    await vi.waitFor(() => expect(failures).toHaveLength(2))
    expect(failures).toMatchObject([ids, [soon]].map(originalJobIds =>
      ({ originalJobIds, willRetry: false, error: { message: expect.stringContaining(message) } })))
    expect(await batches()).toEqual([])
  })

  describe('when the queue stops', () => {
    for (const [order, plugins] of [
      ['after', () => [store(), jobFusion({ rules: [rule()] })]],
      ['before', () => [jobFusion({ rules: [rule()] }), store()]],
    ] as const) {
      it(`are stored before the storage closes (fusion registered ${order} the storage)`, async () => {
        await start(...plugins())
        const ids = await Promise.all(['a', 'b', 'c'].map(group => q.enqueue('notify', { group })))
        expect((await q.stop()).errors).toEqual([])
        expect((await batches()).sort()).toEqual(ids.map(id => [id]).sort())
      })
    }

    it('are stored if the store comes back in time', async () => {
      await start(store(), jobFusion({ rules: [rule()] }))
      const enqueue = backend().enqueue.bind(backend())
      const back = Date.now() + 1200
      backend().enqueue = async job => { if (Date.now() < back) throw new Error('down'); return enqueue(job) }
      const ids = [await q.enqueue('notify', {}), await q.enqueue('notify', {}), await q.enqueue('notify', {})]
      expect((await q.stop()).errors).toEqual([])
      expect((await batches()).sort()).toEqual([ids.slice(0, 2), ids.slice(2)].sort())
    })

    it.each([
      ['refuses connections', () => Promise.reject(new Error('down'))],
      ['does not answer', () => new Promise<string>(() => {})],
    ])('are named in the result if the store %s until the end', async (_what, enqueue) => {
      await start(store(), jobFusion({ rules: [rule()] }))
      backend().enqueue = enqueue
      const ids = [await q.enqueue('notify', {}), await q.enqueue('notify', {}), await q.enqueue('notify', {})]
      const { errors } = await q.stop()
      expect(errors).toMatchObject([{ code: 'JOBS_NOT_STORED', context: { jobIds: ids } }])
      for (const id of ids) expect(errors[0]!.message).toContain(id)
    }, 10_000)

    it('are named in the result if they cannot be fused', async () => {
      await start(store(), jobFusion({ rules: [rule({ fuse: () => { throw new Error('no such field') } })] }))
      const id = await q.enqueue('notify', {})
      expect((await q.stop()).errors).toMatchObject([{ code: 'JOBS_NOT_STORED', context: { jobIds: [id] } }])
    })

    it('are stored before their id is returned if they come from another plugin that stops', async () => {
      const late: string[] = []
      let refused: unknown
      const adds: ExyronPlugin = {
        name: 'adds', version: '1', depends: ['backend'], init() {},
        stop: async () => {
          late.push(await q.enqueue('notify', {}))
          const { enqueue } = backend()
          backend().enqueue = () => Promise.reject(new Error('down'))
          refused = await q.enqueue('notify', {}).catch(error => error)
          backend().enqueue = enqueue
        },
      }
      await start(store(), adds, jobFusion({ rules: [rule()] }))
      expect((await q.stop()).errors).toEqual([])
      expect(late).toHaveLength(1)
      expect(await batches()).toEqual([late])
      expect(refused).toMatchObject({ message: 'down' })
    })

    it('are fused again after a new start', async () => {
      await start(store(), jobFusion({ rules: [rule()] }))
      await q.stop()
      await q.start()
      const ids = [await q.enqueue('notify', {}), await q.enqueue('notify', {})]
      await vi.waitFor(() => expect(fused).toHaveLength(1))
      expect(await batches()).toEqual([ids])
    })
  })
})
