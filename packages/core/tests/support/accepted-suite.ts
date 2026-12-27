import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { z } from 'zod'
import { Exyron, defineJob } from '../../src/index.js'
import type { Job, Kernel } from '../../src/index.js'
import { backendOf, gate, until, type SharedStorage } from './lifecycle-suite.js'

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))

/** How long after its time a job may start in an idle process, with a margin for a busy machine */
const SOON = 2000

/**
 * What a returned id promises on every storage package: the job is stored, does not run before
 * its time, and starts soon after it.
 */
export function describeAccepted(
  name: string,
  openStorage: () => Promise<SharedStorage>,
  opts: { skip?: boolean; polling?: boolean } = {},
): void {
  describe.skipIf(opts.skip)(`${name}: a job that was accepted`, () => {
    let storage: SharedStorage
    let q: Exyron
    let reader: Exyron
    let instances: Exyron[]
    let announced: string[]

    function create(): Exyron {
      const instance = new Exyron()
      instance.use(storage.plugin())
      instances.push(instance)
      return instance
    }

    const stored = async (id: string): Promise<Job | null> => backendOf(reader).getJob(id)
    const storedIds = async () => (await backendOf(reader).listJobs({ limit: 1000 })).data.map(job => job.id).sort()

    beforeEach(async () => {
      instances = []
      announced = []
      storage = await openStorage()
      reader = create()
      await reader.start()
      q = create()
      q.events.on('job:enqueued', e => { announced.push((e.data as { jobId: string }).jobId) })
    })

    afterEach(async () => {
      await Promise.all(instances.map(instance => instance.stop({ timeout: 0 })))
      await storage.close()
    })

    const definition = defineJob('typed', z.object({ n: z.number() }))
    const ways: Array<[string, () => Promise<string>]> = [
      ['enqueue', () => q.enqueue('work', {})],
      ['enqueue with a job definition', () => q.enqueue(definition, { n: 1 })],
      ['enqueueBulk', async () => (await q.enqueueBulk([{ name: 'work', payload: {} }]))[0]!],
      ['enqueueBulk with a job definition', async () => (await q.enqueueBulk([{ name: definition, payload: { n: 1 } }]))[0]!],
    ]

    describe.each(ways)('%s', (_way, add) => {
      it('is refused while start() was not called, and after stop()', async () => {
        await expect(add()).rejects.toMatchObject({ code: 'NOT_STARTED', message: expect.stringContaining('Call start() first') })
        await q.start()
        await q.stop()
        await expect(add()).rejects.toMatchObject({ code: 'NOT_STARTED' })
        expect(announced).toEqual([])
        expect(await storedIds()).toEqual([])
      })

      it('waits for a start on its way, also for a second one', async () => {
        const starting = q.start()
        const first = await add()
        expect((await stored(first))?.id).toBe(first)
        await starting
        await q.stop()

        const again = q.start()
        const second = await add()
        expect((await stored(second))?.id).toBe(second)
        await again
        expect(announced).toEqual([first, second])
      })

      it('fails with the error of a start that fails, and works after one that does not', async () => {
        const failure = new Error('no connection')
        vi.spyOn(backendOf(q), 'connect').mockRejectedValueOnce(failure)
        const starting = q.start()
        const adding = add()
        await expect(adding).rejects.toBe(failure)
        await expect(starting).rejects.toBe(failure)
        expect(announced).toEqual([])
        await expect(add()).rejects.toMatchObject({ code: 'NOT_STARTED' })

        await q.start()
        const id = await add()
        expect((await stored(id))?.id).toBe(id)
      })

      it('gives an id during stop() only for a job it stored', async () => {
        await q.start()
        const adding = Promise.allSettled([add(), q.stop(), add()])
        const [before, , during] = await adding
        const ids = [before!, during!].flatMap(added => added.status === 'fulfilled' ? [added.value as string] : [])
        expect(before!.status).toBe('fulfilled')
        expect(await storedIds()).toEqual(ids.sort())
        expect(announced.sort()).toEqual(ids)
      })
    })

    it('is stored for each of many adds in the tick of start()', async () => {
      const starting = q.start()
      const ids = await Promise.all(Array.from({ length: 200 }, (_, i) => q.enqueue('work', { i })))
      await starting
      expect(new Set(ids).size).toBe(200)
      expect(await storedIds()).toEqual([...ids].sort())
      expect(announced.sort()).toEqual([...ids].sort())
      expect((await backendOf(q).dequeue('work', 200)).map(job => job.id).sort()).toEqual([...ids].sort())
    })

    it('can come from a plugin while it starts and while it stops', async () => {
      const ids: string[] = []
      q.use({
        name: 'adds', version: '1', depends: ['backend'], init() {},
        start: async () => { ids.push(await q.enqueue('work', {}), ...await q.enqueueBulk([{ name: 'work', payload: {} }])) },
        stop: async () => { ids.push(await q.enqueue('work', {})) },
      })
      await q.start()
      expect(ids).toHaveLength(2)
      expect((await q.stop()).errors).toEqual([])
      expect(ids).toHaveLength(3)
      expect(await storedIds()).toEqual(ids.sort())
    })

    it('can come from a handler that runs while the queue stops', async () => {
      const started = gate()
      const finish = gate()
      let id = ''
      q.handle('work', async ctx => { started.open(); await finish.opened; id = await ctx.enqueue('next', {}) })
      await q.start()
      await q.enqueue('work', {})
      q.startWorker('work', { pollInterval: 5 })
      await started.opened
      const stopping = q.stop()
      finish.open()
      expect(await stopping).toMatchObject({ finished: 1, errors: [] })
      expect((await stored(id))?.name).toBe('next')
    })

    it('belongs to the second start when the first one fails and is stopped', async () => {
      vi.spyOn(backendOf(q), 'connect').mockRejectedValueOnce(new Error('no connection'))
      const first = q.start()
      const early = q.enqueue('work', {})
      const stopping = q.stop()
      const second = q.start()
      const late = q.enqueue('work', {})
      await expect(first).rejects.toThrow('no connection')
      await expect(early).rejects.toThrow('no connection')
      await Promise.all([stopping, second])
      const id = await late
      expect(await storedIds()).toEqual([id])
    })

    describe.each([0, 5])('with priority %i', priority => {
      it('waits for its time and starts soon after it', async () => {
        const starts = new Map<string, number>()
        q.handle('work', async ctx => { starts.set(ctx.job.id, Date.now()) })
        await q.start()
        q.startWorker('work', { pollInterval: 20 })
        const runAt = new Date(Date.now() + 700)
        const later = { runAt, priority }
        const [now, bulk, bulkOther] = await q.enqueueBulk([
          { name: 'work', payload: {}, opts: { priority } },
          { name: 'work', payload: {}, opts: later },
          { name: 'work', payload: {}, opts: { ...later, cron: '0 0 1 1 *' } },
        ])
        const ids = [await q.enqueue('work', {}, later), bulk!, bulkOther!]
        for (const id of ids) expect(await stored(id)).toMatchObject({ status: 'scheduled', runAt })

        await until(() => starts.size === 4, 'every job ran')
        expect(starts.get(now!)!).toBeLessThan(runAt.getTime())
        for (const id of ids) {
          expect(starts.get(id)!).toBeGreaterThanOrEqual(runAt.getTime())
          expect(starts.get(id)! - runAt.getTime()).toBeLessThan(SOON)
        }
      }, 10_000)

      it('keeps the delay of its retry, and no other job runs early for it (processNext)', async () => {
        let runs = 0
        q.handle('work', async ctx => { if (ctx.job.attempt === 1) throw new Error('once'); runs++ })
        await q.start()
        const other = await q.enqueue('other', {}, { queue: 'other', priority, runAt: new Date(Date.now() + 1000) })
        await q.enqueue('work', {}, { priority, backoff: 'fixed', backoffBase: 1100, backoffJitter: false })
        const before = Date.now()
        expect(await q.processNext('work')).toBe(true)
        const failed = Date.now()

        expect(await q.processNext('work')).toBe(false)
        expect(await q.processNext('other')).toBe(false)
        expect((await stored(other))?.status).toBe('scheduled')
        expect(Date.now() - before).toBeLessThan(1000)

        await sleep(failed + 1150 - Date.now())
        expect(await q.processNext('work')).toBe(true)
        expect(runs).toBe(1)
      }, 10_000)
    })

    it('goes to a remote worker once it is due, and not before', async () => {
      // What the HTTP and the gRPC server fetch with
      let fetchJobs!: NonNullable<Kernel['fetchJobs']>
      q.use({ name: 'remote', version: '1', depends: ['backend'], init: kernel => { fetchJobs = kernel.fetchJobs!.bind(kernel) } })
      await q.start()
      const runAt = new Date(Date.now() + 300)
      const id = await q.enqueue('work', {}, { runAt })
      expect(await fetchJobs('work', 5)).toEqual([])
      expect((await stored(id))?.status).toBe('scheduled')
      await sleep(runAt.getTime() + 20 - Date.now())
      expect((await fetchJobs('work', 5)).map(job => job.id)).toEqual([id])
    })

    it('starts soon after its time in an idle process, whatever its priority and however many queues', async () => {
      const cases = [1, 2, 8].flatMap(queues => [0, 5].map(priority => ({ queues, priority })))
      await Promise.all(cases.map(async ({ queues, priority }, i) => {
        const p = create()
        const due: number[] = []
        const starts: number[] = []
        p.handle('work', async ctx => { starts.push(Date.now()); if (ctx.job.attempt < 3) throw new Error('again') })
        p.events.on('job:retry', () => { due.push(Date.now() + 1100) })
        await p.start()
        const names = Array.from({ length: queues }, (_, n) => `case${i}-${n}`)
        for (const queue of names) p.startWorker(queue)
        await sleep(500)
        due.push(Date.now())
        await p.enqueue('work', {}, { queue: names.at(-1)!, priority, backoff: 'fixed', backoffBase: 1100, backoffJitter: false })
        const deadline = Date.now() + 12_000
        while (starts.length < 3 && Date.now() < deadline) await sleep(20)

        const late = due.map((at, run) => starts[run]! - at)
        const text = `${queues} queues, priority ${priority}: ${late.join(', ')} ms late`
        expect(starts, text).toHaveLength(3)
        // The event follows the write, so the time it gives is a little late
        expect(Math.min(...late), text).toBeGreaterThan(-100)
        expect(Math.max(...late), text).toBeLessThan(SOON)
      }))
    }, 20_000)

    it.skipIf(!opts.polling)('starts a job behind three full promotion batches without waiting for the poll interval', async () => {
      await q.start()
      const runAt = Date.now() + 500
      const [id] = await q.enqueueBulk([
        { name: 'work', payload: {}, opts: { runAt: new Date(runAt + 1) } },
        ...Array.from({ length: 60 }, () => ({ name: 'other', payload: {}, opts: { runAt: new Date(runAt) } })),
        ...Array.from({ length: 20 }, () => ({ name: 'other', payload: {}, opts: { runAt: new Date(runAt + 2) } })),
      ])
      const backend = backendOf(q)
      const poll = backend.pollScheduled.bind(backend)
      let firstLook: number | undefined
      vi.spyOn(backend, 'pollScheduled').mockImplementation((now, limit) => {
        firstLook ??= performance.now()
        return poll(now, limit)
      })
      const promoted: number[] = []
      q.events.on('job:scheduled-promoted', event => { promoted.push((event.data as { count: number }).count) })
      const started = gate<{ id: string; elapsed: number; batches: number[] }>()
      q.handle('work', async ctx => {
        started.open({ id: ctx.job.id, elapsed: performance.now() - firstLook!, batches: [...promoted] })
      })
      q.startWorker('work', { pollInterval: 3000 })

      const result = await started.opened
      expect(result.id).toBe(id)
      expect(result.batches).toEqual([20, 20, 20, 20])
      expect(result.elapsed).toBeLessThan(1000)
      console.info(`${name} first promotion to job start: ${result.elapsed.toFixed(1)} ms`)
    }, 7000)

    it('does not wait for the ones that came due with it', async () => {
      const runAt = new Date(Date.now() + 700)
      let runs = 0
      q.handle('work', async () => { runs++ })
      await q.start()
      await q.enqueueBulk(Array.from({ length: 150 }, () => ({ name: 'work', payload: {}, opts: { runAt } })))
      q.startWorker('work', { concurrency: 10 })
      await until(() => runs === 150, 'every job ran')
      expect(Date.now() - runAt.getTime()).toBeLessThan(SOON + 500)
    }, 10_000)
  })
}
