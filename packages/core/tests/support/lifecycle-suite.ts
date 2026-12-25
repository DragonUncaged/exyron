import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { Exyron } from '../../src/index.js'
import type { BackendAdapter, DequeuedJob, Job, JobContext, ExyronPlugin } from '../../src/index.js'

/** One empty storage area that several Exyron instances can share. */
export interface SharedStorage {
  plugin(): ExyronPlugin
  /** Break the stored record of a job, so that it can no longer be read. */
  spoil(id: string): Promise<void>
  close(): Promise<void>
}

export function gate<T = void>() {
  let open!: (value: T) => void
  const opened = new Promise<T>(resolve => { open = resolve })
  return { open, opened }
}

export async function until(check: () => boolean | Promise<boolean>, what: string): Promise<void> {
  const deadline = Date.now() + 5000
  while (!await check()) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting until ${what}`)
    await new Promise(r => setTimeout(r, 5))
  }
}

export function backendOf(q: Exyron): BackendAdapter {
  return q.getExposed('backend') as unknown as BackendAdapter
}

/** Shutdown and pausing behaviour every storage package must provide. */
export function describeLifecycle(name: string, openStorage: () => Promise<SharedStorage>, opts: { skip?: boolean } = {}): void {
  describe.skipIf(opts.skip)(`${name}: shutdown and pausing`, () => {
    let storage: SharedStorage
    let a: Exyron
    let b: Exyron
    let instances: Exyron[]

    async function open(): Promise<Exyron> {
      const q = new Exyron()
      q.use(storage.plugin())
      await q.start()
      instances.push(q)
      return q
    }

    const jobs = async (queue: string): Promise<Job[]> => (await backendOf(b).listJobs({ queue, limit: 1000 })).data
    const count = async (queue: string, status: Job['status']) => (await jobs(queue)).filter(j => j.status === status).length
    const getJob = async (id: string) => (await backendOf(b).getJob(id))!

    beforeEach(async () => {
      instances = []
      storage = await openStorage()
      a = await open()
      b = await open()
    })

    afterEach(async () => {
      await Promise.all(instances.map(q => q.stop({ timeout: 0 })))
      await storage.close()
    })

    describe('stop()', () => {
      it('waits for a running handler and stores its outcome', async () => {
        const started = gate()
        const finish = gate()
        a.handle('work', async () => { started.open(); await finish.opened })
        const id = await a.enqueue('work', {})
        a.startWorker('work', { pollInterval: 5 })
        await started.opened

        const stopping = a.stop()
        finish.open()

        expect(await stopping).toEqual({ finished: 1, returned: 0, timedOut: 0, stranded: 0, errors: [] })
        expect((await getJob(id)).status).toBe('completed')
      })

      it('returns jobs that never started at once, without using up an attempt', async () => {
        const started = gate()
        const finish = gate()
        a.handle('work', async () => { started.open(); await finish.opened })
        await a.enqueueBulk(Array.from({ length: 12 }, (_, i) => ({ name: 'work', payload: i, opts: { priority: i % 2 } })))
        a.startWorker('work', { pollInterval: 5 })
        await started.opened

        const stopping = a.stop()
        // The first handler is still running here
        await until(async () => await count('work', 'pending') === 11, 'the other jobs are pending again')
        finish.open()
        const result = await stopping

        expect(result).toMatchObject({ finished: 1, timedOut: 0, stranded: 0, errors: [] })
        const all = await jobs('work')
        expect(all.filter(j => j.status === 'active')).toEqual([])
        expect(all.filter(j => j.status === 'completed')).toHaveLength(1)
        expect(all.filter(j => j.status === 'pending').map(j => j.attempt)).toEqual(Array(11).fill(1))
      })

      it('returns a job whose fetch was under way when stopping began', async () => {
        const fetched = gate()
        const deliver = gate()
        const backend = backendOf(a)
        const dequeue = backend.dequeue.bind(backend)
        backend.dequeue = async (queue, n) => {
          const result = await dequeue(queue, n)
          if (result.length > 0) { fetched.open(); await deliver.opened }
          return result
        }
        let ran = false
        a.handle('work', async () => { ran = true })
        const id = await a.enqueue('work', {})
        a.startWorker('work', { pollInterval: 5 })
        await fetched.opened

        const stopping = a.stop()
        deliver.open()

        expect(await stopping).toMatchObject({ finished: 0, returned: 1, stranded: 0 })
        expect(ran).toBe(false)
        expect(await getJob(id)).toMatchObject({ status: 'pending', attempt: 1 })
      })

      for (const late of ['succeeds', 'fails'] as const) {
        it(`returns the job of a handler over the limit, and ignores it when it later ${late}`, async () => {
          const started = gate<JobContext>()
          const finishA = gate()
          const settledA = gate()
          a.handle('work', async ctx => {
            started.open(ctx)
            await finishA.opened
            queueMicrotask(settledA.open)
            if (late === 'fails') throw new Error('late failure')
            return 'late result'
          })
          const outcomes: string[] = []
          for (const event of ['job:completed', 'job:failed', 'job:dead', 'job:retry']) a.events.on(event, () => { outcomes.push(event) })
          const requeued: unknown[] = []
          a.events.on('job:requeued', e => { requeued.push(e.data) })
          const id = await a.enqueue('work', {}, { maxRetries: 5, backoffBase: 0 })
          a.startWorker('work', { pollInterval: 5 })
          const ctx = await started.opened
          expect(ctx.signal.aborted).toBe(false)

          // stopWorkers leaves the storage connected, so a late write would get through
          const result = await a.stopWorkers({ timeout: 20 })
          expect(result).toEqual({ finished: 0, returned: 1, timedOut: 1, stranded: 0, errors: [] })
          expect(ctx.signal.aborted).toBe(true)
          expect(ctx.signal.reason).toMatchObject({ code: 'JOB_RETURNED' })
          const stale = ctx.job as DequeuedJob
          expect(requeued).toEqual([{ jobId: id, completionToken: stale.completionToken, queue: 'work', name: 'work', reason: 'shutdown-timeout' }])
          expect(await getJob(id)).toMatchObject({ status: 'pending', attempt: 2 })

          // Another worker now holds the job
          const startedB = gate()
          const finishB = gate()
          b.handle('work', async () => { startedB.open(); await finishB.opened })
          const processing = b.processNext('work')
          await startedB.opened

          await expect(ctx.updateJob({ priority: 9 })).rejects.toMatchObject({ code: 'JOB_RETURNED' })
          finishA.open()
          await settledA.opened
          await getJob(id) // a round trip, so any late write would have landed
          expect(await getJob(id)).toMatchObject({ status: 'active', attempt: 2, priority: 0 })
          expect(outcomes).toEqual([])

          // The first worker's token is no longer good for anything
          expect(await backendOf(a).ack(id, stale.completionToken)).toEqual({ alreadyCompleted: true })
          expect(await backendOf(a).returnJobs!([stale])).toEqual([])
          expect((await getJob(id)).status).toBe('active')

          finishB.open()
          await processing
          expect((await getJob(id)).status).toBe('completed')
        })
      }

      it('guards an in-flight job update against a newer claim', async () => {
        const backend = backendOf(a)
        const atomic = backend.atomic.bind(backend)
        const updating = gate()
        const write = gate()
        backend.atomic = async ops => {
          updating.open()
          await write.opened
          await atomic(ops)
        }
        const oldUpdate = gate<PromiseSettledResult<void>>()
        a.pipeline('process', async (ctx, next) => {
          const [outcome] = await Promise.allSettled([ctx.updateJob({ priority: 9 })])
          oldUpdate.open(outcome!)
          await next()
        })
        a.handle('work', async () => 'old handler')
        const id = await a.enqueue('work', {})
        const processing = a.processNext('work')
        await updating.opened

        const otherBackend = backendOf(b)
        try {
          await a.pause('work')
          await a.resume('work')
          const [current] = await otherBackend.dequeue('work', 1)
          expect(current?.id).toBe(id)

          await otherBackend.atomic([{ type: 'update', jobId: id, updates: { priority: 3 } }])
          expect(await getJob(id)).toMatchObject({ priority: 3 })
          await otherBackend.atomic([
            { type: 'update', jobId: id, updates: { priority: 5 }, completionToken: current!.completionToken },
          ])
          expect(await getJob(id)).toMatchObject({ priority: 5 })

          write.open()
          expect(await oldUpdate.opened).toMatchObject({ status: 'rejected', reason: { code: 'JOB_RETURNED' } })
          expect(await processing).toBe(false)
          expect(await getJob(id)).toMatchObject({ status: 'active', attempt: 1, priority: 5 })
        } finally {
          write.open()
          await processing
        }
      })

      it('waits as long as it takes with timeout: Infinity', async () => {
        const started = gate()
        const finish = gate()
        a.handle('work', async () => { started.open(); await finish.opened })
        await a.enqueue('work', {})
        a.startWorker('work', { pollInterval: 5 })
        await started.opened

        let stopped = false
        const stopping = a.stop({ timeout: Infinity }).finally(() => { stopped = true })
        await new Promise(r => setTimeout(r, 50))
        expect(stopped).toBe(false)
        finish.open()
        expect(await stopping).toMatchObject({ finished: 1, timedOut: 0 })
      })

      it('covers jobs started by processNext', async () => {
        const started = gate()
        a.handle('work', () => { started.open(); return new Promise(() => {}) })
        const id = await a.enqueue('work', {})
        void a.processNext('work')
        await started.opened

        const stopping = a.stop({ timeout: 20 })
        expect(await a.processNext('work')).toBe(false)
        expect(await stopping).toMatchObject({ finished: 0, returned: 1, timedOut: 1 })
        expect(await getJob(id)).toMatchObject({ status: 'pending', attempt: 2 })
      })

      it('returns a job that processNext was fetching when stopping began', async () => {
        const fetched = gate()
        const deliver = gate()
        const backend = backendOf(a)
        const dequeue = backend.dequeue.bind(backend)
        backend.dequeue = async (queue, n) => {
          const result = await dequeue(queue, n)
          fetched.open()
          await deliver.opened
          return result
        }
        let ran = false
        a.handle('work', async () => { ran = true })
        const id = await a.enqueue('work', {})
        const processing = a.processNext('work')
        await fetched.opened

        const stopping = a.stop()
        deliver.open()
        expect(await processing).toBe(false)
        expect(await stopping).toMatchObject({ finished: 0, returned: 1, stranded: 0 })
        expect(ran).toBe(false)
        expect(await getJob(id)).toMatchObject({ status: 'pending', attempt: 1 })
      })

      it('does not sit out a retry delay', async () => {
        const failing = gate()
        a.handle('work', async () => { queueMicrotask(failing.open); throw new Error('try again') })
        const id = await a.enqueue('work', {}, { backoff: 'fixed', backoffBase: 1000, backoffJitter: false })
        a.startWorker('work', { pollInterval: 5 })
        await failing.opened

        const before = Date.now()
        expect(await a.stop()).toMatchObject({ finished: 1, stranded: 0, errors: [] })
        expect(Date.now() - before).toBeLessThan(900)
        expect(await getJob(id)).toMatchObject({ status: 'pending', attempt: 2 })
      })

      it('is safe to call twice, at once or later', async () => {
        const started = gate()
        const finish = gate()
        a.handle('work', async () => { started.open(); await finish.opened })
        await a.enqueue('work', {})
        a.startWorker('work', { pollInterval: 5 })
        await started.opened

        const first = a.stop()
        const second = a.stop()
        finish.open()
        const result = await first
        expect(result).toMatchObject({ finished: 1, timedOut: 0 })
        expect(await second).toBe(result)
        expect(await a.stop()).toBe(result)
      })

      it('ends an idle worker promptly, and can start again', async () => {
        for (const queue of ['one', 'two', 'three']) a.startWorker(queue, { blockTimeout: 60_000, pollInterval: 60_000 })
        await new Promise(r => setTimeout(r, 50)) // let the workers settle into their wait
        const before = Date.now()
        expect(await a.stop()).toEqual({ finished: 0, returned: 0, timedOut: 0, stranded: 0, errors: [] })
        expect(Date.now() - before).toBeLessThan(2000)

        await a.start()
        const done = gate()
        a.handle('one', async () => { done.open() })
        a.startWorker('one', { pollInterval: 5 })
        await a.enqueue('one', {})
        await done.opened
      })

      it('still resolves when the storage fails, and says what was lost', async () => {
        const started = gate()
        const finish = gate()
        a.handle('quick', async () => { started.open(); await finish.opened })
        a.handle('hung', () => new Promise(() => {}))
        await a.enqueue('quick', {})
        await a.enqueue('hung', {})
        a.startWorker('quick', { pollInterval: 5 })
        a.startWorker('hung', { pollInterval: 5 })
        await started.opened
        await until(async () => await count('hung', 'active') === 1, 'the hung job is running')

        const backend = backendOf(a)
        for (const method of ['ack', 'nack', 'dequeue', 'atomic', 'ackAndFetch', 'batchDequeue', 'pollScheduled'] as const) {
          if (backend[method]) (backend as any)[method] = async () => { throw new Error('storage down') }
        }
        let returns = 0
        backend.returnJobs = async () => { throw new Error(`return failed on try ${++returns}`) }
        const stopping = a.stop({ timeout: 50 })
        finish.open()
        const result = await stopping
        expect(result).toMatchObject({ finished: 0, returned: 0, timedOut: 1, stranded: 2 })
        expect(result.errors.map(e => e.message)).toEqual(['storage down', 'return failed on try 1', 'return failed on try 2'])
      })
    })

    describe('pause() and resume()', () => {
      it('holds one queue and leaves others alone', async () => {
        const ran: string[] = []
        for (const queue of ['held', 'free']) {
          a.handle(queue, async () => { ran.push(queue) })
          a.startWorker(queue, { pollInterval: 5 })
        }
        expect(await a.isPaused('held')).toBe(false)
        await a.pause('held')
        expect(await a.isPaused('held')).toBe(true)
        expect(await a.isPaused('free')).toBe(false)

        await a.enqueue('held', {})
        await a.enqueue('free', {})
        await until(() => ran.includes('free'), 'the other queue ran')
        expect(ran).toEqual(['free'])
        expect(await count('held', 'pending')).toBe(1)

        await a.resume('held')
        await until(() => ran.includes('held'), 'the resumed queue ran')
        expect(await a.isPaused('held')).toBe(false)
      })

      it('is respected by processNext', async () => {
        a.handle('work', async () => {})
        await a.enqueue('work', {}, { priority: 1 })
        await b.pause('work')
        expect(await a.processNext('work')).toBe(false)
        await b.resume('work')
        expect(await a.processNext('work')).toBe(true)
      })

      it('lets the running job finish and returns the fetched ones, without using up an attempt', async () => {
        const started = gate()
        const finish = gate()
        let runs = 0
        a.handle('work', async () => { runs++; started.open(); await finish.opened })
        await a.enqueueBulk(Array.from({ length: 12 }, (_, i) => ({ name: 'work', payload: i })))
        a.startWorker('work', { pollInterval: 5 })
        await started.opened

        await a.pause('work')
        expect(await count('work', 'pending')).toBe(11)
        finish.open()
        await until(async () => await count('work', 'completed') === 1, 'the running job completed')
        const waiting = (await jobs('work')).filter(j => j.status === 'pending')
        expect(waiting.map(j => j.attempt)).toEqual(Array(11).fill(1))
        expect(runs).toBe(1)

        await a.resume('work')
        await until(async () => await count('work', 'completed') === 12, 'all jobs completed')
        expect(runs).toBe(12)
      })

      it('is noticed by a worker in another instance that is busy', async () => {
        const started = gate()
        const finish = gate()
        let runs = 0
        const events: string[] = []
        for (const event of ['queue:paused', 'queue:resumed']) a.events.on(event, e => { events.push(`${e.type} ${(e.data as any).queue}`) })
        a.handle('work', async () => { runs++; started.open(); await finish.opened })
        await a.enqueueBulk(Array.from({ length: 12 }, (_, i) => ({ name: 'work', payload: i })))
        a.startWorker('work', { pollInterval: 5, pauseCheckInterval: 25 })
        await started.opened

        await b.pause('work')
        await until(() => events.length === 1, 'the worker noticed the pause')
        await until(async () => await count('work', 'pending') === 11, 'the fetched jobs are pending again')
        finish.open()
        await until(async () => await count('work', 'completed') === 1, 'the running job completed')
        expect(runs).toBe(1)

        await b.resume('work')
        await until(async () => await count('work', 'completed') === 12, 'all jobs completed')
        expect(events).toEqual(['queue:paused work', 'queue:resumed work'])
      })

      it('reaches a worker in another instance that is waiting for jobs', async () => {
        let runs = 0
        a.handle('work', async () => { runs++ })
        a.startWorker('work', { pollInterval: 5, blockTimeout: 60_000, pauseCheckInterval: 25 })
        await a.enqueue('work', {})
        await until(async () => await count('work', 'completed') === 1, 'the worker is up')
        await new Promise(r => setTimeout(r, 30)) // let it settle into its wait

        const noticed = gate()
        a.events.on('queue:paused', () => noticed.open())
        await b.pause('work')
        const id = await b.enqueue('work', {}) // straight away, before the worker can have noticed
        await noticed.opened
        await until(async () => (await getJob(id)).status === 'pending', 'the job is pending')
        expect(runs).toBe(1)
        expect((await getJob(id)).attempt).toBe(1)

        await b.resume('work')
        await until(async () => (await getJob(id)).status === 'completed', 'the job completed')
        expect(runs).toBe(2)
      })

      it('survives a restart of every process', async () => {
        await a.pause('work')
        await Promise.all([a.stop(), b.stop()])
        b = await open()
        expect(await b.isPaused('work')).toBe(true)
        b.handle('work', async () => {})
        await b.enqueue('work', {})
        expect(await b.processNext('work')).toBe(false)
        await b.resume('work')
        expect(await b.processNext('work')).toBe(true)
      })

      it('emits one event per change', async () => {
        const events: string[] = []
        for (const event of ['queue:paused', 'queue:resumed']) a.events.on(event, e => { events.push(e.type) })
        a.startWorker('work', { pollInterval: 5, pauseCheckInterval: 5 })
        await a.pause('work')
        await a.pause('work')
        await a.resume('work')
        await a.resume('work')
        await a.pause('no-worker')
        await a.resume('no-worker')
        expect(events).toEqual(['queue:paused', 'queue:resumed', 'queue:paused', 'queue:resumed'])
      })

      it('costs no storage call per job', async () => {
        const backend = backendOf(a)
        const isQueuePaused = backend.isQueuePaused!.bind(backend)
        let checks = 0
        backend.isQueuePaused = async queue => { checks++; return isQueuePaused(queue) }
        let runs = 0
        a.handle('work', async () => { runs++ })
        await a.enqueueBulk(Array.from({ length: 300 }, (_, i) => ({ name: 'work', payload: i })))
        const before = Date.now()
        a.startWorker('work', { concurrency: 5, pollInterval: 5 })
        await until(() => runs === 300, 'all jobs ran')
        // One at the start, one per second, and one when the queue ran dry
        expect(checks).toBeLessThanOrEqual(3 + Math.floor((Date.now() - before) / 1000))
      })
    })
  })
}
